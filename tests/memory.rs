use std::{
    alloc::{Layout, System, alloc, dealloc, realloc},
    task::{Context, Waker},
    time::Duration,
};

use cotenant::{EvictionPolicy, LimitExceeded, Tenant, TenantAlloc};
use tokio::time::{sleep, timeout};

#[global_allocator]
static ALLOC: TenantAlloc<System> = TenantAlloc::new(System);

const KB: usize = 1024;
const MB: usize = 1024 * KB;

const TAG: usize = size_of::<usize>();

/// Tokio's own lists can grow while a task runs, and outlive it.
const RUNTIME_SLACK: usize = KB;

async fn leak_forever() {
    let mut leaked = Vec::new();
    loop {
        leaked.push(vec![1u8; 100 * KB]);
        tokio::task::yield_now().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leaking_tenant_is_evicted_while_another_finishes() {
    let leaky = Tenant::with_memory_limit(10 * MB);
    let healthy = Tenant::with_memory_limit(10 * MB);

    let leaking = tokio::spawn(leaky.run(leak_forever()));
    let working = tokio::spawn(healthy.run(async {
        let data = vec![1u8; MB];
        sleep(Duration::from_millis(50)).await;
        data.len()
    }));

    let result = timeout(Duration::from_secs(10), leaking)
        .await
        .expect("the leaking task should be evicted")
        .unwrap();
    assert!(matches!(result, Err(LimitExceeded::Evicted { used, limit, .. }) if used > limit));
    assert!(leaky.memory_used() <= RUNTIME_SLACK);

    assert_eq!(working.await.unwrap(), Ok(MB));
    assert!(healthy.memory_used() <= RUNTIME_SLACK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tasks_of_one_tenant_share_its_limit() {
    let tenant = Tenant::with_memory_limit(10 * MB);
    let tasks: Vec<_> = (0..4)
        .map(|_| {
            tokio::spawn(tenant.run(async {
                let _data = vec![1u8; 4 * MB];
                sleep(Duration::from_millis(200)).await;
            }))
        })
        .collect();

    let mut evicted = 0;
    for task in tasks {
        evicted += usize::from(task.await.unwrap().is_err());
    }
    // Two tasks fit in 10 MB, so at most two of the four may go.
    assert!((1..=2).contains(&evicted), "{evicted} tasks were evicted");
    assert!(tenant.memory_used() <= RUNTIME_SLACK);
}

#[tokio::test]
async fn full_tenant_refuses_new_tasks_until_memory_is_freed() {
    for policy in [EvictionPolicy::Largest, EvictionPolicy::NoEviction] {
        let tenant = Tenant::with_memory_limit(MB).with_eviction_policy(policy);
        let data = tenant.run(async { vec![1u8; 2 * MB] }).await.unwrap();

        let mut ran = false;
        let result = tenant.run(async { ran = true }).await;
        assert!(matches!(result, Err(LimitExceeded::Refused { .. })));
        assert!(!ran);

        drop(data);
        assert!(tenant.run(async {}).await.is_ok());
    }
}

async fn hold(bytes: usize) {
    let _data = vec![1u8; bytes];
    std::future::pending().await
}

/// Lets every other task run until it waits.
async fn settle() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn policy_chooses_which_idle_task_is_evicted() {
    for (policy, evicted) in [
        (EvictionPolicy::Largest, Some(1)),
        (EvictionPolicy::Newest, Some(2)),
        (EvictionPolicy::Oldest, Some(0)),
        (EvictionPolicy::NoEviction, None),
    ] {
        let tenant = Tenant::with_memory_limit(1000 * KB).with_eviction_policy(policy);
        let mut idle = Vec::new();
        for size in [200, 400, 100] {
            idle.push(tokio::spawn(tenant.run(hold(size * KB))));
            settle().await;
        }
        let growing = tokio::spawn(tenant.protected().run(hold(350 * KB)));
        settle().await;

        let finished: Vec<_> = (0..3).filter(|&i| idle[i].is_finished()).collect();
        assert_eq!(finished, Vec::from_iter(evicted), "{policy:?}");
        assert!(!growing.is_finished());
        if let Some(i) = evicted {
            let result = idle.swap_remove(i).await.unwrap();
            assert!(matches!(result, Err(LimitExceeded::Evicted { .. })));
        }
        growing.abort();
        idle.iter().for_each(|task| task.abort());
    }
}

#[tokio::test]
async fn evicts_until_the_tenant_is_under_its_limit() {
    let tenant = Tenant::with_memory_limit(1000 * KB).with_eviction_policy(EvictionPolicy::Oldest);
    let mut idle = Vec::new();
    for _ in 0..4 {
        idle.push(tokio::spawn(tenant.run(hold(200 * KB))));
        settle().await;
    }
    let growing = tokio::spawn(tenant.run(hold(700 * KB)));
    settle().await;

    let finished: Vec<_> = idle.iter().map(|task| task.is_finished()).collect();
    assert_eq!(finished, [true, true, true, false]);
    assert!(!growing.is_finished());
    assert!(tenant.memory_used() <= tenant.memory_limit());
}

#[tokio::test]
async fn canceling_the_chosen_task_moves_on_to_the_next() {
    let tenant = Tenant::with_memory_limit(1000 * KB);
    let mut cx = Context::from_waker(Waker::noop());
    let mut largest = Box::pin(tenant.run(hold(500 * KB)));
    let mut second = Box::pin(tenant.run(hold(400 * KB)));
    let mut growing = Box::pin(tenant.protected().run(hold(900 * KB)));
    assert!(largest.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    assert!(growing.as_mut().poll(&mut cx).is_pending());

    drop(largest);
    assert!(second.as_mut().poll(&mut cx).is_ready());
    assert!(growing.as_mut().poll(&mut cx).is_pending());
}

#[tokio::test]
async fn chosen_task_continues_if_enough_was_freed_meanwhile() {
    let tenant = Tenant::with_memory_limit(1000 * KB);
    let mut cx = Context::from_waker(Waker::noop());
    let mut largest = Box::pin(tenant.run(hold(600 * KB)));
    let mut growing = Box::pin(tenant.protected().run(hold(500 * KB)));
    assert!(largest.as_mut().poll(&mut cx).is_pending());
    assert!(growing.as_mut().poll(&mut cx).is_pending());

    drop(growing);
    assert!(largest.as_mut().poll(&mut cx).is_pending());

    let mut growing = Box::pin(tenant.protected().run(hold(500 * KB)));
    assert!(growing.as_mut().poll(&mut cx).is_pending());
    assert!(largest.as_mut().poll(&mut cx).is_ready());
}

#[tokio::test]
async fn protected_task_can_go_over_the_limit() {
    let tenant = Tenant::with_memory_limit(MB);
    let result = tenant
        .protected()
        .run(async {
            let mut data = Vec::new();
            for _ in 0..3 {
                data.push(vec![1u8; MB]);
                tokio::task::yield_now().await;
            }
            data.len()
        })
        .await;
    assert_eq!(result, Ok(3));
}

#[tokio::test]
async fn memory_is_credited_to_its_owner_whoever_frees_it() {
    let owner = Tenant::with_memory_limit(MB);
    let other = Tenant::with_memory_limit(MB);

    let data = owner.run(async { vec![1u8; 10 * KB] }).await.unwrap();
    assert_eq!(owner.memory_used(), 10 * KB + TAG);

    other.run(async move { drop(data) }).await.unwrap();
    assert_eq!(owner.memory_used(), 0);
    assert_eq!(other.memory_used(), 0);
}

#[tokio::test]
async fn resizing_keeps_the_original_owner() {
    let owner = Tenant::with_memory_limit(MB);
    let other = Tenant::with_memory_limit(MB);

    let mut data = owner
        .run(async { Vec::<u8>::with_capacity(KB) })
        .await
        .unwrap();
    let data = other
        .run(async move {
            data.reserve_exact(200 * KB);
            data
        })
        .await
        .unwrap();
    assert_eq!(owner.memory_used(), 200 * KB + TAG);
    assert_eq!(other.memory_used(), 0);
    drop(data);
    assert_eq!(owner.memory_used(), 0);
}

#[tokio::test]
async fn memory_freed_elsewhere_is_credited_while_its_task_waits() {
    let tenant = Tenant::with_memory_limit(MB);
    let (sender, receiver) = std::sync::mpsc::channel();
    let waiting = tokio::spawn(tenant.run(async move {
        sender.send(vec![1u8; 500 * KB]).unwrap();
        std::future::pending::<()>().await
    }));
    let data = loop {
        match receiver.try_recv() {
            Ok(data) => break data,
            Err(_) => tokio::task::yield_now().await,
        }
    };
    assert!(tenant.memory_used() >= 500 * KB);
    drop(data);
    assert!(tenant.memory_used() <= 64 * KB);
    waiting.abort();
}

#[tokio::test]
async fn memory_can_outlive_every_tenant_handle() {
    let tenant = Tenant::with_memory_limit(MB);
    let data = tenant.run(async { vec![7u8; KB] }).await.unwrap();
    drop(tenant);
    assert!(data.iter().all(|&byte| byte == 7));
}

#[tokio::test]
async fn panicking_task_does_not_keep_the_thread_charged() {
    let tenant = Tenant::with_memory_limit(MB);
    let task = tokio::spawn(tenant.run(async { panic!("expected by this test") }));
    assert!(task.await.unwrap_err().is_panic());

    let before = tenant.memory_used();
    let _data = std::hint::black_box(vec![1u8; KB]);
    assert_eq!(tenant.memory_used(), before);
}

#[tokio::test]
async fn blocks_keep_their_alignment_and_contents() {
    let tenant = Tenant::with_memory_limit(MB);
    tenant
        .run(async {
            for align in (0..=12).map(|shift| 1 << shift) {
                let layout = Layout::from_size_align(100, align).unwrap();
                // SAFETY: the block stays within its size and is freed with its latest layout.
                unsafe {
                    let block = alloc(layout);
                    assert!(block.addr().is_multiple_of(align));
                    block.write_bytes(7, 100);
                    let block = realloc(block, layout, 5000);
                    assert!(block.addr().is_multiple_of(align));
                    assert!((0..100).all(|i| *block.add(i) == 7));
                    let grown = Layout::from_size_align(5000, align).unwrap();
                    let block = realloc(block, grown, 50);
                    assert!((0..50).all(|i| *block.add(i) == 7));
                    dealloc(block, Layout::from_size_align(50, align).unwrap());
                }
            }
        })
        .await
        .unwrap();
    assert_eq!(tenant.memory_used(), 0);
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn spawned_tasks_belong_to_the_tenant() {
    let tenant = Tenant::with_memory_limit(MB);

    let data = tenant.spawn(async { vec![1u8; KB] }).await.unwrap();
    assert_eq!(data.unwrap().len(), KB);

    let leaking = timeout(Duration::from_secs(10), tenant.spawn(leak_forever()));
    assert!(leaking.await.unwrap().unwrap().is_err());
}
