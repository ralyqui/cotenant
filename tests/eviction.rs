use std::{
    alloc::System,
    pin::pin,
    sync::atomic::{AtomicUsize, Ordering::Relaxed},
    task::{Context, Waker},
    time::Duration,
};

use cotenant::{EvictionPolicy, LimitExceeded, Tenant, TenantAlloc};
use tokio::time::{sleep, timeout};

#[global_allocator]
static ALLOC: TenantAlloc<System> = TenantAlloc::new(System);

const KB: usize = 1024;
const MB: usize = 1024 * KB;
const LIMIT: usize = 1000 * KB;
const TIMEOUT: Duration = Duration::from_secs(10);

/// Tokio's own lists can grow while a task runs, and outlive it.
const RUNTIME_SLACK: usize = KB;

async fn leak_forever() {
    let mut leaked = Vec::new();
    loop {
        leaked.push(vec![1u8; 100 * KB]);
        tokio::task::yield_now().await;
    }
}

async fn hold(bytes: usize) {
    let _data = vec![1u8; bytes];
    std::future::pending().await
}

async fn let_other_tasks_run() {
    for _ in 0..10 {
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

    let result = timeout(TIMEOUT, leaking)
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

#[tokio::test]
async fn task_limit_refuses_new_tasks_until_one_ends() {
    let tenant = Tenant::with_memory_limit(MB).with_task_limit(2);
    let mut cx = Context::from_waker(Waker::noop());
    let mut first = Box::pin(tenant.run(hold(0)));
    let mut second = pin!(tenant.protected().run(hold(0)));
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());

    for tenant in [&tenant, &tenant.protected()] {
        let result = tenant.run(async {}).await;
        assert!(matches!(
            result,
            Err(LimitExceeded::TooManyTasks { limit: 2, .. })
        ));
    }

    drop(first);
    assert!(tenant.run(async {}).await.is_ok());
    assert!(tenant.run(async {}).await.is_ok());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn task_limit_holds_when_many_tasks_start_at_once() {
    const TASK_LIMIT: usize = 3;
    static RUNNING: AtomicUsize = AtomicUsize::new(0);

    let tenant = Tenant::with_memory_limit(MB).with_task_limit(TASK_LIMIT);
    let tasks: Vec<_> = (0..200)
        .map(|_| {
            tokio::spawn(tenant.run(async {
                let running = RUNNING.fetch_add(1, Relaxed) + 1;
                tokio::task::yield_now().await;
                RUNNING.fetch_sub(1, Relaxed);
                running
            }))
        })
        .collect();

    let mut finished = 0;
    for task in tasks {
        if let Ok(running) = task.await.unwrap() {
            assert!(running <= TASK_LIMIT);
            finished += 1;
        }
    }
    assert!(finished >= TASK_LIMIT);
}

#[tokio::test]
async fn policy_chooses_which_idle_task_is_evicted() {
    for (policy, evicted) in [
        (EvictionPolicy::Largest, Some(1)),
        (EvictionPolicy::Newest, Some(2)),
        (EvictionPolicy::Oldest, Some(0)),
        (EvictionPolicy::NoEviction, None),
    ] {
        let tenant = Tenant::with_memory_limit(LIMIT).with_eviction_policy(policy);
        let mut idle = Vec::new();
        for size in [200, 400, 100] {
            idle.push(tokio::spawn(tenant.run(hold(size * KB))));
            let_other_tasks_run().await;
        }
        let growing = tokio::spawn(tenant.protected().run(hold(350 * KB)));
        let_other_tasks_run().await;

        let finished: Vec<_> = (0..3).filter(|&i| idle[i].is_finished()).collect();
        assert_eq!(finished, Vec::from_iter(evicted), "{policy:?}");
        assert!(!growing.is_finished());
        if let Some(i) = evicted {
            let result = idle.swap_remove(i).await.unwrap();
            assert!(matches!(result, Err(LimitExceeded::Evicted { .. })));
        }
        growing.abort();
        for task in idle {
            task.abort();
        }
    }
}

#[tokio::test]
async fn evicts_until_the_tenant_is_under_its_limit() {
    let tenant = Tenant::with_memory_limit(LIMIT).with_eviction_policy(EvictionPolicy::Oldest);
    let mut idle = Vec::new();
    for _ in 0..4 {
        idle.push(tokio::spawn(tenant.run(hold(200 * KB))));
        let_other_tasks_run().await;
    }
    let growing = tokio::spawn(tenant.run(hold(700 * KB)));
    let_other_tasks_run().await;

    let finished: Vec<_> = idle.iter().map(|task| task.is_finished()).collect();
    assert_eq!(finished, [true, true, true, false]);
    assert!(!growing.is_finished());
    assert!(tenant.memory_used() <= tenant.memory_limit());
}

#[tokio::test]
async fn canceling_the_chosen_task_moves_on_to_the_next() {
    let tenant = Tenant::with_memory_limit(LIMIT);
    let mut cx = Context::from_waker(Waker::noop());
    let mut largest = Box::pin(tenant.run(hold(500 * KB)));
    let mut second = pin!(tenant.run(hold(400 * KB)));
    let mut growing = pin!(tenant.protected().run(hold(900 * KB)));
    assert!(largest.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    assert!(growing.as_mut().poll(&mut cx).is_pending());

    drop(largest);
    assert!(second.as_mut().poll(&mut cx).is_ready());
    assert!(growing.as_mut().poll(&mut cx).is_pending());
}

#[tokio::test]
async fn chosen_task_continues_if_enough_was_freed_meanwhile() {
    let tenant = Tenant::with_memory_limit(LIMIT);
    let mut cx = Context::from_waker(Waker::noop());
    let mut largest = pin!(tenant.run(hold(600 * KB)));
    let mut growing = Box::pin(tenant.protected().run(hold(500 * KB)));
    assert!(largest.as_mut().poll(&mut cx).is_pending());
    assert!(growing.as_mut().poll(&mut cx).is_pending());

    drop(growing);
    assert!(largest.as_mut().poll(&mut cx).is_pending());

    let mut growing = pin!(tenant.protected().run(hold(500 * KB)));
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

#[cfg(feature = "tokio")]
#[tokio::test]
async fn spawned_tasks_belong_to_the_tenant() {
    let tenant = Tenant::with_memory_limit(MB);

    let data = tenant.spawn(async { vec![1u8; KB] }).await.unwrap();
    assert_eq!(data.unwrap().len(), KB);

    let leaking = timeout(TIMEOUT, tenant.spawn(leak_forever()));
    assert!(leaking.await.unwrap().unwrap().is_err());
}
