use std::{
    alloc::System,
    cell::Cell,
    convert::Infallible,
    pin::pin,
    sync::mpsc,
    task::{Context, Waker},
    thread,
};

use cotenant::{LimitExceeded, Tenant, TenantAlloc, bind_to_task, check_evicted, in_current_task};
use tokio::task::{JoinSet, spawn_blocking};

#[global_allocator]
static ALLOC: TenantAlloc<System> = TenantAlloc::new(System);

const KB: usize = 1024;
const LIMIT: usize = 1000 * KB;

async fn hold(bytes: usize) -> Infallible {
    let _data = vec![1u8; bytes];
    std::future::pending().await
}

fn grow_until_evicted() -> Result<(), LimitExceeded> {
    let mut data = Vec::new();
    for _ in 0..100 {
        data.push(vec![1u8; 100 * KB]);
        check_evicted()?;
    }
    Ok(())
}

#[tokio::test]
async fn child_memory_counts_towards_the_task_that_started_it() {
    let tenant = Tenant::with_memory_limit(LIMIT);
    let children = tenant
        .run(async {
            let mut children = JoinSet::new();
            let grandchild = in_current_task(hold(300 * KB));
            children.spawn(in_current_task(grandchild));
            children
        })
        .await
        .unwrap();

    tokio::task::yield_now().await;
    assert!(tenant.memory_used() >= 300 * KB);

    drop(children);
    tokio::task::yield_now().await;
    assert!(tenant.memory_used() < KB);
}

#[tokio::test]
async fn work_on_another_thread_counts_towards_its_task() {
    let tenant = Tenant::with_memory_limit(LIMIT);
    let work = tenant
        .run(async { bind_to_task(|| vec![1u8; 300 * KB]) })
        .await
        .unwrap();

    let data = thread::spawn(work).join().unwrap();
    assert!(tenant.memory_used() >= 300 * KB);

    drop(data);
    assert!(tenant.memory_used() < KB);
}

#[tokio::test]
async fn children_outside_a_tenant_work_as_usual() {
    assert_eq!(in_current_task(async { 1 }).await, 1);
    assert_eq!(bind_to_task(|| 2)(), 2);
    assert_eq!(check_evicted(), Ok(()));
}

#[tokio::test]
async fn evicting_a_task_stops_its_children() {
    let tenant = Tenant::with_memory_limit(LIMIT);
    let result = tenant
        .run(async {
            let mut children = JoinSet::new();
            for _ in 0..4 {
                children.spawn(in_current_task(hold(300 * KB)));
            }
            children.join_next().await;
        })
        .await;
    assert!(matches!(result, Err(LimitExceeded::Evicted { .. })));

    tokio::task::yield_now().await;
    assert!(tenant.memory_used() < KB);
}

#[tokio::test]
async fn others_are_spared_until_an_evicted_task_has_fully_stopped() {
    let tenant = Tenant::with_memory_limit(LIMIT);
    let mut cx = Context::from_waker(Waker::noop());
    let mut other = pin!(tenant.run(hold(300 * KB)));
    assert!(other.as_mut().poll(&mut cx).is_pending());

    let child = evict_parent_of_child_holding(800 * KB, &tenant);
    assert!(tenant.memory_used() > tenant.memory_limit());
    assert!(other.as_mut().poll(&mut cx).is_pending());

    drop(child);
    assert!(other.as_mut().poll(&mut cx).is_pending());
}

#[tokio::test]
async fn a_child_that_never_stops_does_not_block_other_evictions() {
    let tenant = Tenant::with_memory_limit(LIMIT);
    let mut cx = Context::from_waker(Waker::noop());
    let mut growing = pin!(tenant.run(async {
        let _data = vec![1u8; 300 * KB];
        tokio::task::yield_now().await;
        hold(800 * KB).await
    }));
    assert!(growing.as_mut().poll(&mut cx).is_pending());

    let _child = evict_parent_of_child_holding(800 * KB, &tenant);
    assert!(growing.as_mut().poll(&mut cx).is_ready());
}

fn evict_parent_of_child_holding(bytes: usize, tenant: &Tenant) -> impl Future {
    let mut cx = Context::from_waker(Waker::noop());
    let started = Cell::new(None);
    let mut parent = pin!(tenant.run(async {
        let child = in_current_task(hold(bytes));
        started.set(Some(Box::pin(child)));
        std::future::pending::<()>().await
    }));
    assert!(parent.as_mut().poll(&mut cx).is_pending());

    let mut child = started.take().unwrap();
    assert!(child.as_mut().poll(&mut cx).is_pending());
    assert!(parent.as_mut().poll(&mut cx).is_ready());
    child
}

#[tokio::test]
async fn blocking_work_can_stop_when_its_task_is_evicted() {
    let tenant = Tenant::with_memory_limit(LIMIT);
    let (sender, receiver) = mpsc::channel();
    let work = move || sender.send(grow_until_evicted()).unwrap();
    let result = tenant
        .run(async { spawn_blocking(bind_to_task(work)).await })
        .await;
    assert!(matches!(result, Err(LimitExceeded::Evicted { .. })));

    let work_result = receiver.recv().unwrap();
    assert!(matches!(work_result, Err(LimitExceeded::Evicted { .. })));
}

#[tokio::test]
async fn a_long_loop_inside_a_task_can_stop_when_evicted() {
    let tenant = Tenant::with_memory_limit(LIMIT);
    let result = tenant.run(async { grow_until_evicted() }).await;
    assert!(matches!(result, Err(LimitExceeded::Evicted { .. })));
    assert!(tenant.memory_used() < KB);
}

#[tokio::test]
async fn protected_tasks_pass_the_check() {
    let tenant = Tenant::with_memory_limit(LIMIT).protected();
    let result = tenant.run(async { grow_until_evicted() }).await;
    assert_eq!(result, Ok(Ok(())));
}

#[tokio::test]
async fn eviction_is_final_once_the_check_fails() {
    let tenant = Tenant::with_memory_limit(LIMIT);
    let mut cx = Context::from_waker(Waker::noop());
    let started = Cell::new(None);
    let mut task = pin!(tenant.run(async {
        started.set(Some(bind_to_task(grow_until_evicted)));
        std::future::pending::<()>().await
    }));
    let mut other = pin!(tenant.run(async {
        let work = bind_to_task(check_evicted);
        tokio::task::yield_now().await;
        work()
    }));
    assert!(task.as_mut().poll(&mut cx).is_pending());
    assert!(other.as_mut().poll(&mut cx).is_pending());

    let work = started.take().unwrap();
    assert!(work().is_err());
    assert!(tenant.memory_used() < LIMIT);
    assert_eq!(other.await, Ok(Ok(())));
    assert!(task.as_mut().poll(&mut cx).is_ready());
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn spawned_children_count_towards_their_task() {
    let tenant = Tenant::with_memory_limit(LIMIT);
    let child = async { vec![1u8; 300 * KB] };
    let data = tenant
        .run(async { cotenant::spawn(child).await })
        .await
        .unwrap()
        .unwrap();
    assert!(tenant.memory_used() >= 300 * KB);

    drop(data);
    assert!(tenant.memory_used() < KB);
}
