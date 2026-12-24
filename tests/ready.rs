use std::{
    alloc::System,
    thread,
    time::{Duration, Instant},
};

use cotenant::{Tenant, TenantAlloc};
use tokio::{
    sync::{Mutex, mpsc},
    time::{sleep, timeout},
};

#[global_allocator]
static ALLOC: TenantAlloc<System> = TenantAlloc::new(System);

const KB: usize = 1024;
const LIMIT: usize = 1000 * KB;
const SOFT_LIMIT: usize = 500 * KB;
const TIMEOUT: Duration = Duration::from_secs(5);
const SHORT: Duration = Duration::from_millis(50);

// Waiting tasks of all tenants are woken together, which could hide a missed wake-up.
static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

/// `timeout` polls once more at the end, so a missed wake-up only shows in the time it took.
async fn assert_wakes<T>(waiting: impl Future<Output = T>) -> T {
    let start = Instant::now();
    let output = timeout(TIMEOUT, waiting).await;
    assert!(start.elapsed() < TIMEOUT, "never woken");
    output.unwrap()
}

async fn is_ready(tenant: &Tenant) -> bool {
    timeout(SHORT, tenant.ready()).await.is_ok()
}

#[tokio::test]
async fn waits_above_the_soft_limit_while_tasks_can_still_run() {
    let _guard = ONE_AT_A_TIME.lock().await;
    let tenant = Tenant::with_memory_limit(LIMIT).with_soft_limit(SOFT_LIMIT);
    assert!(is_ready(&tenant).await);

    let data = tenant.run(async { vec![1u8; 600 * KB] }).await.unwrap();
    assert!(!is_ready(&tenant).await);
    assert!(tenant.run(async {}).await.is_ok());

    drop(data);
    assert!(is_ready(&tenant).await);
}

#[tokio::test]
async fn wakes_when_a_plain_thread_frees_the_memory() {
    let _guard = ONE_AT_A_TIME.lock().await;
    let tenant = Tenant::with_memory_limit(LIMIT).with_soft_limit(SOFT_LIMIT);
    let data = tenant.run(async { vec![1u8; 600 * KB] }).await.unwrap();
    let freeing = thread::spawn(move || {
        thread::sleep(SHORT);
        drop(data);
    });

    drop(assert_wakes(tenant.ready()).await);
    freeing.join().unwrap();
}

#[tokio::test]
async fn wakes_when_a_task_ends_under_the_task_limit() {
    let _guard = ONE_AT_A_TIME.lock().await;
    let tenant = Tenant::with_memory_limit(LIMIT).with_task_limit(1);
    let running = tokio::spawn(tenant.run(sleep(SHORT)));
    tokio::task::yield_now().await;
    assert!(tenant.run(async {}).await.is_err());

    drop(assert_wakes(tenant.ready()).await);
    assert!(running.await.unwrap().is_ok());
}

#[tokio::test]
async fn canceled_waits_do_not_keep_others_waiting() {
    let _guard = ONE_AT_A_TIME.lock().await;
    let tenant = Tenant::with_memory_limit(LIMIT).with_soft_limit(SOFT_LIMIT);
    let data = tenant.run(async { vec![1u8; 600 * KB] }).await.unwrap();
    let waiting: Vec<_> = (0..10)
        .map(|_| {
            let tenant = tenant.clone();
            tokio::spawn(async move { tenant.ready().await })
        })
        .collect();
    tokio::task::yield_now().await;
    for task in &waiting[..5] {
        task.abort();
    }

    drop(data);
    // Kept, because giving a slot back would wake the next one too.
    let mut slots = Vec::new();
    for task in waiting.into_iter().skip(5) {
        slots.push(assert_wakes(task).await.unwrap());
    }
}

#[tokio::test]
async fn waits_above_80_percent_of_the_memory_limit_by_default() {
    let _guard = ONE_AT_A_TIME.lock().await;
    let tenant = Tenant::with_memory_limit(LIMIT);

    let mut data = tenant
        .run(async { vec![vec![1u8; 750 * KB]] })
        .await
        .unwrap();
    assert!(is_ready(&tenant).await);

    data.push(tenant.run(async { vec![1u8; 100 * KB] }).await.unwrap());
    assert!(!is_ready(&tenant).await);
}

#[tokio::test]
async fn slots_are_kept_until_dropped_or_used() {
    let _guard = ONE_AT_A_TIME.lock().await;
    let tenant = Tenant::with_memory_limit(LIMIT).with_task_limit(1);

    let slot = tenant.ready().await;
    assert!(tenant.run(async {}).await.is_err());
    assert!(!is_ready(&tenant).await);
    assert!(slot.run(async {}).await.is_ok());

    drop(tenant.ready().await);
    assert!(tenant.run(async {}).await.is_ok());
}

#[tokio::test]
async fn waiting_counts_calls_until_they_get_a_slot_or_give_up() {
    let _guard = ONE_AT_A_TIME.lock().await;
    let tenant = Tenant::with_memory_limit(LIMIT).with_task_limit(1);
    let slot = tenant.ready().await;
    assert_eq!(tenant.waiting(), 0);

    let mut first = Box::pin(tenant.ready());
    let mut second = Box::pin(tenant.ready());
    assert!(timeout(SHORT, &mut first).await.is_err());
    assert!(timeout(SHORT, &mut second).await.is_err());
    assert_eq!(tenant.waiting(), 2);

    drop(second);
    assert_eq!(tenant.waiting(), 1);

    drop(slot);
    let _slot = assert_wakes(first).await;
    assert_eq!(tenant.waiting(), 0);
}

#[tokio::test]
async fn raising_a_limit_wakes_waiting_tasks() {
    let _guard = ONE_AT_A_TIME.lock().await;
    let tenant = Tenant::with_memory_limit(LIMIT)
        .with_soft_limit(SOFT_LIMIT)
        .with_task_limit(1);
    // Each wait is followed by a pause, or an earlier wake-up could still be in progress.
    let wait = || {
        let tenant = tenant.clone();
        tokio::spawn(async move { tenant.ready().await })
    };

    let _slot = tenant.ready().await;
    let waiting = wait();
    sleep(SHORT).await;
    let _ = tenant.clone().with_task_limit(10);
    let _second_slot = assert_wakes(waiting).await.unwrap();

    let _data = tenant.run(async { vec![1u8; 600 * KB] }).await.unwrap();
    let waiting = wait();
    sleep(SHORT).await;
    let _ = tenant.clone().with_soft_limit(LIMIT);
    let _third_slot = assert_wakes(waiting).await.unwrap();
}

#[tokio::test]
async fn whoever_waits_longest_goes_first() {
    let _guard = ONE_AT_A_TIME.lock().await;
    let tenant = Tenant::with_memory_limit(LIMIT).with_task_limit(1);
    let slot = tenant.ready().await;
    let (sender, mut order) = mpsc::unbounded_channel();
    for id in 0..20 {
        let (tenant, sender) = (tenant.clone(), sender.clone());
        tokio::spawn(async move {
            let _slot = tenant.ready().await;
            sender.send(id).unwrap();
        });
        tokio::task::yield_now().await;
    }

    drop(slot);
    let _newcomer = assert_wakes(tenant.ready()).await;
    for id in 0..20 {
        assert_eq!(order.try_recv(), Ok(id));
    }
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn spawned_tasks_take_their_place_right_away() {
    let _guard = ONE_AT_A_TIME.lock().await;
    let tenant = Tenant::with_memory_limit(LIMIT).with_task_limit(2);
    let mut tasks = Vec::new();
    for _ in 0..10 {
        drop(assert_wakes(tenant.ready()).await);
        tasks.push(tenant.spawn(tokio::task::yield_now()));
    }

    for task in tasks {
        assert!(task.await.unwrap().is_ok());
    }
}

#[cfg(feature = "tokio")]
#[tokio::test]
async fn spawned_tasks_are_refused_if_the_memory_is_gone_by_their_first_poll() {
    let tenant = Tenant::with_memory_limit(LIMIT);
    let waiting = tenant.spawn(async {});

    let result = tenant.protected().run(async { vec![1u8; 2 * LIMIT] }).await;
    assert!(result.is_ok());
    assert!(waiting.await.unwrap().is_err());
}

#[test]
#[should_panic(expected = "must not be higher than the memory limit")]
fn soft_limit_above_the_memory_limit_is_rejected() {
    let _ = Tenant::with_memory_limit(LIMIT).with_soft_limit(LIMIT + 1);
}
