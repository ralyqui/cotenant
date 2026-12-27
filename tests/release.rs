#![cfg(all(target_os = "linux", target_env = "gnu"))]

use std::{alloc::System, fs, time::Duration};

use cotenant::{LimitExceeded, Tenant, TenantAlloc, in_current_task};
use tokio::{
    sync::{Mutex, oneshot},
    time::{Instant, sleep},
};

#[global_allocator]
static ALLOC: TenantAlloc<System> = TenantAlloc::new(System);

const KB: usize = 1024;
const MB: usize = 1024 * KB;

fn process_memory() -> usize {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    let line = status
        .lines()
        .find(|line| line.starts_with("RssAnon"))
        .unwrap();
    let kilobytes = line.split_whitespace().nth(1).unwrap();
    kilobytes.parse::<usize>().unwrap() * KB
}

static ONE_AT_A_TIME: Mutex<()> = Mutex::const_new(());

async fn allocate(bytes: usize) -> Vec<Vec<u8>> {
    let mut blocks = Vec::new();
    for _ in 0..bytes / KB {
        blocks.push(vec![1u8; KB]);
        if blocks.len() % KB == 0 {
            Box::leak(Box::new([1u8; KB]));
            tokio::task::yield_now().await;
        }
    }
    blocks
}

async fn assert_memory_is_released() {
    let deadline = Instant::now() + Duration::from_secs(5);
    while process_memory() > 20 * MB {
        assert!(Instant::now() < deadline, "still {}", process_memory());
        sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn releases_the_memory_of_evicted_tasks() {
    let _guard = ONE_AT_A_TIME.lock().await;
    let tenant = Tenant::with_memory_limit(100 * MB);

    let result = tenant.run(allocate(200 * MB)).await;
    assert!(matches!(result, Err(LimitExceeded::Evicted { .. })));
    assert_memory_is_released().await;
}

#[tokio::test]
async fn releases_the_memory_of_child_tasks_that_outlive_an_evicted_task() {
    let _guard = ONE_AT_A_TIME.lock().await;
    let tenant = Tenant::with_memory_limit(100 * MB);
    let (stop, stopped) = oneshot::channel::<()>();

    let result = tenant
        .run(async {
            tokio::spawn(in_current_task(async {
                let _blocks = allocate(110 * MB).await;
                stopped.await.unwrap();
            }));
            std::future::pending::<()>().await;
        })
        .await;
    assert!(matches!(result, Err(LimitExceeded::Evicted { .. })));

    sleep(Duration::from_millis(1500)).await;
    assert!(process_memory() > 100 * MB);
    stop.send(()).unwrap();
    assert_memory_is_released().await;
}
