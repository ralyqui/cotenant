use std::alloc::{Layout, System, alloc, dealloc, realloc};

use cotenant::{Tenant, TenantAlloc};

#[global_allocator]
static ALLOC: TenantAlloc<System> = TenantAlloc::new(System);

const KB: usize = 1024;
const MB: usize = 1024 * KB;

const TAG: usize = size_of::<usize>();
const REPORT_STEP: usize = 64 * KB;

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
    assert!(tenant.memory_used() <= REPORT_STEP);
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
