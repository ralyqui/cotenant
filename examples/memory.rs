use std::alloc::System;

use cotenant::{Tenant, TenantAlloc};

#[global_allocator]
static ALLOC: TenantAlloc<System> = TenantAlloc::new(System);

#[tokio::main]
async fn main() {
    let tenant = Tenant::with_memory_limit(1_000_000);

    let small = tenant.spawn(async { vec![0u8; 1_000].len() });
    println!("{:?}", small.await.unwrap());

    let leaking = tenant.spawn(leak());
    println!("{:?}", leaking.await.unwrap());
}

async fn leak() {
    let mut leaked = Vec::new();
    loop {
        leaked.push(vec![0u8; 100_000]);
        tokio::task::yield_now().await;
    }
}
