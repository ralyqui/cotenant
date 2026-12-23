# Cotenant

Memory limits for groups of async tasks in Rust.

Put the tasks of one customer, request or plugin into a tenant, and give that tenant a memory limit. If it goes over, one of its tasks is dropped and its memory is freed. Everyone else keeps running.

> Cotenant is at an early stage, and its API may change. CPU sharing between tenants is planned.

## Usage

```toml
[dependencies]
cotenant = { version = "0.1", features = ["tokio"] }
```

```rust
use std::alloc::System;

use cotenant::{Tenant, TenantAlloc};

#[global_allocator]
static ALLOC: TenantAlloc<System> = TenantAlloc::new(System);

#[tokio::main]
async fn main() {
    let tenant = Tenant::with_memory_limit(10_000_000);

    match tenant.spawn(work()).await.unwrap() {
        Ok(output) => println!("finished: {output}"),
        Err(evicted) => println!("{evicted}"),
    }
}

async fn work() -> usize {
    vec![0u8; 1_000].len()
}
```

More in [`examples`](examples):

```sh
cargo run --example memory --features tokio
```

### Other runtimes

`Tenant::wrap` returns a regular future and needs no features, so you can hand it to any runtime:

```rust
smol::spawn(tenant.wrap(work()));
```

### Other allocators

`TenantAlloc` only does the counting. The allocator inside it does the actual work, and it can be any global allocator:

```rust
#[global_allocator]
static ALLOC: TenantAlloc<MiMalloc> = TenantAlloc::new(MiMalloc);
```

## How it works

- While a task is polled, its thread is marked with the task's tenant.
- Every allocation is charged to that tenant and remembers it, so the right tenant is credited no matter who frees the memory.
- After each poll, a task is evicted if its tenant is over the limit.

## Limitations

- **Limits are soft.** A task can only be stopped between polls, so it can go over the limit within one.
- **Idle tasks are not evicted**, even if they hold most of the memory.
- **Child tasks don't inherit the tenant.** Spawn them through the tenant as well.
- **Only Rust allocations count**, not memory from C libraries or `mmap`.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
