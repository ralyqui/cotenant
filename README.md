# Cotenant

[![crates.io](https://img.shields.io/crates/v/cotenant.svg)](https://crates.io/crates/cotenant)
[![docs.rs](https://img.shields.io/docsrs/cotenant)](https://docs.rs/cotenant)
[![CI](https://github.com/ralyqui/cotenant/actions/workflows/ci.yml/badge.svg)](https://github.com/ralyqui/cotenant/actions/workflows/ci.yml)

Memory limits for groups of async tasks in Rust.

Put the tasks of one customer, request or plugin into a tenant, and give that tenant a memory limit. If it goes over, one of its tasks is dropped and its memory is freed. Everyone else keeps running.

> Cotenant is at an early stage, and its API may change.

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

const MB: usize = 1024 * 1024;

#[tokio::main]
async fn main() {
    let tenant = Tenant::with_memory_limit(50 * MB);

    match tenant.spawn(work()).await.unwrap() {
        Ok(output) => println!("finished: {output}"),
        Err(error) => println!("{error}"),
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

### Eviction policy

Choose what happens while a tenant is over its limit:

| Policy | New tasks | Running tasks |
|---|---|---|
| `Strict` (default) | Refused | Evicted one at a time until the tenant is under its limit |
| `Weak` | Refused | Keep running, and can go further over the limit |

```rust
let tenant = Tenant::with_memory_limit(50 * MB)
    .with_eviction_policy(EvictionPolicy::Weak);
```

### Other runtimes

`Tenant::run` returns a regular future and needs no features, so you can hand it to any runtime:

```rust
smol::spawn(tenant.run(work()));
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
- A new task is refused if its tenant is over the limit. With the `Strict` policy, running tasks are also checked after each poll.

## Limitations

- **Limits are soft.** A task can only be stopped between polls, so it can go over the limit within one.
- **Idle tasks are not evicted**, even if they hold most of the memory.
- **Child tasks don't inherit the tenant.** Spawn them through the tenant as well.
- **Only Rust allocations count**, not memory from C libraries or `mmap`.
- **Every allocation in the program takes at least 8 extra bytes**, even outside a tenant.

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT).
