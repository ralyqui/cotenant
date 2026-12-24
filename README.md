# Cotenant

[![crates.io](https://img.shields.io/crates/v/cotenant.svg)](https://crates.io/crates/cotenant)
[![docs.rs](https://img.shields.io/docsrs/cotenant)](https://docs.rs/cotenant)
[![CI](https://github.com/ralyqui/cotenant/actions/workflows/ci.yml/badge.svg)](https://github.com/ralyqui/cotenant/actions/workflows/ci.yml)

Per-tenant memory limits for async Rust, on Tokio or any other runtime.

Put the tasks of one customer, request or plugin into a tenant, and give that tenant a memory limit. If it goes over, one of its tasks is dropped and its memory is freed. Everyone else keeps running.

> Cotenant is at an early stage, and its API may change.

## Usage

```sh
cargo add cotenant --features tokio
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

Choose which task is evicted first while a tenant is over its limit. New tasks are refused under every policy.

| Policy | Evicted first |
|---|---|
| `Largest` (default) | The task using the most memory |
| `Newest` | The task that started last |
| `Oldest` | The task that started first |
| `NoEviction` | None, so running tasks can go further over the limit |

```rust
let tenant = Tenant::with_memory_limit(50 * MB)
    .with_eviction_policy(EvictionPolicy::Newest);
```

Tasks that must not be evicted can be protected:

```rust
tenant.protected().spawn(work());
```

### Task limit

A tenant can also limit how many tasks it runs at once. New ones are refused until another ends:

```rust
let tenant = Tenant::with_memory_limit(50 * MB).with_task_limit(100);
```

### Child tasks

Tasks spawned with plain `tokio::spawn` aren't counted. Use `cotenant::spawn` to count them towards the task that spawns them:

```rust
tenant.spawn(async {
    cotenant::spawn(download()).await
});
```

To also stop them when that task is evicted, put them in a `JoinSet`:

```rust
let mut downloads = JoinSet::new();
downloads.spawn(cotenant::in_current_task(download()));
```

For work on other threads, wrap the closure:

```rust
tokio::task::spawn_blocking(cotenant::wrap(|| resize(image)));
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
- The limit is checked before a task starts and after each poll. If the tenant is over it, a new task is refused, and a running one is chosen, woken up and dropped.

## Limitations

- **Limits are soft.** A task can only be stopped between polls, so it can go over the limit within one.
- **Child tasks are only counted if you [ask for it](#child-tasks).**
- **Only Rust allocations count**, not memory from C libraries or `mmap`.
- **Every allocation in the program takes at least 8 extra bytes**, even outside a tenant.

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT).
