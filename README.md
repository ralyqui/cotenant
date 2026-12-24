# Cotenant

[![crates.io](https://img.shields.io/crates/v/cotenant.svg)](https://crates.io/crates/cotenant)
[![docs.rs](https://img.shields.io/docsrs/cotenant)](https://docs.rs/cotenant)
[![CI](https://github.com/ralyqui/cotenant/actions/workflows/ci.yml/badge.svg)](https://github.com/ralyqui/cotenant/actions/workflows/ci.yml)

Per-tenant memory limits for async Rust, on Tokio or any other runtime.

One huge export or query can take down a whole async server. Put each customer's tasks into a tenant with a memory limit, and when it goes over, one of its tasks is stopped. Everyone else keeps running.

See the [documentation](https://docs.rs/cotenant) for the full API.

## Usage

Add Cotenant to your project. The `tokio` feature adds `spawn`, and you can leave it out on other runtimes:

```sh
cargo add cotenant --features tokio
```

Then make `TenantAlloc` your global allocator, so that Cotenant can count memory, and spawn tasks through a tenant:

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

More in [`examples`](https://github.com/ralyqui/cotenant/tree/main/examples):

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

### Backpressure

New tasks can also wait for room instead of being refused:

```rust
let tenant = Tenant::with_memory_limit(100 * MB).with_task_limit(16);

while let Some(batch) = batches.next().await {
    let slot = tenant.ready().await;
    slot.spawn(process(batch));
}
```

`ready` waits while the tenant is at its task limit or uses more than 80% of its memory. You can change the 80% with `with_soft_limit`.

Set a task limit too. Without one, too many tasks can start before their memory shows up.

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

For work on other threads, bind the closure to the task. Call `check_evicted` now and then, so that it stops when its task is evicted:

```rust
tokio::task::spawn_blocking(cotenant::bind_to_task(move || {
    for image in images {
        cotenant::check_evicted()?;
        resize(image);
    }
    Ok(())
}));
```

`check_evicted` also works in long loops inside a task.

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

## Limitations

- **Limits are soft.** Tasks can only be stopped between polls, or when they call `check_evicted`.
- **Only Rust allocations count**, not C libraries or `mmap`.
- **Every allocation takes at least 8 extra bytes**, even outside a tenant.

## License

Licensed under either of the [Apache License, Version 2.0](https://github.com/ralyqui/cotenant/blob/main/LICENSE-APACHE) or the [MIT license](https://github.com/ralyqui/cotenant/blob/main/LICENSE-MIT).
