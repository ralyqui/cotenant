# Cotenant: memory limits for Tokio tasks and async Rust

[![crates.io](https://img.shields.io/crates/v/cotenant.svg)](https://crates.io/crates/cotenant)
[![docs.rs](https://img.shields.io/docsrs/cotenant)](https://docs.rs/cotenant)
[![CI](https://github.com/ralyqui/cotenant/actions/workflows/ci.yml/badge.svg)](https://github.com/ralyqui/cotenant/actions/workflows/ci.yml)

Give each customer, request or task its own memory limit, on Tokio or any other runtime. Each one is a **tenant**: when it goes over its limit, one of its tasks is stopped, which helps keep one huge query from crashing the server with an OOM.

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
cargo run --example axum
```

### Options

```rust
let tenant = Tenant::with_memory_limit(100 * MB)
    .with_task_limit(16) // refuses more than 16 tasks at once
    .with_eviction_policy(EvictionPolicy::Newest); // instead of the largest task

tenant.protected().spawn(work()); // never evicted
```

### Backpressure

New tasks can also wait for room instead of being refused:

```rust
while let Some(batch) = batches.next().await {
    let slot = tenant.ready().await;
    slot.spawn(process(batch));
}
```

`ready` waits while the tenant is at its task limit or uses more than 80% of its memory. Set a task limit too, or too many tasks can start before their memory shows up.

### Child tasks

Tasks spawned with plain `tokio::spawn` aren't counted. Inside a tenant's task, use `cotenant::spawn` instead:

```rust
tenant.spawn(async {
    cotenant::spawn(download()).await
});
```

For a `JoinSet` or other threads, see [`in_current_task`](https://docs.rs/cotenant/latest/cotenant/fn.in_current_task.html) and [`bind_to_task`](https://docs.rs/cotenant/latest/cotenant/fn.bind_to_task.html).

### Other runtimes and allocators

`tenant.run(future)` returns a regular future that works on any runtime, without the `tokio` feature. `TenantAlloc` can wrap any global allocator, for example `TenantAlloc::new(MiMalloc)`.

## Limitations

- **Limits are soft.** Tasks can only be stopped between polls, or when they call `check_evicted`.
- **Only Rust allocations count**, not C libraries or `mmap`.

## License

Licensed under either of the [Apache License, Version 2.0](https://github.com/ralyqui/cotenant/blob/main/LICENSE-APACHE) or the [MIT license](https://github.com/ralyqui/cotenant/blob/main/LICENSE-MIT).
