# Benchmarks

An Axum server with 512 MB of memory and two tenants:

* The quiet one sends small JSON orders.
* The noisy one starts one export that grows to 1 GB.

With Cotenant, each tenant can use 100 MB.

## Running

Needs Docker:

```sh
./benches/run.sh
```

## Results

Machine: Apple M3, Debian 13 in Docker

Rust: `rustc 1.100.1`

Median of four runs.

The quiet tenant sends 5,000 orders per second for 10 seconds. The noisy tenant's export starts after 2 seconds.

| Result | Without Cotenant | With Cotenant |
|---|---|---|
| Server | Killed, out of memory | Keeps running |
| Noisy tenant's export | Connection lost | Stopped, status 503 |
| Quiet tenant's successful orders | 17,108 (34%) | 49,995 (100%) |

When only the quiet tenant is active, Cotenant handles about 6% fewer requests per second, and the 99th percentile goes from 1.14 to 1.32 ms.
