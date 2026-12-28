# AegisProxy Benchmark & Profiling Results

Real head-to-head load test executed locally on Docker (`aegis-proxy_default` bridge network) using `grafana/k6:latest` against two identical Node.js 22 demo upstreams (`upstream-a:9001`, `upstream-b:9002`).

## Test Setup

- **Load generator:** `grafana/k6:latest` (`benchmarks/k6-bench.js`)
- **Profile:** `50` virtual users (VUs), `15s` sustained duration after `2s` warmup at `20` VUs
- **Request:** `GET /api/v1/ping` with `x-api-key: bench-client`
- **Comparable proxy work:** round-robin load balancing, hop-by-hop header stripping, `x-forwarded-for`, upstream & latency response headers, and per-key Token Bucket rate limiting (limits raised so `0` requests are `429`ed)
- **Host kernel:** `6.18.33.2-microsoft-standard-WSL2` (`15.46 GiB` Docker memory)
- **Logging:** `RUST_LOG=aegis_proxy=warn` on `aegis-proxy-bench`

## Measured Results (50 VUs, 15s)

| Metric | Rust `AegisProxy` | Node.js 22 L7 Proxy | Delta |
|---|---:|---:|---|
| Throughput (req/s) | **7,512.19 req/s** | 1,978.26 req/s | **3.80x higher** |
| Total requests (15s) | **112,706** | 29,707 | **3.79x more** |
| Error rate (`http_req_failed`) | 0.00% | 0.00% | Tie |
| Avg latency | **6.41 ms** | 25.08 ms | **3.91x lower** |
| Median latency (`p50`) | **5.68 ms** | 23.41 ms | **4.12x lower** |
| `p90` latency | **11.50 ms** | 33.81 ms | **2.94x lower** |
| `p95` latency | **13.86 ms** | 39.74 ms | **2.87x lower** |
| `p99` latency | **19.19 ms** | 56.31 ms | **2.93x lower** |
| Max tail latency | **116.08 ms** | 568.63 ms | **4.90x lower** |
| CPU under load (`docker stats`) | 231.95% | 100.78% | Multi-core Tokio vs 1 event loop |
| Memory under load (`docker stats`) | 110.2 MiB\* | 36.36 MiB | See note\* |
| Memory idle (`aegis-proxy-aegis-proxy-1`) | **2.93 MiB** | N/A | Measured separately |

\*Note on Rust memory under load: `110.2 MiB` was sampled *while* the in-process `pprof` CPU profiler (`/_aegis/profile/flamegraph?seconds=5`) was actively sampling at `997 Hz` and symbolizing release debug info (`debug = 1`). Idle `aegis-proxy` RSS without active profiling is `2.93 MiB` (`0.03%` CPU).

## Hot-Path Optimizations Applied

1. **Zero-alloc static hop-by-hop header stripping** (`src/proxy.rs`): replaced per-request `HashSet<HeaderName>` allocation with a fixed `[HeaderName; 8]` array; allocates a small `Vec<HeaderName>` only when a `Connection` header lists custom token names.
2. **Pre-parsed upstream `HeaderValue`** (`src/circuit.rs`): computed once at startup per upstream instead of parsing `HeaderValue::from_str(&upstream)` on every proxied response.
3. **Lock-free Prometheus counters & latency histogram** (`src/telemetry.rs`): fixed `[AtomicU64; 11]` buckets + `AtomicU64` count/microsecond sum with relaxed atomics and zero mutex contention on the `/_aegis/metrics` scrape path.
4. **Numeric tracing fields** (`src/proxy.rs`): replaced `format!("{latency_ms:.2}")` in `tracing::info!` / `tracing::warn!` with rounded `f64` values so disabled info logs allocate zero heap strings.

## CPU Flamegraph

- Saved at [`benchmarks/flamegraph.svg`](flamegraph.svg) (`487,261` bytes, interactive `inferno` SVG, `1200x1574`).
- Captured live at `997 Hz` during the `50`-VU `k6` load test via `GET /_aegis/profile/flamegraph?seconds=5`.
- Contains verified stack frames for `aegis_proxy`, `hyper`, and `tokio`.

## Caveats

- Single-host Docker bridge network: measured latencies include local virtual network loopback and both Node.js 22 upstream servers sharing the same host CPU.
- Compared against a fair Node.js 22 L7 proxy equivalent (`benchmarks/node-proxy.mjs`) because the Go toolchain is not installed on this machine.
