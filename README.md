# AegisProxy

High-performance Layer-7 reverse proxy and AI gateway written in Rust (`tokio` + `hyper`) with a built-in live telemetry console, Prometheus metrics, Grafana dashboard, and on-demand CPU flamegraphs.

## Architecture (Complete: Milestones 1-3)

```text
Client -> AegisProxy (:8080)
            ├── GET /_aegis/ui                  -> Built-in Live Telemetry Console (HTML)
            ├── GET /_aegis/status              -> Live JSON metrics, circuits, buckets, recent log
            ├── GET /_aegis/health              -> 200 JSON health summary
            ├── GET /_aegis/metrics             -> Prometheus 0.0.4 metrics (scraped every 2s)
            ├── GET /_aegis/profile/flamegraph  -> On-demand pprof SVG CPU flamegraph (Linux)
            └── /api/v1/*                       -> Dual Token Bucket Rate Limiter (req/s + LLM tokens/min)
                                                     -> Round-Robin LB + Active Health Check + Circuit Breaker
                                                          ├── upstream-a (:9001)
                                                          ├── upstream-b (:9002)
                                                          └── upstream-fallback (:9003, when primaries open)

Prometheus (:9090) -> scrapes aegis-proxy:8080/_aegis/metrics
Grafana (:3000)    -> auto-provisioned dashboard: /d/aegis-proxy-main
```

## Quickstart

```bash
docker compose up -d --build
```

Live endpoints:

- Built-in Console: `http://localhost:8080/_aegis/ui`
- Prometheus Metrics: `http://localhost:8080/_aegis/metrics`
- On-Demand Flamegraph (5s): `http://localhost:8080/_aegis/profile/flamegraph?seconds=5`
- Prometheus UI: `http://localhost:9090`
- Grafana Dashboard: `http://localhost:3000/d/aegis-proxy-main`

Demo endpoints routed through `/api/v1`:

- `GET /api/v1/ping` (JSON echo with upstream ID and latency headers)
- `GET /api/v1/stream?chunks=6&interval=220` (Server-Sent Events token streaming)
- `GET /api/v1/fail` (returns `500` to demonstrate circuit breaker trips and fallback)
- `GET /api/v1/slow?ms=300` (artificial delay up to 5000 ms)

## Benchmark Summary (50 VUs, 15s via `k6`)

Full details and methodology: [`benchmarks/RESULTS.md`](benchmarks/RESULTS.md) | CPU flamegraph: [`benchmarks/flamegraph.svg`](benchmarks/flamegraph.svg).

| Metric | Rust `AegisProxy` | Node.js 22 L7 Proxy |
|---|---:|---:|
| Throughput | **7,512.19 req/s** | 1,978.26 req/s |
| `p50` latency | **5.68 ms** | 23.41 ms |
| `p95` latency | **13.86 ms** | 39.74 ms |
| `p99` latency | **19.19 ms** | 56.31 ms |
| Max latency | **116.08 ms** | 568.63 ms |
| Error rate | 0.00% | 0.00% |

Idle `aegis-proxy` container memory: **`2.93 MiB`**.

## Running Tests

```bash
docker run --rm -v "${PWD}:/app" -v aegis-cargo-cache:/usr/local/cargo/registry -w /app rust:1-slim cargo test
```

## Milestones

- [x] **Milestone 1:** Config validation, Hyper 1.x HTTP/1+HTTP/2 streaming reverse proxy, lock-free round-robin LB, hop-by-hop header stripping, `x-forwarded-for`, health check, unit + integration tests, Docker Compose demo stack.
- [x] **Milestone 2:** Sharded per-key dual Token Bucket rate limiter (requests + LLM token budget), active health checker, per-upstream circuit breaker + fallback upstream, zero-copy SSE streaming, live `/_aegis/status` telemetry API, and built-in `/_aegis/ui` console (`DESIGN.md`).
- [x] **Milestone 3:** Hot-path allocation optimizations, lock-free Prometheus exposition (`/_aegis/metrics`), auto-provisioned Prometheus + Grafana stack, on-demand Linux CPU flamegraph profiler (`/_aegis/profile/flamegraph`), and real `k6` head-to-head benchmark vs Node.js 22 (`benchmarks/RESULTS.md`, `benchmarks/flamegraph.svg`).
