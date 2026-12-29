# AegisProxy Senior QA Audit

**What this repo does:** AegisProxy is a Layer-7 HTTP/1 and HTTP/2 reverse proxy and AI gateway written in Rust (`tokio` + `hyper`). It enforces per-key dual token-bucket rate limits (requests/sec and LLM tokens/min), runs active upstream health checks and per-upstream circuit breakers with fallback routing, streams Server-Sent Events (SSE), and serves a built-in telemetry console (`/_aegis/ui`), JSON status (`/_aegis/status`), Prometheus metrics (`/_aegis/metrics`), and Linux CPU flamegraphs (`/_aegis/profile/flamegraph`).
**Assumed load:** Multi-tenant internet or cluster gateway binding `0.0.0.0:8080` under sustained `50` concurrent virtual users (`~7,500 req/s`, per `benchmarks/RESULTS.md`) facing untrusted client headers, bodies, and flaky or slow upstreams.

## Iteration #1 (2026-12-29 19:16 WIB)

### Must Fix

1. **[M1] Dead fallback routing bypass, `HalfOpen` probe stampede, and unsupported `https://` / query upstream acceptance** `[Gate 1 / Gate 3 / Gate 5]` `[FIXED in 19af673]` (`src/proxy.rs:63-77, 135, 552-563`, `src/circuit.rs:68-84`, `src/config.rs:76-90`)
   - **What this is:** `RouteRuntime::pick_upstream` selects a primary or fallback upstream, `UpstreamCircuit::is_routable` gates circuit recovery, and `validate_upstream_uri` validates `config.toml` upstream URLs at startup.
   - **Problem:** First, `pick_upstream` returned `fallback` unconditionally without calling `fb.is_routable(now)`, so when all primaries and the fallback tripped open (or failed `/health`), requests were still sent to the dead fallback (`502` or hang) instead of returning `503 Service Unavailable`. Second, `CircuitState::HalfOpen => true` allowed all `50` concurrent VUs to flood a recovering upstream the millisecond `cooldown_secs` expired instead of gating a single trial probe. Third, `validate_upstream_uri` accepted `https://...` and `http://host:9001/base?x=1` at startup even though `HttpConnector` (`build_http()`) fails every `https://` request at runtime with `502`, and query strings in base upstream URIs corrupt concatenated target URIs (`http://host:9001/base?x=1/api/v1/ping`).
   - **Fix:** Filter `fallback` with `fb.is_routable(now)`, gate `CircuitState::HalfOpen { probe_in_flight: bool }` to one concurrent probe with a cancellation-safe `CircuitAttempt` drop guard, and reject `https://` and query-bearing upstream URIs in `validate_upstream_uri`.
   - **If we skip it:** Full-outage cascades keep hammering dead fallbacks, recovering upstreams immediately re-collapse under `HalfOpen` request floods, and `https://` configs start cleanly only to fail 100% of live traffic.

2. **[M2] Raw `x-api-key` secret disclosure via `/_aegis/status` and `429` responses, plus silent `x-aegis-tokens` quota bypass** `[Gate 2 / Gate 1 / Gate 5]` `[FIXED in 19af673]` (`src/limiter.rs:135-151`, `src/proxy.rs:356-373, 425-443, 509-517`)
   - **What this is:** `extract_rate_key` and `extract_token_cost` read client billing/auth headers, and `RateLimiter::snapshot` exposes active buckets on `GET /_aegis/status` and `/_aegis/ui`.
   - **Problem:** Any client sending `x-api-key: sk-live-top-secret-prod-998877` had its raw secret stored and returned verbatim in unauthenticated `GET /_aegis/status` (`rate_buckets[].key`) and in `429` JSON payloads. Meanwhile, `extract_token_cost` silently coerced `x-aegis-tokens: 0`, `-5`, `NaN`, or `9999999999999` (`> u32::MAX`) to `1` instead of rejecting the request, allowing malformed or overflowing token headers to consume `1` token instead of failing validation.
   - **Fix:** Mask all bucket keys in `snapshot()` and `429` responses with `redact_key()` (max 2 prefix chars + `***#` + 6-hex FNV-1a digest, zero prefix chars for `<6`-char keys), enforce `max_api_key_bytes` (`256` bytes default), and return `400 Bad Request` whenever `x-aegis-tokens` is present with a non-integer, `0`, negative, or overflowing value.
   - **If we skip it:** Any unauthenticated observer polling `/_aegis/status` can steal active tenant API keys, and callers sending overflowing token counts bypass LLM token budgets.

3. **[M3] Unbounded `RateLimiter` key-table memory leak, `snapshot()` TTL-reset & full-shard lock stall, and missing timeout/body/connection limits** `[Gate 3 / Gate 2 / Gate 5]` `[FIXED in 19af673]` (`src/limiter.rs:33-39, 77-151`, `src/proxy.rs:473-479, 565-574`, `src/main.rs:54-76`)
   - **What this is:** `RateLimiter` tracks per-key buckets across 16 `Mutex<HashMap<String, Bucket>>` shards, `main.rs` accepts TCP sockets, and `handle_request` forwards client bodies to upstreams.
   - **Problem:** High-cardinality `x-api-key` floods (`7,500 req/s` with random UUIDs, or repeated clicks of the UI circuit probe) grew the 16 `HashMap`s forever until OOM; worse, `snapshot()` called `self.refill(bucket, now)` (mutating `last_refill = now` every 3s) while cloning and `O(N log N)` sorting every key in memory. On the proxy path, `state.client.request` had no upstream timeout (hung upstreams blocked tasks forever without tripping circuits), `POST` requests accepted unbounded `Content-Length` or chunked bodies, `main.rs` spawned unbounded connection tasks, `x-real-ip` was absent/spoofable, and `/_aegis/ui` shipped without `Content-Security-Policy` or framing protections.
   - **Fix:** Add lazy `300s` idle-TTL pruning + `4,096` keys/shard LRU-style oldest-refill eviction (`65,536` max keys total) and read-only `peek_tokens` bounded top-20 selection in `RateLimiter`; add `#[serde(default)]` `[limits]` (`max_body_bytes = 10 MiB` enforced on both `Content-Length` and chunked bodies via `Limited` returning `413`, `upstream_timeout_ms = 15000` returning `504` and recording circuit failure, `max_connections = 4096` lock-free load shedding in `main.rs`), overwrite `x-real-ip` from TCP peer `SocketAddr`, and add `Content-Security-Policy`, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, and `Referrer-Policy: no-referrer` on `/_aegis/ui`.
   - **If we skip it:** Random-key traffic or multi-gigabyte uploads OOM the gateway, hung upstreams leak sockets without tripping failover, and the admin UI lacks browser defense-in-depth headers.

4. **[M4] `/_aegis/ui` (`console.html`) `innerHTML` sinks, missing error states on upstream/bucket panels, dead/platform-broken footer links, `<44px` mobile tap targets, and hardcoded `/api/v1` probes** `[Gate 4 / Gate 2 / Gate 5]` `[FIXED in 19af673]` (`src/ui/console.html:270, 431, 632-645, 702-706, 742-747, 779-782, 972-975, 1020, 1081-1099, 1121-1288`)
   - **What this is:** Built-in single-file HTML/CSS/JS live telemetry console served at `GET /_aegis/ui` and governed by `DESIGN.md`.
   - **Problem:** `heading.innerHTML` and `recentStateContainer.innerHTML` constructed markup via HTML string concatenation (`escapeHtml` did not escape `'`). When `GET /_aegis/status` failed, `fetchStatus()` updated only `#recent-state-container`, leaving `#upstreams-container` stuck on `"Loading..."` (or stale green `"Healthy"` tags) and `#buckets-container` falsely claiming `"No active client keys yet"` (`R-27`). Footer anchors (`L780`) had ~19px tap height (`<44px`, `R-03`), linked blindly to `http://localhost:3000/d/aegis-proxy-main` (`ERR_CONNECTION_REFUSED` outside Compose, `R-24`/`R-26`), exposed a broken `501` flamegraph link on Windows builds, and hardcoded `/api/v1/*` across all four probe actions (`404` if `config.toml` uses another prefix).
   - **Fix:** Replace all `innerHTML` calls with `createElement`/`textContent`/`replaceChildren` (and delete `escapeHtml`), render explicit retryable error states in `#upstreams-container` and `#buckets-container`, expose `flamegraph_supported` in `/_aegis/status` to toggle an honest `"Flamegraph: Linux builds only"` badge when unsupported, remove the dead hardcoded `localhost:3000` anchor, size all footer links to `min-height: 44px` with gap spacing and `minmax(min(100%, ...), 1fr)` grids for zero 390px overflow, and derive workbench probe URLs from the configured route prefix.
   - **If we skip it:** Outages leave stale "Healthy" indicators on screen, mobile users mis-tap 19px footer links or hit dead/501 pages, and custom route prefixes break every workbench button.

### Should Fix

5. **[S1] Sequential health-probe head-of-line blocking, incomplete/non-monotonic Prometheus metrics, duplicated route snapshots, and unpinned root `Dockerfile`** `[Gate 1 / Gate 3 / Gate 6]` `[FIXED in 19af673]` (`src/proxy.rs:152-192, 427-455`, `src/telemetry.rs:94-100, 194-210, 295-305`, `Dockerfile:4-16`)
   - **What this is:** Background `/health` checker, lock-free Prometheus exposition at `/_aegis/metrics`, and production Docker build.
   - **Problem:** `spawn_health_checker` awaited each upstream probe sequentially, so 4 blackholed upstreams at `timeout_ms = 1500` stalled health updates for `6.0s` (exceeding `interval_secs = 5`). `Telemetry::record` dropped `3xx` and non-`429` `4xx` responses from `aegis_responses_total` (breaking `sum(aegis_responses_total) == aegis_requests_total`), and lock-free `Relaxed` scrapes could read `aegis_request_duration_ms_bucket{le="+Inf"}` lower than cumulative `le="1000"`. `handle_request` duplicated the `RouteStatusSnapshot` mapping in two endpoints, and `Dockerfile` ignored `Cargo.lock` while running the container as `root` (`UID 0`).
   - **Fix:** Fan out per-tick health probes concurrently via `tokio::spawn` with `MissedTickBehavior::Skip`, add `3xx` and `4xx` labels to `aegis_responses_total`, clamp `hist_count.max(cumulative)` for monotonic `+Inf` buckets, extract `ProxyState::route_snapshots`, and update `Dockerfile` to copy `Cargo.lock`, build with `--locked`, and run as `USER 65534:65534`.
   - **If we skip it:** Hung upstreams delay failover across unrelated routes, Prometheus scrapes can reject non-monotonic histograms, and container builds run as `root` with unpinned crates.

6. **[S2] Control, metrics, and CPU-profiler endpoints share the unauthenticated public listener** `[Gate 2]` (`src/proxy.rs:399-479`, `config.toml:1`)
   - **What this is:** `/_aegis/ui`, `/_aegis/status`, `/_aegis/metrics`, and `/_aegis/profile/flamegraph` are served on `listen_addr` (`0.0.0.0:8080`) and bypass rate limiting.
   - **Problem:** Even with API keys redacted (M2), any external caller reaching `:8080` can read internal upstream topology or trigger 15-second `pprof` CPU sampling (`~110 MiB` RSS spike during symbolization, per `benchmarks/RESULTS.md:31`).
   - **Fix:** Gate `/_aegis/*` behind an optional admin bearer token or bind control endpoints on a separate internal `admin_listen_addr` (e.g. `127.0.0.1:9091`).
   - **If we skip it:** Public internet deployments without an outer firewall rule blocking `/_aegis/*` expose gateway internals and on-demand profiler memory spikes.

7. **[S3] Abrupt `ctrl_c()` exit drops active SSE streams and in-flight requests** `[Gate 3]` (`src/main.rs:78-85`)
   - **What this is:** Signal handler in `main()` breaking the `TcpListener::accept` loop on `SIGINT`.
   - **Problem:** Breaking out of `main()` immediately aborts `health_task` and drops the Tokio runtime without waiting for spawned `serve_connection` tasks to finish, truncating active LLM SSE token streams mid-chunk during rolling deploys.
   - **Fix:** Track spawned connections with Hyper `GracefulShutdown` (or a `TaskTracker` + `10s` drain timeout) before exiting `main()`.
   - **If we skip it:** Rolling container restarts drop in-flight responses with TCP resets.

8. **[S4] Duplicate `UpstreamCircuit` instances when multiple routes share the same upstream URL** `[Gate 3 / Gate 6]` (`src/proxy.rs:103-130, 162-189`)
   - **What this is:** Per-route initialization of `Arc<UpstreamCircuit>` in `ProxyState::new`.
   - **Problem:** Configuring two routes (`/api/v1` and `/api/v2`) pointing to `http://upstream-a:9001` creates two independent circuit breakers and sends duplicate `/health` probes every tick; `/api/v1` tripping open leaves `/api/v2` routing into the already-failing host.
   - **Fix:** Intern `Arc<UpstreamCircuit>` instances in a startup `HashMap<(String, bool), Arc<UpstreamCircuit>>` keyed by normalized upstream URL and role.
   - **If we skip it:** Multi-route configs pointing at shared backend pools double health-check traffic and trip circuits independently per prefix.

### Nice to Have

9. **[N1] Global `Mutex<VecDeque>` locks on every non-limited request in `Telemetry::record`** `[Gate 3]` (`src/telemetry.rs:116-128`)
   - **What this is:** Bounded `200`-sample latency window and `50`-entry recent request log protected by two `std::sync::Mutex` locks.
   - **Problem:** At `7,500+ req/s` across multiple Tokio worker threads, every proxied request acquires both mutexes sequentially on completion.
   - **Fix:** Replace `latencies_ms` and `recent_requests` with fixed-size atomic-index ring slots or sample 1-in-N requests above a throughput threshold.
   - **If we skip it:** Negligible at single-node `7.5k req/s`, but becomes a cross-core contention point on 16+ core machines at `>50k req/s`.

10. **[N2] `append_forwarded_for` appends to untrusted client `x-forwarded-for` headers** `[Gate 2]` (`src/proxy.rs:345-354`)
    - **What this is:** Forwarding header helper executed before dispatching upstream requests.
    - **Problem:** A direct client sending `X-Forwarded-For: 10.0.0.1` causes upstreams reading the leftmost XFF entry to see a spoofed IP (mitigated in Iteration #1 by always overwriting `x-real-ip` with the socket peer IP).
    - **Fix:** Overwrite `x-forwarded-for` by default unless `trusted_proxies` is explicitly configured.
    - **If we skip it:** Upstreams that trust leftmost `x-forwarded-for` instead of `x-real-ip` can read spoofed client prefixes when AegisProxy sits directly on the edge.

### Fixes Applied in Iteration #1

| Finding ID | Status | Files Changed | Summary | Regression Test |
|---|---|---|---|---|
| **M1** (`#1`) | `[FIXED in 19af673]` | `src/proxy.rs`, `src/circuit.rs`, `src/config.rs` | Checked `fb.is_routable(now)` before routing to fallback (`503` when dead/open); gated `HalfOpen` to a single concurrent trial probe with cancellation-safe `CircuitAttempt` drop recovery; rejected unsupported `https://` and query-string upstream URIs at config validation. | `proxy::tests::open_fallback_returns_503_instead_of_routing_to_dead_fallback`, `circuit::tests::half_open_gates_single_probe_and_recovers_if_cancelled`, `config::tests::rejects_https_and_query_upstream_uris`, `config::tests::repository_configs_parse_and_validate_cleanly` |
| **M2** (`#2`) | `[FIXED in 19af673]` | `src/limiter.rs`, `src/proxy.rs` | Added `redact_key()` (`xx***#hex6` / `***#hex6`) for `/_aegis/status` bucket snapshots and `429` JSON payloads; enforced `max_api_key_bytes` (`256B`) and strict `x-aegis-tokens` positive `u32` parsing (`400 Bad Request` on `0`, negative, non-numeric, or overflow). | `proxy::tests::status_and_429_redact_raw_api_keys`, `proxy::tests::rejects_hostile_headers_oversized_bodies_and_hardens_ui_headers` |
| **M3** (`#3`) | `[FIXED in 19af673]` | `src/limiter.rs`, `src/config.rs`, `src/proxy.rs`, `src/main.rs` | Added `300s` idle-TTL pruning + `4,096`/shard bounded eviction and read-only `peek_tokens` top-20 snapshot in `RateLimiter`; added `[limits]` defaults (`max_body_bytes = 10 MiB` -> `413` on `Content-Length` & chunked bodies, `upstream_timeout_ms = 15s` -> `504` + circuit failure, `max_connections = 4096` load shedding), `x-real-ip` overwrite, and `/_aegis/ui` CSP/`X-Frame-Options`/`nosniff` headers. | `limiter::tests::evicts_expired_and_caps_high_cardinality_keys_while_redacting_snapshot`, `proxy::tests::upstream_timeout_returns_504_and_trips_circuit_to_fallback`, `proxy::tests::strips_custom_hop_by_hop_headers_and_overwrites_spoofed_real_ip` |
| **M4** (`#4`) | `[FIXED in 19af673]` | `src/ui/console.html`, `src/telemetry.rs`, `src/proxy.rs` | Eliminated all `innerHTML` usage and deleted `escapeHtml`; added explicit retryable error states for `#upstreams-container` and `#buckets-container`; exposed `flamegraph_supported` to replace broken non-Unix flamegraph link with honest status and removed dead `localhost:3000` Grafana link; enforced `>=44px` footer touch targets, 390px overflow-safe grids, and dynamic route-prefix workbench probes. | `proxy::tests::rejects_hostile_headers_oversized_bodies_and_hardens_ui_headers` |
| **S1** (`#5`) | `[FIXED in 19af673]` | `src/proxy.rs`, `src/telemetry.rs`, `Dockerfile` | Parallelized active `/health` probes per tick with `MissedTickBehavior::Skip`; added `3xx`/`4xx` classes to `aegis_responses_total` and monotonic `hist_count.max(cumulative)` clamp; deduplicated `ProxyState::route_snapshots`; pinned `Cargo.lock` (`--locked`) and switched runtime image to non-root `USER 65534:65534`. | `telemetry::tests::renders_valid_monotonic_prometheus_metrics`, `proxy::tests::metrics_endpoint_exposes_prometheus_text` |

### Verdict

All 4 **Must Fix** defects (`M1`-`M4`) and top **Should Fix** (`S1`) are resolved and covered by adversarial regression tests; safe for single-tier demo and internal gateway use, with admin-port separation (`S2`) and graceful `SIGINT` connection draining (`S3`) recommended before untrusted public edge deployment.

### Lean

Deduplicated `ProxyState::route_snapshots` (`-14` duplicate lines in `src/proxy.rs`), deleted unused `escapeHtml` and raw HTML string builders in `src/ui/console.html` (`-12` lines), reused `fnv1a_64` for both sharding and key redaction in `src/limiter.rs`, and added `0` new crate dependencies (`Cargo.toml` unchanged at 10 runtime crates).

### Not Checked

Live multi-container `docker compose up` Grafana visual rendering (`:3000`) and Linux `pprof` hardware PMU sampling under `k6` load were not re-run in this pass (verified unit + full in-process HTTP integration & adversarial test suite inside `rust:1-slim` Docker container, plus `contrast-check.py` WCAG AA verification on all Light/Dark UI token pairs).
