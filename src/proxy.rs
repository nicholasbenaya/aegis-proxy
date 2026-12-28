use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(unix)]
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::{self, HeaderMap, HeaderName, HeaderValue};
use hyper::{Method, Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde::Serialize;
use tracing::{info, warn};

use crate::circuit::UpstreamCircuit;
use crate::config::{CircuitBreakerConfig, HealthCheckConfig, ProxyConfig, RateLimitConfig};
use crate::limiter::RateLimiter;
use crate::telemetry::{RequestLogEntry, RouteStatusSnapshot, Telemetry};

pub type ProxyBody = BoxBody<Bytes, hyper::Error>;
pub type ProxyClient = Client<HttpConnector, ProxyBody>;

const CONSOLE_HTML: &str = include_str!("ui/console.html");

const HOP_BY_HOP_HEADERS: [HeaderName; 8] = [
    header::CONNECTION,
    HeaderName::from_static("keep-alive"),
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
    header::TE,
    HeaderName::from_static("trailers"),
    header::TRANSFER_ENCODING,
    header::UPGRADE,
];

#[cfg(unix)]
static PROFILING_ACTIVE: AtomicBool = AtomicBool::new(false);

#[cfg(unix)]
struct ProfilingGuard;

#[cfg(unix)]
impl Drop for ProfilingGuard {
    fn drop(&mut self) {
        PROFILING_ACTIVE.store(false, Ordering::Release);
    }
}

pub struct RouteRuntime {
    pub prefix: String,
    pub upstreams: Vec<Arc<UpstreamCircuit>>,
    pub fallback: Option<Arc<UpstreamCircuit>>,
    next: AtomicUsize,
}

impl RouteRuntime {
    pub fn pick_upstream(&self, now: Instant) -> Option<(Arc<UpstreamCircuit>, bool)> {
        let len = self.upstreams.len();
        let start = self.next.fetch_add(1, Ordering::Relaxed) % len;

        for offset in 0..len {
            let candidate = &self.upstreams[(start + offset) % len];
            if candidate.is_routable(now) {
                return Some((Arc::clone(candidate), false));
            }
        }

        self.fallback
            .as_ref()
            .map(|fb| (Arc::clone(fb), true))
    }

    pub fn all_circuits(&self) -> Vec<Arc<UpstreamCircuit>> {
        let mut all: Vec<Arc<UpstreamCircuit>> = self.upstreams.iter().map(Arc::clone).collect();
        if let Some(fb) = &self.fallback {
            all.push(Arc::clone(fb));
        }
        all
    }
}

pub struct ProxyState {
    routes: Vec<RouteRuntime>,
    client: ProxyClient,
    limiter: RateLimiter,
    telemetry: Telemetry,
    rate_limit_config: RateLimitConfig,
    circuit_breaker_config: CircuitBreakerConfig,
    health_check_config: HealthCheckConfig,
}

impl ProxyState {
    pub fn new(config: &ProxyConfig) -> Self {
        let cooldown = Duration::from_secs(config.circuit_breaker.cooldown_secs);
        let threshold = config.circuit_breaker.failure_threshold;

        let mut routes: Vec<RouteRuntime> = config
            .routes
            .iter()
            .map(|r| RouteRuntime {
                prefix: normalize_prefix(&r.prefix),
                upstreams: r
                    .upstreams
                    .iter()
                    .map(|u| {
                        Arc::new(UpstreamCircuit::new(
                            u.trim_end_matches('/').to_string(),
                            false,
                            threshold,
                            cooldown,
                        ))
                    })
                    .collect(),
                fallback: r.fallback_upstream.as_ref().map(|u| {
                    Arc::new(UpstreamCircuit::new(
                        u.trim_end_matches('/').to_string(),
                        true,
                        threshold,
                        cooldown,
                    ))
                }),
                next: AtomicUsize::new(0),
            })
            .collect();

        // Longest prefix wins so more specific routes match before broader ones.
        routes.sort_by(|a, b| b.prefix.len().cmp(&a.prefix.len()));

        let client = Client::builder(TokioExecutor::new()).build_http();
        Self {
            routes,
            client,
            limiter: RateLimiter::new(&config.rate_limit),
            telemetry: Telemetry::new(),
            rate_limit_config: config.rate_limit.clone(),
            circuit_breaker_config: config.circuit_breaker.clone(),
            health_check_config: config.health_check.clone(),
        }
    }

    fn match_route(&self, path: &str) -> Option<&RouteRuntime> {
        self.routes.iter().find(|r| matches_prefix(path, &r.prefix))
    }
}

pub fn spawn_health_checker(state: Arc<ProxyState>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let interval_dur = Duration::from_secs(state.health_check_config.interval_secs);
        let timeout_dur = Duration::from_millis(state.health_check_config.timeout_ms);
        let probe_path = state.health_check_config.path.clone();
        let probe_client: ProxyClient = Client::builder(TokioExecutor::new()).build_http();
        let mut interval = tokio::time::interval(interval_dur);

        loop {
            interval.tick().await;
            for route in &state.routes {
                for circuit in route.all_circuits() {
                    let uri: Uri = match format!("{}{probe_path}", circuit.url).parse() {
                        Ok(u) => u,
                        Err(_) => {
                            circuit.set_health(false);
                            continue;
                        }
                    };
                    let req = match Request::builder()
                        .method(Method::GET)
                        .uri(uri)
                        .body(full_body(Bytes::new()))
                    {
                        Ok(r) => r,
                        Err(_) => {
                            circuit.set_health(false);
                            continue;
                        }
                    };

                    let is_ok = match tokio::time::timeout(timeout_dur, probe_client.request(req)).await {
                        Ok(Ok(resp)) => resp.status().is_success(),
                        _ => false,
                    };
                    circuit.set_health(is_ok);
                }
            }
        }
    })
}

#[derive(Serialize)]
struct HealthResponse<'a> {
    status: &'static str,
    service: &'static str,
    routes: Vec<HealthRoute<'a>>,
}

#[derive(Serialize)]
struct HealthRoute<'a> {
    prefix: &'a str,
    upstreams: usize,
    healthy_upstreams: usize,
    has_fallback: bool,
}

fn normalize_prefix(prefix: &str) -> String {
    if prefix == "/" {
        "/".to_string()
    } else {
        prefix.trim_end_matches('/').to_string()
    }
}

fn matches_prefix(path: &str, prefix: &str) -> bool {
    if prefix == "/" {
        return path.starts_with('/');
    }
    path == prefix
        || path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn full_body(bytes: Bytes) -> ProxyBody {
    Full::new(bytes).map_err(|never| match never {}).boxed()
}

fn json_response(status: StatusCode, payload: &impl Serialize) -> Response<ProxyBody> {
    let body = serde_json::to_vec(payload)
        .unwrap_or_else(|_| b"{\"error\":\"serialization failed\"}".to_vec());
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(full_body(Bytes::from(body)))
        .expect("static response builder")
}

fn strip_hop_by_hop_headers(headers: &mut HeaderMap) {
    // Only allocate when Connection lists custom hop-by-hop header names.
    if headers.contains_key(header::CONNECTION) {
        let mut custom: Vec<HeaderName> = Vec::new();
        for value in headers.get_all(header::CONNECTION) {
            if let Ok(s) = value.to_str() {
                for token in s.split(',') {
                    let name = token.trim();
                    if !name.is_empty() {
                        if let Ok(header_name) = HeaderName::from_bytes(name.as_bytes()) {
                            custom.push(header_name);
                        }
                    }
                }
            }
        }
        for name in custom {
            headers.remove(name);
        }
    }

    for name in &HOP_BY_HOP_HEADERS {
        headers.remove(name);
    }
}

fn parse_profile_seconds(query: Option<&str>) -> u64 {
    query
        .and_then(|q| {
            q.split('&').find_map(|pair| {
                let (k, v) = pair.split_once('=')?;
                if k == "seconds" {
                    v.parse::<u64>().ok()
                } else {
                    None
                }
            })
        })
        .unwrap_or(5)
        .clamp(1, 15)
}

#[cfg(unix)]
async fn handle_flamegraph(seconds: u64) -> Response<ProxyBody> {
    if PROFILING_ACTIVE
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return json_response(
            StatusCode::CONFLICT,
            &serde_json::json!({ "error": "flamegraph profiling already in progress" }),
        );
    }

    let result = tokio::task::spawn_blocking(move || {
        let _active_guard = ProfilingGuard;
        let guard = pprof::ProfilerGuardBuilder::default()
            .frequency(997)
            .blocklist(&["libc", "libgcc", "pthread", "vdso"])
            .build()
            .map_err(|e| format!("failed to start profiler: {e}"))?;

        std::thread::sleep(Duration::from_secs(seconds));

        let report = guard
            .report()
            .build()
            .map_err(|e| format!("failed to build profile report: {e}"))?;
        let mut svg = Vec::new();
        report
            .flamegraph(&mut svg)
            .map_err(|e| format!("failed to render flamegraph svg: {e}"))?;
        Ok::<Vec<u8>, String>(svg)
    })
    .await;

    match result {
        Ok(Ok(svg)) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "image/svg+xml; charset=utf-8")
            .header(header::CACHE_CONTROL, "no-store")
            .body(full_body(Bytes::from(svg)))
            .expect("static svg response"),
        Ok(Err(err)) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &serde_json::json!({ "error": err }),
        ),
        Err(err) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &serde_json::json!({ "error": format!("profiler task failed: {err}") }),
        ),
    }
}

#[cfg(not(unix))]
async fn handle_flamegraph(_seconds: u64) -> Response<ProxyBody> {
    json_response(
        StatusCode::NOT_IMPLEMENTED,
        &serde_json::json!({
            "error": "cpu flamegraph profiling is only supported on unix/linux builds"
        }),
    )
}

fn append_forwarded_for(headers: &mut HeaderMap, remote_addr: SocketAddr) {
    let ip = remote_addr.ip().to_string();
    let new_value = match headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        Some(existing) if !existing.is_empty() => format!("{existing}, {ip}"),
        _ => ip,
    };
    if let Ok(val) = HeaderValue::from_str(&new_value) {
        headers.insert(HeaderName::from_static("x-forwarded-for"), val);
    }
}

fn extract_rate_key(headers: &HeaderMap, remote_addr: SocketAddr) -> String {
    headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| remote_addr.ip().to_string())
}

fn extract_token_cost(headers: &HeaderMap) -> u32 {
    headers
        .get("x-aegis-tokens")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u32>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(1)
}

fn set_ratelimit_headers(headers: &mut HeaderMap, remaining_req: u32, remaining_tokens: u32) {
    if let Ok(v) = HeaderValue::from_str(&remaining_req.to_string()) {
        headers.insert(HeaderName::from_static("x-ratelimit-remaining-requests"), v);
    }
    if let Ok(v) = HeaderValue::from_str(&remaining_tokens.to_string()) {
        headers.insert(HeaderName::from_static("x-ratelimit-remaining-tokens"), v);
    }
}

pub async fn handle_request(
    state: Arc<ProxyState>,
    req: Request<Incoming>,
    remote_addr: SocketAddr,
) -> Result<Response<ProxyBody>, Infallible> {
    let started = Instant::now();
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());

    // Built-in control endpoints bypass rate limiting so health probes and UI polling stay live.
    if method == Method::GET && path == "/_aegis/health" {
        let now = Instant::now();
        let payload = HealthResponse {
            status: "ok",
            service: "aegis-proxy",
            routes: state
                .routes
                .iter()
                .map(|r| {
                    let healthy_upstreams = r
                        .upstreams
                        .iter()
                        .filter(|u| u.snapshot(now).healthy)
                        .count();
                    HealthRoute {
                        prefix: &r.prefix,
                        upstreams: r.upstreams.len(),
                        healthy_upstreams,
                        has_fallback: r.fallback.is_some(),
                    }
                })
                .collect(),
        };
        return Ok(json_response(StatusCode::OK, &payload));
    }

    if method == Method::GET && path == "/_aegis/status" {
        let now = Instant::now();
        let routes = state
            .routes
            .iter()
            .map(|r| RouteStatusSnapshot {
                prefix: r.prefix.clone(),
                upstreams: r.upstreams.iter().map(|u| u.snapshot(now)).collect(),
                fallback: r.fallback.as_ref().map(|fb| fb.snapshot(now)),
            })
            .collect();
        let snapshot = state.telemetry.snapshot(
            state.rate_limit_config.clone(),
            state.circuit_breaker_config.clone(),
            state.limiter.snapshot(now),
            routes,
        );
        return Ok(json_response(StatusCode::OK, &snapshot));
    }

    if method == Method::GET && path == "/_aegis/metrics" {
        let now = Instant::now();
        let routes: Vec<RouteStatusSnapshot> = state
            .routes
            .iter()
            .map(|r| RouteStatusSnapshot {
                prefix: r.prefix.clone(),
                upstreams: r.upstreams.iter().map(|u| u.snapshot(now)).collect(),
                fallback: r.fallback.as_ref().map(|fb| fb.snapshot(now)),
            })
            .collect();
        let body = state.telemetry.render_prometheus(&routes);
        return Ok(Response::builder()
            .status(StatusCode::OK)
            .header(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )
            .header(header::CACHE_CONTROL, "no-store")
            .body(full_body(Bytes::from(body)))
            .expect("static prometheus response"));
    }

    if method == Method::GET && path == "/_aegis/profile/flamegraph" {
        let seconds = parse_profile_seconds(req.uri().query());
        return Ok(handle_flamegraph(seconds).await);
    }

    if method == Method::GET && path == "/_aegis/ui" {
        return Ok(Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
            .body(full_body(Bytes::from_static(CONSOLE_HTML.as_bytes())))
            .expect("static html response"));
    }

    let Some(route) = state.match_route(&path) else {
        return Ok(json_response(
            StatusCode::NOT_FOUND,
            &serde_json::json!({
                "error": "no matching route",
                "path": path,
            }),
        ));
    };

    let rate_key = extract_rate_key(req.headers(), remote_addr);
    let token_cost = extract_token_cost(req.headers());
    let decision = state.limiter.check(&rate_key, token_cost, started);
    if !decision.allowed {
        let latency_ms = started.elapsed().as_secs_f64() * 1000.0;
        let reason = decision.reason.unwrap_or("request_rate");
        state.telemetry.record(RequestLogEntry {
            timestamp_ms: Telemetry::now_ms(),
            method: method.to_string(),
            path: path_and_query.clone(),
            status: StatusCode::TOO_MANY_REQUESTS.as_u16(),
            upstream: "rate-limiter".to_string(),
            latency_ms,
            rate_limited: true,
            used_fallback: false,
            is_sse: false,
        });

        let mut resp = json_response(
            StatusCode::TOO_MANY_REQUESTS,
            &serde_json::json!({
                "error": "rate limit exceeded",
                "reason": reason,
                "key": rate_key,
                "retry_after_secs": decision.retry_after_secs,
            }),
        );
        if let Ok(v) = HeaderValue::from_str(&decision.retry_after_secs.to_string()) {
            resp.headers_mut().insert(header::RETRY_AFTER, v);
        }
        set_ratelimit_headers(
            resp.headers_mut(),
            decision.remaining_req,
            decision.remaining_tokens,
        );
        return Ok(resp);
    }

    let Some((circuit, used_fallback)) = route.pick_upstream(started) else {
        let latency_ms = started.elapsed().as_secs_f64() * 1000.0;
        state.telemetry.record(RequestLogEntry {
            timestamp_ms: Telemetry::now_ms(),
            method: method.to_string(),
            path: path_and_query.clone(),
            status: StatusCode::SERVICE_UNAVAILABLE.as_u16(),
            upstream: "none".to_string(),
            latency_ms,
            rate_limited: false,
            used_fallback: false,
            is_sse: false,
        });
        return Ok(json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &serde_json::json!({
                "error": "no healthy upstream available",
                "route": route.prefix,
            }),
        ));
    };

    let upstream = circuit.url.clone();
    let upstream_uri: Uri = match format!("{upstream}{path_and_query}").parse() {
        Ok(uri) => uri,
        Err(_) => {
            return Ok(json_response(
                StatusCode::BAD_GATEWAY,
                &serde_json::json!({
                    "error": "invalid upstream uri",
                    "upstream": upstream,
                }),
            ));
        }
    };

    let (mut parts, body) = req.into_parts();
    parts.uri = upstream_uri;
    strip_hop_by_hop_headers(&mut parts.headers);
    // Let Hyper populate the Host header from the target upstream URI.
    parts.headers.remove(header::HOST);
    append_forwarded_for(&mut parts.headers, remote_addr);

    let upstream_req = Request::from_parts(parts, body.boxed());

    match state.client.request(upstream_req).await {
        Ok(upstream_resp) => {
            let latency_ms = started.elapsed().as_secs_f64() * 1000.0;
            let status = upstream_resp.status();

            if status.is_server_error() {
                circuit.record_failure(Instant::now());
            } else {
                circuit.record_success();
            }

            let (mut resp_parts, resp_body) = upstream_resp.into_parts();
            strip_hop_by_hop_headers(&mut resp_parts.headers);

            let is_sse = resp_parts
                .headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/event-stream"));

            if is_sse {
                resp_parts
                    .headers
                    .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
                resp_parts.headers.insert(
                    HeaderName::from_static("x-accel-buffering"),
                    HeaderValue::from_static("no"),
                );
            }

            resp_parts
                .headers
                .insert(HeaderName::from_static("x-aegis-upstream"), circuit.header_val.clone());
            if let Ok(val) = HeaderValue::from_str(&format!("{latency_ms:.2}")) {
                resp_parts
                    .headers
                    .insert(HeaderName::from_static("x-aegis-latency-ms"), val);
            }
            if used_fallback {
                resp_parts.headers.insert(
                    HeaderName::from_static("x-aegis-fallback"),
                    HeaderValue::from_static("true"),
                );
            }
            set_ratelimit_headers(
                &mut resp_parts.headers,
                decision.remaining_req,
                decision.remaining_tokens,
            );

            state.telemetry.record(RequestLogEntry {
                timestamp_ms: Telemetry::now_ms(),
                method: method.to_string(),
                path: path_and_query.clone(),
                status: status.as_u16(),
                upstream: upstream.clone(),
                latency_ms,
                rate_limited: false,
                used_fallback,
                is_sse,
            });

            info!(
                method = %method,
                path = %path_and_query,
                upstream = %upstream,
                fallback = used_fallback,
                sse = is_sse,
                status = status.as_u16(),
                latency_ms = (latency_ms * 100.0).round() / 100.0,
                "proxied request"
            );

            Ok(Response::from_parts(resp_parts, resp_body.boxed()))
        }
        Err(err) => {
            let latency_ms = started.elapsed().as_secs_f64() * 1000.0;
            circuit.record_failure(Instant::now());
            state.telemetry.record(RequestLogEntry {
                timestamp_ms: Telemetry::now_ms(),
                method: method.to_string(),
                path: path_and_query.clone(),
                status: StatusCode::BAD_GATEWAY.as_u16(),
                upstream: upstream.clone(),
                latency_ms,
                rate_limited: false,
                used_fallback,
                is_sse: false,
            });
            warn!(
                method = %method,
                path = %path_and_query,
                upstream = %upstream,
                fallback = used_fallback,
                latency_ms = (latency_ms * 100.0).round() / 100.0,
                error = %err,
                "upstream request failed"
            );
            let mut resp = json_response(
                StatusCode::BAD_GATEWAY,
                &serde_json::json!({
                    "error": "bad gateway",
                    "upstream": upstream,
                }),
            );
            set_ratelimit_headers(
                resp.headers_mut(),
                decision.remaining_req,
                decision.remaining_tokens,
            );
            Ok(resp)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RouteConfig;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use hyper_util::server::conn::auto::Builder;
    use tokio::net::TcpListener;

    async fn spawn_mock_upstream(name: &'static str) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
        let addr = listener.local_addr().expect("mock addr");
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let io = TokioIo::new(stream);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| async move {
                        let method = req.method().to_string();
                        let path = req.uri().path().to_string();
                        let query = req.uri().query().unwrap_or("").to_string();

                        if path == "/api/v1/fail" {
                            let err = serde_json::json!({
                                "error": "simulated failure",
                                "server": name,
                            });
                            return Ok::<_, Infallible>(json_response(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                &err,
                            ));
                        }

                        if path == "/api/v1/stream" {
                            let sse_data = format!(
                                "id: 1\nevent: token\ndata: {{\"seq\":1,\"server\":\"{name}\"}}\n\n\
                                 event: done\ndata: {{\"done\":true}}\n\n"
                            );
                            let resp = Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "text/event-stream")
                                .body(full_body(Bytes::from(sse_data)))
                                .expect("sse response");
                            return Ok::<_, Infallible>(resp);
                        }

                        let body_bytes = req
                            .into_body()
                            .collect()
                            .await
                            .map(|c| c.to_bytes())
                            .unwrap_or_default();
                        let body_str = String::from_utf8_lossy(&body_bytes).to_string();
                        let resp = serde_json::json!({
                            "server": name,
                            "method": method,
                            "path": path,
                            "query": query,
                            "body": body_str,
                        });
                        Ok::<_, Infallible>(json_response(StatusCode::OK, &resp))
                    });
                    let _ = Builder::new(TokioExecutor::new())
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });
        (format!("http://{addr}"), handle)
    }

    async fn spawn_proxy_with_config(
        config: ProxyConfig,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let state = Arc::new(ProxyState::new(&config));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let addr = listener.local_addr().expect("proxy addr");
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, remote_addr)) = listener.accept().await else {
                    break;
                };
                let io = TokioIo::new(stream);
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        handle_request(Arc::clone(&state), req, remote_addr)
                    });
                    let _ = Builder::new(TokioExecutor::new())
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });
        (format!("http://{addr}"), handle)
    }

    async fn spawn_proxy(upstreams: Vec<String>) -> (String, tokio::task::JoinHandle<()>) {
        let config = ProxyConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            rate_limit: RateLimitConfig {
                requests_per_sec: 100.0,
                burst: 100,
                tokens_per_min: 10_000,
            },
            circuit_breaker: CircuitBreakerConfig::default(),
            health_check: HealthCheckConfig::default(),
            routes: vec![RouteConfig {
                prefix: "/api/v1".to_string(),
                upstreams,
                fallback_upstream: None,
            }],
        };
        spawn_proxy_with_config(config).await
    }

    async fn send_req_with_headers(
        method: Method,
        url: &str,
        body: Option<&str>,
        extra_headers: &[(&str, &str)],
    ) -> (StatusCode, HeaderMap, Bytes) {
        let client: ProxyClient = Client::builder(TokioExecutor::new()).build_http();
        let req_body = match body {
            Some(s) => full_body(Bytes::from(s.to_string())),
            None => full_body(Bytes::new()),
        };
        let mut builder = Request::builder().method(method).uri(url);
        if body.is_some() {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
        }
        for (k, v) in extra_headers {
            builder = builder.header(*k, *v);
        }
        let req = builder.body(req_body).expect("build request");
        let resp = client.request(req).await.expect("send request");
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = resp.into_body().collect().await.expect("read body").to_bytes();
        (status, headers, bytes)
    }

    async fn send_req(
        method: Method,
        url: &str,
        body: Option<&str>,
    ) -> (StatusCode, HeaderMap, serde_json::Value) {
        let (status, headers, bytes) = send_req_with_headers(method, url, body, &[]).await;
        let json: serde_json::Value = serde_json::from_slice(&bytes).expect("parse json");
        (status, headers, json)
    }

    #[tokio::test]
    async fn round_robin_alternates_upstreams() {
        let (up_a, h_a) = spawn_mock_upstream("upstream-a").await;
        let (up_b, h_b) = spawn_mock_upstream("upstream-b").await;
        let (proxy, h_p) = spawn_proxy(vec![up_a.clone(), up_b.clone()]).await;

        let expected = [
            (&up_a, "upstream-a"),
            (&up_b, "upstream-b"),
            (&up_a, "upstream-a"),
            (&up_b, "upstream-b"),
        ];

        for (exp_uri, exp_name) in expected {
            let (status, headers, json) =
                send_req(Method::GET, &format!("{proxy}/api/v1/ping"), None).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(
                headers.get("x-aegis-upstream").and_then(|v| v.to_str().ok()),
                Some(exp_uri.as_str())
            );
            assert!(headers.contains_key("x-aegis-latency-ms"));
            assert!(headers.contains_key("x-ratelimit-remaining-requests"));
            assert_eq!(json["server"], exp_name);
        }

        h_p.abort();
        h_a.abort();
        h_b.abort();
    }

    #[tokio::test]
    async fn forwards_post_body_and_query() {
        let (up_a, h_a) = spawn_mock_upstream("upstream-a").await;
        let (proxy, h_p) = spawn_proxy(vec![up_a]).await;

        let payload = r#"{"hello":"aegis"}"#;
        let (status, _, json) = send_req(
            Method::POST,
            &format!("{proxy}/api/v1/echo?foo=bar"),
            Some(payload),
        )
        .await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["method"], "POST");
        assert_eq!(json["path"], "/api/v1/echo");
        assert_eq!(json["query"], "foo=bar");
        assert_eq!(json["body"], payload);

        h_p.abort();
        h_a.abort();
    }

    #[tokio::test]
    async fn returns_404_for_unknown_route() {
        let (up_a, h_a) = spawn_mock_upstream("upstream-a").await;
        let (proxy, h_p) = spawn_proxy(vec![up_a]).await;

        let (status, _, json) = send_req(Method::GET, &format!("{proxy}/unknown"), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(json["error"], "no matching route");

        h_p.abort();
        h_a.abort();
    }

    #[tokio::test]
    async fn returns_502_when_upstream_unreachable() {
        // Reserve an ephemeral port and immediately drop the listener so connections fail.
        let closed_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let closed_addr = closed_listener.local_addr().expect("addr");
        drop(closed_listener);

        let (proxy, h_p) = spawn_proxy(vec![format!("http://{closed_addr}")]).await;

        let (status, _, json) = send_req(Method::GET, &format!("{proxy}/api/v1/ping"), None).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(json["error"], "bad gateway");

        h_p.abort();
    }

    #[tokio::test]
    async fn health_endpoint_returns_200() {
        let (proxy, h_p) = spawn_proxy(vec![
            "http://127.0.0.1:9001".to_string(),
            "http://127.0.0.1:9002".to_string(),
        ])
        .await;

        let (status, _, json) =
            send_req(Method::GET, &format!("{proxy}/_aegis/health"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["status"], "ok");
        assert_eq!(json["service"], "aegis-proxy");
        assert_eq!(json["routes"][0]["upstreams"], 2);
        assert_eq!(json["routes"][0]["healthy_upstreams"], 2);

        h_p.abort();
    }

    #[tokio::test]
    async fn rate_limiter_returns_429_when_burst_exceeded() {
        let (up_a, h_a) = spawn_mock_upstream("upstream-a").await;
        let config = ProxyConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            rate_limit: RateLimitConfig {
                requests_per_sec: 1.0,
                burst: 2,
                tokens_per_min: 100,
            },
            circuit_breaker: CircuitBreakerConfig::default(),
            health_check: HealthCheckConfig::default(),
            routes: vec![RouteConfig {
                prefix: "/api/v1".to_string(),
                upstreams: vec![up_a],
                fallback_upstream: None,
            }],
        };
        let (proxy, h_p) = spawn_proxy_with_config(config).await;

        let key = [("x-api-key", "burst-test")];
        assert_eq!(
            send_req_with_headers(Method::GET, &format!("{proxy}/api/v1/ping"), None, &key)
                .await
                .0,
            StatusCode::OK
        );
        assert_eq!(
            send_req_with_headers(Method::GET, &format!("{proxy}/api/v1/ping"), None, &key)
                .await
                .0,
            StatusCode::OK
        );

        let (status, headers, bytes) =
            send_req_with_headers(Method::GET, &format!("{proxy}/api/v1/ping"), None, &key).await;
        let json: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(json["reason"], "request_rate");
        assert!(headers.contains_key(header::RETRY_AFTER));

        h_p.abort();
        h_a.abort();
    }

    #[tokio::test]
    async fn token_budget_returns_429_with_token_reason() {
        let (up_a, h_a) = spawn_mock_upstream("upstream-a").await;
        let config = ProxyConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            rate_limit: RateLimitConfig {
                requests_per_sec: 50.0,
                burst: 50,
                tokens_per_min: 100,
            },
            circuit_breaker: CircuitBreakerConfig::default(),
            health_check: HealthCheckConfig::default(),
            routes: vec![RouteConfig {
                prefix: "/api/v1".to_string(),
                upstreams: vec![up_a],
                fallback_upstream: None,
            }],
        };
        let (proxy, h_p) = spawn_proxy_with_config(config).await;

        let headers = [("x-api-key", "llm-test"), ("x-aegis-tokens", "70")];
        assert_eq!(
            send_req_with_headers(Method::GET, &format!("{proxy}/api/v1/ping"), None, &headers)
                .await
                .0,
            StatusCode::OK
        );

        let (status, _, bytes) =
            send_req_with_headers(Method::GET, &format!("{proxy}/api/v1/ping"), None, &headers)
                .await;
        let json: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(json["reason"], "token_budget");

        h_p.abort();
        h_a.abort();
    }

    #[tokio::test]
    async fn circuit_breaker_trips_and_routes_to_fallback() {
        let (up_a, h_a) = spawn_mock_upstream("primary-a").await;
        let (fb, h_fb) = spawn_mock_upstream("fallback-node").await;
        let config = ProxyConfig {
            listen_addr: "127.0.0.1:0".to_string(),
            rate_limit: RateLimitConfig {
                requests_per_sec: 100.0,
                burst: 100,
                tokens_per_min: 10_000,
            },
            circuit_breaker: CircuitBreakerConfig {
                failure_threshold: 2,
                cooldown_secs: 60,
            },
            health_check: HealthCheckConfig::default(),
            routes: vec![RouteConfig {
                prefix: "/api/v1".to_string(),
                upstreams: vec![up_a],
                fallback_upstream: Some(fb.clone()),
            }],
        };
        let (proxy, h_p) = spawn_proxy_with_config(config).await;

        assert_eq!(
            send_req(Method::GET, &format!("{proxy}/api/v1/fail"), None)
                .await
                .0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(
            send_req(Method::GET, &format!("{proxy}/api/v1/fail"), None)
                .await
                .0,
            StatusCode::INTERNAL_SERVER_ERROR
        );

        let (status, headers, json) =
            send_req(Method::GET, &format!("{proxy}/api/v1/ping"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json["server"], "fallback-node");
        assert_eq!(
            headers.get("x-aegis-fallback").and_then(|v| v.to_str().ok()),
            Some("true")
        );
        assert_eq!(
            headers.get("x-aegis-upstream").and_then(|v| v.to_str().ok()),
            Some(fb.as_str())
        );

        h_p.abort();
        h_a.abort();
        h_fb.abort();
    }

    #[tokio::test]
    async fn sse_response_streams_chunks_intact() {
        let (up_a, h_a) = spawn_mock_upstream("stream-node").await;
        let (proxy, h_p) = spawn_proxy(vec![up_a]).await;

        let (status, headers, bytes) =
            send_req_with_headers(Method::GET, &format!("{proxy}/api/v1/stream"), None, &[]).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            headers.get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
            Some("text/event-stream")
        );
        assert_eq!(
            headers.get(header::CACHE_CONTROL).and_then(|v| v.to_str().ok()),
            Some("no-cache")
        );
        assert_eq!(
            headers.get("x-accel-buffering").and_then(|v| v.to_str().ok()),
            Some("no")
        );

        let text = String::from_utf8(bytes.to_vec()).expect("utf8 sse");
        assert!(text.contains("event: token"));
        assert!(text.contains("stream-node"));
        assert!(text.contains("event: done"));

        h_p.abort();
        h_a.abort();
    }

    #[tokio::test]
    async fn status_and_ui_endpoints_return_200() {
        let (up_a, h_a) = spawn_mock_upstream("upstream-a").await;
        let (proxy, h_p) = spawn_proxy(vec![up_a]).await;

        let _ = send_req(Method::GET, &format!("{proxy}/api/v1/ping"), None).await;

        let (st, _, status_json) =
            send_req(Method::GET, &format!("{proxy}/_aegis/status"), None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(status_json["total_requests"], 1);
        assert_eq!(status_json["total_2xx"], 1);
        assert!(status_json["p50_ms"].is_number());
        assert_eq!(status_json["recent_requests"][0]["path"], "/api/v1/ping");

        let (ui_st, ui_headers, ui_bytes) =
            send_req_with_headers(Method::GET, &format!("{proxy}/_aegis/ui"), None, &[]).await;
        assert_eq!(ui_st, StatusCode::OK);
        assert!(ui_headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.contains("text/html")));
        let html = String::from_utf8(ui_bytes.to_vec()).expect("utf8 html");
        assert!(html.contains("AegisProxy"));

        h_p.abort();
        h_a.abort();
    }

    #[tokio::test]
    async fn metrics_endpoint_exposes_prometheus_text() {
        let (up_a, h_a) = spawn_mock_upstream("upstream-a").await;
        let (proxy, h_p) = spawn_proxy(vec![up_a]).await;

        let _ = send_req(Method::GET, &format!("{proxy}/api/v1/ping"), None).await;

        let (status, headers, bytes) =
            send_req_with_headers(Method::GET, &format!("{proxy}/_aegis/metrics"), None, &[]).await;
        assert_eq!(status, StatusCode::OK);
        assert!(headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("text/plain")));
        let text = String::from_utf8(bytes.to_vec()).expect("utf8 metrics");
        assert!(text.contains("aegis_requests_total 1"));
        assert!(text.contains("aegis_request_duration_ms_bucket"));

        h_p.abort();
        h_a.abort();
    }
}
