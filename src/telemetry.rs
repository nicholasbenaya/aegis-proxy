use std::collections::VecDeque;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;

use crate::circuit::{CircuitStatus, UpstreamSnapshot};
use crate::config::{CircuitBreakerConfig, RateLimitConfig};
use crate::limiter::RateBucketSnapshot;

const MAX_RECENT_REQUESTS: usize = 50;
const MAX_LATENCY_SAMPLES: usize = 200;
const HIST_BOUNDS_MS: [f64; 11] = [
    0.5, 1.0, 2.5, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0,
];

#[derive(Debug, Clone, Serialize)]
pub struct RequestLogEntry {
    pub timestamp_ms: u64,
    pub method: String,
    pub path: String,
    pub status: u16,
    pub upstream: String,
    pub latency_ms: f64,
    pub rate_limited: bool,
    pub used_fallback: bool,
    pub is_sse: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct RouteStatusSnapshot {
    pub prefix: String,
    pub upstreams: Vec<UpstreamSnapshot>,
    pub fallback: Option<UpstreamSnapshot>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TelemetrySnapshot {
    pub uptime_secs: u64,
    pub flamegraph_supported: bool,
    pub total_requests: u64,
    pub total_2xx: u64,
    pub total_429: u64,
    pub total_5xx: u64,
    pub total_fallback: u64,
    pub total_sse: u64,
    pub p50_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    pub rate_limit_config: RateLimitConfig,
    pub circuit_breaker_config: CircuitBreakerConfig,
    pub rate_buckets: Vec<RateBucketSnapshot>,
    pub routes: Vec<RouteStatusSnapshot>,
    pub recent_requests: Vec<RequestLogEntry>,
}

pub struct Telemetry {
    started_at: Instant,
    total_requests: AtomicU64,
    total_2xx: AtomicU64,
    total_3xx: AtomicU64,
    total_4xx: AtomicU64,
    total_429: AtomicU64,
    total_5xx: AtomicU64,
    total_fallback: AtomicU64,
    total_sse: AtomicU64,
    hist_buckets: [AtomicU64; 11],
    hist_count: AtomicU64,
    hist_sum_micros: AtomicU64,
    recent_requests: Mutex<VecDeque<RequestLogEntry>>,
    latencies_ms: Mutex<VecDeque<f64>>,
}

impl Telemetry {
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            total_requests: AtomicU64::new(0),
            total_2xx: AtomicU64::new(0),
            total_3xx: AtomicU64::new(0),
            total_4xx: AtomicU64::new(0),
            total_429: AtomicU64::new(0),
            total_5xx: AtomicU64::new(0),
            total_fallback: AtomicU64::new(0),
            total_sse: AtomicU64::new(0),
            hist_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            hist_count: AtomicU64::new(0),
            hist_sum_micros: AtomicU64::new(0),
            recent_requests: Mutex::new(VecDeque::with_capacity(MAX_RECENT_REQUESTS)),
            latencies_ms: Mutex::new(VecDeque::with_capacity(MAX_LATENCY_SAMPLES)),
        }
    }

    pub fn record(&self, mut entry: RequestLogEntry) {
        let raw_latency_ms = entry.latency_ms.max(0.0);
        entry.latency_ms = (raw_latency_ms * 100.0).round() / 100.0;
        self.total_requests.fetch_add(1, Ordering::Relaxed);
        if (200..300).contains(&entry.status) {
            self.total_2xx.fetch_add(1, Ordering::Relaxed);
        } else if (300..400).contains(&entry.status) {
            self.total_3xx.fetch_add(1, Ordering::Relaxed);
        } else if entry.status == 429 {
            self.total_429.fetch_add(1, Ordering::Relaxed);
        } else if (400..500).contains(&entry.status) {
            self.total_4xx.fetch_add(1, Ordering::Relaxed);
        } else if entry.status >= 500 {
            self.total_5xx.fetch_add(1, Ordering::Relaxed);
        }
        if entry.used_fallback {
            self.total_fallback.fetch_add(1, Ordering::Relaxed);
        }
        if entry.is_sse {
            self.total_sse.fetch_add(1, Ordering::Relaxed);
        }

        if !entry.rate_limited {
            if let Some(idx) = HIST_BOUNDS_MS.iter().position(|&bound| raw_latency_ms <= bound) {
                self.hist_buckets[idx].fetch_add(1, Ordering::Relaxed);
            }
            self.hist_count.fetch_add(1, Ordering::Relaxed);
            self.hist_sum_micros
                .fetch_add((raw_latency_ms * 1000.0).round() as u64, Ordering::Relaxed);

            let mut lats = self.latencies_ms.lock().expect("latency mutex poisoned");
            if lats.len() == MAX_LATENCY_SAMPLES {
                lats.pop_front();
            }
            lats.push_back(entry.latency_ms);
        }

        let mut recent = self.recent_requests.lock().expect("recent mutex poisoned");
        if recent.len() == MAX_RECENT_REQUESTS {
            recent.pop_front();
        }
        recent.push_back(entry);
    }

    pub fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    pub fn snapshot(
        &self,
        rate_limit_config: RateLimitConfig,
        circuit_breaker_config: CircuitBreakerConfig,
        rate_buckets: Vec<RateBucketSnapshot>,
        routes: Vec<RouteStatusSnapshot>,
    ) -> TelemetrySnapshot {
        let mut sorted: Vec<f64> = self
            .latencies_ms
            .lock()
            .expect("latency mutex poisoned")
            .iter()
            .copied()
            .collect();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

        let p50_ms = percentile(&sorted, 0.50);
        let p95_ms = percentile(&sorted, 0.95);

        let recent_requests: Vec<RequestLogEntry> = self
            .recent_requests
            .lock()
            .expect("recent mutex poisoned")
            .iter()
            .rev()
            .cloned()
            .collect();

        TelemetrySnapshot {
            uptime_secs: self.started_at.elapsed().as_secs(),
            flamegraph_supported: cfg!(unix),
            total_requests: self.total_requests.load(Ordering::Relaxed),
            total_2xx: self.total_2xx.load(Ordering::Relaxed),
            total_429: self.total_429.load(Ordering::Relaxed),
            total_5xx: self.total_5xx.load(Ordering::Relaxed),
            total_fallback: self.total_fallback.load(Ordering::Relaxed),
            total_sse: self.total_sse.load(Ordering::Relaxed),
            p50_ms,
            p95_ms,
            rate_limit_config,
            circuit_breaker_config,
            rate_buckets,
            routes,
            recent_requests,
        }
    }

    pub fn render_prometheus(&self, routes: &[RouteStatusSnapshot]) -> String {
        let mut out = String::with_capacity(2048);

        let _ = writeln!(out, "# HELP aegis_uptime_seconds Process uptime in seconds.");
        let _ = writeln!(out, "# TYPE aegis_uptime_seconds gauge");
        let _ = writeln!(out, "aegis_uptime_seconds {}", self.started_at.elapsed().as_secs());

        let _ = writeln!(out, "# HELP aegis_requests_total Total proxied requests.");
        let _ = writeln!(out, "# TYPE aegis_requests_total counter");
        let _ = writeln!(out, "aegis_requests_total {}", self.total_requests.load(Ordering::Relaxed));

        let _ = writeln!(out, "# HELP aegis_responses_total Responses grouped by status class.");
        let _ = writeln!(out, "# TYPE aegis_responses_total counter");
        let _ = writeln!(
            out,
            "aegis_responses_total{{status_class=\"2xx\"}} {}",
            self.total_2xx.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "aegis_responses_total{{status_class=\"3xx\"}} {}",
            self.total_3xx.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "aegis_responses_total{{status_class=\"4xx\"}} {}",
            self.total_4xx.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "aegis_responses_total{{status_class=\"429\"}} {}",
            self.total_429.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "aegis_responses_total{{status_class=\"5xx\"}} {}",
            self.total_5xx.load(Ordering::Relaxed)
        );

        let _ = writeln!(out, "# HELP aegis_fallback_requests_total Requests served by fallback upstream.");
        let _ = writeln!(out, "# TYPE aegis_fallback_requests_total counter");
        let _ = writeln!(
            out,
            "aegis_fallback_requests_total {}",
            self.total_fallback.load(Ordering::Relaxed)
        );

        let _ = writeln!(out, "# HELP aegis_sse_streams_total Total Server-Sent Event streams proxied.");
        let _ = writeln!(out, "# TYPE aegis_sse_streams_total counter");
        let _ = writeln!(
            out,
            "aegis_sse_streams_total {}",
            self.total_sse.load(Ordering::Relaxed)
        );

        let _ = writeln!(out, "# HELP aegis_upstream_healthy Active health status (1=healthy, 0=unhealthy).");
        let _ = writeln!(out, "# TYPE aegis_upstream_healthy gauge");
        for route in routes {
            for u in route.upstreams.iter().chain(route.fallback.iter()) {
                let _ = writeln!(
                    out,
                    "aegis_upstream_healthy{{route=\"{}\",upstream=\"{}\",fallback=\"{}\"}} {}",
                    escape_label(&route.prefix),
                    escape_label(&u.url),
                    u.is_fallback,
                    if u.healthy { 1 } else { 0 }
                );
            }
        }

        let _ = writeln!(out, "# HELP aegis_upstream_circuit_state Circuit breaker state (0=closed, 1=half_open, 2=open).");
        let _ = writeln!(out, "# TYPE aegis_upstream_circuit_state gauge");
        for route in routes {
            for u in route.upstreams.iter().chain(route.fallback.iter()) {
                let code = match u.circuit {
                    CircuitStatus::Closed => 0,
                    CircuitStatus::HalfOpen => 1,
                    CircuitStatus::Open => 2,
                };
                let _ = writeln!(
                    out,
                    "aegis_upstream_circuit_state{{route=\"{}\",upstream=\"{}\",fallback=\"{}\"}} {}",
                    escape_label(&route.prefix),
                    escape_label(&u.url),
                    u.is_fallback,
                    code
                );
            }
        }

        let _ = writeln!(out, "# HELP aegis_upstream_requests_total Total requests routed to each upstream.");
        let _ = writeln!(out, "# TYPE aegis_upstream_requests_total counter");
        for route in routes {
            for u in route.upstreams.iter().chain(route.fallback.iter()) {
                let _ = writeln!(
                    out,
                    "aegis_upstream_requests_total{{route=\"{}\",upstream=\"{}\",fallback=\"{}\"}} {}",
                    escape_label(&route.prefix),
                    escape_label(&u.url),
                    u.is_fallback,
                    u.total_requests
                );
            }
        }

        let _ = writeln!(out, "# HELP aegis_upstream_errors_total Total errors observed from each upstream.");
        let _ = writeln!(out, "# TYPE aegis_upstream_errors_total counter");
        for route in routes {
            for u in route.upstreams.iter().chain(route.fallback.iter()) {
                let _ = writeln!(
                    out,
                    "aegis_upstream_errors_total{{route=\"{}\",upstream=\"{}\",fallback=\"{}\"}} {}",
                    escape_label(&route.prefix),
                    escape_label(&u.url),
                    u.is_fallback,
                    u.total_errors
                );
            }
        }

        let _ = writeln!(out, "# HELP aegis_request_duration_ms Upstream request duration histogram in milliseconds.");
        let _ = writeln!(out, "# TYPE aegis_request_duration_ms histogram");
        let mut cumulative: u64 = 0;
        for (idx, bound) in HIST_BOUNDS_MS.iter().enumerate() {
            cumulative += self.hist_buckets[idx].load(Ordering::Relaxed);
            let _ = writeln!(out, "aegis_request_duration_ms_bucket{{le=\"{bound}\"}} {cumulative}");
        }
        let count = self.hist_count.load(Ordering::Relaxed).max(cumulative);
        let sum_ms = self.hist_sum_micros.load(Ordering::Relaxed) as f64 / 1000.0;
        let _ = writeln!(out, "aegis_request_duration_ms_bucket{{le=\"+Inf\"}} {count}");
        let _ = writeln!(out, "aegis_request_duration_ms_sum {sum_ms:.3}");
        let _ = writeln!(out, "aegis_request_duration_ms_count {count}");

        out
    }
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

fn percentile(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    let val = sorted[idx.min(sorted.len() - 1)];
    Some((val * 100.0).round() / 100.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_valid_monotonic_prometheus_metrics() {
        let tel = Telemetry::new();
        for lat in [0.4, 2.0, 12.0, 1500.0] {
            tel.record(RequestLogEntry {
                timestamp_ms: 1,
                method: "GET".to_string(),
                path: "/api/v1/ping".to_string(),
                status: 200,
                upstream: "http://upstream-a:9001".to_string(),
                latency_ms: lat,
                rate_limited: false,
                used_fallback: false,
                is_sse: false,
            });
        }
        tel.record(RequestLogEntry {
            timestamp_ms: 2,
            method: "GET".to_string(),
            path: "/api/v1/ping".to_string(),
            status: 429,
            upstream: "rate-limiter".to_string(),
            latency_ms: 0.05,
            rate_limited: true,
            used_fallback: false,
            is_sse: false,
        });

        let routes = vec![RouteStatusSnapshot {
            prefix: "/api/v1".to_string(),
            upstreams: vec![UpstreamSnapshot {
                url: "http://upstream-a:9001".to_string(),
                is_fallback: false,
                healthy: true,
                circuit: CircuitStatus::Closed,
                consecutive_failures: 0,
                total_requests: 4,
                total_errors: 0,
            }],
            fallback: None,
        }];

        let text = tel.render_prometheus(&routes);
        assert!(text.contains("aegis_requests_total 5"));
        assert!(text.contains("aegis_responses_total{status_class=\"2xx\"} 4"));
        assert!(text.contains("aegis_responses_total{status_class=\"429\"} 1"));
        assert!(text.contains("aegis_request_duration_ms_bucket{le=\"0.5\"} 1"));
        assert!(text.contains("aegis_request_duration_ms_bucket{le=\"2.5\"} 2"));
        assert!(text.contains("aegis_request_duration_ms_bucket{le=\"25\"} 3"));
        assert!(text.contains("aegis_request_duration_ms_bucket{le=\"+Inf\"} 4"));
        assert!(text.contains("aegis_request_duration_ms_count 4"));
        assert!(text.contains("aegis_upstream_healthy{route=\"/api/v1\",upstream=\"http://upstream-a:9001\",fallback=\"false\"} 1"));
        assert!(text.contains("aegis_upstream_circuit_state{route=\"/api/v1\",upstream=\"http://upstream-a:9001\",fallback=\"false\"} 0"));
    }
}
