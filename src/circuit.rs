use std::sync::Mutex;
use std::time::{Duration, Instant};

use hyper::header::HeaderValue;
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CircuitStatus {
    Closed,
    Open,
    HalfOpen,
}

enum CircuitState {
    Closed,
    Open { opened_at: Instant },
    HalfOpen { probe_in_flight: bool },
}

struct Inner {
    healthy: bool,
    state: CircuitState,
    consecutive_failures: u32,
    total_requests: u64,
    total_errors: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct UpstreamSnapshot {
    pub url: String,
    pub is_fallback: bool,
    pub healthy: bool,
    pub circuit: CircuitStatus,
    pub consecutive_failures: u32,
    pub total_requests: u64,
    pub total_errors: u64,
}

pub struct UpstreamCircuit {
    pub url: String,
    pub header_val: HeaderValue,
    pub is_fallback: bool,
    failure_threshold: u32,
    cooldown: Duration,
    inner: Mutex<Inner>,
}

impl UpstreamCircuit {
    pub fn new(url: String, is_fallback: bool, failure_threshold: u32, cooldown: Duration) -> Self {
        let header_val = HeaderValue::from_str(&url).expect("validated upstream URI");
        Self {
            url,
            header_val,
            is_fallback,
            failure_threshold,
            cooldown,
            inner: Mutex::new(Inner {
                healthy: true,
                state: CircuitState::Closed,
                consecutive_failures: 0,
                total_requests: 0,
                total_errors: 0,
            }),
        }
    }

    pub fn is_routable(&self, now: Instant) -> bool {
        let mut inner = self.inner.lock().expect("circuit mutex poisoned");
        if !inner.healthy {
            return false;
        }
        match &mut inner.state {
            CircuitState::Closed => true,
            CircuitState::HalfOpen { probe_in_flight } => {
                if *probe_in_flight {
                    false
                } else {
                    *probe_in_flight = true;
                    true
                }
            }
            CircuitState::Open { opened_at } => {
                if now.saturating_duration_since(*opened_at) >= self.cooldown {
                    inner.state = CircuitState::HalfOpen {
                        probe_in_flight: true,
                    };
                    true
                } else {
                    false
                }
            }
        }
    }

    pub fn cancel_probe_if_pending(&self) {
        let mut inner = self.inner.lock().expect("circuit mutex poisoned");
        if let CircuitState::HalfOpen { probe_in_flight } = &mut inner.state {
            *probe_in_flight = false;
        }
    }

    pub fn record_success(&self) {
        let mut inner = self.inner.lock().expect("circuit mutex poisoned");
        inner.total_requests += 1;
        inner.consecutive_failures = 0;
        inner.state = CircuitState::Closed;
    }

    pub fn record_failure(&self, now: Instant) {
        let mut inner = self.inner.lock().expect("circuit mutex poisoned");
        inner.total_requests += 1;
        inner.total_errors += 1;
        inner.consecutive_failures += 1;

        match inner.state {
            CircuitState::HalfOpen { .. } => {
                inner.state = CircuitState::Open { opened_at: now };
            }
            CircuitState::Closed if inner.consecutive_failures >= self.failure_threshold => {
                inner.state = CircuitState::Open { opened_at: now };
            }
            _ => {}
        }
    }

    pub fn set_health(&self, healthy: bool) {
        let mut inner = self.inner.lock().expect("circuit mutex poisoned");
        inner.healthy = healthy;
    }

    pub fn snapshot(&self, now: Instant) -> UpstreamSnapshot {
        let inner = self.inner.lock().expect("circuit mutex poisoned");
        let circuit = match inner.state {
            CircuitState::Closed => CircuitStatus::Closed,
            CircuitState::HalfOpen { .. } => CircuitStatus::HalfOpen,
            CircuitState::Open { opened_at } => {
                if now.saturating_duration_since(opened_at) >= self.cooldown {
                    CircuitStatus::HalfOpen
                } else {
                    CircuitStatus::Open
                }
            }
        };
        UpstreamSnapshot {
            url: self.url.clone(),
            is_fallback: self.is_fallback,
            healthy: inner.healthy,
            circuit,
            consecutive_failures: inner.consecutive_failures,
            total_requests: inner.total_requests,
            total_errors: inner.total_errors,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trips_open_recovers_via_half_open_and_closes() {
        let cb = UpstreamCircuit::new("http://up:9001".to_string(), false, 3, Duration::from_secs(1));
        let t0 = Instant::now();

        assert!(cb.is_routable(t0));
        cb.record_failure(t0);
        cb.record_failure(t0);
        assert!(cb.is_routable(t0));

        cb.record_failure(t0);
        assert_eq!(cb.snapshot(t0).circuit, CircuitStatus::Open);
        assert!(!cb.is_routable(t0 + Duration::from_millis(500)));

        let t_probe = t0 + Duration::from_secs(2);
        assert_eq!(cb.snapshot(t_probe).circuit, CircuitStatus::HalfOpen);
        assert!(cb.is_routable(t_probe));

        cb.record_success();
        let snap = cb.snapshot(t_probe);
        assert_eq!(snap.circuit, CircuitStatus::Closed);
        assert_eq!(snap.consecutive_failures, 0);
    }

    #[test]
    fn reopens_on_half_open_failure() {
        let cb = UpstreamCircuit::new("http://up:9001".to_string(), false, 1, Duration::from_secs(1));
        let t0 = Instant::now();

        cb.record_failure(t0);
        assert!(!cb.is_routable(t0));

        let t_probe = t0 + Duration::from_secs(2);
        assert!(cb.is_routable(t_probe));
        cb.record_failure(t_probe);
        assert_eq!(cb.snapshot(t_probe).circuit, CircuitStatus::Open);
        assert!(!cb.is_routable(t_probe));
    }

    #[test]
    fn half_open_gates_single_probe_and_recovers_if_cancelled() {
        let cb = UpstreamCircuit::new("http://up:9001".to_string(), false, 1, Duration::from_secs(1));
        let t0 = Instant::now();

        cb.record_failure(t0);
        let t_probe = t0 + Duration::from_secs(2);
        assert!(cb.is_routable(t_probe));
        assert!(!cb.is_routable(t_probe));

        cb.cancel_probe_if_pending();
        assert!(cb.is_routable(t_probe));
        assert!(!cb.is_routable(t_probe));

        cb.record_success();
        assert!(cb.is_routable(t_probe));
    }
}
