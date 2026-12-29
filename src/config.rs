use std::fs;
use std::net::SocketAddr;

use hyper::Uri;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Deserialize)]
pub struct ProxyConfig {
    pub listen_addr: String,
    #[serde(default)]
    pub rate_limit: RateLimitConfig,
    #[serde(default)]
    pub circuit_breaker: CircuitBreakerConfig,
    #[serde(default)]
    pub health_check: HealthCheckConfig,
    #[serde(default)]
    pub limits: LimitsConfig,
    pub routes: Vec<RouteConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct RateLimitConfig {
    pub requests_per_sec: f64,
    pub burst: u32,
    pub tokens_per_min: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            requests_per_sec: 10.0,
            burst: 12,
            tokens_per_min: 600,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct CircuitBreakerConfig {
    pub failure_threshold: u32,
    pub cooldown_secs: u64,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 3,
            cooldown_secs: 12,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct HealthCheckConfig {
    pub interval_secs: u64,
    pub timeout_ms: u64,
    pub path: String,
}

impl Default for HealthCheckConfig {
    fn default() -> Self {
        Self {
            interval_secs: 5,
            timeout_ms: 1500,
            path: "/health".to_string(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct LimitsConfig {
    pub max_body_bytes: usize,
    pub upstream_timeout_ms: u64,
    pub max_connections: usize,
    pub max_api_key_bytes: usize,
}

impl Default for LimitsConfig {
    fn default() -> Self {
        Self {
            max_body_bytes: 10 * 1024 * 1024,
            upstream_timeout_ms: 15_000,
            max_connections: 4_096,
            max_api_key_bytes: 256,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct RouteConfig {
    pub prefix: String,
    pub upstreams: Vec<String>,
    #[serde(default)]
    pub fallback_upstream: Option<String>,
}

fn validate_upstream_uri(upstream: &str) -> Result<(), String> {
    let uri: Uri = upstream
        .parse()
        .map_err(|e| format!("invalid upstream URI '{upstream}': {e}"))?;
    let scheme = uri.scheme_str().unwrap_or("");
    if scheme != "http" {
        return Err(format!(
            "upstream URI '{upstream}' must use http scheme (TLS upstreams are not enabled)"
        ));
    }
    if uri.authority().is_none() {
        return Err(format!("upstream URI '{upstream}' must include a host"));
    }
    if uri.path_and_query().and_then(|pq| pq.query()).is_some() {
        return Err(format!(
            "upstream URI '{upstream}' must not include a query string"
        ));
    }
    Ok(())
}

impl ProxyConfig {
    pub fn from_file(path: &str) -> Result<Self, String> {
        let raw = fs::read_to_string(path)
            .map_err(|e| format!("failed to read config '{path}': {e}"))?;
        let config: Self = toml::from_str(&raw)
            .map_err(|e| format!("failed to parse config '{path}': {e}"))?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.listen_addr.parse::<SocketAddr>().is_err() {
            return Err(format!("invalid listen_addr '{}'", self.listen_addr));
        }

        if !self.rate_limit.requests_per_sec.is_finite()
            || self.rate_limit.requests_per_sec <= 0.0
        {
            return Err("rate_limit.requests_per_sec must be > 0".to_string());
        }
        if self.rate_limit.burst == 0 {
            return Err("rate_limit.burst must be > 0".to_string());
        }
        if self.rate_limit.tokens_per_min == 0 {
            return Err("rate_limit.tokens_per_min must be > 0".to_string());
        }

        if self.circuit_breaker.failure_threshold == 0 {
            return Err("circuit_breaker.failure_threshold must be > 0".to_string());
        }
        if self.circuit_breaker.cooldown_secs == 0 {
            return Err("circuit_breaker.cooldown_secs must be > 0".to_string());
        }

        if self.health_check.interval_secs == 0 {
            return Err("health_check.interval_secs must be > 0".to_string());
        }
        if self.health_check.timeout_ms == 0 {
            return Err("health_check.timeout_ms must be > 0".to_string());
        }
        if self.health_check.path.is_empty() || !self.health_check.path.starts_with('/') {
            return Err("health_check.path must be non-empty and start with '/'".to_string());
        }

        if self.limits.max_body_bytes == 0 {
            return Err("limits.max_body_bytes must be > 0".to_string());
        }
        if self.limits.upstream_timeout_ms == 0 {
            return Err("limits.upstream_timeout_ms must be > 0".to_string());
        }
        if self.limits.max_connections == 0 {
            return Err("limits.max_connections must be > 0".to_string());
        }
        if self.limits.max_api_key_bytes == 0 {
            return Err("limits.max_api_key_bytes must be > 0".to_string());
        }

        if self.routes.is_empty() {
            return Err("config must define at least one [[routes]] entry".to_string());
        }

        for (i, route) in self.routes.iter().enumerate() {
            if route.prefix.is_empty() || !route.prefix.starts_with('/') {
                return Err(format!(
                    "routes[{i}].prefix '{}' must be non-empty and start with '/'",
                    route.prefix
                ));
            }
            if route.upstreams.is_empty() {
                return Err(format!(
                    "routes[{i}] ('{}') must have at least one upstream",
                    route.prefix
                ));
            }
            for upstream in &route.upstreams {
                validate_upstream_uri(upstream)?;
            }
            if let Some(fallback) = &route.fallback_upstream {
                validate_upstream_uri(fallback)?;
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_config_with_defaults() {
        let raw = r#"
listen_addr = "127.0.0.1:8080"

[[routes]]
prefix = "/api/v1"
upstreams = ["http://127.0.0.1:9001", "http://127.0.0.1:9002"]
"#;
        let cfg: ProxyConfig = toml::from_str(raw).expect("valid toml");
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.routes.len(), 1);
        assert_eq!(cfg.routes[0].upstreams.len(), 2);
        assert!(cfg.routes[0].fallback_upstream.is_none());
        assert_eq!(cfg.rate_limit.burst, 12);
        assert_eq!(cfg.circuit_breaker.failure_threshold, 3);
        assert_eq!(cfg.health_check.path, "/health");
    }

    #[test]
    fn rejects_empty_upstreams() {
        let cfg = ProxyConfig {
            listen_addr: "127.0.0.1:8080".to_string(),
            rate_limit: RateLimitConfig::default(),
            circuit_breaker: CircuitBreakerConfig::default(),
            health_check: HealthCheckConfig::default(),
            limits: LimitsConfig::default(),
            routes: vec![RouteConfig {
                prefix: "/api".to_string(),
                upstreams: vec![],
                fallback_upstream: None,
            }],
        };
        let err = cfg.validate().unwrap_err();
        assert!(err.contains("at least one upstream"));
    }

    #[test]
    fn rejects_bad_prefix() {
        let cfg = ProxyConfig {
            listen_addr: "127.0.0.1:8080".to_string(),
            rate_limit: RateLimitConfig::default(),
            circuit_breaker: CircuitBreakerConfig::default(),
            health_check: HealthCheckConfig::default(),
            limits: LimitsConfig::default(),
            routes: vec![RouteConfig {
                prefix: "api/v1".to_string(),
                upstreams: vec!["http://127.0.0.1:9001".to_string()],
                fallback_upstream: None,
            }],
        };
        let err = cfg.validate().unwrap_err();
        assert!(err.contains("start with '/'"));
    }

    #[test]
    fn rejects_invalid_upstream_uri() {
        let cfg = ProxyConfig {
            listen_addr: "127.0.0.1:8080".to_string(),
            rate_limit: RateLimitConfig::default(),
            circuit_breaker: CircuitBreakerConfig::default(),
            health_check: HealthCheckConfig::default(),
            limits: LimitsConfig::default(),
            routes: vec![RouteConfig {
                prefix: "/api".to_string(),
                upstreams: vec!["ftp://127.0.0.1:21".to_string()],
                fallback_upstream: None,
            }],
        };
        let err = cfg.validate().unwrap_err();
        assert!(err.contains("http scheme"));
    }

    #[test]
    fn rejects_https_and_query_upstream_uris() {
        let mut cfg = ProxyConfig {
            listen_addr: "127.0.0.1:8080".to_string(),
            rate_limit: RateLimitConfig::default(),
            circuit_breaker: CircuitBreakerConfig::default(),
            health_check: HealthCheckConfig::default(),
            limits: LimitsConfig::default(),
            routes: vec![RouteConfig {
                prefix: "/api".to_string(),
                upstreams: vec!["https://api.example.com".to_string()],
                fallback_upstream: None,
            }],
        };
        assert!(cfg.validate().unwrap_err().contains("http scheme"));

        cfg.routes[0].upstreams = vec!["http://127.0.0.1:9001/base?bad=1".to_string()];
        assert!(cfg.validate().unwrap_err().contains("query string"));
    }

    #[test]
    fn rejects_invalid_fallback_and_limits() {
        let mut cfg = ProxyConfig {
            listen_addr: "127.0.0.1:8080".to_string(),
            rate_limit: RateLimitConfig {
                requests_per_sec: 0.0,
                burst: 5,
                tokens_per_min: 100,
            },
            circuit_breaker: CircuitBreakerConfig::default(),
            health_check: HealthCheckConfig::default(),
            limits: LimitsConfig::default(),
            routes: vec![RouteConfig {
                prefix: "/api".to_string(),
                upstreams: vec!["http://127.0.0.1:9001".to_string()],
                fallback_upstream: None,
            }],
        };
        assert!(cfg.validate().unwrap_err().contains("requests_per_sec"));

        cfg.rate_limit = RateLimitConfig::default();
        cfg.circuit_breaker.failure_threshold = 0;
        assert!(cfg.validate().unwrap_err().contains("failure_threshold"));

        cfg.circuit_breaker = CircuitBreakerConfig::default();
        cfg.health_check.path = "health".to_string();
        assert!(cfg.validate().unwrap_err().contains("health_check.path"));

        cfg.health_check = HealthCheckConfig::default();
        cfg.limits.max_body_bytes = 0;
        assert!(cfg.validate().unwrap_err().contains("max_body_bytes"));

        cfg.limits = LimitsConfig::default();
        cfg.routes[0].fallback_upstream = Some("ftp://bad".to_string());
        assert!(cfg.validate().unwrap_err().contains("http scheme"));
    }

    #[test]
    fn repository_configs_parse_and_validate_cleanly() {
        for path in ["config.toml", "config.local.toml", "benchmarks/config.bench.toml"] {
            let cfg = ProxyConfig::from_file(path).unwrap_or_else(|e| panic!("{path}: {e}"));
            assert!(!cfg.routes.is_empty());
        }
    }
}
