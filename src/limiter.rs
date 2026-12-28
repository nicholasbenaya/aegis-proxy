use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

use serde::Serialize;

use crate::config::RateLimitConfig;

const SHARDS: usize = 16;

struct Bucket {
    req_tokens: f64,
    llm_tokens: f64,
    last_refill: Instant,
}

#[derive(Debug, Clone)]
pub struct RateDecision {
    pub allowed: bool,
    pub remaining_req: u32,
    pub remaining_tokens: u32,
    pub retry_after_secs: u64,
    pub reason: Option<&'static str>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RateBucketSnapshot {
    pub key: String,
    pub remaining_req: u32,
    pub remaining_tokens: u32,
}

pub struct RateLimiter {
    shards: Vec<Mutex<HashMap<String, Bucket>>>,
    requests_per_sec: f64,
    burst: f64,
    tokens_per_min: f64,
    tokens_per_sec: f64,
}

fn shard_index(key: &str) -> usize {
    // Simple FNV-1a 64-bit hash keeps sharding deterministic with zero extra dependencies.
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in key.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    (hash as usize) % SHARDS
}

impl RateLimiter {
    pub fn new(cfg: &RateLimitConfig) -> Self {
        let mut shards = Vec::with_capacity(SHARDS);
        for _ in 0..SHARDS {
            shards.push(Mutex::new(HashMap::new()));
        }
        let tokens_per_min = cfg.tokens_per_min as f64;
        Self {
            shards,
            requests_per_sec: cfg.requests_per_sec,
            burst: cfg.burst as f64,
            tokens_per_min,
            tokens_per_sec: tokens_per_min / 60.0,
        }
    }

    fn refill(&self, bucket: &mut Bucket, now: Instant) {
        let elapsed = now.saturating_duration_since(bucket.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            bucket.req_tokens = (bucket.req_tokens + elapsed * self.requests_per_sec).min(self.burst);
            bucket.llm_tokens =
                (bucket.llm_tokens + elapsed * self.tokens_per_sec).min(self.tokens_per_min);
            bucket.last_refill = now;
        }
    }

    pub fn check(&self, key: &str, token_cost: u32, now: Instant) -> RateDecision {
        let cost = token_cost as f64;
        let idx = shard_index(key);
        let mut map = self.shards[idx].lock().expect("rate limiter shard poisoned");
        let bucket = map.entry(key.to_string()).or_insert_with(|| Bucket {
            req_tokens: self.burst,
            llm_tokens: self.tokens_per_min,
            last_refill: now,
        });

        self.refill(bucket, now);

        if cost > self.tokens_per_min {
            return RateDecision {
                allowed: false,
                remaining_req: bucket.req_tokens.floor().max(0.0) as u32,
                remaining_tokens: bucket.llm_tokens.floor().max(0.0) as u32,
                retry_after_secs: 60,
                reason: Some("token_budget"),
            };
        }

        if bucket.req_tokens < 1.0 {
            let deficit = 1.0 - bucket.req_tokens;
            let retry = (deficit / self.requests_per_sec).ceil().max(1.0) as u64;
            return RateDecision {
                allowed: false,
                remaining_req: 0,
                remaining_tokens: bucket.llm_tokens.floor().max(0.0) as u32,
                retry_after_secs: retry,
                reason: Some("request_rate"),
            };
        }

        if bucket.llm_tokens < cost {
            let deficit = cost - bucket.llm_tokens;
            let retry = (deficit / self.tokens_per_sec).ceil().max(1.0) as u64;
            return RateDecision {
                allowed: false,
                remaining_req: bucket.req_tokens.floor().max(0.0) as u32,
                remaining_tokens: bucket.llm_tokens.floor().max(0.0) as u32,
                retry_after_secs: retry,
                reason: Some("token_budget"),
            };
        }

        bucket.req_tokens -= 1.0;
        bucket.llm_tokens -= cost;

        RateDecision {
            allowed: true,
            remaining_req: bucket.req_tokens.floor().max(0.0) as u32,
            remaining_tokens: bucket.llm_tokens.floor().max(0.0) as u32,
            retry_after_secs: 0,
            reason: None,
        }
    }

    pub fn snapshot(&self, now: Instant) -> Vec<RateBucketSnapshot> {
        let mut items = Vec::new();
        for shard in &self.shards {
            let mut map = shard.lock().expect("rate limiter shard poisoned");
            for (key, bucket) in map.iter_mut() {
                self.refill(bucket, now);
                items.push(RateBucketSnapshot {
                    key: key.clone(),
                    remaining_req: bucket.req_tokens.floor().max(0.0) as u32,
                    remaining_tokens: bucket.llm_tokens.floor().max(0.0) as u32,
                });
            }
        }
        items.sort_by(|a, b| a.key.cmp(&b.key));
        items.truncate(20);
        items
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn cfg(rps: f64, burst: u32, tokens_per_min: u32) -> RateLimitConfig {
        RateLimitConfig {
            requests_per_sec: rps,
            burst,
            tokens_per_min,
        }
    }

    #[test]
    fn burst_limit_denies_and_refill_restores() {
        let limiter = RateLimiter::new(&cfg(2.0, 2, 100));
        let t0 = Instant::now();

        assert!(limiter.check("k1", 1, t0).allowed);
        assert!(limiter.check("k1", 1, t0).allowed);

        let denied = limiter.check("k1", 1, t0);
        assert!(!denied.allowed);
        assert_eq!(denied.reason, Some("request_rate"));
        assert!(denied.retry_after_secs >= 1);

        let later = t0 + Duration::from_millis(600);
        let recovered = limiter.check("k1", 1, later);
        assert!(recovered.allowed);
    }

    #[test]
    fn token_budget_denies_without_consuming_request_quota() {
        let limiter = RateLimiter::new(&cfg(10.0, 10, 50));
        let t0 = Instant::now();

        assert!(limiter.check("k1", 30, t0).allowed);

        let denied = limiter.check("k1", 30, t0);
        assert!(!denied.allowed);
        assert_eq!(denied.reason, Some("token_budget"));
        assert_eq!(denied.remaining_req, 9);
        assert_eq!(denied.remaining_tokens, 20);
    }

    #[test]
    fn keys_are_isolated() {
        let limiter = RateLimiter::new(&cfg(1.0, 1, 100));
        let t0 = Instant::now();

        assert!(limiter.check("alice", 1, t0).allowed);
        assert!(!limiter.check("alice", 1, t0).allowed);
        assert!(limiter.check("bob", 1, t0).allowed);
    }
}
