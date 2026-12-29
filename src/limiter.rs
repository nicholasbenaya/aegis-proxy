use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::config::RateLimitConfig;

const SHARDS: usize = 16;
const DEFAULT_MAX_KEYS_PER_SHARD: usize = 4_096;
const DEFAULT_IDLE_TTL: Duration = Duration::from_secs(300);
const MAX_SNAPSHOT_BUCKETS: usize = 20;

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
    max_keys_per_shard: usize,
    idle_ttl: Duration,
}

fn fnv1a_64(key: &str) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in key.as_bytes() {
        hash ^= *byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn shard_index(key: &str) -> usize {
    (fnv1a_64(key) as usize) % SHARDS
}

pub fn redact_key(key: &str) -> String {
    let tag = fnv1a_64(key) & 0xFF_FFFF;
    let char_count = key.chars().count();
    if char_count >= 6 {
        let prefix: String = key.chars().take(2).collect();
        format!("{prefix}***#{tag:06x}")
    } else {
        format!("***#{tag:06x}")
    }
}

impl RateLimiter {
    pub fn new(cfg: &RateLimitConfig) -> Self {
        Self::with_capacity_and_ttl(cfg, DEFAULT_MAX_KEYS_PER_SHARD, DEFAULT_IDLE_TTL)
    }

    pub fn with_capacity_and_ttl(
        cfg: &RateLimitConfig,
        max_keys_per_shard: usize,
        idle_ttl: Duration,
    ) -> Self {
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
            max_keys_per_shard: max_keys_per_shard.max(1),
            idle_ttl,
        }
    }

    fn peek_tokens(&self, bucket: &Bucket, now: Instant) -> (f64, f64) {
        let elapsed = now.saturating_duration_since(bucket.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            let req = (bucket.req_tokens + elapsed * self.requests_per_sec).min(self.burst);
            let llm = (bucket.llm_tokens + elapsed * self.tokens_per_sec).min(self.tokens_per_min);
            (req, llm)
        } else {
            (bucket.req_tokens, bucket.llm_tokens)
        }
    }

    fn refill(&self, bucket: &mut Bucket, now: Instant) {
        let (req, llm) = self.peek_tokens(bucket, now);
        bucket.req_tokens = req;
        bucket.llm_tokens = llm;
        bucket.last_refill = now;
    }

    pub fn check(&self, key: &str, token_cost: u32, now: Instant) -> RateDecision {
        let cost = token_cost as f64;
        let idx = shard_index(key);
        let mut map = self.shards[idx].lock().expect("rate limiter shard poisoned");

        if map.len() >= self.max_keys_per_shard && !map.contains_key(key) {
            let ttl = self.idle_ttl;
            map.retain(|_, b| now.saturating_duration_since(b.last_refill) < ttl);
            if map.len() >= self.max_keys_per_shard {
                if let Some(oldest_key) = map
                    .iter()
                    .min_by_key(|(_, b)| b.last_refill)
                    .map(|(k, _)| k.clone())
                {
                    map.remove(&oldest_key);
                }
            }
        }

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
        let ttl = self.idle_ttl;
        let mut candidates: Vec<(Instant, RateBucketSnapshot)> =
            Vec::with_capacity(SHARDS * MAX_SNAPSHOT_BUCKETS);

        for shard in &self.shards {
            let mut map = shard.lock().expect("rate limiter shard poisoned");
            map.retain(|_, b| now.saturating_duration_since(b.last_refill) < ttl);

            let mut shard_top: Vec<(Instant, &str, u32, u32)> =
                Vec::with_capacity(map.len().min(MAX_SNAPSHOT_BUCKETS + 1));
            for (key, bucket) in map.iter() {
                let (req_tok, llm_tok) = self.peek_tokens(bucket, now);
                let rem_req = req_tok.floor().max(0.0) as u32;
                let rem_tok = llm_tok.floor().max(0.0) as u32;
                if shard_top.len() < MAX_SNAPSHOT_BUCKETS {
                    shard_top.push((bucket.last_refill, key.as_str(), rem_req, rem_tok));
                } else if let Some((min_idx, min_item)) = shard_top
                    .iter()
                    .enumerate()
                    .min_by_key(|(_, item)| item.0)
                {
                    if bucket.last_refill > min_item.0 {
                        shard_top[min_idx] = (bucket.last_refill, key.as_str(), rem_req, rem_tok);
                    }
                }
            }

            for (last_refill, raw_key, remaining_req, remaining_tokens) in shard_top {
                candidates.push((
                    last_refill,
                    RateBucketSnapshot {
                        key: redact_key(raw_key),
                        remaining_req,
                        remaining_tokens,
                    },
                ));
            }
        }

        candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.key.cmp(&b.1.key)));
        candidates.truncate(MAX_SNAPSHOT_BUCKETS);
        candidates.into_iter().map(|(_, snap)| snap).collect()
    }

    #[cfg(test)]
    fn total_tracked_keys(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.lock().expect("shard").len())
            .sum()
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

    #[test]
    fn evicts_expired_and_caps_high_cardinality_keys_while_redacting_snapshot() {
        let limiter =
            RateLimiter::with_capacity_and_ttl(&cfg(10.0, 10, 100), 2, Duration::from_secs(5));
        let t0 = Instant::now();

        for i in 0..200 {
            let secret = format!("sk-live-secret-key-{i:04}");
            let _ = limiter.check(&secret, 1, t0 + Duration::from_millis(i));
        }

        assert!(limiter.total_tracked_keys() <= SHARDS * 2);

        let snap = limiter.snapshot(t0 + Duration::from_secs(1));
        assert!(!snap.is_empty());
        assert!(snap.len() <= MAX_SNAPSHOT_BUCKETS);
        for b in &snap {
            assert!(!b.key.contains("sk-live-secret-key"));
            assert!(b.key.contains("***#"));
        }

        // Polling snapshot must not refresh last_refill, so TTL expiry still reclaims all idle keys.
        let after_ttl = limiter.snapshot(t0 + Duration::from_secs(10));
        assert!(after_ttl.is_empty());
        assert_eq!(limiter.total_tracked_keys(), 0);
    }
}
