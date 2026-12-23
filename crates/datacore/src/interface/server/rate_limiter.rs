// Token-bucket rate limiter (global, per-IP, and bytes).

use std::collections::HashMap;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl TokenBucket {
    pub fn try_consume(&mut self, tokens: f64) -> bool {
        self.refill();
        if self.tokens >= tokens {
            self.tokens -= tokens;
            true
        } else {
            false
        }
    }
    pub fn can_consume(&mut self, amount: f64) -> bool {
        self.refill();
        self.tokens >= amount
    }
    pub fn refill(&mut self) {
        let now = now_ms();
        let elapsed = (now - self.last_refill).max(0) as f64 / 1000.0;
        self.tokens = (self.tokens + elapsed * self.refill_rate).min(self.max_tokens);
        self.last_refill = now;
    }
}

impl RateLimiter {
    pub fn allow_request(&mut self, client_ip: String) -> bool {
        self.stats.total_requests += 1;
        let global_ok = self.global_bucket.try_consume(1.0);
        let ip_ok = self.consume_per_ip(client_ip);
        if global_ok && ip_ok {
            true
        } else {
            self.stats.throttled_requests += 1;
            false
        }
    }
    pub fn allow_request_with_bytes(&mut self, client_ip: String, bytes: i64) -> bool {
        if !self.allow_request(client_ip.clone()) {
            return false;
        }
        self.allow_bytes(client_ip, bytes)
    }
    pub fn consume_per_ip(&mut self, client_ip: String) -> bool {
        let rate = self.config.per_ip_max_requests_per_second.max(1) as f64;
        let max = rate * self.config.burst_multiplier.max(1.0);
        let bucket = self
            .per_ip_buckets
            .entry(client_ip)
            .or_insert_with(|| new_token_bucket(max, rate));
        bucket.try_consume(1.0)
    }
    pub fn can_consume_per_ip(&mut self, client_ip: String) -> bool {
        let rate = self.config.per_ip_max_requests_per_second.max(1) as f64;
        let max = rate * self.config.burst_multiplier.max(1.0);
        let bucket = self
            .per_ip_buckets
            .entry(client_ip)
            .or_insert_with(|| new_token_bucket(max, rate));
        bucket.can_consume(1.0)
    }
    pub fn allow_bytes(&mut self, _client_ip: String, bytes: i64) -> bool {
        if bytes <= 0 {
            return true;
        }
        if self.global_bytes_bucket.try_consume(bytes as f64) {
            true
        } else {
            self.stats.throttled_bytes += 1;
            false
        }
    }
    pub fn get_stats(&mut self) -> RateLimiterStats {
        self.stats.clone()
    }
    pub fn cleanup_stale_buckets(&mut self, max_age_ms: i64) -> isize {
        let now = now_ms();
        let before = self.per_ip_buckets.len();
        self.per_ip_buckets
            .retain(|_, b| now - b.last_refill <= max_age_ms);
        (before - self.per_ip_buckets.len()) as isize
    }
}

#[derive(Clone, Debug)]
pub struct RateLimiterConfig {
    pub max_requests_per_second: isize,
    pub max_bytes_per_second: i64,
    pub per_ip_max_requests_per_second: isize,
    pub per_ip_max_connections: isize,
    pub burst_multiplier: f64,
    pub window_size_ms: i64,
}

#[derive(Clone, Debug)]
pub struct TokenBucket {
    pub tokens: f64,
    pub max_tokens: f64,
    pub refill_rate: f64,
    pub last_refill: i64,
}

#[derive(Clone, Debug, Default)]
pub struct RateLimiterStats {
    pub total_requests: i64,
    pub throttled_requests: i64,
    pub throttled_bytes: i64,
}

pub struct RateLimiter {
    pub mtx: std::sync::Mutex<()>,
    pub config: RateLimiterConfig,
    pub global_bucket: TokenBucket,
    pub per_ip_buckets: HashMap<String, TokenBucket>,
    pub global_bytes_bucket: TokenBucket,
    pub stats: RateLimiterStats,
}

pub fn new_token_bucket(max_tokens: f64, refill_rate: f64) -> TokenBucket {
    TokenBucket {
        tokens: max_tokens,
        max_tokens,
        refill_rate,
        last_refill: now_ms(),
    }
}

pub fn new_rate_limiter(config: RateLimiterConfig) -> Box<RateLimiter> {
    let burst = if config.burst_multiplier > 0.0 {
        config.burst_multiplier
    } else {
        1.0
    };
    let req_rate = config.max_requests_per_second.max(1) as f64;
    let byte_rate = config.max_bytes_per_second.max(1) as f64;
    Box::new(RateLimiter {
        mtx: std::sync::Mutex::new(()),
        config,
        global_bucket: new_token_bucket(req_rate * burst, req_rate),
        per_ip_buckets: HashMap::new(),
        global_bytes_bucket: new_token_bucket(byte_rate * burst, byte_rate),
        stats: RateLimiterStats::default(),
    })
}
