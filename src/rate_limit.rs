use once_cell::sync::Lazy;
use ahash::AHashMap;
use parking_lot::Mutex;
use std::time::{Duration, Instant};
use std::sync::Arc;

struct Entry {
    count: u32,
    window_start: Instant,
}

const NUM_SHARDS: usize = 64;

pub struct RateLimiter {
    shards: Box<[Mutex<AHashMap<String, Entry>>]>,
    window: Duration,
    max_keys_per_shard: usize,
    hasher: ahash::RandomState,
}

impl RateLimiter {
    pub fn new(window_secs: u64) -> Self {
        let mut shards = Vec::with_capacity(NUM_SHARDS);
        for _ in 0..NUM_SHARDS {
            shards.push(Mutex::new(AHashMap::with_capacity(256)));
        }
        Self {
            shards: shards.into_boxed_slice(),
            window: Duration::from_secs(window_secs),
            max_keys_per_shard: 2_000,
            hasher: ahash::RandomState::new(),
        }
    }

    #[inline]
    fn shard_index(&self, key: &str) -> usize {
        (self.hasher.hash_one(key) as usize) & (NUM_SHARDS - 1)
    }

    /// Has `key` used up `limit` in the current window? Does not count anything.
    pub fn is_exhausted(&self, key: &str, limit: u32) -> bool {
        let map = self.shards[self.shard_index(key)].lock();
        map.get(key).is_some_and(|e| e.window_start.elapsed() < self.window && e.count >= limit)
    }

    /// Returns true if allowed, false if rate-limited.
    pub fn check_and_increment(&self, key: &str, limit: u32) -> bool {
        let now = Instant::now();
        let idx = self.shard_index(key);
        let mut map = self.shards[idx].lock();

        // Fast-path: key already exists (zero heap allocation!)
        if let Some(entry) = map.get_mut(key) {
            if now.duration_since(entry.window_start) >= self.window {
                entry.count = 1;
                entry.window_start = now;
                return true;
            }

            if entry.count >= limit {
                return false;
            }
            entry.count += 1;
            return true;
        }

        // Slow-path: key does not exist yet. Evict expired entries if nearing capacity
        if map.len() >= self.max_keys_per_shard {
            let window = self.window;
            map.retain(|_, e| now.duration_since(e.window_start) < window);
            // Still full: forget a key with the fewest uses, so that a flood of new keys does not
            // wipe out the counters that are about to block somebody.
            if map.len() >= self.max_keys_per_shard
                && let Some(least) = map.iter().min_by_key(|(_, e)| e.count).map(|(k, _)| k.clone()) {
                    map.remove(&least);
                }
        }

        map.insert(
            key.to_string(),
            Entry {
                count: 1,
                window_start: now,
            },
        );
        true
    }
}

/// `RATE_LIMIT_REDIS=true`: all replicas count together, in Redis.
pub static SHARED: Lazy<bool> = Lazy::new(|| {
    let on = |name: &str| std::env::var(name).unwrap_or_default().trim().to_string();
    matches!(on("RATE_LIMIT_REDIS").to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on") && !on("REDIS_HOST").is_empty()
});
/// Until when (unix ms) Redis is left alone after it did not answer.
static AWAY_UNTIL: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

impl RateLimiter {
    /// [`Self::check_and_increment`], counted across replicas with `RATE_LIMIT_REDIS`.
    pub async fn allow(&self, key: &str, limit: u32) -> bool {
        match self.shared_count(key, true).await {
            Some(count) => count <= u64::from(limit),
            None => self.check_and_increment(key, limit),
        }
    }

    /// [`Self::is_exhausted`], counted across replicas with `RATE_LIMIT_REDIS`.
    pub async fn exhausted(&self, key: &str, limit: u32) -> bool {
        match self.shared_count(key, false).await {
            Some(count) => count >= u64::from(limit),
            None => self.is_exhausted(key, limit),
        }
    }

    /// Uses of `key` in this window. `None`: count here, because Redis is not used or not answering.
    async fn shared_count(&self, key: &str, add: bool) -> Option<u64> {
        use std::sync::atomic::Ordering;
        let now = chrono::Utc::now().timestamp_millis();
        if !*SHARED || AWAY_UNTIL.load(Ordering::Relaxed) > now {
            return None;
        }
        let window = self.window.as_secs().max(1);
        let name = format!("flx:rl:{}:{}:{}", window, key, now as u64 / 1000 / window);
        let ask = async {
            let mut conn = crate::database::redis::get_connection().await?;
            let count: u64 = if add {
                let (count,): (u64,) = redis::pipe().atomic().incr(&name, 1).expire(&name, window as i64 + 5).ignore().query_async(&mut conn).await?;
                count
            } else {
                redis::cmd("GET").arg(&name).query_async::<Option<u64>>(&mut conn).await?.unwrap_or(0)
            };
            Ok::<u64, anyhow::Error>(count)
        };
        let error = match tokio::time::timeout(Duration::from_millis(250), ask).await {
            Ok(Ok(count)) => return Some(count),
            Ok(Err(e)) => e.to_string(),
            Err(_) => "no answer".to_string(),
        };
        AWAY_UNTIL.store(now + 2000, Ordering::Relaxed);
        crate::log::log_output("WARN", "RATE-LIMIT", "redis", format!("{}; this process counts on its own", error), true);
        None
    }
}

pub static RL_WINDOW_LOGIN: Lazy<RateLimiter> = Lazy::new(|| RateLimiter::new(60));
pub static RL_WINDOW_MUTATE: Lazy<RateLimiter> = Lazy::new(|| RateLimiter::new(1));
pub static RL_WINDOW_GET: Lazy<RateLimiter> = Lazy::new(|| RateLimiter::new(1));
// Window used for login failure tracking (e.g., 5 minutes)
pub static RL_WINDOW_LOGIN_FAIL: Lazy<RateLimiter> = Lazy::new(|| RateLimiter::new(300));
// Dedicated 1-minute window for GxP electronic signature password verification
// (`POST /auth/verify-password`), completely isolated from `RL_WINDOW_LOGIN`.
pub static RL_WINDOW_VERIFY_PASSWORD: Lazy<RateLimiter> = Lazy::new(|| RateLimiter::new(60));

// ----------------------------------------------------------------------------
// Rate limit key prefix cache
// ----------------------------------------------------------------------------

#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub enum RateOp { Get, Post, Put, Patch, Delete, Trace, Import }

impl RateOp { #[inline] fn as_str(self) -> &'static str { match self { RateOp::Get=>"get", RateOp::Post=>"post", RateOp::Put=>"put", RateOp::Patch=>"patch", RateOp::Delete=>"delete", RateOp::Trace=>"trace", RateOp::Import=>"import"} } }

// NOTE: there used to be a process-wide DashMap memoizing `op:route:` prefixes,
// keyed by the raw first path segment of every request (404s included). A path
// scanner could grow it without bound. Two `push_str`s are cheaper than a map
// lookup anyway, so the prefix is now built inline.
pub fn prefix(op: RateOp, route: &str) -> Arc<String> {
    let op_s = op.as_str();
    let mut base = String::with_capacity(op_s.len() + route.len() + 2);
    base.push_str(op_s);
    base.push(':');
    if !route.is_empty() {
        base.push_str(route);
        base.push(':');
    }
    Arc::new(base)
}

#[inline]
pub fn build_key(op: RateOp, route: &str, suffix: &str) -> String {
    let p = prefix(op, route);
    let mut s = String::with_capacity(p.len() + suffix.len());
    s.push_str(&p);
    s.push_str(suffix);
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::Duration;

    // --- RateLimiter ---

    #[test]
    fn test_rate_limiter_allows_within_limit() {
        let rl = RateLimiter::new(60);
        assert!(rl.check_and_increment("key1", 5));
        assert!(rl.check_and_increment("key1", 5));
        assert!(rl.check_and_increment("key1", 5));
    }

    #[test]
    fn test_rate_limiter_blocks_after_limit_exceeded() {
        let rl = RateLimiter::new(60);
        // Fill exactly to limit
        for _ in 0..3 {
            assert!(rl.check_and_increment("block_key", 3));
        }
        // Next call should be blocked
        assert!(!rl.check_and_increment("block_key", 3), "Should be rate-limited after exceeding limit");
    }

    #[test]
    fn test_rate_limiter_different_keys_are_independent() {
        let rl = RateLimiter::new(60);
        for _ in 0..3 {
            rl.check_and_increment("key_a", 3);
        }
        // key_b is a different key — should still be allowed
        assert!(rl.check_and_increment("key_b", 3), "Different key should have independent counter");
    }

    #[test]
    fn test_rate_limiter_limit_of_one() {
        let rl = RateLimiter::new(60);
        assert!(rl.check_and_increment("single", 1));
        assert!(!rl.check_and_increment("single", 1), "Second call should be blocked for limit=1");
    }

    #[test]
    fn test_rate_limiter_window_reset_after_expiry() {
        let rl = RateLimiter::new(1); // 1-second window
        for _ in 0..2 {
            rl.check_and_increment("win_key", 2);
        }
        assert!(!rl.check_and_increment("win_key", 2), "Should be blocked before window resets");
        thread::sleep(Duration::from_millis(1100));
        assert!(rl.check_and_increment("win_key", 2), "Should be allowed after window resets");
    }

    #[test]
    fn test_rate_limiter_concurrent_sharding() {
        let rl = Arc::new(RateLimiter::new(60));
        let mut handles = Vec::new();
        for t in 0..16 {
            let rl_cl = Arc::clone(&rl);
            handles.push(thread::spawn(move || {
                for i in 0..100 {
                    let key = format!("user_{}_{}", t, i % 10);
                    rl_cl.check_and_increment(&key, 1000);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }

    // --- prefix and build_key ---

    #[test]
    fn test_prefix_contains_op_and_route() {
        let p = prefix(RateOp::Get, "users");
        assert!(p.starts_with("get:"), "Prefix should start with op name");
        assert!(p.contains("users"), "Prefix should contain route");
    }

    #[test]
    fn test_prefix_empty_route() {
        let p = prefix(RateOp::Get, "");
        assert_eq!(p.as_str(), "get:");
    }

    #[test]
    fn test_prefix_all_ops() {
        let ops = [
            (RateOp::Get, "get"),
            (RateOp::Post, "post"),
            (RateOp::Put, "put"),
            (RateOp::Patch, "patch"),
            (RateOp::Delete, "delete"),
            (RateOp::Trace, "trace"),
            (RateOp::Import, "import"),
        ];
        for (op, expected_prefix) in ops {
            let p = prefix(op, "test_route");
            assert!(p.starts_with(expected_prefix), "Op {:?} prefix should start with {}", op, expected_prefix);
        }
    }

    #[test]
    fn test_prefix_is_deterministic_and_uncached() {
        // The former process-wide memo keyed by raw path segments grew without
        // bound under a path scanner; prefixes are now built inline.
        let p1 = prefix(RateOp::Delete, "items");
        let p2 = prefix(RateOp::Delete, "items");
        assert_eq!(*p1, *p2);
        assert_eq!(p1.as_str(), "delete:items:");
        assert!(!Arc::ptr_eq(&p1, &p2), "no global cache must retain per-route prefixes");
        assert_eq!(prefix(RateOp::Get, "").as_str(), "get:");
    }

    #[test]
    fn test_build_key_format() {
        let key = build_key(RateOp::Post, "orders", "127.0.0.1");
        assert!(key.starts_with("post:orders:"), "Build key should have op:route: prefix");
        assert!(key.ends_with("127.0.0.1"), "Build key should end with suffix");
    }

    #[test]
    fn test_build_key_empty_route() {
        let key = build_key(RateOp::Get, "", "192.168.1.1");
        assert!(key.starts_with("get:"));
        assert!(key.ends_with("192.168.1.1"));
    }
}
