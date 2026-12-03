//! Concurrency, rate-limit, and TTL-cache wrapper around a [`DnsBackend`].

use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::time::Instant;

use crate::net::RateLimiter;

use super::{normalize_dns_name, DnsBackend, DnsError, LookupOutcome};

/// Configuration options for [`Limiter`].
#[derive(Debug, Clone, Copy)]
pub struct LimiterOptions {
    /// Maximum number of concurrent in-flight DNS queries.
    pub max_in_flight: usize,
    /// Maximum number of DNS queries started per second.
    pub qps: u32,
    /// Maximum number of entries in the in-memory FIFO cache.
    pub cache_capacity: usize,
    /// Time-to-live for cached positive and negative outcomes.
    pub cache_ttl: Duration,
}

impl Default for LimiterOptions {
    fn default() -> Self {
        Self {
            max_in_flight: 50,
            qps: 100,
            cache_capacity: 100_000,
            cache_ttl: Duration::from_secs(300),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum RecordKind {
    Txt,
    Mx,
    Ns,
    Addrs,
}

#[derive(Debug, Clone)]
enum CachedValue {
    Txt(LookupOutcome<Vec<String>>),
    Mx(LookupOutcome<Vec<(u16, String)>>),
    Ns(LookupOutcome<Vec<String>>),
    Addrs(LookupOutcome<Vec<IpAddr>>),
}

struct CacheEntry {
    value: CachedValue,
    expires_at: Instant,
}

struct FifoCache {
    capacity: usize,
    ttl: Duration,
    map: HashMap<(RecordKind, String), CacheEntry>,
    order: VecDeque<(RecordKind, String)>,
}

impl FifoCache {
    fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            capacity,
            ttl,
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn get(&self, kind: RecordKind, name: &str) -> Option<CachedValue> {
        if self.capacity == 0 || self.ttl.is_zero() {
            return None;
        }
        let now = Instant::now();
        let entry = self.map.get(&(kind, name.to_string()))?;
        if now < entry.expires_at {
            Some(entry.value.clone())
        } else {
            None
        }
    }

    fn insert(&mut self, kind: RecordKind, name: String, value: CachedValue) {
        if self.capacity == 0 || self.ttl.is_zero() {
            return;
        }
        let key = (kind, name);
        if !self.map.contains_key(&key) {
            while self.map.len() >= self.capacity {
                if let Some(oldest) = self.order.pop_front() {
                    self.map.remove(&oldest);
                } else {
                    break;
                }
            }
            self.order.push_back(key.clone());
        }
        let entry = CacheEntry {
            value,
            expires_at: Instant::now() + self.ttl,
        };
        self.map.insert(key, entry);
    }
}

/// Politeness and caching wrapper around any [`DnsBackend`].
pub struct Limiter<B> {
    backend: B,
    semaphore: Semaphore,
    rate_limiter: RateLimiter,
    cache: Mutex<FifoCache>,
}

impl<B: DnsBackend> Limiter<B> {
    /// Wrap `backend` with concurrency, rate-limit, and cache settings.
    pub fn new(backend: B, opts: LimiterOptions) -> Result<Self, DnsError> {
        if opts.max_in_flight == 0 {
            return Err(DnsError::Input(
                "max_in_flight must be greater than 0".to_string(),
            ));
        }
        let rate_limiter = RateLimiter::new(opts.qps)?;
        Ok(Self {
            backend,
            semaphore: Semaphore::new(opts.max_in_flight),
            rate_limiter,
            cache: Mutex::new(FifoCache::new(opts.cache_capacity, opts.cache_ttl)),
        })
    }

    fn get_cached(&self, kind: RecordKind, key_name: &str) -> Option<CachedValue> {
        self.cache.lock().ok()?.get(kind, key_name)
    }

    fn put_cached(&self, kind: RecordKind, key_name: String, value: CachedValue) {
        if let Ok(mut guard) = self.cache.lock() {
            guard.insert(kind, key_name, value);
        }
    }
}

fn is_cacheable<T>(outcome: &LookupOutcome<T>) -> bool {
    matches!(
        outcome,
        LookupOutcome::Found(_) | LookupOutcome::NoData | LookupOutcome::NxDomain
    )
}

macro_rules! cached_lookup {
    ($self:expr, $kind:expr, $variant:ident, $name:expr, $method:ident) => {{
        let key_name = normalize_dns_name($name);
        if let Some(CachedValue::$variant(outcome)) = $self.get_cached($kind, &key_name) {
            return outcome;
        }
        let Ok(_permit) = $self.semaphore.acquire().await else {
            return LookupOutcome::Failed("limiter semaphore closed".to_string());
        };
        $self.rate_limiter.acquire().await;
        let outcome = $self.backend.$method(&key_name).await;
        if is_cacheable(&outcome) {
            $self.put_cached($kind, key_name, CachedValue::$variant(outcome.clone()));
        }
        outcome
    }};
}

impl<B: DnsBackend> DnsBackend for Limiter<B> {
    async fn txt(&self, name: &str) -> LookupOutcome<Vec<String>> {
        cached_lookup!(self, RecordKind::Txt, Txt, name, txt)
    }

    async fn mx(&self, name: &str) -> LookupOutcome<Vec<(u16, String)>> {
        cached_lookup!(self, RecordKind::Mx, Mx, name, mx)
    }

    async fn ns(&self, name: &str) -> LookupOutcome<Vec<String>> {
        cached_lookup!(self, RecordKind::Ns, Ns, name, ns)
    }

    async fn addrs(&self, name: &str) -> LookupOutcome<Vec<IpAddr>> {
        cached_lookup!(self, RecordKind::Addrs, Addrs, name, addrs)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::time::Instant;

    use crate::dns::test_support::FakeBackend;
    use crate::dns::{DnsBackend, LookupOutcome};

    use super::{Limiter, LimiterOptions};

    #[tokio::test(start_paused = true)]
    async fn enforces_max_in_flight() {
        let mut fake = FakeBackend::new();
        fake.delay = Duration::from_millis(5);
        let limiter = Arc::new(
            Limiter::new(
                fake,
                LimiterOptions {
                    max_in_flight: 5,
                    qps: 10_000,
                    cache_capacity: 0,
                    cache_ttl: Duration::from_secs(60),
                },
            )
            .unwrap(),
        );

        let mut handles = Vec::new();
        for i in 0..200 {
            let l = Arc::clone(&limiter);
            handles.push(tokio::spawn(async move {
                let host = format!("h{i}.example.com");
                l.txt(&host).await
            }));
        }
        for h in handles {
            let _ = h.await.unwrap();
        }

        assert!(limiter.backend.max_in_flight_seen.load(Ordering::SeqCst) <= 5);
        assert_eq!(limiter.backend.calls.load(Ordering::SeqCst), 200);
    }

    #[tokio::test(start_paused = true)]
    async fn enforces_qps_rate_limit_in_virtual_time() {
        let fake = FakeBackend::new();
        let limiter = Limiter::new(
            fake,
            LimiterOptions {
                max_in_flight: 50,
                qps: 10,
                cache_capacity: 0,
                cache_ttl: Duration::from_secs(60),
            },
        )
        .unwrap();

        let n = 15u32;
        let start = Instant::now();
        for i in 0..n {
            let host = format!("q{i}.example.com");
            let _ = limiter.txt(&host).await;
        }
        let elapsed = start.elapsed();
        let min_expected = Duration::from_millis(u64::from(n - 1) * 100);
        assert!(
            elapsed >= min_expected,
            "elapsed {elapsed:?} < {min_expected:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cache_hits_skip_backend_and_timeout_not_cached() {
        let fake = FakeBackend::new();
        fake.txt_map.lock().unwrap().insert(
            "ok.example.com".to_string(),
            LookupOutcome::Found(vec!["v=spf1 -all".to_string()]),
        );
        fake.txt_map
            .lock()
            .unwrap()
            .insert("to.example.com".to_string(), LookupOutcome::Timeout);

        let limiter = Limiter::new(
            fake,
            LimiterOptions {
                max_in_flight: 10,
                qps: 1000,
                cache_capacity: 100,
                cache_ttl: Duration::from_secs(30),
            },
        )
        .unwrap();

        assert!(matches!(
            limiter.txt("ok.example.com").await,
            LookupOutcome::Found(_)
        ));
        assert!(matches!(
            limiter.txt("OK.EXAMPLE.COM.").await,
            LookupOutcome::Found(_)
        ));
        assert_eq!(limiter.backend.calls.load(Ordering::SeqCst), 1);

        assert_eq!(limiter.txt("to.example.com").await, LookupOutcome::Timeout);
        assert_eq!(limiter.txt("to.example.com").await, LookupOutcome::Timeout);
        assert_eq!(limiter.backend.calls.load(Ordering::SeqCst), 3);

        tokio::time::advance(Duration::from_secs(31)).await;
        assert!(matches!(
            limiter.txt("ok.example.com").await,
            LookupOutcome::Found(_)
        ));
        assert_eq!(limiter.backend.calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn cache_evicts_oldest_on_capacity() {
        let fake = FakeBackend::new();
        let limiter = Limiter::new(
            fake,
            LimiterOptions {
                max_in_flight: 10,
                qps: 1000,
                cache_capacity: 2,
                cache_ttl: Duration::from_secs(60),
            },
        )
        .unwrap();

        let _ = limiter.txt("a.example.com").await;
        let _ = limiter.txt("b.example.com").await;
        let _ = limiter.txt("c.example.com").await;
        assert_eq!(limiter.backend.calls.load(Ordering::SeqCst), 3);

        let _ = limiter.txt("b.example.com").await;
        let _ = limiter.txt("c.example.com").await;
        assert_eq!(limiter.backend.calls.load(Ordering::SeqCst), 3);

        let _ = limiter.txt("a.example.com").await;
        assert_eq!(limiter.backend.calls.load(Ordering::SeqCst), 4);
    }
}
