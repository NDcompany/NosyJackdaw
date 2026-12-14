//! Concurrency, rate-limit, and TTL-cache wrapper around a [`DnsBackend`].

use std::collections::{HashMap, VecDeque};
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::time::Instant;

use crate::net::RateLimiter;

use super::{normalize_dns_name, DnsBackend, DnsError, LookupOutcome};

const ADAPTIVE_WINDOW: usize = 200;
const MIN_IN_FLIGHT: usize = 4;
const RECOVER_STEP: usize = 4;

/// Configuration options for [`Limiter`].
///
/// Defaults cap concurrency at 32, pause 30s on overload, and retry temporary failures
/// after 2s, 10s, and 30s (2026-12 studies).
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
    /// Delays between retries on `Timeout` or `Failed` outcomes.
    pub retry_delays: [Duration; 3],
    /// Duration to pause new lookups when temporary failures exceed 20%.
    pub pause_duration: Duration,
}

impl Default for LimiterOptions {
    fn default() -> Self {
        Self {
            max_in_flight: 32,
            qps: 100,
            cache_capacity: 100_000,
            cache_ttl: Duration::from_secs(300),
            retry_delays: [
                Duration::from_secs(2),
                Duration::from_secs(10),
                Duration::from_secs(30),
            ],
            pause_duration: Duration::from_secs(30),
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

struct AdaptiveState {
    max_in_flight: usize,
    target_limit: usize,
    permits_forgotten: usize,
    window: VecDeque<bool>,
    fail_count: usize,
    since_change: usize,
    pause_until: Option<Instant>,
    pause_duration: Duration,
}

impl AdaptiveState {
    fn new(max_in_flight: usize, pause_duration: Duration) -> Self {
        Self {
            max_in_flight,
            target_limit: max_in_flight,
            permits_forgotten: 0,
            window: VecDeque::with_capacity(ADAPTIVE_WINDOW),
            fail_count: 0,
            since_change: 0,
            pause_until: None,
            pause_duration,
        }
    }

    fn record_and_adjust(
        &mut self,
        is_temp_fail: bool,
        sem: &Semaphore,
        permit: tokio::sync::SemaphorePermit<'_>,
    ) {
        if self.window.len() == ADAPTIVE_WINDOW {
            if let Some(old) = self.window.pop_front() {
                if old {
                    self.fail_count -= 1;
                }
            }
        }
        self.window.push_back(is_temp_fail);
        if is_temp_fail {
            self.fail_count += 1;
        }
        self.since_change += 1;

        if self.window.len() == ADAPTIVE_WINDOW && self.since_change >= ADAPTIVE_WINDOW {
            if self.fail_count * 100 > ADAPTIVE_WINDOW * 20 {
                let next = (self.target_limit / 2).max(MIN_IN_FLIGHT.min(self.max_in_flight));
                let prev = self.target_limit;
                self.target_limit = next;
                self.pause_until = Some(Instant::now() + self.pause_duration);
                self.since_change = 0;
                eprintln!(
                    "dns limiter: {}/{} temporary failures (>20%), backing off in-flight {} -> {}, pausing {:?}",
                    self.fail_count, ADAPTIVE_WINDOW, prev, next, self.pause_duration
                );
            } else if self.fail_count * 100 < ADAPTIVE_WINDOW * 5
                && self.target_limit < self.max_in_flight
            {
                let prev = self.target_limit;
                let next = (self.target_limit + RECOVER_STEP).min(self.max_in_flight);
                self.target_limit = next;
                self.since_change = 0;
                eprintln!(
                    "dns limiter: {}/{} temporary failures (<5%), recovering in-flight {} -> {}",
                    self.fail_count, ADAPTIVE_WINDOW, prev, next
                );
            }
        }

        let needed_forgotten = self.max_in_flight.saturating_sub(self.target_limit);
        if self.permits_forgotten < needed_forgotten {
            permit.forget();
            self.permits_forgotten += 1;
        } else {
            drop(permit);
            if self.permits_forgotten > needed_forgotten {
                let to_add = self.permits_forgotten - needed_forgotten;
                self.permits_forgotten = needed_forgotten;
                sem.add_permits(to_add);
            }
        }
    }
}

/// Politeness, adaptive concurrency, retry, and caching wrapper around any [`DnsBackend`].
pub struct Limiter<B> {
    backend: B,
    semaphore: Semaphore,
    rate_limiter: RateLimiter,
    cache: Mutex<FifoCache>,
    adaptive: Mutex<AdaptiveState>,
    retry_delays: [Duration; 3],
}

impl<B: DnsBackend> Limiter<B> {
    /// Wrap `backend` with concurrency, rate-limit, adaptive backoff, retry, and cache settings.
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
            adaptive: Mutex::new(AdaptiveState::new(opts.max_in_flight, opts.pause_duration)),
            retry_delays: opts.retry_delays,
        })
    }

    /// Return the current adaptive in-flight concurrency allowance.
    pub fn current_in_flight_limit(&self) -> usize {
        self.adaptive.lock().map(|g| g.target_limit).unwrap_or(0)
    }

    async fn wait_if_paused(&self) {
        loop {
            let until = self.adaptive.lock().ok().and_then(|g| g.pause_until);
            match until {
                Some(t) if Instant::now() < t => tokio::time::sleep_until(t).await,
                _ => break,
            }
        }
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

fn is_temp_failure<T>(outcome: &LookupOutcome<T>) -> bool {
    matches!(outcome, LookupOutcome::Timeout | LookupOutcome::Failed(_))
}

macro_rules! cached_lookup {
    ($self:expr, $kind:expr, $variant:ident, $name:expr, $method:ident) => {{
        let key_name = normalize_dns_name($name);
        if let Some(CachedValue::$variant(outcome)) = $self.get_cached($kind, &key_name) {
            return outcome;
        }
        let mut attempt = 0usize;
        loop {
            $self.wait_if_paused().await;
            let Ok(permit) = $self.semaphore.acquire().await else {
                return LookupOutcome::Failed("limiter semaphore closed".to_string());
            };
            $self.rate_limiter.acquire().await;
            let outcome = $self.backend.$method(&key_name).await;
            let temp = is_temp_failure(&outcome);
            if let Ok(mut guard) = $self.adaptive.lock() {
                guard.record_and_adjust(temp, &$self.semaphore, permit);
            }
            if !temp || attempt >= $self.retry_delays.len() {
                if is_cacheable(&outcome) {
                    $self.put_cached($kind, key_name, CachedValue::$variant(outcome.clone()));
                }
                return outcome;
            }
            let delay = $self.retry_delays[attempt];
            attempt += 1;
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
        }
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
    use std::net::IpAddr;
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
                    ..LimiterOptions::default()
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
                ..LimiterOptions::default()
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
                ..LimiterOptions::default()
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
        assert_eq!(limiter.backend.calls.load(Ordering::SeqCst), 9);

        tokio::time::advance(Duration::from_secs(31)).await;
        assert!(matches!(
            limiter.txt("ok.example.com").await,
            LookupOutcome::Found(_)
        ));
        assert_eq!(limiter.backend.calls.load(Ordering::SeqCst), 10);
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
                ..LimiterOptions::default()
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

    struct SequenceBackend {
        calls: std::sync::atomic::AtomicUsize,
        fail_first: usize,
        nxdomain_host: String,
    }

    impl DnsBackend for SequenceBackend {
        async fn txt(&self, name: &str) -> LookupOutcome<Vec<String>> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            if name == self.nxdomain_host {
                return LookupOutcome::NxDomain;
            }
            if n < self.fail_first {
                LookupOutcome::Failed("servfail".to_string())
            } else {
                LookupOutcome::Found(vec!["v=spf1 -all".to_string()])
            }
        }

        async fn mx(&self, _name: &str) -> LookupOutcome<Vec<(u16, String)>> {
            LookupOutcome::NoData
        }

        async fn ns(&self, _name: &str) -> LookupOutcome<Vec<String>> {
            LookupOutcome::NoData
        }

        async fn addrs(&self, _name: &str) -> LookupOutcome<Vec<IpAddr>> {
            LookupOutcome::NoData
        }
    }

    #[tokio::test(start_paused = true)]
    async fn retries_temp_failure_then_ok_and_never_retries_nxdomain() {
        let backend = SequenceBackend {
            calls: std::sync::atomic::AtomicUsize::new(0),
            fail_first: 2,
            nxdomain_host: "gone.example.com".to_string(),
        };
        let limiter = Limiter::new(
            backend,
            LimiterOptions {
                max_in_flight: 10,
                qps: 1000,
                cache_capacity: 0,
                ..LimiterOptions::default()
            },
        )
        .unwrap();

        let start = Instant::now();
        let res = limiter.txt("flaky.example.com").await;
        assert!(matches!(res, LookupOutcome::Found(_)));
        assert_eq!(limiter.backend.calls.load(Ordering::SeqCst), 3);
        assert!(start.elapsed() >= Duration::from_secs(12));

        let nx = limiter.txt("gone.example.com").await;
        assert_eq!(nx, LookupOutcome::NxDomain);
        assert_eq!(limiter.backend.calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn adaptive_backoff_halves_and_recovers() {
        let fake = FakeBackend::new();
        for i in 0..50 {
            fake.txt_map.lock().unwrap().insert(
                format!("bad-{i}.example.com"),
                LookupOutcome::Failed("servfail".into()),
            );
        }
        let limiter = Limiter::new(
            fake,
            LimiterOptions {
                max_in_flight: 16,
                qps: 10_000,
                cache_capacity: 0,
                retry_delays: [Duration::ZERO; 3],
                pause_duration: Duration::from_secs(30),
                ..LimiterOptions::default()
            },
        )
        .unwrap();

        assert_eq!(limiter.current_in_flight_limit(), 16);

        // 50 failing hosts * 4 attempts = 200 outcomes (>20% temp fail) -> halves to 8 and pauses 30s.
        for i in 0..50 {
            let _ = limiter.txt(&format!("bad-{i}.example.com")).await;
        }
        assert_eq!(limiter.current_in_flight_limit(), 8);

        let before_pause = Instant::now();
        let _ = limiter.txt("good-0.example.com").await;
        assert!(before_pause.elapsed() >= Duration::from_secs(30));

        // 199 more good outcomes (total 200 since backoff) -> recovers by +4 to 12.
        for i in 1..200 {
            let _ = limiter.txt(&format!("good-{i}.example.com")).await;
        }
        assert_eq!(limiter.current_in_flight_limit(), 12);
    }
}
