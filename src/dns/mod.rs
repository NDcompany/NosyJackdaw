//! DNS record collection, parsing, and rate-limited resolution.

pub mod lookup;
pub mod parse;
pub mod run;

use std::fmt;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use hickory_resolver::config::{NameServerConfig, ResolverConfig, ResolverOpts};
use hickory_resolver::net::runtime::TokioRuntimeProvider;
use hickory_resolver::net::{DnsError as HickoryDnsError, NetError};
use hickory_resolver::proto::op::ResponseCode;
use hickory_resolver::proto::rr::RData;
use hickory_resolver::{Resolver, TokioResolver};

use crate::net::RateLimitError;
use crate::store::StoreError;

/// Default DNS resolver IP addresses (Cloudflare and Google).
pub const DEFAULT_RESOLVERS: [IpAddr; 2] = [
    IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)),
    IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8)),
];

/// Outcome of a single DNS query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LookupOutcome<T> {
    /// One or more records were returned.
    Found(T),
    /// The name exists but has no records of the requested type.
    NoData,
    /// The domain name does not exist (NXDOMAIN).
    NxDomain,
    /// The query timed out.
    Timeout,
    /// The query failed with another error.
    Failed(String),
}

/// Errors returned by DNS collection and runner operations.
#[derive(Debug)]
pub enum DnsError {
    /// Filesystem or I/O error.
    Io(std::io::Error),
    /// Dataset storage error.
    Store(StoreError),
    /// Rate limiter configuration error.
    RateLimit(RateLimitError),
    /// Invalid input or incomplete prerequisite dataset.
    Input(String),
}

impl fmt::Display for DnsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DnsError::Io(e) => write!(f, "io error: {e}"),
            DnsError::Store(e) => write!(f, "store error: {e}"),
            DnsError::RateLimit(e) => write!(f, "rate limit error: {e}"),
            DnsError::Input(msg) => write!(f, "input error: {msg}"),
        }
    }
}

impl std::error::Error for DnsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            DnsError::Io(e) => Some(e),
            DnsError::Store(e) => Some(e),
            DnsError::RateLimit(e) => Some(e),
            DnsError::Input(_) => None,
        }
    }
}

impl From<std::io::Error> for DnsError {
    fn from(err: std::io::Error) -> Self {
        DnsError::Io(err)
    }
}

impl From<StoreError> for DnsError {
    fn from(err: StoreError) -> Self {
        DnsError::Store(err)
    }
}

impl From<RateLimitError> for DnsError {
    fn from(err: RateLimitError) -> Self {
        DnsError::RateLimit(err)
    }
}

/// Asynchronous DNS lookup backend.
pub trait DnsBackend: Send + Sync {
    /// Query TXT records for `name`.
    fn txt<'a>(
        &'a self,
        name: &'a str,
    ) -> impl Future<Output = LookupOutcome<Vec<String>>> + Send + 'a;

    /// Query MX records for `name` as `(preference, exchange)` pairs.
    fn mx<'a>(
        &'a self,
        name: &'a str,
    ) -> impl Future<Output = LookupOutcome<Vec<(u16, String)>>> + Send + 'a;

    /// Query NS records for `name`.
    fn ns<'a>(
        &'a self,
        name: &'a str,
    ) -> impl Future<Output = LookupOutcome<Vec<String>>> + Send + 'a;

    /// Query A and AAAA address records for `name`.
    fn addrs<'a>(
        &'a self,
        name: &'a str,
    ) -> impl Future<Output = LookupOutcome<Vec<IpAddr>>> + Send + 'a;
}

/// Live DNS backend backed by `hickory-resolver`.
pub struct HickoryBackend {
    resolver: TokioResolver,
}

impl HickoryBackend {
    /// Build a resolver targeting `servers` with a 5-second timeout and 1 retry.
    pub fn new(servers: &[IpAddr]) -> Result<Self, DnsError> {
        let ips = if servers.is_empty() {
            &DEFAULT_RESOLVERS[..]
        } else {
            servers
        };
        let name_servers: Vec<NameServerConfig> = ips
            .iter()
            .copied()
            .map(NameServerConfig::udp_and_tcp)
            .collect();
        let config = ResolverConfig::from_parts(None, Vec::new(), name_servers);
        let mut opts = ResolverOpts::default();
        opts.timeout = Duration::from_secs(5);
        opts.attempts = 2;

        let mut builder = Resolver::builder_with_config(config, TokioRuntimeProvider::default());
        *builder.options_mut() = opts;
        let resolver = builder
            .build()
            .map_err(|err| DnsError::Input(format!("failed to build resolver: {err}")))?;
        Ok(Self { resolver })
    }
}

impl DnsBackend for HickoryBackend {
    async fn txt(&self, name: &str) -> LookupOutcome<Vec<String>> {
        match self.resolver.txt_lookup(name).await {
            Ok(lookup) => {
                let records: Vec<String> = lookup
                    .answers()
                    .iter()
                    .filter_map(|record| match &record.data {
                        RData::TXT(rdata) => Some(
                            rdata
                                .txt_data
                                .iter()
                                .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
                                .collect::<String>(),
                        ),
                        _ => None,
                    })
                    .collect();
                if records.is_empty() {
                    LookupOutcome::NoData
                } else {
                    LookupOutcome::Found(records)
                }
            }
            Err(err) => map_net_error(&err),
        }
    }

    async fn mx(&self, name: &str) -> LookupOutcome<Vec<(u16, String)>> {
        match self.resolver.mx_lookup(name).await {
            Ok(lookup) => {
                let records: Vec<(u16, String)> = lookup
                    .answers()
                    .iter()
                    .filter_map(|record| match &record.data {
                        RData::MX(mx) => {
                            Some((mx.preference, normalize_dns_name(&mx.exchange.to_utf8())))
                        }
                        _ => None,
                    })
                    .collect();
                if records.is_empty() {
                    LookupOutcome::NoData
                } else {
                    LookupOutcome::Found(records)
                }
            }
            Err(err) => map_net_error(&err),
        }
    }

    async fn ns(&self, name: &str) -> LookupOutcome<Vec<String>> {
        match self.resolver.ns_lookup(name).await {
            Ok(lookup) => {
                let records: Vec<String> = lookup
                    .answers()
                    .iter()
                    .filter_map(|record| match &record.data {
                        RData::NS(ns) => Some(normalize_dns_name(&ns.0.to_utf8())),
                        _ => None,
                    })
                    .collect();
                if records.is_empty() {
                    LookupOutcome::NoData
                } else {
                    LookupOutcome::Found(records)
                }
            }
            Err(err) => map_net_error(&err),
        }
    }

    async fn addrs(&self, name: &str) -> LookupOutcome<Vec<IpAddr>> {
        match self.resolver.lookup_ip(name).await {
            Ok(lookup) => {
                let records: Vec<IpAddr> = lookup.iter().collect();
                if records.is_empty() {
                    LookupOutcome::NoData
                } else {
                    LookupOutcome::Found(records)
                }
            }
            Err(err) => map_net_error(&err),
        }
    }
}

fn normalize_dns_name(raw: &str) -> String {
    raw.trim_end_matches('.').to_ascii_lowercase()
}

/// Map a hickory `NetError` to `LookupOutcome`; SERVFAIL and REFUSED map to `Failed`, never `NxDomain` or `NoData` (2026-12 studies).
fn map_net_error<T>(err: &NetError) -> LookupOutcome<T> {
    match err {
        NetError::Timeout => LookupOutcome::Timeout,
        NetError::Dns(HickoryDnsError::NoRecordsFound(nr)) => match nr.response_code {
            ResponseCode::NXDomain => LookupOutcome::NxDomain,
            ResponseCode::NoError => LookupOutcome::NoData,
            _ => LookupOutcome::Failed(err.to_string()),
        },
        _ => LookupOutcome::Failed(err.to_string()),
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::collections::HashMap;
    use std::net::IpAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    use super::{normalize_dns_name, DnsBackend, LookupOutcome};

    type OutcomeMap<T> = Mutex<HashMap<String, LookupOutcome<T>>>;

    pub(crate) struct FakeBackend {
        pub(crate) txt_map: OutcomeMap<Vec<String>>,
        pub(crate) mx_map: OutcomeMap<Vec<(u16, String)>>,
        pub(crate) ns_map: OutcomeMap<Vec<String>>,
        pub(crate) addr_map: OutcomeMap<Vec<IpAddr>>,
        pub(crate) calls: AtomicUsize,
        pub(crate) in_flight: AtomicUsize,
        pub(crate) max_in_flight_seen: AtomicUsize,
        pub(crate) delay: Duration,
    }

    impl FakeBackend {
        pub(crate) fn new() -> Self {
            Self {
                txt_map: Mutex::new(HashMap::new()),
                mx_map: Mutex::new(HashMap::new()),
                ns_map: Mutex::new(HashMap::new()),
                addr_map: Mutex::new(HashMap::new()),
                calls: AtomicUsize::new(0),
                in_flight: AtomicUsize::new(0),
                max_in_flight_seen: AtomicUsize::new(0),
                delay: Duration::ZERO,
            }
        }

        async fn enter(&self) {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight_seen.fetch_max(cur, Ordering::SeqCst);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
        }

        fn exit(&self) {
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl DnsBackend for FakeBackend {
        async fn txt(&self, name: &str) -> LookupOutcome<Vec<String>> {
            self.enter().await;
            let key = normalize_dns_name(name);
            let res = self
                .txt_map
                .lock()
                .unwrap()
                .get(&key)
                .cloned()
                .unwrap_or(LookupOutcome::NoData);
            self.exit();
            res
        }

        async fn mx(&self, name: &str) -> LookupOutcome<Vec<(u16, String)>> {
            self.enter().await;
            let key = normalize_dns_name(name);
            let res = self
                .mx_map
                .lock()
                .unwrap()
                .get(&key)
                .cloned()
                .unwrap_or(LookupOutcome::NoData);
            self.exit();
            res
        }

        async fn ns(&self, name: &str) -> LookupOutcome<Vec<String>> {
            self.enter().await;
            let key = normalize_dns_name(name);
            let res = self
                .ns_map
                .lock()
                .unwrap()
                .get(&key)
                .cloned()
                .unwrap_or(LookupOutcome::NoData);
            self.exit();
            res
        }

        async fn addrs(&self, name: &str) -> LookupOutcome<Vec<IpAddr>> {
            self.enter().await;
            let key = normalize_dns_name(name);
            let res = self
                .addr_map
                .lock()
                .unwrap()
                .get(&key)
                .cloned()
                .unwrap_or(LookupOutcome::NoData);
            self.exit();
            res
        }
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr};

    use super::HickoryBackend;

    #[tokio::test]
    async fn construct_hickory_backend_without_network() {
        let servers = [IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1))];
        let backend = HickoryBackend::new(&servers);
        assert!(backend.is_ok());
    }

    #[test]
    fn map_net_error_distinguishes_nxdomain_nodata_and_servfail() {
        use super::{map_net_error, LookupOutcome};
        use hickory_resolver::net::{DnsError as HickoryDnsError, NetError, NoRecords};
        use hickory_resolver::proto::op::{Query, ResponseCode};

        let make_nr = |response_code| {
            NetError::Dns(HickoryDnsError::NoRecordsFound(NoRecords::new(
                Query::new(),
                response_code,
            )))
        };

        assert_eq!(
            map_net_error::<Vec<String>>(&make_nr(ResponseCode::NXDomain)),
            LookupOutcome::NxDomain
        );
        assert_eq!(
            map_net_error::<Vec<String>>(&make_nr(ResponseCode::NoError)),
            LookupOutcome::NoData
        );
        assert!(matches!(
            map_net_error::<Vec<String>>(&make_nr(ResponseCode::ServFail)),
            LookupOutcome::Failed(_)
        ));
        assert!(matches!(
            map_net_error::<Vec<String>>(&make_nr(ResponseCode::Refused)),
            LookupOutcome::Failed(_)
        ));
        assert_eq!(
            map_net_error::<Vec<String>>(&NetError::Timeout),
            LookupOutcome::Timeout
        );
    }
}
