//! Shared network rate-limiting and blocking HTTP primitives.

use std::fmt;
use std::io::ErrorKind;
use std::time::Duration;

use tokio::sync::Mutex;
use tokio::time::{sleep_until, Instant};
use ureq::http::Response;
#[cfg(test)]
use ureq::unversioned::resolver::Resolver;
#[cfg(test)]
use ureq::unversioned::transport::DefaultConnector;
use ureq::{Agent, Body};

const DEFAULT_MAX_BODY: u64 = 256 * 1024 * 1024;

/// Error returned when constructing a [`RateLimiter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimitError {
    msg: &'static str,
}

impl fmt::Display for RateLimitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.msg)
    }
}

impl std::error::Error for RateLimitError {}

/// Token-pacing rate limiter enforcing at most `qps` operations per second.
pub struct RateLimiter {
    interval: Duration,
    next_allowed: Mutex<Instant>,
}

impl RateLimiter {
    /// Create a rate limiter allowing at most `qps` acquisitions per second.
    pub fn new(qps: u32) -> Result<Self, RateLimitError> {
        if qps == 0 {
            return Err(RateLimitError {
                msg: "qps must be greater than 0",
            });
        }
        Ok(Self {
            interval: Duration::from_secs(1) / qps,
            next_allowed: Mutex::new(Instant::now()),
        })
    }

    /// Wait until the next rate-limit slot is available.
    pub async fn acquire(&self) {
        let sleep_target = {
            let mut next = self.next_allowed.lock().await;
            let now = Instant::now();
            if now >= *next {
                *next = now + self.interval;
                None
            } else {
                let slot = *next;
                *next = slot + self.interval;
                Some(slot)
            }
        };

        if let Some(target) = sleep_target {
            sleep_until(target).await;
        }
    }
}

/// Response returned by [`Http::get`] and [`Http::post_form`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    /// HTTP status code (including non-2xx responses).
    pub status: u16,
    /// Response headers as `(name, value)` pairs.
    pub headers: Vec<(String, String)>,
    /// Response body bytes.
    pub body: Vec<u8>,
}

/// Errors returned by [`Http`] requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HttpError {
    /// Failed to connect to any resolved address.
    Connect(String),
    /// Connect or total request timeout elapsed.
    Timeout,
    /// DNS resolution failed.
    Dns(String),
    /// Reading or capping the response body failed.
    Body(String),
    /// Any other HTTP or configuration error.
    Other(String),
}

impl HttpError {
    /// Return true for transient errors worth retrying (connect, timeout, temporary DNS).
    pub fn is_transient(&self) -> bool {
        match self {
            HttpError::Connect(_) | HttpError::Timeout => true,
            HttpError::Dns(msg) => {
                let lower = msg.to_lowercase();
                !lower.contains("no such host")
                    && !lower.contains("host not found")
                    && !lower.contains("known host")
            }
            HttpError::Body(_) | HttpError::Other(_) => false,
        }
    }
}

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HttpError::Connect(msg) => write!(f, "connect error: {msg}"),
            HttpError::Timeout => f.write_str("request timed out"),
            HttpError::Dns(msg) => write!(f, "dns error: {msg}"),
            HttpError::Body(msg) => write!(f, "body error: {msg}"),
            HttpError::Other(msg) => write!(f, "http error: {msg}"),
        }
    }
}

impl std::error::Error for HttpError {}

/// Small blocking HTTP client with address failover and bounded response bodies.
#[derive(Clone)]
pub struct Http {
    agent: Agent,
    max_body: u64,
}

impl Http {
    /// Create a blocking HTTP client with explicit user agent and connect/total timeouts.
    pub fn new(user_agent: &str, connect_timeout: Duration, total_timeout: Duration) -> Self {
        // ureq 3's DefaultConnector wraps TcpConnector, whose try_connect_with iterates over
        // every resolved address in order with a geometric share of timeout_connect and
        // falls back to the next address on address-specific connect errors or timeouts.
        let config = Self::build_config(user_agent, connect_timeout, total_timeout);
        Self {
            agent: Agent::new_with_config(config),
            max_body: DEFAULT_MAX_BODY,
        }
    }

    #[cfg(test)]
    fn with_resolver(
        user_agent: &str,
        connect_timeout: Duration,
        total_timeout: Duration,
        resolver: impl Resolver,
    ) -> Self {
        let config = Self::build_config(user_agent, connect_timeout, total_timeout);
        Self {
            agent: Agent::with_parts(config, DefaultConnector::default(), resolver),
            max_body: DEFAULT_MAX_BODY,
        }
    }

    fn build_config(
        user_agent: &str,
        connect_timeout: Duration,
        total_timeout: Duration,
    ) -> ureq::config::Config {
        Agent::config_builder()
            .user_agent(user_agent)
            .http_status_as_error(false)
            .timeout_connect(Some(connect_timeout))
            .timeout_global(Some(total_timeout))
            .build()
    }

    /// Override the maximum response body size in bytes (default 256 MiB).
    pub fn with_max_body(mut self, max_body: u64) -> Self {
        self.max_body = max_body;
        self
    }

    /// Send an HTTP GET request and read the full body up to `max_body`.
    pub fn get(&self, url: &str) -> Result<HttpResponse, HttpError> {
        let resp = self.agent.get(url).call().map_err(map_request_error)?;
        self.read_response(resp)
    }

    /// Send an HTTP POST with form-urlencoded parameters and read the full body up to `max_body`.
    pub fn post_form(&self, url: &str, params: &[(&str, &str)]) -> Result<HttpResponse, HttpError> {
        let resp = self
            .agent
            .post(url)
            .send_form(params.iter().copied())
            .map_err(map_request_error)?;
        self.read_response(resp)
    }

    fn read_response(&self, resp: Response<Body>) -> Result<HttpResponse, HttpError> {
        let status = resp.status().as_u16();
        let headers = resp
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap_or("").to_string()))
            .collect();
        let body = resp
            .into_body()
            .with_config()
            .limit(self.max_body)
            .read_to_vec()
            .map_err(map_body_error)?;
        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }
}

fn map_request_error(err: ureq::Error) -> HttpError {
    match err {
        ureq::Error::Timeout(_) => HttpError::Timeout,
        ureq::Error::HostNotFound => HttpError::Dns("host not found".to_string()),
        ureq::Error::ConnectionFailed => HttpError::Connect("connection failed".to_string()),
        ureq::Error::Io(e) => match e.kind() {
            ErrorKind::TimedOut => HttpError::Timeout,
            ErrorKind::ConnectionRefused
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::NotConnected
            | ErrorKind::NetworkUnreachable
            | ErrorKind::HostUnreachable
            | ErrorKind::AddrNotAvailable
            | ErrorKind::BrokenPipe
            | ErrorKind::UnexpectedEof => HttpError::Connect(e.to_string()),
            _ => {
                let msg = e.to_string();
                let lower = msg.to_lowercase();
                if lower.contains("dns")
                    || lower.contains("resolve")
                    || lower.contains("name or service")
                    || lower.contains("no such host")
                {
                    HttpError::Dns(msg)
                } else if lower.contains("unreachable") || lower.contains("connect") {
                    HttpError::Connect(msg)
                } else {
                    HttpError::Other(msg)
                }
            }
        },
        ureq::Error::BodyExceedsLimit(limit) => {
            HttpError::Body(format!("body exceeds limit of {limit} bytes"))
        }
        other => HttpError::Other(other.to_string()),
    }
}

fn map_body_error(err: ureq::Error) -> HttpError {
    match err {
        ureq::Error::Timeout(_) => HttpError::Timeout,
        ureq::Error::Io(e) if e.kind() == ErrorKind::TimedOut => HttpError::Timeout,
        other => HttpError::Body(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::net::{SocketAddr, TcpListener};
    use std::sync::Arc;
    use std::thread;

    use ureq::config::Config;
    use ureq::http::Uri;
    use ureq::unversioned::resolver::{ResolvedSocketAddrs, Resolver};
    use ureq::unversioned::transport::NextTimeout;

    use super::*;

    #[derive(Debug)]
    struct FixedResolver(Vec<SocketAddr>);

    impl Resolver for FixedResolver {
        fn resolve(
            &self,
            _uri: &Uri,
            _config: &Config,
            _timeout: NextTimeout,
        ) -> Result<ResolvedSocketAddrs, ureq::Error> {
            let mut addrs = self.empty();
            for addr in &self.0 {
                addrs.push(*addr);
            }
            Ok(addrs)
        }
    }

    #[test]
    fn http_failover_tries_second_address_when_first_fails() {
        let dead_listener = TcpListener::bind("127.0.0.1:0").expect("bind dead port");
        let dead_addr = dead_listener.local_addr().expect("dead local addr");
        drop(dead_listener);

        let server = Arc::new(tiny_http::Server::http("127.0.0.1:0").expect("start server"));
        let server_addr = server.server_addr().to_ip().expect("server ip addr");
        let server_thread = {
            let server = Arc::clone(&server);
            thread::spawn(move || {
                if let Ok(req) = server.recv() {
                    let _ = req.respond(tiny_http::Response::from_string("ok"));
                }
            })
        };

        let resolver = FixedResolver(vec![dead_addr, server_addr]);
        let client = Http::with_resolver(
            "NosyJackdaw-Test/1.0",
            Duration::from_secs(4),
            Duration::from_secs(10),
            resolver,
        );

        let url = format!("http://failover.test:{}/ping", server_addr.port());
        let resp = client.get(&url).expect("failover should succeed");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body, b"ok");

        let _ = server_thread.join();
    }

    #[test]
    fn http_total_timeout_returns_timeout_error() {
        let server = Arc::new(tiny_http::Server::http("127.0.0.1:0").expect("start server"));
        let server_addr = server.server_addr().to_ip().expect("server ip addr");
        let server_thread = {
            let server = Arc::clone(&server);
            thread::spawn(move || {
                if let Ok(req) = server.recv() {
                    thread::sleep(Duration::from_millis(600));
                    let _ = req.respond(tiny_http::Response::from_string("too late"));
                }
            })
        };

        let client = Http::new(
            "NosyJackdaw-Test/1.0",
            Duration::from_secs(2),
            Duration::from_millis(200),
        );
        let url = format!("http://{server_addr}/slow");
        let err = client.get(&url).expect_err("slow server must time out");
        assert_eq!(err, HttpError::Timeout);
        assert!(err.is_transient());

        let _ = server_thread.join();
    }
}
