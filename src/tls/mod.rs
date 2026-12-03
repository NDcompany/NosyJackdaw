//! TLS certificate and handshake collection.

pub mod cert;
pub mod connect;
pub mod run;

use std::fmt;

use crate::net::RateLimitError;
use crate::store::StoreError;

pub use cert::{days_left, name_matches, parse_cert, CertInfo};
pub use connect::{RustlsBackend, TlsBackend, TlsObservation, TlsOutcome};
pub use run::{run_tls, tls_schema, TlsRecord, TlsRunOptions};

/// Errors returned by TLS inspection and dataset collection.
#[derive(Debug)]
pub enum TlsError {
    /// Filesystem or network I/O error.
    Io(std::io::Error),
    /// Dataset storage error.
    Store(StoreError),
    /// Rate limiter configuration error.
    RateLimit(RateLimitError),
    /// Certificate parsing error.
    Parse(String),
    /// TLS configuration or runtime error.
    Tls(String),
    /// Invalid input or incomplete prerequisite dataset.
    Input(String),
}

impl fmt::Display for TlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TlsError::Io(e) => write!(f, "io error: {e}"),
            TlsError::Store(e) => write!(f, "store error: {e}"),
            TlsError::RateLimit(e) => write!(f, "rate limit error: {e}"),
            TlsError::Parse(msg) => write!(f, "certificate parse error: {msg}"),
            TlsError::Tls(msg) => write!(f, "tls error: {msg}"),
            TlsError::Input(msg) => write!(f, "input error: {msg}"),
        }
    }
}

impl std::error::Error for TlsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            TlsError::Io(e) => Some(e),
            TlsError::Store(e) => Some(e),
            TlsError::RateLimit(e) => Some(e),
            TlsError::Parse(_) | TlsError::Tls(_) | TlsError::Input(_) => None,
        }
    }
}

impl From<std::io::Error> for TlsError {
    fn from(err: std::io::Error) -> Self {
        TlsError::Io(err)
    }
}

impl From<StoreError> for TlsError {
    fn from(err: StoreError) -> Self {
        TlsError::Store(err)
    }
}

impl From<RateLimitError> for TlsError {
    fn from(err: RateLimitError) -> Self {
        TlsError::RateLimit(err)
    }
}
