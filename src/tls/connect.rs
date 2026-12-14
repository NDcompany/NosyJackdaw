//! Asynchronous TLS handshake observation backend.

use std::future::Future;
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::WebPkiServerVerifier;
use rustls::crypto::ring::default_provider;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{
    ClientConfig, DigitallySignedStruct, Error as RustlsError, ProtocolVersion, RootCertStore,
    SignatureScheme,
};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use super::TlsError;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(8);
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(4);

/// Outcome of a single TLS handshake observation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TlsOutcome {
    /// Handshake completed and produced an observation.
    Handshake(Box<TlsObservation>),
    /// Connection or handshake exceeded the configured timeout.
    Timeout,
    /// TCP connection was refused by the peer.
    Refused,
    /// Connection or TLS handshake failed with another error.
    Failed(String),
}

/// Details captured from a completed TLS handshake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsObservation {
    /// Negotiated protocol version (for example `TLSv1.3` or `TLSv1.2`).
    pub protocol: String,
    /// Negotiated cipher suite name.
    pub cipher: String,
    /// DER-encoded leaf certificate bytes.
    pub leaf_der: Vec<u8>,
    /// Number of certificates presented in the peer chain.
    pub chain_len: usize,
    /// Whether the chain verified against Mozilla root certificates.
    pub chain_valid: bool,
    /// Verification error message when `chain_valid` is false.
    pub chain_error: Option<String>,
}

/// Asynchronous TLS observation backend.
pub trait TlsBackend: Send + Sync {
    /// Connect to `host:port`, complete one TLS handshake, and return the observation.
    fn observe(&self, host: &str, port: u16) -> impl Future<Output = TlsOutcome> + Send;
}

/// Live TLS backend powered by `tokio-rustls` and `webpki-roots`.
pub struct RustlsBackend {
    timeout: Duration,
    connect_timeout: Duration,
    verifier: Arc<WebPkiServerVerifier>,
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl RustlsBackend {
    /// Build a [`RustlsBackend`] with the given per-connection timeout.
    pub fn new(timeout: Duration) -> Result<Self, TlsError> {
        let provider = Arc::new(default_provider());
        let mut root_store = RootCertStore::empty();
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let verifier = WebPkiServerVerifier::builder_with_provider(
            Arc::new(root_store),
            Arc::clone(&provider),
        )
        .build()
        .map_err(|err| TlsError::Tls(format!("failed to build webpki verifier: {err}")))?;

        Ok(Self {
            timeout,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            verifier,
            provider,
        })
    }

    /// Build a [`RustlsBackend`] with the default 8-second timeout.
    pub fn with_default_timeout() -> Result<Self, TlsError> {
        Self::new(DEFAULT_TIMEOUT)
    }

    /// Set the per-address TCP connect timeout (default 4 seconds, 2026-12 studies).
    pub fn with_connect_timeout(mut self, connect_timeout: Duration) -> Self {
        self.connect_timeout = connect_timeout;
        self
    }

    /// Connect to each resolved address in turn with `connect_timeout`, completing the handshake
    /// within the overall `timeout` (2026-12 studies).
    async fn observe_addrs(
        &self,
        server_name: ServerName<'static>,
        addrs: &[SocketAddr],
    ) -> TlsOutcome {
        let result_slot = Arc::new(Mutex::new(None));
        let observing = Arc::new(ObservingVerifier {
            inner: Arc::clone(&self.verifier),
            result: Arc::clone(&result_slot),
        });

        let config = match ClientConfig::builder_with_provider(Arc::clone(&self.provider))
            .with_safe_default_protocol_versions()
        {
            Ok(builder) => builder
                .dangerous()
                .with_custom_certificate_verifier(observing)
                .with_no_client_auth(),
            Err(err) => return TlsOutcome::Failed(format!("tls config error: {err}")),
        };

        let connector = TlsConnector::from(Arc::new(config));

        let fut = async {
            let stream = match connect_any(addrs, self.connect_timeout).await {
                Ok(s) => s,
                Err(outcome) => return outcome,
            };

            let mut tls_stream = match connector.connect(server_name, stream).await {
                Ok(s) => s,
                Err(err) => return TlsOutcome::Failed(err.to_string()),
            };

            let obs = {
                let (_, conn) = tls_stream.get_ref();
                let protocol = match conn.protocol_version() {
                    Some(ProtocolVersion::TLSv1_3) => "TLSv1.3".to_string(),
                    Some(ProtocolVersion::TLSv1_2) => "TLSv1.2".to_string(),
                    Some(other) => format!("{other:?}"),
                    None => "unknown".to_string(),
                };
                let cipher = conn
                    .negotiated_cipher_suite()
                    .and_then(|cs| cs.suite().as_str())
                    .unwrap_or("unknown")
                    .to_string();
                let certs = conn.peer_certificates().unwrap_or(&[]);
                let chain_len = certs.len();
                let leaf_der = certs
                    .first()
                    .map(|c| c.as_ref().to_vec())
                    .unwrap_or_default();

                let (chain_valid, chain_error) = match result_slot.lock() {
                    Ok(guard) => guard
                        .clone()
                        .unwrap_or((false, Some("certificate was not verified".to_string()))),
                    Err(_) => (false, Some("verification state lock poisoned".to_string())),
                };

                TlsObservation {
                    protocol,
                    cipher,
                    leaf_der,
                    chain_len,
                    chain_valid,
                    chain_error,
                }
            };

            let _ = tls_stream.shutdown().await;
            TlsOutcome::Handshake(Box::new(obs))
        };

        match tokio::time::timeout(self.timeout, fut).await {
            Ok(outcome) => outcome,
            Err(_) => TlsOutcome::Timeout,
        }
    }
}

async fn connect_any(
    addrs: &[SocketAddr],
    per_addr_timeout: Duration,
) -> Result<TcpStream, TlsOutcome> {
    let mut last_err = None;
    for &addr in addrs {
        match tokio::time::timeout(per_addr_timeout, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => return Ok(stream),
            Ok(Err(err)) if err.kind() == ErrorKind::ConnectionRefused => {
                last_err = Some(TlsOutcome::Refused);
            }
            Ok(Err(err)) => {
                last_err = Some(TlsOutcome::Failed(err.to_string()));
            }
            Err(_) => {
                last_err = Some(TlsOutcome::Timeout);
            }
        }
    }
    Err(last_err.unwrap_or_else(|| TlsOutcome::Failed("no addresses resolved".to_string())))
}

impl TlsBackend for RustlsBackend {
    async fn observe(&self, host: &str, port: u16) -> TlsOutcome {
        let server_name = match ServerName::try_from(host.to_string()) {
            Ok(name) => name,
            Err(err) => return TlsOutcome::Failed(format!("invalid server name: {err}")),
        };

        let addrs: Vec<SocketAddr> =
            match tokio::time::timeout(self.timeout, tokio::net::lookup_host((host, port))).await {
                Ok(Ok(resolved)) => resolved.collect(),
                Ok(Err(err)) => return TlsOutcome::Failed(err.to_string()),
                Err(_) => return TlsOutcome::Timeout,
            };
        if addrs.is_empty() {
            return TlsOutcome::Failed("no addresses resolved".to_string());
        }

        self.observe_addrs(server_name, &addrs).await
    }
}

type VerifySlot = Arc<Mutex<Option<(bool, Option<String>)>>>;

#[derive(Debug)]
struct ObservingVerifier {
    inner: Arc<WebPkiServerVerifier>,
    result: VerifySlot,
}

impl ServerCertVerifier for ObservingVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        let outcome = match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Ok(_) => (true, None),
            Err(err) => (false, Some(err.to_string())),
        };

        if let Ok(mut guard) = self.result.lock() {
            *guard = Some(outcome);
        }

        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
    use rustls::crypto::ring::default_provider;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use rustls::ServerConfig;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio_rustls::TlsAcceptor;

    use crate::tls::cert::parse_cert;

    use super::{RustlsBackend, TlsBackend, TlsOutcome};

    fn self_signed_localhost() -> (Vec<u8>, Vec<u8>) {
        let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, "localhost-test");
        params.distinguished_name = dn;
        let key = KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        (cert.der().to_vec(), key.serialize_der())
    }

    #[tokio::test]
    async fn observe_local_self_signed_tls13_server() {
        let (cert_der, key_der) = self_signed_localhost();
        let server_config = ServerConfig::builder_with_provider(Arc::new(default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(cert_der)],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_der)),
            )
            .unwrap();

        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(stream).await.unwrap();
            let _ = tls.shutdown().await;
        });

        let backend = RustlsBackend::with_default_timeout().unwrap();
        let outcome = backend.observe("localhost", port).await;
        server.await.unwrap();

        let obs = match outcome {
            TlsOutcome::Handshake(obs) => obs,
            other => panic!("expected Handshake, got {other:?}"),
        };
        assert_eq!(obs.protocol, "TLSv1.3");
        assert!(!obs.cipher.is_empty());
        assert_ne!(obs.cipher, "unknown");
        assert_eq!(obs.chain_len, 1);
        assert!(!obs.chain_valid);
        assert!(obs.chain_error.is_some());

        let parsed = parse_cert(&obs.leaf_der).unwrap();
        assert_eq!(parsed.subject_cn.as_deref(), Some("localhost-test"));
        assert!(parsed.self_signed);
    }

    #[tokio::test]
    async fn observe_closed_port_returns_refused() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let backend = RustlsBackend::with_default_timeout().unwrap();
        let outcome = backend.observe("127.0.0.1", port).await;
        assert_eq!(outcome, TlsOutcome::Refused);
    }

    #[tokio::test]
    async fn observe_stalled_server_returns_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();

        let server = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
        });

        let backend = RustlsBackend::new(Duration::from_millis(300)).unwrap();
        let outcome = backend.observe("localhost", port).await;
        assert_eq!(outcome, TlsOutcome::Timeout);

        server.abort();
    }

    #[tokio::test]
    async fn observe_failover_tries_second_address_when_first_fails() {
        let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_listener.local_addr().unwrap();
        drop(dead_listener);

        let (cert_der, key_der) = self_signed_localhost();
        let server_config = ServerConfig::builder_with_provider(Arc::new(default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(cert_der)],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_der)),
            )
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let live_addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(stream).await.unwrap();
            let _ = tls.shutdown().await;
        });

        let backend = RustlsBackend::new(Duration::from_secs(5))
            .unwrap()
            .with_connect_timeout(Duration::from_secs(1));
        let server_name = rustls::pki_types::ServerName::try_from("localhost".to_string()).unwrap();
        let outcome = backend
            .observe_addrs(server_name, &[dead_addr, live_addr])
            .await;
        server.await.unwrap();

        assert!(matches!(outcome, TlsOutcome::Handshake(_)));
    }
}
