//! Concurrent TLS host collection and Parquet dataset runner.

use std::path::Path;
use std::sync::Arc;

use tokio::sync::Semaphore;

use crate::net::RateLimiter;
use crate::store::dataset::{
    ColType, Column, Dataset, DatasetSummary, DatasetWriter, Row, Schema, Value, WriterOptions,
};

use super::cert::{days_left, name_matches, parse_cert};
use super::{TlsBackend, TlsError, TlsOutcome};

/// Default chunk size for streaming frame hosts.
pub const DEFAULT_CHUNK_SIZE: usize = 500;

/// Configuration options for [`run_tls`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TlsRunOptions {
    /// Maximum number of concurrent TLS handshakes in flight.
    pub max_in_flight: usize,
    /// Maximum number of TLS handshakes started per second.
    pub qps: u32,
    /// Target TCP port for TLS connections.
    pub port: u16,
    /// Number of hosts buffered per streaming chunk.
    pub chunk: usize,
}

impl Default for TlsRunOptions {
    fn default() -> Self {
        Self {
            max_in_flight: 20,
            qps: 20,
            port: 443,
            chunk: DEFAULT_CHUNK_SIZE,
        }
    }
}

/// Collected TLS certificate and handshake signals for a single host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsRecord {
    /// Host name inspected.
    pub host: String,
    /// Observation status (`ok`, `timeout`, `refused`, or `failed`).
    pub status: String,
    /// Negotiated TLS protocol version, if handshake succeeded.
    pub protocol: Option<String>,
    /// Negotiated TLS cipher suite, if handshake succeeded.
    pub cipher: Option<String>,
    /// Leaf certificate issuer common name, if present.
    pub issuer_cn: Option<String>,
    /// Leaf certificate issuer organization, if present.
    pub issuer_org: Option<String>,
    /// Leaf certificate subject common name, if present.
    pub subject_cn: Option<String>,
    /// Leaf certificate DNS SANs, lower-cased.
    pub sans: Vec<String>,
    /// Whether `host` matches any DNS SAN.
    pub name_matches: Option<bool>,
    /// Leaf certificate validity start in unix seconds.
    pub not_before: Option<i64>,
    /// Leaf certificate validity end in unix seconds.
    pub not_after: Option<i64>,
    /// Whole days remaining until `not_after` at `checked_at`.
    pub days_left: Option<i64>,
    /// Whether the leaf certificate issuer equals its subject.
    pub self_signed: Option<bool>,
    /// Public key algorithm and size label.
    pub key_algorithm: Option<String>,
    /// Whether the chain verified against Mozilla root certificates.
    pub chain_valid: Option<bool>,
    /// Chain verification error message when `chain_valid` is false.
    pub chain_error: Option<String>,
    /// Error message when `status` is `failed`.
    pub error: Option<String>,
    /// Collection timestamp in unix seconds.
    pub checked_at: i64,
}

impl TlsRecord {
    /// Convert this record into a [`Row`] matching [`tls_schema`].
    pub fn to_row(&self) -> Result<Row, TlsError> {
        let sans_json = serde_json::to_string(&self.sans)
            .map_err(|e| TlsError::Input(format!("failed to serialize sans: {e}")))?;

        Ok(vec![
            Value::Str(self.host.clone()),
            Value::Str(self.status.clone()),
            opt_str_val(self.protocol.as_deref()),
            opt_str_val(self.cipher.as_deref()),
            opt_str_val(self.issuer_cn.as_deref()),
            opt_str_val(self.issuer_org.as_deref()),
            opt_str_val(self.subject_cn.as_deref()),
            Value::Str(sans_json),
            opt_bool_val(self.name_matches),
            opt_int_val(self.not_before),
            opt_int_val(self.not_after),
            opt_int_val(self.days_left),
            opt_bool_val(self.self_signed),
            opt_str_val(self.key_algorithm.as_deref()),
            opt_bool_val(self.chain_valid),
            opt_str_val(self.chain_error.as_deref()),
            opt_str_val(self.error.as_deref()),
            Value::Int(self.checked_at),
        ])
    }
}

/// Return the Parquet schema for the `tls` dataset.
pub fn tls_schema() -> Schema {
    Schema {
        columns: vec![
            col("host", ColType::Str, false),
            col("status", ColType::Str, false),
            col("protocol", ColType::Str, true),
            col("cipher", ColType::Str, true),
            col("issuer_cn", ColType::Str, true),
            col("issuer_org", ColType::Str, true),
            col("subject_cn", ColType::Str, true),
            col("sans", ColType::Str, false),
            col("name_matches", ColType::Bool, true),
            col("not_before", ColType::Int, true),
            col("not_after", ColType::Int, true),
            col("days_left", ColType::Int, true),
            col("self_signed", ColType::Bool, true),
            col("key_algorithm", ColType::Str, true),
            col("chain_valid", ColType::Bool, true),
            col("chain_error", ColType::Str, true),
            col("error", ColType::Str, true),
            col("checked_at", ColType::Int, false),
        ],
    }
}

/// Convert a [`TlsOutcome`] for `host` at timestamp `now` into a [`TlsRecord`].
pub fn record_from_outcome(host: &str, outcome: TlsOutcome, now: i64) -> TlsRecord {
    match outcome {
        TlsOutcome::Handshake(obs) => match parse_cert(&obs.leaf_der) {
            Ok(cert) => {
                let matches = name_matches(host, &cert.sans);
                let remaining = days_left(cert.not_after, now);
                TlsRecord {
                    host: host.to_string(),
                    status: "ok".to_string(),
                    protocol: Some(obs.protocol),
                    cipher: Some(obs.cipher),
                    issuer_cn: cert.issuer_cn,
                    issuer_org: cert.issuer_org,
                    subject_cn: cert.subject_cn,
                    sans: cert.sans,
                    name_matches: Some(matches),
                    not_before: Some(cert.not_before),
                    not_after: Some(cert.not_after),
                    days_left: Some(remaining),
                    self_signed: Some(cert.self_signed),
                    key_algorithm: Some(cert.key_algorithm),
                    chain_valid: Some(obs.chain_valid),
                    chain_error: obs.chain_error,
                    error: None,
                    checked_at: now,
                }
            }
            Err(err) => TlsRecord {
                host: host.to_string(),
                status: "failed".to_string(),
                protocol: Some(obs.protocol),
                cipher: Some(obs.cipher),
                issuer_cn: None,
                issuer_org: None,
                subject_cn: None,
                sans: Vec::new(),
                name_matches: None,
                not_before: None,
                not_after: None,
                days_left: None,
                self_signed: None,
                key_algorithm: None,
                chain_valid: Some(obs.chain_valid),
                chain_error: obs.chain_error,
                error: Some(err.to_string()),
                checked_at: now,
            },
        },
        TlsOutcome::Timeout => empty_record(host, "timeout", None, now),
        TlsOutcome::Refused => empty_record(host, "refused", None, now),
        TlsOutcome::Failed(msg) => empty_record(host, "failed", Some(msg), now),
    }
}

/// Stream hosts from `frame_dir` in chunks, observe TLS, and write `out_dir`.
///
/// Writes exactly one row per input host in input order, so on resume after a crash it skips
/// the first `rows_written()` input hosts from already closed parts.
pub async fn run_tls<B: TlsBackend + 'static>(
    b: Arc<B>,
    frame_dir: &Path,
    out_dir: &Path,
    now: i64,
    opts: TlsRunOptions,
) -> Result<DatasetSummary, TlsError> {
    run_tls_with_writer_opts(b, frame_dir, out_dir, now, opts, WriterOptions::default()).await
}

async fn run_tls_with_writer_opts<B: TlsBackend + 'static>(
    b: Arc<B>,
    frame_dir: &Path,
    out_dir: &Path,
    now: i64,
    opts: TlsRunOptions,
    writer_opts: WriterOptions,
) -> Result<DatasetSummary, TlsError> {
    if opts.chunk == 0 {
        return Err(TlsError::Input(
            "chunk size must be greater than 0".to_string(),
        ));
    }
    if opts.max_in_flight == 0 {
        return Err(TlsError::Input(
            "max_in_flight must be greater than 0".to_string(),
        ));
    }

    let limiter = Arc::new(RateLimiter::new(opts.qps)?);

    if out_dir.join("DONE").is_file() {
        let existing = Dataset::open(out_dir)?;
        if let Some(summary) = existing.summary()? {
            return Ok(summary);
        }
    }

    let frame_ds = Dataset::open(frame_dir)?;
    if !frame_ds.is_done() {
        return Err(TlsError::Input(format!(
            "frame dataset at {} is not DONE",
            frame_dir.display()
        )));
    }

    let host_idx = frame_ds
        .schema()
        .columns
        .iter()
        .position(|c| c.name == "host")
        .ok_or_else(|| TlsError::Input("frame dataset missing host column".to_string()))?;

    let sem = Arc::new(Semaphore::new(opts.max_in_flight));
    let mut writer = DatasetWriter::create(out_dir, tls_schema(), writer_opts)?;
    let skip_rows = writer.rows_written();
    let mut buf = Vec::with_capacity(opts.chunk);

    for (idx, row_res) in frame_ds.rows()?.enumerate() {
        let row = row_res?;
        if (idx as u64) < skip_rows {
            continue;
        }
        let host = match row.get(host_idx) {
            Some(Value::Str(h)) => h.clone(),
            _ => {
                return Err(TlsError::Input(
                    "frame dataset host column must be non-null string".to_string(),
                ));
            }
        };
        buf.push(host);
        if buf.len() >= opts.chunk {
            process_chunk(&b, &sem, &limiter, &mut buf, opts.port, now, &mut writer).await?;
        }
    }

    if !buf.is_empty() {
        process_chunk(&b, &sem, &limiter, &mut buf, opts.port, now, &mut writer).await?;
    }

    Ok(writer.finish()?)
}

async fn process_chunk<B: TlsBackend + 'static>(
    b: &Arc<B>,
    sem: &Arc<Semaphore>,
    limiter: &Arc<RateLimiter>,
    hosts: &mut Vec<String>,
    port: u16,
    now: i64,
    writer: &mut DatasetWriter,
) -> Result<(), TlsError> {
    let mut handles = Vec::with_capacity(hosts.len());
    for host in hosts.drain(..) {
        let backend = Arc::clone(b);
        let sem = Arc::clone(sem);
        let limiter = Arc::clone(limiter);
        handles.push(tokio::spawn(async move {
            let _permit = sem
                .acquire()
                .await
                .map_err(|e| TlsError::Input(format!("semaphore closed: {e}")))?;
            limiter.acquire().await;
            let outcome = backend.observe(&host, port).await;
            Ok::<TlsRecord, TlsError>(record_from_outcome(&host, outcome, now))
        }));
    }

    for handle in handles {
        let rec = handle
            .await
            .map_err(|e| TlsError::Input(format!("tls task failed: {e}")))??;
        writer.append(rec.to_row()?)?;
    }

    Ok(())
}

fn empty_record(host: &str, status: &str, error: Option<String>, checked_at: i64) -> TlsRecord {
    TlsRecord {
        host: host.to_string(),
        status: status.to_string(),
        protocol: None,
        cipher: None,
        issuer_cn: None,
        issuer_org: None,
        subject_cn: None,
        sans: Vec::new(),
        name_matches: None,
        not_before: None,
        not_after: None,
        days_left: None,
        self_signed: None,
        key_algorithm: None,
        chain_valid: None,
        chain_error: None,
        error,
        checked_at,
    }
}

fn opt_str_val(val: Option<&str>) -> Value {
    match val {
        Some(s) => Value::Str(s.to_string()),
        None => Value::Null,
    }
}

fn opt_int_val(val: Option<i64>) -> Value {
    match val {
        Some(v) => Value::Int(v),
        None => Value::Null,
    }
}

fn opt_bool_val(val: Option<bool>) -> Value {
    match val {
        Some(b) => Value::Bool(b),
        None => Value::Null,
    }
}

fn col(name: &str, ty: ColType, nullable: bool) -> Column {
    Column {
        name: name.to_string(),
        ty,
        nullable,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, UNIX_EPOCH};

    use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
    use tempfile::tempdir;

    use crate::store::dataset::{
        ColType, Column, Dataset, DatasetWriter, Schema, Value, WriterOptions,
    };
    use crate::tls::connect::{TlsBackend, TlsObservation, TlsOutcome};

    use super::{
        record_from_outcome, run_tls, run_tls_with_writer_opts, tls_schema, TlsRecord,
        TlsRunOptions,
    };

    struct FakeBackend {
        outcomes: Mutex<HashMap<String, TlsOutcome>>,
        calls_per_host: Mutex<HashMap<String, usize>>,
        total_calls: AtomicUsize,
        in_flight: AtomicUsize,
        max_in_flight_seen: AtomicUsize,
        delay: Duration,
        crash_host: Option<String>,
    }

    impl FakeBackend {
        fn new() -> Self {
            Self {
                outcomes: Mutex::new(HashMap::new()),
                calls_per_host: Mutex::new(HashMap::new()),
                total_calls: AtomicUsize::new(0),
                in_flight: AtomicUsize::new(0),
                max_in_flight_seen: AtomicUsize::new(0),
                delay: Duration::ZERO,
                crash_host: None,
            }
        }
    }

    impl TlsBackend for FakeBackend {
        async fn observe(&self, host: &str, _port: u16) -> TlsOutcome {
            if self.crash_host.as_deref() == Some(host) {
                panic!("simulated tls crash on {host}");
            }
            self.total_calls.fetch_add(1, Ordering::SeqCst);
            {
                let mut counts = self.calls_per_host.lock().unwrap();
                *counts.entry(host.to_string()).or_insert(0) += 1;
            }
            let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.max_in_flight_seen.fetch_max(cur, Ordering::SeqCst);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            let outcome = self
                .outcomes
                .lock()
                .unwrap()
                .get(host)
                .cloned()
                .unwrap_or(TlsOutcome::Refused);
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            outcome
        }
    }

    fn write_frame_dataset(dir: &Path, hosts: &[String], mark_done: bool) {
        let schema = Schema {
            columns: vec![Column {
                name: "host".to_string(),
                ty: ColType::Str,
                nullable: false,
            }],
        };
        let mut writer = DatasetWriter::create(dir, schema, WriterOptions::default()).unwrap();
        for host in hosts {
            writer.append(vec![Value::Str(host.clone())]).unwrap();
        }
        if mark_done {
            writer.finish().unwrap();
        }
    }

    fn canned_cert_der(cn: &str, org: &str, sans: Vec<String>, not_after_secs: i64) -> Vec<u8> {
        let mut params = CertificateParams::new(sans).unwrap();
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, cn);
        dn.push(DnType::OrganizationName, org);
        params.distinguished_name = dn;
        params.not_before = (UNIX_EPOCH + Duration::from_secs(1_600_000_000)).into();
        params.not_after = (UNIX_EPOCH + Duration::from_secs(not_after_secs as u64)).into();
        let key = KeyPair::generate().unwrap();
        params.self_signed(&key).unwrap().der().to_vec()
    }

    #[tokio::test]
    async fn run_tls_1200_hosts_streams_in_order_and_respects_concurrency() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let out_dir = dir.path().join("tls");

        let hosts: Vec<String> = (0..1200).map(|i| format!("host-{i:04}.example")).collect();
        write_frame_dataset(&frame_dir, &hosts, true);

        let mut backend = FakeBackend::new();
        backend.delay = Duration::from_millis(2);
        let backend = Arc::new(backend);

        let opts = TlsRunOptions {
            max_in_flight: 12,
            qps: 100_000,
            port: 443,
            chunk: 500,
        };
        let summary = run_tls(
            Arc::clone(&backend),
            &frame_dir,
            &out_dir,
            1_700_000_000,
            opts,
        )
        .await
        .unwrap();

        assert_eq!(summary.rows, 1200);
        assert_eq!(backend.total_calls.load(Ordering::SeqCst), 1200);
        assert!(backend.max_in_flight_seen.load(Ordering::SeqCst) <= 12);

        let counts = backend.calls_per_host.lock().unwrap();
        assert_eq!(counts.len(), 1200);
        assert!(counts.values().all(|&c| c == 1));

        let ds = Dataset::open(&out_dir).unwrap();
        assert!(ds.is_done());
        let rows: Vec<String> = ds
            .rows()
            .unwrap()
            .map(|r| match r.unwrap().into_iter().next().unwrap() {
                Value::Str(s) => s,
                other => panic!("expected host string, got {other:?}"),
            })
            .collect();
        assert_eq!(rows, hosts);
    }

    #[tokio::test]
    async fn run_tls_done_out_dir_makes_zero_calls() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let out_dir = dir.path().join("tls");
        let hosts = vec!["a.example".to_string(), "b.example".to_string()];
        write_frame_dataset(&frame_dir, &hosts, true);

        let backend = Arc::new(FakeBackend::new());
        let opts = TlsRunOptions {
            qps: 10_000,
            ..TlsRunOptions::default()
        };
        let first = run_tls(Arc::clone(&backend), &frame_dir, &out_dir, 100, opts)
            .await
            .unwrap();
        assert_eq!(backend.total_calls.load(Ordering::SeqCst), 2);

        let second = run_tls(Arc::clone(&backend), &frame_dir, &out_dir, 200, opts)
            .await
            .unwrap();
        assert_eq!(second, first);
        assert_eq!(backend.total_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn run_tls_not_done_frame_errors() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let out_dir = dir.path().join("tls");
        let hosts = vec!["a.example".to_string()];
        write_frame_dataset(&frame_dir, &hosts, false);

        let backend = Arc::new(FakeBackend::new());
        let err = run_tls(backend, &frame_dir, &out_dir, 100, TlsRunOptions::default())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not DONE"));
    }

    #[test]
    fn outcome_mapping_and_schema_round_trip() {
        let now = 1_700_000_000_i64;
        let not_after = now + 30 * 86_400;
        let cert_der = canned_cert_der(
            "api.example.com",
            "Example Corp",
            vec!["*.example.com".to_string()],
            not_after,
        );

        let ok_rec = record_from_outcome(
            "api.example.com",
            TlsOutcome::Handshake(Box::new(TlsObservation {
                protocol: "TLSv1.3".to_string(),
                cipher: "TLS13_AES_256_GCM_SHA384".to_string(),
                leaf_der: cert_der,
                chain_len: 1,
                chain_valid: false,
                chain_error: Some("unknown issuer".to_string()),
            })),
            now,
        );
        assert_eq!(ok_rec.status, "ok");
        assert_eq!(ok_rec.protocol.as_deref(), Some("TLSv1.3"));
        assert_eq!(ok_rec.subject_cn.as_deref(), Some("api.example.com"));
        assert_eq!(ok_rec.issuer_org.as_deref(), Some("Example Corp"));
        assert_eq!(ok_rec.name_matches, Some(true));
        assert_eq!(ok_rec.days_left, Some(30));
        assert_eq!(ok_rec.self_signed, Some(true));
        assert_eq!(ok_rec.chain_valid, Some(false));
        assert_eq!(ok_rec.chain_error.as_deref(), Some("unknown issuer"));
        assert_eq!(ok_rec.error, None);

        let timeout_rec = record_from_outcome("t.example", TlsOutcome::Timeout, now);
        assert_eq!(timeout_rec.status, "timeout");
        assert_eq!(timeout_rec.error, None);

        let refused_rec = record_from_outcome("r.example", TlsOutcome::Refused, now);
        assert_eq!(refused_rec.status, "refused");
        assert_eq!(refused_rec.error, None);

        let failed_rec = record_from_outcome(
            "f.example",
            TlsOutcome::Failed("handshake failed".to_string()),
            now,
        );
        assert_eq!(failed_rec.status, "failed");
        assert_eq!(failed_rec.error.as_deref(), Some("handshake failed"));

        let dir = tempdir().unwrap();
        let ds_dir = dir.path().join("tls");
        let mut writer =
            DatasetWriter::create(&ds_dir, tls_schema(), WriterOptions::default()).unwrap();
        let records: Vec<TlsRecord> = vec![ok_rec, timeout_rec, refused_rec, failed_rec];
        for rec in &records {
            writer.append(rec.to_row().unwrap()).unwrap();
        }
        writer.finish().unwrap();

        let ds = Dataset::open(&ds_dir).unwrap();
        let rows: Vec<_> = ds.rows().unwrap().map(|r| r.unwrap()).collect();
        assert_eq!(rows.len(), records.len());
        for (row, rec) in rows.iter().zip(records.iter()) {
            assert_eq!(row, &rec.to_row().unwrap());
        }
    }

    #[tokio::test]
    async fn run_tls_resumes_after_crash_at_boundary_and_mid_part() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let expected_dir = dir.path().join("expected");
        let boundary_dir = dir.path().join("boundary");
        let mid_dir = dir.path().join("mid");

        let hosts: Vec<String> = (0..20).map(|i| format!("host-{i:02}.example")).collect();
        write_frame_dataset(&frame_dir, &hosts, true);

        let writer_opts = WriterOptions {
            batch_rows: 2,
            rows_per_file: 8,
        };
        let make_backend = |crash_host: Option<&str>| {
            let mut b = FakeBackend::new();
            b.crash_host = crash_host.map(str::to_string);
            b.outcomes
                .lock()
                .unwrap()
                .insert("host-02.example".to_string(), TlsOutcome::Timeout);
            b.outcomes.lock().unwrap().insert(
                "host-13.example".to_string(),
                TlsOutcome::Failed("reset".to_string()),
            );
            Arc::new(b)
        };

        let expected_opts = TlsRunOptions {
            max_in_flight: 4,
            qps: 100_000,
            port: 443,
            chunk: 2,
        };
        let expected_summary = run_tls_with_writer_opts(
            make_backend(None),
            &frame_dir,
            &expected_dir,
            500,
            expected_opts,
            writer_opts,
        )
        .await
        .unwrap();
        let expected_rows: Vec<_> = Dataset::open(&expected_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(expected_rows.len(), 20);

        // Crash at part 1 boundary (8 rows closed, crash on host 8).
        let boundary_opts = TlsRunOptions {
            chunk: 4,
            ..expected_opts
        };
        assert!(run_tls_with_writer_opts(
            make_backend(Some("host-08.example")),
            &frame_dir,
            &boundary_dir,
            500,
            boundary_opts,
            writer_opts,
        )
        .await
        .is_err());

        let resume_boundary = make_backend(None);
        let boundary_summary = run_tls_with_writer_opts(
            Arc::clone(&resume_boundary),
            &frame_dir,
            &boundary_dir,
            500,
            boundary_opts,
            writer_opts,
        )
        .await
        .unwrap();
        assert_eq!(boundary_summary, expected_summary);
        assert_eq!(resume_boundary.total_calls.load(Ordering::SeqCst), 12);
        let boundary_rows: Vec<_> = Dataset::open(&boundary_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(boundary_rows, expected_rows);

        // DONE rerun makes zero backend calls.
        let done_summary = run_tls_with_writer_opts(
            Arc::clone(&resume_boundary),
            &frame_dir,
            &boundary_dir,
            600,
            boundary_opts,
            writer_opts,
        )
        .await
        .unwrap();
        assert_eq!(done_summary, expected_summary);
        assert_eq!(resume_boundary.total_calls.load(Ordering::SeqCst), 12);

        // Crash in the middle of part 2 (8 rows in part 1, 2 unclosed rows discarded).
        assert!(run_tls_with_writer_opts(
            make_backend(Some("host-10.example")),
            &frame_dir,
            &mid_dir,
            500,
            expected_opts,
            writer_opts,
        )
        .await
        .is_err());

        let resume_mid = make_backend(None);
        let mid_summary = run_tls_with_writer_opts(
            Arc::clone(&resume_mid),
            &frame_dir,
            &mid_dir,
            500,
            expected_opts,
            writer_opts,
        )
        .await
        .unwrap();
        assert_eq!(mid_summary, expected_summary);
        assert_eq!(resume_mid.total_calls.load(Ordering::SeqCst), 12);
        let mid_rows: Vec<_> = Dataset::open(&mid_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(mid_rows, expected_rows);
    }
}
