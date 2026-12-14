//! Concurrent DNS host collection and Parquet dataset runner.

use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::store::dataset::{
    ColType, Column, Dataset, DatasetSummary, DatasetWriter, Row, Schema, Value, WriterOptions,
};

use super::parse::{parse_dmarc, parse_spf, pick_dmarc, pick_spf};
use super::{DnsBackend, DnsError, LookupOutcome};

/// Default number of hosts collected per chunk.
pub const DEFAULT_CHUNK_SIZE: usize = 1000;

/// Collected DNS signals for a single host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DnsRecord {
    /// Host name queried.
    pub host: String,
    /// First SPF TXT record, if present.
    pub spf: Option<String>,
    /// Number of SPF TXT records found.
    pub spf_count: i64,
    /// Qualifier of the SPF `all` mechanism, if present.
    pub spf_all: Option<String>,
    /// First DMARC TXT record, if present.
    pub dmarc: Option<String>,
    /// Number of DMARC TXT records found.
    pub dmarc_count: i64,
    /// DMARC `p=` policy, lower-cased, if present.
    pub dmarc_policy: Option<String>,
    /// MX records as `(preference, exchange)` pairs.
    pub mx: Vec<(u16, String)>,
    /// NS host names.
    pub ns: Vec<String>,
    /// A and AAAA IP addresses.
    pub addrs: Vec<IpAddr>,
    /// Status of the TXT lookup.
    pub txt_status: String,
    /// Status of the `_dmarc` TXT lookup.
    pub dmarc_status: String,
    /// Status of the MX lookup.
    pub mx_status: String,
    /// Status of the NS lookup.
    pub ns_status: String,
    /// Status of the address lookup.
    pub addr_status: String,
    /// Collection timestamp in unix seconds.
    pub checked_at: i64,
}

impl DnsRecord {
    /// Convert this record into a [`Row`] matching [`dns_schema`].
    pub fn to_row(&self) -> Result<Row, DnsError> {
        let mx_json = serde_json::to_string(&self.mx)
            .map_err(|e| DnsError::Input(format!("failed to serialize mx: {e}")))?;
        let ns_json = serde_json::to_string(&self.ns)
            .map_err(|e| DnsError::Input(format!("failed to serialize ns: {e}")))?;
        let addrs_json = serde_json::to_string(&self.addrs)
            .map_err(|e| DnsError::Input(format!("failed to serialize addrs: {e}")))?;

        Ok(vec![
            Value::Str(self.host.clone()),
            opt_str_val(self.spf.as_deref()),
            Value::Int(self.spf_count),
            opt_str_val(self.spf_all.as_deref()),
            opt_str_val(self.dmarc.as_deref()),
            Value::Int(self.dmarc_count),
            opt_str_val(self.dmarc_policy.as_deref()),
            Value::Str(mx_json),
            Value::Str(ns_json),
            Value::Str(addrs_json),
            Value::Str(self.txt_status.clone()),
            Value::Str(self.dmarc_status.clone()),
            Value::Str(self.mx_status.clone()),
            Value::Str(self.ns_status.clone()),
            Value::Str(self.addr_status.clone()),
            Value::Int(self.checked_at),
        ])
    }
}

/// Return the Parquet schema for the `dns` dataset.
pub fn dns_schema() -> Schema {
    Schema {
        columns: vec![
            col("host", ColType::Str, false),
            col("spf", ColType::Str, true),
            col("spf_count", ColType::Int, false),
            col("spf_all", ColType::Str, true),
            col("dmarc", ColType::Str, true),
            col("dmarc_count", ColType::Int, false),
            col("dmarc_policy", ColType::Str, true),
            col("mx", ColType::Str, false),
            col("ns", ColType::Str, false),
            col("addrs", ColType::Str, false),
            col("txt_status", ColType::Str, false),
            col("dmarc_status", ColType::Str, false),
            col("mx_status", ColType::Str, false),
            col("ns_status", ColType::Str, false),
            col("addr_status", ColType::Str, false),
            col("checked_at", ColType::Int, false),
        ],
    }
}

/// Collect TXT, DMARC, MX, NS, and address records concurrently for one host.
pub async fn collect_host<B: DnsBackend>(b: &B, host: &str, now: i64) -> DnsRecord {
    let dmarc_name = format!("_dmarc.{host}");
    let (txt_res, dmarc_res, mx_res, ns_res, addr_res) = tokio::join!(
        b.txt(host),
        b.txt(&dmarc_name),
        b.mx(host),
        b.ns(host),
        b.addrs(host),
    );

    let txt_status = outcome_status(&txt_res).to_string();
    let (spf, spf_count, spf_all) = match txt_res {
        LookupOutcome::Found(txts) => {
            let (picked, count) = pick_spf(&txts);
            let all = picked
                .as_deref()
                .and_then(|s| parse_spf(s).all)
                .map(|c| c.to_string());
            (picked, count as i64, all)
        }
        _ => (None, 0, None),
    };

    let dmarc_status = outcome_status(&dmarc_res).to_string();
    let (dmarc, dmarc_count, dmarc_policy) = match dmarc_res {
        LookupOutcome::Found(txts) => {
            let (picked, count) = pick_dmarc(&txts);
            let policy = picked.as_deref().and_then(|s| parse_dmarc(s).policy);
            (picked, count as i64, policy)
        }
        _ => (None, 0, None),
    };

    let mx_status = outcome_status(&mx_res).to_string();
    let mx = match mx_res {
        LookupOutcome::Found(records) => records,
        _ => Vec::new(),
    };

    let ns_status = outcome_status(&ns_res).to_string();
    let ns = match ns_res {
        LookupOutcome::Found(records) => records,
        _ => Vec::new(),
    };

    let addr_status = outcome_status(&addr_res).to_string();
    let addrs = match addr_res {
        LookupOutcome::Found(records) => records,
        _ => Vec::new(),
    };

    DnsRecord {
        host: host.to_string(),
        spf,
        spf_count,
        spf_all,
        dmarc,
        dmarc_count,
        dmarc_policy,
        mx,
        ns,
        addrs,
        txt_status,
        dmarc_status,
        mx_status,
        ns_status,
        addr_status,
        checked_at: now,
    }
}

/// Options controlling [`run_dns_with_options`], including canary health checks (2026-12 studies).
#[derive(Debug, Clone)]
pub struct DnsRunOptions {
    /// Two canary hostnames checked when a chunk exceeds 20% temporary failures.
    pub canaries: [String; 2],
    /// Wait interval between canary checks when neither canary resolves.
    pub canary_wait: Duration,
    /// Parquet writer options for the output dataset.
    pub writer_opts: WriterOptions,
}

impl Default for DnsRunOptions {
    fn default() -> Self {
        Self {
            canaries: ["example.com".to_string(), "wikipedia.org".to_string()],
            canary_wait: Duration::from_secs(60),
            writer_opts: WriterOptions::default(),
        }
    }
}

/// Stream hosts from `frame_dir` in chunks, collect DNS records, and write `out_dir`.
///
/// Writes exactly one row per input host in input order, so on resume after a crash it skips
/// the first `rows_written()` input hosts from already closed parts.
pub async fn run_dns<B: DnsBackend + 'static>(
    b: Arc<B>,
    frame_dir: &Path,
    out_dir: &Path,
    now: i64,
    chunk: usize,
) -> Result<DatasetSummary, DnsError> {
    run_dns_with_options(b, frame_dir, out_dir, now, chunk, DnsRunOptions::default()).await
}

/// Stream hosts from `frame_dir` in chunks with explicit [`DnsRunOptions`].
pub async fn run_dns_with_options<B: DnsBackend + 'static>(
    b: Arc<B>,
    frame_dir: &Path,
    out_dir: &Path,
    now: i64,
    chunk: usize,
    opts: DnsRunOptions,
) -> Result<DatasetSummary, DnsError> {
    if chunk == 0 {
        return Err(DnsError::Input(
            "chunk size must be greater than 0".to_string(),
        ));
    }

    if out_dir.join("DONE").is_file() {
        let existing = Dataset::open(out_dir)?;
        if let Some(summary) = existing.summary()? {
            return Ok(summary);
        }
    }

    let frame_ds = Dataset::open(frame_dir)?;
    if !frame_ds.is_done() {
        return Err(DnsError::Input(format!(
            "frame dataset at {} is not DONE",
            frame_dir.display()
        )));
    }

    let host_idx = frame_ds
        .schema()
        .columns
        .iter()
        .position(|c| c.name == "host")
        .ok_or_else(|| DnsError::Input("frame dataset missing host column".to_string()))?;

    let mut writer = DatasetWriter::create(out_dir, dns_schema(), opts.writer_opts)?;
    let skip_rows = writer.rows_written();
    let mut buf = Vec::with_capacity(chunk);

    for (idx, row_res) in frame_ds.rows()?.enumerate() {
        let row = row_res?;
        if (idx as u64) < skip_rows {
            continue;
        }
        let host = match row.get(host_idx) {
            Some(Value::Str(h)) => h.clone(),
            _ => {
                return Err(DnsError::Input(
                    "frame dataset host column must be non-null string".to_string(),
                ));
            }
        };
        buf.push(host);
        if buf.len() >= chunk {
            process_chunk(&b, &mut buf, now, &opts, &mut writer).await?;
        }
    }

    if !buf.is_empty() {
        process_chunk(&b, &mut buf, now, &opts, &mut writer).await?;
    }

    Ok(writer.finish()?)
}

#[cfg(test)]
async fn run_dns_with_writer_opts<B: DnsBackend + 'static>(
    b: Arc<B>,
    frame_dir: &Path,
    out_dir: &Path,
    now: i64,
    chunk: usize,
    writer_opts: WriterOptions,
) -> Result<DatasetSummary, DnsError> {
    let opts = DnsRunOptions {
        writer_opts,
        ..DnsRunOptions::default()
    };
    run_dns_with_options(b, frame_dir, out_dir, now, chunk, opts).await
}

async fn collect_chunk_records<B: DnsBackend + 'static>(
    b: &Arc<B>,
    hosts: Vec<String>,
    now: i64,
) -> Result<Vec<DnsRecord>, DnsError> {
    let mut handles = Vec::with_capacity(hosts.len());
    for host in hosts {
        let backend = Arc::clone(b);
        handles.push(tokio::spawn(async move {
            collect_host(backend.as_ref(), &host, now).await
        }));
    }

    let mut recs = Vec::with_capacity(handles.len());
    for handle in handles {
        let rec = handle
            .await
            .map_err(|e| DnsError::Input(format!("dns task failed: {e}")))?;
        recs.push(rec);
    }
    Ok(recs)
}

fn has_temp_fail(rec: &DnsRecord) -> bool {
    [
        rec.txt_status.as_str(),
        rec.dmarc_status.as_str(),
        rec.mx_status.as_str(),
        rec.ns_status.as_str(),
        rec.addr_status.as_str(),
    ]
    .contains(&"temp_fail")
}

async fn wait_for_canaries<B: DnsBackend>(b: &B, opts: &DnsRunOptions) {
    loop {
        let (c1, c2) = tokio::join!(b.addrs(&opts.canaries[0]), b.addrs(&opts.canaries[1]));
        if matches!(c1, LookupOutcome::Found(_)) || matches!(c2, LookupOutcome::Found(_)) {
            return;
        }
        eprintln!(
            "dns: canaries ({}, {}) did not resolve, waiting {:?}",
            opts.canaries[0], opts.canaries[1], opts.canary_wait
        );
        if !opts.canary_wait.is_zero() {
            tokio::time::sleep(opts.canary_wait).await;
        }
    }
}

async fn process_chunk<B: DnsBackend + 'static>(
    b: &Arc<B>,
    hosts: &mut Vec<String>,
    now: i64,
    opts: &DnsRunOptions,
    writer: &mut DatasetWriter,
) -> Result<(), DnsError> {
    let batch: Vec<String> = std::mem::take(hosts);
    let mut recs = collect_chunk_records(b, batch, now).await?;

    let temp_fail_count = recs.iter().filter(|r| has_temp_fail(r)).count();
    if !recs.is_empty() && temp_fail_count * 100 > recs.len() * 20 {
        wait_for_canaries(b.as_ref(), opts).await;
        let retry_indices: Vec<usize> = recs
            .iter()
            .enumerate()
            .filter(|(_, r)| has_temp_fail(r))
            .map(|(i, _)| i)
            .collect();
        let retry_hosts: Vec<String> = retry_indices
            .iter()
            .map(|&i| recs[i].host.clone())
            .collect();
        let redone = collect_chunk_records(b, retry_hosts, now).await?;
        for (idx, rec) in retry_indices.into_iter().zip(redone) {
            recs[idx] = rec;
        }
    }

    for rec in recs {
        writer.append(rec.to_row()?)?;
    }

    Ok(())
}

/// Map a lookup outcome to its dataset status string; temporary failures write `temp_fail` (2026-12 studies).
fn outcome_status<T>(outcome: &LookupOutcome<T>) -> &'static str {
    match outcome {
        LookupOutcome::Found(_) => "ok",
        LookupOutcome::NoData => "nodata",
        LookupOutcome::NxDomain => "nxdomain",
        LookupOutcome::Timeout | LookupOutcome::Failed(_) => "temp_fail",
    }
}

fn opt_str_val(val: Option<&str>) -> Value {
    match val {
        Some(s) => Value::Str(s.to_string()),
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
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    use tempfile::tempdir;

    use crate::dns::test_support::FakeBackend;
    use crate::dns::LookupOutcome;
    use crate::frame::{write_frame, FrameEntry};
    use crate::store::dataset::{Dataset, DatasetWriter, Value, WriterOptions};

    use super::{collect_host, dns_schema, run_dns, run_dns_with_writer_opts};
    use crate::dns::DnsBackend;

    struct CrashOnHostDnsBackend {
        inner: FakeBackend,
        crash_host: String,
    }

    impl DnsBackend for CrashOnHostDnsBackend {
        async fn txt(&self, name: &str) -> LookupOutcome<Vec<String>> {
            if name == self.crash_host {
                panic!("simulated dns crash on {name}");
            }
            self.inner.txt(name).await
        }

        async fn mx(&self, name: &str) -> LookupOutcome<Vec<(u16, String)>> {
            self.inner.mx(name).await
        }

        async fn ns(&self, name: &str) -> LookupOutcome<Vec<String>> {
            self.inner.ns(name).await
        }

        async fn addrs(&self, name: &str) -> LookupOutcome<Vec<IpAddr>> {
            self.inner.addrs(name).await
        }
    }

    #[tokio::test]
    async fn collect_host_populated_nxdomain_and_mixed() {
        let fake = FakeBackend::new();
        {
            let mut txt = fake.txt_map.lock().unwrap();
            txt.insert(
                "full.example.com".to_string(),
                LookupOutcome::Found(vec!["v=spf1 include:_spf.google.com ~all".to_string()]),
            );
            txt.insert(
                "_dmarc.full.example.com".to_string(),
                LookupOutcome::Found(vec!["v=DMARC1; p=reject; rua=mailto:a@b.c".to_string()]),
            );
            txt.insert("gone.example.com".to_string(), LookupOutcome::NxDomain);
            txt.insert(
                "_dmarc.gone.example.com".to_string(),
                LookupOutcome::NxDomain,
            );
            txt.insert(
                "mixed.example.com".to_string(),
                LookupOutcome::Found(vec!["v=spf1 -all".to_string()]),
            );
        }
        {
            let mut mx = fake.mx_map.lock().unwrap();
            mx.insert(
                "full.example.com".to_string(),
                LookupOutcome::Found(vec![(10, "mx.example.com".to_string())]),
            );
            mx.insert("gone.example.com".to_string(), LookupOutcome::NxDomain);
            mx.insert("mixed.example.com".to_string(), LookupOutcome::NoData);
        }
        {
            let mut ns = fake.ns_map.lock().unwrap();
            ns.insert(
                "full.example.com".to_string(),
                LookupOutcome::Found(vec!["ns1.example.com".to_string()]),
            );
            ns.insert("gone.example.com".to_string(), LookupOutcome::NxDomain);
        }
        {
            let mut addrs = fake.addr_map.lock().unwrap();
            addrs.insert(
                "full.example.com".to_string(),
                LookupOutcome::Found(vec![IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))]),
            );
            addrs.insert("gone.example.com".to_string(), LookupOutcome::NxDomain);
        }

        let full = collect_host(&fake, "full.example.com", 1000).await;
        assert_eq!(full.txt_status, "ok");
        assert_eq!(full.dmarc_status, "ok");
        assert_eq!(full.mx_status, "ok");
        assert_eq!(full.ns_status, "ok");
        assert_eq!(full.addr_status, "ok");
        assert_eq!(full.spf_count, 1);
        assert_eq!(full.spf_all.as_deref(), Some("~"));
        assert_eq!(full.dmarc_count, 1);
        assert_eq!(full.dmarc_policy.as_deref(), Some("reject"));
        assert_eq!(full.mx, vec![(10, "mx.example.com".to_string())]);
        assert_eq!(full.ns, vec!["ns1.example.com".to_string()]);
        assert_eq!(
            full.addrs,
            vec![IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))]
        );

        let row = full.to_row().unwrap();
        assert_eq!(row.len(), dns_schema().columns.len());
        assert_eq!(row[7], Value::Str("[[10,\"mx.example.com\"]]".to_string()));

        let gone = collect_host(&fake, "gone.example.com", 1000).await;
        assert_eq!(gone.txt_status, "nxdomain");
        assert_eq!(gone.dmarc_status, "nxdomain");
        assert_eq!(gone.mx_status, "nxdomain");
        assert_eq!(gone.ns_status, "nxdomain");
        assert_eq!(gone.addr_status, "nxdomain");

        let mixed = collect_host(&fake, "mixed.example.com", 1000).await;
        assert_eq!(mixed.txt_status, "ok");
        assert_eq!(mixed.mx_status, "nodata");
        assert_eq!(mixed.spf_all.as_deref(), Some("-"));
    }

    #[tokio::test]
    async fn row_schema_round_trip() {
        let dir = tempdir().unwrap();
        let ds_dir = dir.path().join("dns");
        let fake = FakeBackend::new();
        fake.txt_map.lock().unwrap().insert(
            "a.example.com".to_string(),
            LookupOutcome::Found(vec!["v=spf1 -all".to_string()]),
        );
        let rec = collect_host(&fake, "a.example.com", 42).await;
        let row = rec.to_row().unwrap();

        let mut writer =
            DatasetWriter::create(&ds_dir, dns_schema(), WriterOptions::default()).unwrap();
        writer.append(row.clone()).unwrap();
        writer.finish().unwrap();

        let ds = Dataset::open(&ds_dir).unwrap();
        let rows: Vec<_> = ds.rows().unwrap().map(|r| r.unwrap()).collect();
        assert_eq!(rows, vec![row]);
    }

    #[tokio::test]
    async fn run_dns_chunks_order_not_done_and_idempotent() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let out_dir = dir.path().join("dns");

        let entries: Vec<_> = (0..2500)
            .map(|i| {
                Ok(FrameEntry {
                    host: format!("host-{i:04}.example.com"),
                    label: None,
                })
            })
            .collect();
        write_frame(entries.into_iter(), &frame_dir, "test").unwrap();

        let fake = Arc::new(FakeBackend::new());
        let summary = run_dns(Arc::clone(&fake), &frame_dir, &out_dir, 99, 1000)
            .await
            .unwrap();
        assert_eq!(summary.rows, 2500);
        let calls_after_first = fake.calls.load(Ordering::SeqCst);
        assert_eq!(calls_after_first, 2500 * 5);

        let ds = Dataset::open(&out_dir).unwrap();
        let mut idx = 0;
        for row_res in ds.rows().unwrap() {
            let row = row_res.unwrap();
            assert_eq!(row[0], Value::Str(format!("host-{idx:04}.example.com")));
            idx += 1;
        }
        assert_eq!(idx, 2500);

        let second_summary = run_dns(Arc::clone(&fake), &frame_dir, &out_dir, 100, 1000)
            .await
            .unwrap();
        assert_eq!(second_summary, summary);
        assert_eq!(fake.calls.load(Ordering::SeqCst), calls_after_first);

        let not_done_frame = dir.path().join("not_done_frame");
        let _w = DatasetWriter::create(
            &not_done_frame,
            crate::frame::frame_schema(),
            WriterOptions::default(),
        )
        .unwrap();
        let err = run_dns(
            Arc::clone(&fake),
            &not_done_frame,
            &dir.path().join("out2"),
            100,
            1000,
        )
        .await;
        assert!(err.is_err());
    }

    #[tokio::test]
    async fn run_dns_resumes_after_crash_at_boundary_and_mid_part() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let expected_dir = dir.path().join("expected");
        let boundary_dir = dir.path().join("boundary");
        let mid_dir = dir.path().join("mid");

        let entries: Vec<_> = (0..20)
            .map(|i| {
                Ok(FrameEntry {
                    host: format!("host-{i:02}.example.com"),
                    label: None,
                })
            })
            .collect();
        write_frame(entries.into_iter(), &frame_dir, "test").unwrap();

        let writer_opts = WriterOptions {
            batch_rows: 2,
            rows_per_file: 8,
        };

        let make_fake = || {
            let fake = FakeBackend::new();
            fake.txt_map.lock().unwrap().insert(
                "host-03.example.com".to_string(),
                LookupOutcome::Found(vec!["v=spf1 -all".to_string()]),
            );
            fake.txt_map.lock().unwrap().insert(
                "host-14.example.com".to_string(),
                LookupOutcome::Found(vec!["v=spf1 ~all".to_string()]),
            );
            fake
        };

        let expected_backend = Arc::new(make_fake());
        let expected_summary = run_dns_with_writer_opts(
            Arc::clone(&expected_backend),
            &frame_dir,
            &expected_dir,
            500,
            2,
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

        // Crash right at part 1 boundary (8 rows closed in part 1, crash on host 8).
        let boundary_crash = Arc::new(CrashOnHostDnsBackend {
            inner: make_fake(),
            crash_host: "host-08.example.com".to_string(),
        });
        assert!(run_dns_with_writer_opts(
            boundary_crash,
            &frame_dir,
            &boundary_dir,
            500,
            4,
            writer_opts,
        )
        .await
        .is_err());

        let resume_backend = Arc::new(make_fake());
        let boundary_summary = run_dns_with_writer_opts(
            Arc::clone(&resume_backend),
            &frame_dir,
            &boundary_dir,
            500,
            4,
            writer_opts,
        )
        .await
        .unwrap();
        assert_eq!(boundary_summary, expected_summary);
        assert_eq!(resume_backend.calls.load(Ordering::SeqCst), 12 * 5);
        let boundary_rows: Vec<_> = Dataset::open(&boundary_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(boundary_rows, expected_rows);

        // DONE rerun makes zero backend calls.
        let boundary_done = run_dns_with_writer_opts(
            Arc::clone(&resume_backend),
            &frame_dir,
            &boundary_dir,
            600,
            4,
            writer_opts,
        )
        .await
        .unwrap();
        assert_eq!(boundary_done, expected_summary);
        assert_eq!(resume_backend.calls.load(Ordering::SeqCst), 12 * 5);

        // Crash in the middle of part 2 (8 rows in part 1, 2 buffered/tmp rows discarded).
        let mid_crash = Arc::new(CrashOnHostDnsBackend {
            inner: make_fake(),
            crash_host: "host-10.example.com".to_string(),
        });
        assert!(
            run_dns_with_writer_opts(mid_crash, &frame_dir, &mid_dir, 500, 2, writer_opts)
                .await
                .is_err()
        );

        let resume_mid = Arc::new(make_fake());
        let mid_summary = run_dns_with_writer_opts(
            Arc::clone(&resume_mid),
            &frame_dir,
            &mid_dir,
            500,
            2,
            writer_opts,
        )
        .await
        .unwrap();
        assert_eq!(mid_summary, expected_summary);
        assert_eq!(resume_mid.calls.load(Ordering::SeqCst), 12 * 5);
        let mid_rows: Vec<_> = Dataset::open(&mid_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(mid_rows, expected_rows);
    }

    struct CanaryRecoverBackend {
        canary_checks: std::sync::atomic::AtomicUsize,
    }

    impl DnsBackend for CanaryRecoverBackend {
        async fn txt(&self, name: &str) -> LookupOutcome<Vec<String>> {
            if name.starts_with("bad-") && self.canary_checks.load(Ordering::SeqCst) < 2 {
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

        async fn addrs(&self, name: &str) -> LookupOutcome<Vec<IpAddr>> {
            if name == "example.com" || name == "wikipedia.org" {
                let n = self.canary_checks.fetch_add(1, Ordering::SeqCst);
                if n < 2 {
                    LookupOutcome::Timeout
                } else {
                    LookupOutcome::Found(vec![IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))])
                }
            } else {
                LookupOutcome::NoData
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn canary_down_then_up_waits_and_redoes_temp_fail_hosts() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let out_dir = dir.path().join("dns");

        let entries: Vec<_> = (0..4)
            .map(|i| {
                Ok(FrameEntry {
                    host: if i < 2 {
                        format!("bad-{i}.example.com")
                    } else {
                        format!("ok-{i}.example.com")
                    },
                    label: None,
                })
            })
            .collect();
        write_frame(entries.into_iter(), &frame_dir, "test").unwrap();

        let backend = Arc::new(CanaryRecoverBackend {
            canary_checks: std::sync::atomic::AtomicUsize::new(0),
        });
        let opts = super::DnsRunOptions::default();
        let start = tokio::time::Instant::now();
        let summary =
            super::run_dns_with_options(Arc::clone(&backend), &frame_dir, &out_dir, 123, 4, opts)
                .await
                .unwrap();

        assert_eq!(summary.rows, 4);
        assert!(start.elapsed() >= std::time::Duration::from_secs(60));

        let ds = Dataset::open(&out_dir).unwrap();
        let rows: Vec<_> = ds.rows().unwrap().map(|r| r.unwrap()).collect();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0][0], Value::Str("bad-0.example.com".to_string()));
        assert_eq!(rows[0][10], Value::Str("ok".to_string()));
        assert_eq!(rows[1][0], Value::Str("bad-1.example.com".to_string()));
        assert_eq!(rows[1][10], Value::Str("ok".to_string()));
    }
}
