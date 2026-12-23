//! Embedded DuckDB analyzer over finalized Parquet datasets.

pub mod study;

use std::fmt;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

use duckdb::types::ValueRef;
use duckdb::{Connection, Rows};
use regex::Regex;

const FORBIDDEN_WORDS: &[&str] = &[
    "attach",
    "copy",
    "install",
    "load",
    "pragma",
    "set",
    "export",
    "import",
    "create",
    "drop",
    "insert",
    "update",
    "delete",
    "alter",
    "call",
    "read_csv",
    "read_parquet",
    "read_json",
    "glob",
];

const ALLOWED_START_WORDS: &[&str] = &["select", "with", "from", "describe", "show", "explain"];

/// Errors returned by DuckDB analysis and study execution.
#[derive(Debug)]
pub enum AnalyzeError {
    /// Error returned by the embedded DuckDB engine.
    Duckdb(String),
    /// Input SQL, option, or study failed validation.
    Rejected(String),
    /// Dataset directory is missing or incomplete.
    Dataset(String),
    /// Filesystem or CSV output I/O error.
    Io(std::io::Error),
}

impl fmt::Display for AnalyzeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AnalyzeError::Duckdb(msg) => write!(f, "duckdb error: {msg}"),
            AnalyzeError::Rejected(msg) => write!(f, "rejected: {msg}"),
            AnalyzeError::Dataset(msg) => write!(f, "dataset error: {msg}"),
            AnalyzeError::Io(err) => write!(f, "io error: {err}"),
        }
    }
}

impl std::error::Error for AnalyzeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            AnalyzeError::Io(err) => Some(err),
            AnalyzeError::Duckdb(_) | AnalyzeError::Rejected(_) | AnalyzeError::Dataset(_) => None,
        }
    }
}

impl From<duckdb::Error> for AnalyzeError {
    fn from(err: duckdb::Error) -> Self {
        AnalyzeError::Duckdb(err.to_string())
    }
}

impl From<std::io::Error> for AnalyzeError {
    fn from(err: std::io::Error) -> Self {
        AnalyzeError::Io(err)
    }
}

/// Configuration for opening an [`Analyzer`].
#[derive(Debug, Clone)]
pub struct AnalyzeOptions {
    /// Memory limit passed to DuckDB (for example, `"1GB"` or `"256MB"`).
    pub memory_limit: String,
    /// Number of worker threads for DuckDB.
    pub threads: usize,
    /// Spill-to-disk directory for DuckDB; defaults to a temporary folder when `None`.
    pub temp_dir: Option<PathBuf>,
}

impl Default for AnalyzeOptions {
    fn default() -> Self {
        Self {
            memory_limit: "1GB".to_string(),
            threads: 2,
            temp_dir: None,
        }
    }
}

/// Tabular query result rendered as text cells.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    /// Column names in result order.
    pub columns: Vec<String>,
    /// Result rows with every cell rendered as text (NULL as empty string).
    pub rows: Vec<Vec<String>>,
    /// True when the result contained more than `max_rows` rows.
    pub truncated: bool,
}

static SPILL_COUNTER: AtomicU64 = AtomicU64::new(0);

fn next_default_spill_dir() -> PathBuf {
    let n = SPILL_COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("nosyjackdaw-spill-{}-{n}", std::process::id()))
}

struct AnalyzerState {
    locked: bool,
    allowed_dirs: Vec<PathBuf>,
}

/// Read-only DuckDB query engine scoped to registered Parquet datasets.
pub struct Analyzer {
    conn: Connection,
    state: Mutex<AnalyzerState>,
    owned_spill_dir: Option<PathBuf>,
}

impl Drop for Analyzer {
    fn drop(&mut self) {
        if let Some(dir) = &self.owned_spill_dir {
            let _ = fs::remove_dir_all(dir);
        }
    }
}

impl Analyzer {
    /// Open an in-memory DuckDB connection with the requested resource limits.
    pub fn open(opts: AnalyzeOptions) -> Result<Self, AnalyzeError> {
        validate_memory_limit(&opts.memory_limit)?;
        if opts.threads == 0 {
            return Err(AnalyzeError::Rejected(
                "threads must be at least 1".to_string(),
            ));
        }

        let (spill_dir, owned_spill_dir) = match opts.temp_dir {
            Some(dir) => (dir, None),
            None => {
                let dir = next_default_spill_dir();
                (dir.clone(), Some(dir))
            }
        };
        fs::create_dir_all(&spill_dir)?;

        let conn = Connection::open_in_memory()?;
        let escaped_spill = escape_sql_path(&spill_dir);
        // Parquet support is compiled in; DuckDB must never download or load extensions.
        let setup_sql = format!(
            "SET autoinstall_known_extensions = false;\nSET autoload_known_extensions = false;\nSET memory_limit = '{}';\nSET threads = {};\nSET temp_directory = '{}';",
            opts.memory_limit, opts.threads, escaped_spill
        );
        conn.execute_batch(&setup_sql)?;

        Ok(Self {
            conn,
            state: Mutex::new(AnalyzerState {
                locked: false,
                allowed_dirs: Vec::new(),
            }),
            owned_spill_dir,
        })
    }

    /// Register a completed dataset directory as a SQL view named `name`.
    pub fn register(&self, name: &str, dataset_dir: &Path) -> Result<(), AnalyzeError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| AnalyzeError::Duckdb("analyzer state lock poisoned".to_string()))?;
        if state.locked {
            return Err(AnalyzeError::Rejected(
                "cannot register datasets after lock_down".to_string(),
            ));
        }

        if !is_valid_view_name(name) {
            return Err(AnalyzeError::Rejected(format!(
                "invalid view name '{name}': must match ^[a-z][a-z0-9_]*$"
            )));
        }

        if !dataset_dir.join("DONE").is_file() {
            return Err(AnalyzeError::Dataset(format!(
                "dataset is missing DONE marker: {}",
                dataset_dir.display()
            )));
        }

        let escaped_dir = escape_sql_path(dataset_dir);
        let dir_trimmed = escaped_dir.trim_end_matches('/');
        let glob_prefix = if dir_trimmed.is_empty() {
            "/"
        } else {
            dir_trimmed
        };
        let sql = format!(
            "CREATE VIEW {name} AS SELECT * FROM read_parquet('{glob_prefix}/part-*.parquet')"
        );
        self.conn.execute_batch(&sql)?;

        state.allowed_dirs.push(dataset_dir.to_path_buf());
        if let Ok(canon) = fs::canonicalize(dataset_dir) {
            if canon != dataset_dir {
                state.allowed_dirs.push(canon);
            }
        }

        Ok(())
    }

    /// Lock down external file access and configuration after all views are registered.
    pub fn lock_down(&self) -> Result<(), AnalyzeError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| AnalyzeError::Duckdb("analyzer state lock poisoned".to_string()))?;
        if state.locked {
            return Ok(());
        }

        if !state.allowed_dirs.is_empty() {
            let quoted_dirs: Vec<String> = state
                .allowed_dirs
                .iter()
                .map(|p| format!("'{}'", escape_sql_path(p)))
                .collect();
            let allow_sql = format!("SET allowed_directories = [{}]", quoted_dirs.join(", "));
            if let Err(err) = self.conn.execute_batch(&allow_sql) {
                let msg = err.to_string();
                if !is_unsupported_setting_error(&msg) {
                    return Err(AnalyzeError::Duckdb(msg));
                }
            }
        }

        self.conn
            .execute_batch("SET enable_external_access = false")?;

        if let Err(err) = self.conn.execute_batch("SET lock_configuration = true") {
            let msg = err.to_string();
            if !is_unsupported_setting_error(&msg) {
                return Err(AnalyzeError::Duckdb(msg));
            }
        }

        state.locked = true;
        Ok(())
    }

    /// Run a single read-only SQL statement and collect up to `max_rows` rows.
    pub fn query(&self, sql: &str, max_rows: usize) -> Result<Table, AnalyzeError> {
        self.with_query_rows(sql, |columns, rows| {
            let col_count = columns.len();
            let mut out_rows = Vec::new();
            let mut truncated = false;

            while let Some(row) = rows.next()? {
                if out_rows.len() >= max_rows {
                    truncated = true;
                    break;
                }
                let mut rendered = Vec::with_capacity(col_count);
                for idx in 0..col_count {
                    let val = row.get_ref(idx)?;
                    rendered.push(format_value(val)?);
                }
                out_rows.push(rendered);
            }

            Ok(Table {
                columns: columns.to_vec(),
                rows: out_rows,
                truncated,
            })
        })
    }

    /// Stream a single read-only SQL statement row by row to an RFC 4180 CSV file with LF endings.
    pub fn export_csv(&self, sql: &str, out: &Path) -> Result<u64, AnalyzeError> {
        if let Some(parent) = out.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }

        self.with_query_rows(sql, |columns, rows| {
            let tmp_path = temporary_csv_path(out)?;
            let write_result = (|| -> Result<u64, AnalyzeError> {
                let file = File::create(&tmp_path)?;
                let mut writer = BufWriter::new(file);

                write_csv_row(&mut writer, columns.iter().map(String::as_str))?;

                let col_count = columns.len();
                let mut row_count: u64 = 0;
                let mut cells: Vec<String> = vec![String::new(); col_count];

                while let Some(row) = rows.next()? {
                    for (idx, cell) in cells.iter_mut().enumerate() {
                        let val = row.get_ref(idx)?;
                        *cell = format_value(val)?;
                    }
                    write_csv_row(&mut writer, cells.iter().map(String::as_str))?;
                    row_count += 1;
                }

                writer.flush()?;
                Ok(row_count)
            })();

            match write_result {
                Ok(count) => {
                    fs::rename(&tmp_path, out)?;
                    Ok(count)
                }
                Err(err) => {
                    let _ = fs::remove_file(&tmp_path);
                    Err(err)
                }
            }
        })
    }

    fn with_query_rows<T>(
        &self,
        sql: &str,
        f: impl FnOnce(&[String], &mut Rows<'_>) -> Result<T, AnalyzeError>,
    ) -> Result<T, AnalyzeError> {
        validate_sql(sql)?;
        let mut stmt = self.conn.prepare(sql)?;
        let mut rows = stmt.query([])?;
        let columns = match rows.as_ref() {
            Some(s) => (0..s.column_count())
                .map(|i| s.column_name(i).map(|name| name.to_string()))
                .collect::<Result<Vec<String>, _>>()?,
            None => Vec::new(),
        };
        f(&columns, &mut rows)
    }
}

/// Validate a DuckDB `memory_limit` setting string.
pub(crate) fn validate_memory_limit(limit: &str) -> Result<(), AnalyzeError> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"^[0-9]+(\.[0-9]+)?\s?(KB|MB|GB|TB|KiB|MiB|GiB|TiB)$")
            .expect("valid memory limit regex")
    });
    if re.is_match(limit) {
        Ok(())
    } else {
        Err(AnalyzeError::Rejected(format!(
            "invalid memory_limit '{limit}'"
        )))
    }
}

/// Check whether `name` is a valid SQL view identifier (`^[a-z][a-z0-9_]*$`).
pub(crate) fn is_valid_view_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !first.is_ascii_lowercase() {
        return false;
    }
    bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn escape_sql_path(path: &Path) -> String {
    path.to_string_lossy()
        .replace('\\', "/")
        .replace('\'', "''")
}

fn is_unsupported_setting_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("unrecognized configuration parameter")
        || lower.contains("unknown configuration")
}

fn validate_sql(sql: &str) -> Result<(), AnalyzeError> {
    let stripped = strip_comments_and_strings(sql)?;
    let trimmed = stripped.trim();
    if trimmed.is_empty() {
        return Err(AnalyzeError::Rejected("empty SQL statement".to_string()));
    }

    let body = trimmed.strip_suffix(';').unwrap_or(trimmed).trim();
    if body.is_empty() {
        return Err(AnalyzeError::Rejected("empty SQL statement".to_string()));
    }
    if body.contains(';') {
        return Err(AnalyzeError::Rejected(
            "multiple SQL statements are not allowed".to_string(),
        ));
    }

    let first_word = extract_leading_word(body).unwrap_or("");
    let first_lower = first_word.to_ascii_lowercase();
    if !ALLOWED_START_WORDS.contains(&first_lower.as_str()) {
        return Err(AnalyzeError::Rejected(format!(
            "statement must start with SELECT, WITH, FROM, DESCRIBE, SHOW or EXPLAIN (got '{first_word}')"
        )));
    }

    let mut idx = 0;
    let bytes = body.as_bytes();
    while idx < bytes.len() {
        if is_word_byte(bytes[idx]) {
            let start = idx;
            while idx < bytes.len() && is_word_byte(bytes[idx]) {
                idx += 1;
            }
            let word = &body[start..idx];
            let lower = word.to_ascii_lowercase();
            if FORBIDDEN_WORDS.contains(&lower.as_str()) {
                return Err(AnalyzeError::Rejected(format!(
                    "forbidden SQL keyword '{word}'"
                )));
            }
        } else {
            idx += 1;
        }
    }

    Ok(())
}

fn strip_comments_and_strings(sql: &str) -> Result<String, AnalyzeError> {
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0;

    while i < bytes.len() {
        if bytes[i] == b'\'' {
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            if !closed {
                return Err(AnalyzeError::Rejected(
                    "unterminated string literal".to_string(),
                ));
            }
            out.push_str("''");
        } else if i + 1 < bytes.len() && bytes[i] == b'-' && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            out.push(' ');
        } else if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if depth > 0 {
                return Err(AnalyzeError::Rejected(
                    "unterminated block comment".to_string(),
                ));
            }
            out.push(' ');
        } else {
            let ch = sql[i..].chars().next().ok_or_else(|| {
                AnalyzeError::Rejected("invalid UTF-8 in SQL statement".to_string())
            })?;
            out.push(ch);
            i += ch.len_utf8();
        }
    }

    Ok(out)
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn extract_leading_word(s: &str) -> Option<&str> {
    let bytes = s.as_bytes();
    let mut end = 0;
    while end < bytes.len() && is_word_byte(bytes[end]) {
        end += 1;
    }
    if end == 0 {
        None
    } else {
        Some(&s[..end])
    }
}

fn format_value(val: ValueRef<'_>) -> Result<String, AnalyzeError> {
    match val {
        ValueRef::Null => Ok(String::new()),
        ValueRef::Boolean(v) => Ok(v.to_string()),
        ValueRef::TinyInt(v) => Ok(v.to_string()),
        ValueRef::SmallInt(v) => Ok(v.to_string()),
        ValueRef::Int(v) => Ok(v.to_string()),
        ValueRef::BigInt(v) => Ok(v.to_string()),
        ValueRef::HugeInt(v) => Ok(v.to_string()),
        ValueRef::UTinyInt(v) => Ok(v.to_string()),
        ValueRef::USmallInt(v) => Ok(v.to_string()),
        ValueRef::UInt(v) => Ok(v.to_string()),
        ValueRef::UBigInt(v) => Ok(v.to_string()),
        ValueRef::Float(v) => Ok(v.to_string()),
        ValueRef::Double(v) => Ok(v.to_string()),
        ValueRef::Decimal(d) => Ok(d.to_string()),
        ValueRef::Text(_) | ValueRef::Enum(..) => val
            .as_str()
            .map(str::to_string)
            .map_err(|e| AnalyzeError::Duckdb(e.to_string())),
        ValueRef::Blob(b) => Ok(String::from_utf8_lossy(b).into_owned()),
        other => Ok(format!("{other:?}")),
    }
}

fn temporary_csv_path(out: &Path) -> Result<PathBuf, AnalyzeError> {
    let file_name = out
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| AnalyzeError::Rejected("invalid CSV output file path".to_string()))?;
    Ok(out.with_file_name(format!("{file_name}.tmp")))
}

fn write_csv_row<'a>(
    writer: &mut impl Write,
    fields: impl Iterator<Item = &'a str>,
) -> Result<(), std::io::Error> {
    for (idx, field) in fields.enumerate() {
        if idx > 0 {
            writer.write_all(b",")?;
        }
        write_csv_field(writer, field)?;
    }
    writer.write_all(b"\n")
}

fn write_csv_field(writer: &mut impl Write, field: &str) -> Result<(), std::io::Error> {
    let needs_quotes = field
        .bytes()
        .any(|b| matches!(b, b',' | b'"' | b'\n' | b'\r'));
    if !needs_quotes {
        return writer.write_all(field.as_bytes());
    }
    writer.write_all(b"\"")?;
    for byte in field.as_bytes() {
        if *byte == b'"' {
            writer.write_all(b"\"\"")?;
        } else {
            writer.write_all(&[*byte])?;
        }
    }
    writer.write_all(b"\"")
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    use tempfile::tempdir;

    use super::*;
    use crate::store::dataset::{
        ColType, Column, DatasetWriter, Row, Schema, Value, WriterOptions,
    };

    fn write_dataset(dir: &Path, schema: Schema, rows: impl IntoIterator<Item = Row>) {
        let mut writer = DatasetWriter::create(dir, schema, WriterOptions::default()).unwrap();
        for row in rows {
            writer.append(row).unwrap();
        }
        writer.finish().unwrap();
    }

    fn site_schema() -> Schema {
        Schema {
            columns: vec![
                Column {
                    name: "host".to_string(),
                    ty: ColType::Str,
                    nullable: false,
                },
                Column {
                    name: "spf".to_string(),
                    ty: ColType::Str,
                    nullable: true,
                },
                Column {
                    name: "score".to_string(),
                    ty: ColType::Int,
                    nullable: true,
                },
            ],
        }
    }

    #[test]
    fn register_query_join_and_ignore_tmp_parts() {
        let dir = tempdir().unwrap();
        let dns_dir = dir.path().join("dns");
        let tls_dir = dir.path().join("tls");
        let undone_dir = dir.path().join("undone");

        write_dataset(
            &dns_dir,
            site_schema(),
            vec![
                vec![
                    Value::Str("a.example".to_string()),
                    Value::Str("hardfail".to_string()),
                    Value::Int(10),
                ],
                vec![
                    Value::Str("b.example".to_string()),
                    Value::Str("softfail".to_string()),
                    Value::Int(20),
                ],
                vec![
                    Value::Str("c.example".to_string()),
                    Value::Str("hardfail".to_string()),
                    Value::Int(30),
                ],
            ],
        );
        // A leftover .tmp file must be ignored by the part-*.parquet glob.
        fs::write(dns_dir.join("part-000099.parquet.tmp"), b"corrupt tmp").unwrap();

        let tls_schema = Schema {
            columns: vec![
                Column {
                    name: "host".to_string(),
                    ty: ColType::Str,
                    nullable: false,
                },
                Column {
                    name: "valid".to_string(),
                    ty: ColType::Bool,
                    nullable: false,
                },
            ],
        };
        write_dataset(
            &tls_dir,
            tls_schema,
            vec![
                vec![Value::Str("a.example".to_string()), Value::Bool(true)],
                vec![Value::Str("b.example".to_string()), Value::Bool(false)],
            ],
        );

        let mut writer =
            DatasetWriter::create(&undone_dir, site_schema(), WriterOptions::default()).unwrap();
        writer
            .append(vec![
                Value::Str("z.example".to_string()),
                Value::Null,
                Value::Null,
            ])
            .unwrap();
        drop(writer);

        let analyzer = Analyzer::open(AnalyzeOptions::default()).unwrap();
        assert!(matches!(
            analyzer.register("undone", &undone_dir),
            Err(AnalyzeError::Dataset(_))
        ));
        for bad in ["", "1abc", "BadName", "a-b", "a b"] {
            assert!(
                matches!(
                    analyzer.register(bad, &dns_dir),
                    Err(AnalyzeError::Rejected(_))
                ),
                "expected bad view name '{bad}' to be rejected"
            );
        }

        analyzer.register("dns", &dns_dir).unwrap();
        analyzer.register("tls", &tls_dir).unwrap();
        analyzer.lock_down().unwrap();

        let counts = analyzer.query("SELECT count(*) AS n FROM dns", 10).unwrap();
        assert_eq!(counts.columns, vec!["n"]);
        assert_eq!(counts.rows, vec![vec!["3"]]);

        let grouped = analyzer
            .query(
                "SELECT spf, count(*) AS c FROM dns GROUP BY spf ORDER BY c DESC, spf ASC",
                10,
            )
            .unwrap();
        assert_eq!(
            grouped.rows,
            vec![vec!["hardfail", "2"], vec!["softfail", "1"]]
        );

        let joined = analyzer
            .query(
                "SELECT d.host, t.valid FROM dns d JOIN tls t ON d.host = t.host ORDER BY d.host",
                10,
            )
            .unwrap();
        assert_eq!(
            joined.rows,
            vec![vec!["a.example", "true"], vec!["b.example", "false"]]
        );
    }

    #[test]
    fn query_rejection_table_and_allowed_shapes() {
        let analyzer = Analyzer::open(AnalyzeOptions::default()).unwrap();
        analyzer.lock_down().unwrap();

        let rejected = [
            "",
            "   ",
            "SELECT 1; SELECT 2",
            "SELECT 1; DROP TABLE x",
            "COPY (SELECT 1) TO 'out.csv'",
            "ATTACH 'foo.db' AS foo",
            "INSTALL httpfs",
            "LOAD httpfs",
            "PRAGMA version",
            "SET threads = 4",
            "EXPORT DATABASE 'dir'",
            "IMPORT DATABASE 'dir'",
            "CREATE TABLE t (x INT)",
            "DROP TABLE t",
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET x = 1",
            "DELETE FROM t",
            "ALTER TABLE t ADD COLUMN y INT",
            "CALL duckdb_tables()",
            "SELECT * FROM read_csv('x.csv')",
            "SELECT * FROM read_parquet('x.parquet')",
            "SELECT * FROM read_json('x.json')",
            "SELECT * FROM glob('*')",
            "-- leading comment\nDROP TABLE t",
            "/* block comment */ drop table t",
            "/* nested /* comment */ */ delete from t",
            "(SELECT 1)",
            "SELECT 'unterminated",
            "/* unterminated",
        ];

        for sql in rejected {
            let res = analyzer.query(sql, 10);
            assert!(
                matches!(res, Err(AnalyzeError::Rejected(_))),
                "expected Rejected for SQL: {sql:?}, got: {res:?}"
            );
        }

        let allowed = [
            "SELECT 'drop table' AS txt",
            "SELECT 'attach; copy; set' AS txt;",
            "  -- comment\nSELECT 1 AS n; /* trailing */ ",
            "WITH x AS (SELECT 42 AS v) SELECT v FROM x",
            "SELECT 'offset' AS word, 'created_at' AS col",
            "DESCRIBE SELECT 1 AS a",
            "SHOW TABLES",
            "EXPLAIN SELECT 1",
        ];

        for sql in allowed {
            let res = analyzer.query(sql, 10);
            assert!(res.is_ok(), "expected allowed SQL {sql:?}, got: {res:?}");
        }
    }

    #[test]
    fn lock_down_blocks_register_and_external_access() {
        let dir = tempdir().unwrap();
        let ds_dir = dir.path().join("ds");
        write_dataset(
            &ds_dir,
            site_schema(),
            vec![vec![
                Value::Str("a.example".to_string()),
                Value::Str("ok".to_string()),
                Value::Int(1),
            ]],
        );

        let analyzer = Analyzer::open(AnalyzeOptions::default()).unwrap();
        analyzer.lock_down().unwrap();

        assert!(matches!(
            analyzer.register("ds", &ds_dir),
            Err(AnalyzeError::Rejected(_))
        ));

        let parquet_path = ds_dir
            .join("part-000001.parquet")
            .to_string_lossy()
            .replace('\\', "/");
        let sql = format!("SELECT * FROM read_parquet('{parquet_path}')");
        assert!(analyzer.query(&sql, 10).is_err());
    }

    #[test]
    fn query_truncation_and_null_rendering() {
        let analyzer = Analyzer::open(AnalyzeOptions::default()).unwrap();
        analyzer.lock_down().unwrap();

        let table = analyzer
            .query(
                "SELECT i, CASE WHEN i % 2 = 0 THEN NULL ELSE 'v' || i::VARCHAR END AS label FROM range(5) t(i) ORDER BY i",
                3,
            )
            .unwrap();
        assert!(table.truncated);
        assert_eq!(table.columns, vec!["i", "label"]);
        assert_eq!(
            table.rows,
            vec![vec!["0", ""], vec!["1", "v1"], vec!["2", ""]]
        );

        let exact = analyzer.query("SELECT i FROM range(3) t(i)", 3).unwrap();
        assert!(!exact.truncated);
        assert_eq!(exact.rows.len(), 3);
    }

    #[test]
    fn memory_limit_validation_setting_and_spilling() {
        for bad in ["", "100", "1XB", "1GB; DROP TABLE x", "-1GB"] {
            let res = Analyzer::open(AnalyzeOptions {
                memory_limit: bad.to_string(),
                ..AnalyzeOptions::default()
            });
            assert!(
                matches!(res, Err(AnalyzeError::Rejected(_))),
                "expected invalid memory_limit '{bad}' to be rejected"
            );
        }

        let limited = Analyzer::open(AnalyzeOptions {
            memory_limit: "256MB".to_string(),
            threads: 1,
            temp_dir: None,
        })
        .unwrap();
        let setting = limited
            .query("SELECT current_setting('memory_limit') AS ml", 1)
            .unwrap();
        let reported = &setting.rows[0][0];
        assert!(
            reported.contains("MiB") || reported.contains("MB"),
            "unexpected memory_limit setting: {reported}"
        );

        let spill_tmp = tempdir().unwrap();
        let spill_dir = spill_tmp.path().join("spill");
        let spill_analyzer = Analyzer::open(AnalyzeOptions {
            memory_limit: "64MB".to_string(),
            threads: 2,
            temp_dir: Some(spill_dir.clone()),
        })
        .unwrap();
        spill_analyzer.lock_down().unwrap();

        // Spill-capable sort and group-by over 500,000 generated rows under 64MB limit.
        let res = spill_analyzer
            .query(
                "SELECT (i % 100000) AS k, sum(i) AS s, max(repeat('x', 32)) AS pad FROM range(500000) t(i) GROUP BY k ORDER BY s DESC",
                5,
            )
            .unwrap();
        assert!(spill_dir.is_dir());
        assert_eq!(res.rows.len(), 5);
        assert!(res.truncated);
    }

    #[test]
    fn export_csv_quoting_lf_and_200k_rows() {
        let dir = tempdir().unwrap();
        let quoted_csv = dir.path().join("quoted.csv");

        let analyzer = Analyzer::open(AnalyzeOptions::default()).unwrap();
        analyzer.lock_down().unwrap();

        let count = analyzer
            .export_csv(
                "SELECT 'a,b' AS comma, 'say \"hi\"' AS quotes, 'line1\nline2' AS nl, NULL AS empty",
                &quoted_csv,
            )
            .unwrap();
        assert_eq!(count, 1);

        let raw = fs::read(&quoted_csv).unwrap();
        assert!(!raw.contains(&b'\r'), "CSV must use LF endings only");
        let text = String::from_utf8(raw).unwrap();
        assert_eq!(
            text,
            "comma,quotes,nl,empty\n\"a,b\",\"say \"\"hi\"\"\",\"line1\nline2\",\n"
        );

        let ds_dir = dir.path().join("big");
        let schema = Schema {
            columns: vec![
                Column {
                    name: "id".to_string(),
                    ty: ColType::Int,
                    nullable: false,
                },
                Column {
                    name: "label".to_string(),
                    ty: ColType::Str,
                    nullable: false,
                },
            ],
        };
        write_dataset(
            &ds_dir,
            schema,
            (0..200_000i64).map(|i| vec![Value::Int(i), Value::Str(format!("host-{i}"))]),
        );

        let big_analyzer = Analyzer::open(AnalyzeOptions::default()).unwrap();
        big_analyzer.register("big", &ds_dir).unwrap();
        big_analyzer.lock_down().unwrap();

        let big_csv = dir.path().join("big.csv");
        let exported = big_analyzer
            .export_csv("SELECT id, label FROM big", &big_csv)
            .unwrap();
        assert_eq!(exported, 200_000);
    }

    #[test]
    fn default_spill_dirs_are_unique_and_cleaned_on_drop() {
        let a1 = Analyzer::open(AnalyzeOptions::default()).unwrap();
        let a2 = Analyzer::open(AnalyzeOptions::default()).unwrap();

        let dir1 = PathBuf::from(
            &a1.query("SELECT current_setting('temp_directory') AS td", 1)
                .unwrap()
                .rows[0][0],
        );
        let dir2 = PathBuf::from(
            &a2.query("SELECT current_setting('temp_directory') AS td", 1)
                .unwrap()
                .rows[0][0],
        );

        assert_ne!(dir1, dir2);
        assert!(dir1.is_dir());
        assert!(dir2.is_dir());

        drop(a1);
        assert!(!dir1.exists());
        assert!(dir2.is_dir());

        drop(a2);
        assert!(!dir2.exists());

        let custom_tmp = tempdir().unwrap();
        let custom_dir = custom_tmp.path().join("caller-spill");
        let a3 = Analyzer::open(AnalyzeOptions {
            temp_dir: Some(custom_dir.clone()),
            ..AnalyzeOptions::default()
        })
        .unwrap();
        assert!(custom_dir.is_dir());
        drop(a3);
        assert!(custom_dir.is_dir());
    }

    #[test]
    fn empty_dataset_queries_zero_rows() {
        use crate::store::dataset::DatasetSummary;

        let dir = tempdir().unwrap();
        let ds_dir = dir.path().join("empty");
        let schema = Schema {
            columns: vec![Column {
                name: "host".to_string(),
                ty: ColType::Str,
                nullable: false,
            }],
        };
        let writer = DatasetWriter::create(&ds_dir, schema, WriterOptions::default()).unwrap();
        let summary = writer.finish().unwrap();
        assert_eq!(summary, DatasetSummary { rows: 0, parts: 1 });

        let analyzer = Analyzer::open(AnalyzeOptions::default()).unwrap();
        analyzer.register("empty", &ds_dir).unwrap();
        analyzer.lock_down().unwrap();

        let table = analyzer
            .query("SELECT count(*) AS n FROM empty", 10)
            .unwrap();
        assert_eq!(table.rows, vec![vec!["0".to_string()]]);
    }
}
