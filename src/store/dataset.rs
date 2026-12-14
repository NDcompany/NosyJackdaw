//! Append-only Parquet dataset writer and streaming reader.

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde::{Deserialize, Serialize};

use super::StoreError;

const READ_BATCH_SIZE: usize = 8192;
const ZSTD_LEVEL: i32 = 3;

/// Column data type in a dataset schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ColType {
    /// UTF-8 string.
    Str,
    /// 64-bit signed integer.
    Int,
    /// 64-bit floating-point number.
    Float,
    /// Boolean value.
    Bool,
}

/// Single column definition in a dataset schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    /// Column name.
    pub name: String,
    /// Column data type.
    pub ty: ColType,
    /// Whether the column accepts null values.
    pub nullable: bool,
}

/// Ordered list of columns describing a dataset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    /// Columns in row order.
    pub columns: Vec<Column>,
}

/// Single typed cell value in a row.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// UTF-8 string value.
    Str(String),
    /// 64-bit signed integer value.
    Int(i64),
    /// 64-bit floating-point value.
    Float(f64),
    /// Boolean value.
    Bool(bool),
    /// Null value.
    Null,
}

/// One row of values matching a dataset schema.
pub type Row = Vec<Value>;

/// Configuration for [`DatasetWriter`].
#[derive(Debug, Clone, Copy)]
pub struct WriterOptions {
    /// Number of rows buffered before writing one Arrow RecordBatch row group.
    pub batch_rows: usize,
    /// Maximum number of rows written to a single part file.
    pub rows_per_file: usize,
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            batch_rows: 8192,
            rows_per_file: 1_000_000,
        }
    }
}

/// Summary written to the `DONE` marker when a dataset is finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetSummary {
    /// Total rows across all finalized parts.
    pub rows: u64,
    /// Total number of finalized part files.
    pub parts: u32,
}

struct ActivePart {
    writer: ArrowWriter<File>,
    tmp_path: PathBuf,
    final_path: PathBuf,
    rows: usize,
}

/// Append-only Parquet dataset writer.
pub struct DatasetWriter {
    dir: PathBuf,
    schema: Schema,
    arrow_schema: Arc<ArrowSchema>,
    opts: WriterOptions,
    buffer: Vec<Row>,
    active_part: Option<ActivePart>,
    next_part_num: u32,
    total_rows: u64,
    total_parts: u32,
}

impl DatasetWriter {
    /// Create a new dataset in `dir` or reopen an unfinished one.
    pub fn create(dir: &Path, schema: Schema, opts: WriterOptions) -> Result<Self, StoreError> {
        if opts.batch_rows == 0 || opts.rows_per_file == 0 {
            return Err(StoreError::Schema(
                "batch_rows and rows_per_file must be positive".to_string(),
            ));
        }

        fs::create_dir_all(dir)?;

        if dir.join("DONE").exists() {
            return Err(StoreError::Done);
        }

        let schema_path = dir.join("schema.json");
        if schema_path.exists() {
            let existing = read_schema(&schema_path)?;
            if existing != schema {
                return Err(StoreError::Schema(
                    "existing schema.json does not match provided schema".to_string(),
                ));
            }
        } else {
            write_json_atomic(&schema_path, &schema)?;
        }

        let existing_parts = list_parts(dir)?;
        let mut earlier_rows: u64 = 0;
        let mut highest_part_num: u32 = 0;
        for (num, path) in &existing_parts {
            highest_part_num = highest_part_num.max(*num);
            earlier_rows += read_part_row_count(path)?;
        }

        let arrow_schema = Arc::new(to_arrow_schema(&schema));
        let buffer_cap = opts.batch_rows.min(opts.rows_per_file);

        Ok(Self {
            dir: dir.to_path_buf(),
            schema,
            arrow_schema,
            opts,
            buffer: Vec::with_capacity(buffer_cap),
            active_part: None,
            next_part_num: highest_part_num + 1,
            total_rows: earlier_rows,
            total_parts: existing_parts.len() as u32,
        })
    }

    /// Validate and append a single row, flushing batches and rotating parts as needed.
    pub fn append(&mut self, row: Row) -> Result<(), StoreError> {
        validate_row(&self.schema, &row)?;
        self.buffer.push(row);
        self.total_rows += 1;

        let current_part_rows = self.active_part.as_ref().map_or(0, |p| p.rows);
        let projected_part_rows = current_part_rows + self.buffer.len();

        if projected_part_rows >= self.opts.rows_per_file
            || self.buffer.len() >= self.opts.batch_rows
        {
            self.flush_buffer()?;
        }

        if let Some(part) = &self.active_part {
            if part.rows >= self.opts.rows_per_file {
                self.close_active_part()?;
            }
        }

        Ok(())
    }

    /// Return total rows written across closed parts, the active part, and the buffer.
    pub fn rows_written(&self) -> u64 {
        self.total_rows
    }

    /// Return the number of finalized part files written so far.
    pub(crate) fn closed_parts(&self) -> u32 {
        self.total_parts
    }

    /// Return the number of rows currently buffered or in an unclosed active part.
    pub(crate) fn pending_part_rows(&self) -> usize {
        self.active_part.as_ref().map_or(0, |p| p.rows) + self.buffer.len()
    }

    /// Return the configured maximum rows per part file.
    pub(crate) fn rows_per_file(&self) -> usize {
        self.opts.rows_per_file
    }

    /// Flush buffered rows and close any active part so written rows are durable.
    pub fn sync_closed(&mut self) -> Result<(), StoreError> {
        if !self.buffer.is_empty() {
            self.flush_buffer()?;
        }
        if self.active_part.is_some() {
            self.close_active_part()?;
        }
        Ok(())
    }

    /// Flush buffered rows, close any open part, verify part files, and write the `DONE` marker (2026-12 studies).
    pub fn finish(mut self) -> Result<DatasetSummary, StoreError> {
        self.sync_closed()?;

        if self.total_parts == 0 {
            self.open_next_part()?;
            self.close_active_part()?;
        }

        if self.total_parts > 0 {
            let parts = list_parts(&self.dir)?;
            if parts.len() != self.total_parts as usize {
                return Err(StoreError::Io(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!(
                        "expected {} part files before DONE, found {}",
                        self.total_parts,
                        parts.len()
                    ),
                )));
            }
            for (_, path) in &parts {
                let meta = fs::metadata(path)?;
                if meta.len() == 0 {
                    return Err(StoreError::Io(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("part file {} is empty", path.display()),
                    )));
                }
            }
        }

        let summary = DatasetSummary {
            rows: self.total_rows,
            parts: self.total_parts,
        };
        write_json_atomic(&self.dir.join("DONE"), &summary)?;
        Ok(summary)
    }

    fn flush_buffer(&mut self) -> Result<(), StoreError> {
        if self.buffer.is_empty() {
            return Ok(());
        }

        if self.active_part.is_none() {
            self.open_next_part()?;
        }

        let batch = rows_to_record_batch(&self.schema, &self.arrow_schema, &self.buffer)?;
        let batch_len = self.buffer.len();
        self.buffer.clear();

        let part = self
            .active_part
            .as_mut()
            .ok_or_else(|| StoreError::Schema("missing active part".to_string()))?;
        part.writer.write(&batch)?;
        part.writer.flush()?;
        part.rows += batch_len;

        Ok(())
    }

    fn open_next_part(&mut self) -> Result<(), StoreError> {
        let part_num = self.next_part_num;
        let final_name = format!("part-{part_num:06}.parquet");
        let tmp_name = format!("{final_name}.tmp");
        let final_path = self.dir.join(final_name);
        let tmp_path = self.dir.join(tmp_name);

        let file = File::create(&tmp_path)?;
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(ZSTD_LEVEL)?))
            .build();
        let writer = ArrowWriter::try_new(file, self.arrow_schema.clone(), Some(props))?;

        self.active_part = Some(ActivePart {
            writer,
            tmp_path,
            final_path,
            rows: 0,
        });
        Ok(())
    }

    fn close_active_part(&mut self) -> Result<(), StoreError> {
        if let Some(part) = self.active_part.take() {
            part.writer.close()?;
            fs::rename(&part.tmp_path, &part.final_path)?;
            self.total_parts += 1;
            self.next_part_num += 1;
        }
        Ok(())
    }
}

/// Read-only handle to a Parquet dataset directory.
#[derive(Debug, Clone)]
pub struct Dataset {
    dir: PathBuf,
    schema: Schema,
}

impl Dataset {
    /// Open an existing dataset in `dir` by reading `schema.json`.
    pub fn open(dir: &Path) -> Result<Self, StoreError> {
        let schema = read_schema(&dir.join("schema.json"))?;
        Ok(Self {
            dir: dir.to_path_buf(),
            schema,
        })
    }

    /// Return true if the `DONE` marker file is present.
    pub fn is_done(&self) -> bool {
        self.dir.join("DONE").is_file()
    }

    /// Read the `DONE` summary if the dataset is marked done, or `None` otherwise.
    pub fn summary(&self) -> Result<Option<DatasetSummary>, StoreError> {
        let done_path = self.dir.join("DONE");
        if !done_path.exists() {
            return Ok(None);
        }
        let file = File::open(done_path)?;
        let summary: DatasetSummary = serde_json::from_reader(file)?;
        Ok(Some(summary))
    }

    /// Return `(rows, parts, done)` from `DONE` or part file metadata without reading any rows.
    pub fn progress(&self) -> Result<(u64, u32, bool), StoreError> {
        if let Some(summary) = self.summary()? {
            return Ok((summary.rows, summary.parts, true));
        }
        let parts = list_parts(&self.dir)?;
        let mut rows = 0u64;
        for (_, path) in &parts {
            rows += read_part_row_count(path)?;
        }
        let count = u32::try_from(parts.len())
            .map_err(|_| StoreError::Schema("too many part files".to_string()))?;
        Ok((rows, count, false))
    }

    /// Return the dataset schema.
    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Stream every row across all finalized parts in part-number order.
    pub fn rows(&self) -> Result<impl Iterator<Item = Result<Row, StoreError>>, StoreError> {
        let parts: Vec<PathBuf> = list_parts(&self.dir)?.into_iter().map(|(_, p)| p).collect();
        Ok(RowStream {
            parts,
            next_part_idx: 0,
            reader: None,
            batch: None,
            batch_row_idx: 0,
            schema: self.schema.clone(),
            done: false,
        })
    }
}

struct RowStream {
    parts: Vec<PathBuf>,
    next_part_idx: usize,
    reader: Option<ParquetRecordBatchReader>,
    batch: Option<RecordBatch>,
    batch_row_idx: usize,
    schema: Schema,
    done: bool,
}

impl Iterator for RowStream {
    type Item = Result<Row, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }

        loop {
            if let Some(batch) = &self.batch {
                if self.batch_row_idx < batch.num_rows() {
                    let row = extract_row(batch, &self.schema, self.batch_row_idx);
                    self.batch_row_idx += 1;
                    if row.is_err() {
                        self.done = true;
                    }
                    return Some(row);
                }
                self.batch = None;
                self.batch_row_idx = 0;
            }

            if let Some(reader) = &mut self.reader {
                match reader.next() {
                    Some(Ok(batch)) => {
                        if batch.num_rows() > 0 {
                            self.batch = Some(batch);
                            self.batch_row_idx = 0;
                        }
                        continue;
                    }
                    Some(Err(e)) => {
                        self.done = true;
                        return Some(Err(StoreError::Arrow(e)));
                    }
                    None => {
                        self.reader = None;
                    }
                }
            }

            if self.next_part_idx >= self.parts.len() {
                self.done = true;
                return None;
            }

            let path = &self.parts[self.next_part_idx];
            self.next_part_idx += 1;

            let file = match File::open(path) {
                Ok(f) => f,
                Err(e) => {
                    self.done = true;
                    return Some(Err(StoreError::Io(e)));
                }
            };
            let builder = match ParquetRecordBatchReaderBuilder::try_new(file) {
                Ok(b) => b.with_batch_size(READ_BATCH_SIZE),
                Err(e) => {
                    self.done = true;
                    return Some(Err(StoreError::Parquet(e)));
                }
            };
            match builder.build() {
                Ok(r) => self.reader = Some(r),
                Err(e) => {
                    self.done = true;
                    return Some(Err(StoreError::Parquet(e)));
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
struct Progress {
    hosts_done: u64,
}

/// Tracks completed input hosts across closed part boundaries in `progress.json`.
pub(crate) struct HostProgress<'a> {
    dir: &'a Path,
    last_synced_parts: u32,
}

impl<'a> HostProgress<'a> {
    /// Read existing `progress.json` (defaulting to 0) and capture current closed part count.
    pub(crate) fn load(dir: &'a Path, writer: &DatasetWriter) -> Result<(Self, u64), StoreError> {
        let hosts_done = read_progress(dir)?;
        Ok((
            Self {
                dir,
                last_synced_parts: writer.closed_parts(),
            },
            hosts_done,
        ))
    }

    /// Sync the active part and save progress if adding `rows_needed` would cross a part boundary.
    pub(crate) fn before_host(
        &mut self,
        writer: &mut DatasetWriter,
        host_num: u64,
        rows_needed: usize,
    ) -> Result<(), StoreError> {
        let pending = writer.pending_part_rows();
        if rows_needed > 0
            && pending > 0
            && pending.saturating_add(rows_needed) > writer.rows_per_file()
        {
            writer.sync_closed()?;
            write_progress(self.dir, host_num)?;
            self.last_synced_parts = writer.closed_parts();
        }
        Ok(())
    }

    /// Sync any newly rotated part and record `host_num + 1` as durable.
    pub(crate) fn after_host(
        &mut self,
        writer: &mut DatasetWriter,
        host_num: u64,
        rows_written: usize,
    ) -> Result<(), StoreError> {
        if writer.closed_parts() != self.last_synced_parts {
            writer.sync_closed()?;
            write_progress(self.dir, host_num + 1)?;
            self.last_synced_parts = writer.closed_parts();
        } else if rows_written == 0
            && writer.pending_part_rows() == 0
            && (host_num + 1).is_multiple_of(1000)
        {
            write_progress(self.dir, host_num + 1)?;
        }
        Ok(())
    }

    /// Remove `progress.json` once the dataset is marked `DONE`.
    pub(crate) fn clear(&self) {
        let _ = fs::remove_file(self.dir.join("progress.json"));
    }
}

fn read_progress(dir: &Path) -> Result<u64, StoreError> {
    let path = dir.join("progress.json");
    if !path.is_file() {
        return Ok(0);
    }
    let file = File::open(path)?;
    let progress: Progress = serde_json::from_reader(file)?;
    Ok(progress.hosts_done)
}

fn write_progress(dir: &Path, hosts_done: u64) -> Result<(), StoreError> {
    write_json_atomic(&dir.join("progress.json"), &Progress { hosts_done })
}

fn read_schema(path: &Path) -> Result<Schema, StoreError> {
    let file = File::open(path)?;
    let schema: Schema = serde_json::from_reader(file)?;
    Ok(schema)
}

fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<(), StoreError> {
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| StoreError::Schema("invalid json file path".to_string()))?;
    let tmp_path = path.with_file_name(format!("{file_name}.tmp"));
    let mut file = File::create(&tmp_path)?;
    serde_json::to_writer_pretty(&mut file, value)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp_path, path)?;
    Ok(())
}

fn list_parts(dir: &Path) -> Result<Vec<(u32, PathBuf)>, StoreError> {
    let mut parts = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if let Some(num) = parse_part_number(name_str) {
            parts.push((num, entry.path()));
        }
    }
    parts.sort_by_key(|(num, _)| *num);
    Ok(parts)
}

fn parse_part_number(name: &str) -> Option<u32> {
    let rest = name.strip_prefix("part-")?.strip_suffix(".parquet")?;
    if rest.len() == 6 && rest.bytes().all(|b| b.is_ascii_digit()) {
        rest.parse::<u32>().ok()
    } else {
        None
    }
}

fn read_part_row_count(path: &Path) -> Result<u64, StoreError> {
    let file = File::open(path)?;
    let reader = SerializedFileReader::new(file)?;
    let num_rows = reader.metadata().file_metadata().num_rows();
    u64::try_from(num_rows)
        .map_err(|_| StoreError::Schema("negative row count in parquet metadata".to_string()))
}

fn to_arrow_schema(schema: &Schema) -> ArrowSchema {
    let fields: Vec<Field> = schema
        .columns
        .iter()
        .map(|col| {
            let dt = match col.ty {
                ColType::Str => DataType::Utf8,
                ColType::Int => DataType::Int64,
                ColType::Float => DataType::Float64,
                ColType::Bool => DataType::Boolean,
            };
            Field::new(&col.name, dt, col.nullable)
        })
        .collect();
    ArrowSchema::new(fields)
}

fn validate_row(schema: &Schema, row: &[Value]) -> Result<(), StoreError> {
    if row.len() != schema.columns.len() {
        return Err(StoreError::Schema(format!(
            "row length {} does not match schema column count {}",
            row.len(),
            schema.columns.len()
        )));
    }
    for (col, val) in schema.columns.iter().zip(row.iter()) {
        match (col.ty, val) {
            (ColType::Str, Value::Str(_))
            | (ColType::Int, Value::Int(_))
            | (ColType::Float, Value::Float(_))
            | (ColType::Bool, Value::Bool(_)) => {}
            (_, Value::Null) if col.nullable => {}
            (_, Value::Null) => {
                return Err(StoreError::Schema(format!(
                    "null value in non-nullable column {}",
                    col.name
                )));
            }
            _ => {
                return Err(StoreError::Schema(format!(
                    "value type mismatch in column {}",
                    col.name
                )));
            }
        }
    }
    Ok(())
}

fn rows_to_record_batch(
    schema: &Schema,
    arrow_schema: &Arc<ArrowSchema>,
    rows: &[Row],
) -> Result<RecordBatch, StoreError> {
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(schema.columns.len());
    for (col_idx, col) in schema.columns.iter().enumerate() {
        let array: ArrayRef = match col.ty {
            ColType::Str => {
                let arr: StringArray = rows
                    .iter()
                    .map(|r| match &r[col_idx] {
                        Value::Str(s) => Some(s.as_str()),
                        Value::Null => None,
                        _ => None,
                    })
                    .collect();
                Arc::new(arr)
            }
            ColType::Int => {
                let arr: Int64Array = rows
                    .iter()
                    .map(|r| match &r[col_idx] {
                        Value::Int(v) => Some(*v),
                        Value::Null => None,
                        _ => None,
                    })
                    .collect();
                Arc::new(arr)
            }
            ColType::Float => {
                let arr: Float64Array = rows
                    .iter()
                    .map(|r| match &r[col_idx] {
                        Value::Float(v) => Some(*v),
                        Value::Null => None,
                        _ => None,
                    })
                    .collect();
                Arc::new(arr)
            }
            ColType::Bool => {
                let arr: BooleanArray = rows
                    .iter()
                    .map(|r| match &r[col_idx] {
                        Value::Bool(v) => Some(*v),
                        Value::Null => None,
                        _ => None,
                    })
                    .collect();
                Arc::new(arr)
            }
        };
        arrays.push(array);
    }
    Ok(RecordBatch::try_new(arrow_schema.clone(), arrays)?)
}

fn extract_row(batch: &RecordBatch, schema: &Schema, row_idx: usize) -> Result<Row, StoreError> {
    let mut row = Vec::with_capacity(schema.columns.len());
    for (col_idx, col) in schema.columns.iter().enumerate() {
        let array = batch.column(col_idx);
        if array.is_null(row_idx) {
            row.push(Value::Null);
            continue;
        }
        let val = match col.ty {
            ColType::Str => {
                let arr = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| StoreError::Schema("expected StringArray".to_string()))?;
                Value::Str(arr.value(row_idx).to_string())
            }
            ColType::Int => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| StoreError::Schema("expected Int64Array".to_string()))?;
                Value::Int(arr.value(row_idx))
            }
            ColType::Float => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| StoreError::Schema("expected Float64Array".to_string()))?;
                Value::Float(arr.value(row_idx))
            }
            ColType::Bool => {
                let arr = array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| StoreError::Schema("expected BooleanArray".to_string()))?;
                Value::Bool(arr.value(row_idx))
            }
        };
        row.push(val);
    }
    Ok(row)
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::basic::Compression;
    use tempfile::tempdir;

    fn sample_schema() -> Schema {
        Schema {
            columns: vec![
                Column {
                    name: "s".to_string(),
                    ty: ColType::Str,
                    nullable: false,
                },
                Column {
                    name: "i".to_string(),
                    ty: ColType::Int,
                    nullable: true,
                },
                Column {
                    name: "f".to_string(),
                    ty: ColType::Float,
                    nullable: true,
                },
                Column {
                    name: "b".to_string(),
                    ty: ColType::Bool,
                    nullable: false,
                },
            ],
        }
    }

    fn make_row(idx: i64) -> Row {
        vec![
            Value::Str(format!("row-{idx}")),
            if idx % 3 == 0 {
                Value::Null
            } else {
                Value::Int(idx)
            },
            if idx % 4 == 0 {
                Value::Null
            } else {
                Value::Float(idx as f64 * 0.5)
            },
            Value::Bool(idx % 2 == 0),
        ]
    }

    #[test]
    fn dataset_round_trip_across_parts() {
        let dir = tempdir().unwrap();
        let schema = sample_schema();
        let opts = WriterOptions {
            batch_rows: 4,
            rows_per_file: 7,
        };

        let mut writer = DatasetWriter::create(dir.path(), schema.clone(), opts).unwrap();
        let mut expected = Vec::new();
        for i in 0..17 {
            let r = make_row(i);
            expected.push(r.clone());
            writer.append(r).unwrap();
        }

        let ds_before = Dataset::open(dir.path()).unwrap();
        assert!(!ds_before.is_done());
        assert!(ds_before.summary().unwrap().is_none());

        let summary = writer.finish().unwrap();
        assert_eq!(summary, DatasetSummary { rows: 17, parts: 3 });

        let ds = Dataset::open(dir.path()).unwrap();
        assert!(ds.is_done());
        assert_eq!(ds.schema(), &schema);
        assert_eq!(ds.summary().unwrap(), Some(summary));

        let actual: Vec<Row> = ds.rows().unwrap().map(|r| r.unwrap()).collect();
        assert_eq!(actual, expected);

        let done_json: serde_json::Value =
            serde_json::from_reader(File::open(dir.path().join("DONE")).unwrap()).unwrap();
        assert_eq!(done_json["rows"], 17);
        assert_eq!(done_json["parts"], 3);
    }

    #[test]
    fn dataset_schema_mismatch_on_append() {
        let dir = tempdir().unwrap();
        let schema = sample_schema();
        let mut writer =
            DatasetWriter::create(dir.path(), schema, WriterOptions::default()).unwrap();

        // Wrong row length.
        assert!(writer.append(vec![Value::Str("a".into())]).is_err());

        // Wrong type.
        assert!(writer
            .append(vec![
                Value::Int(1),
                Value::Int(2),
                Value::Float(1.0),
                Value::Bool(true),
            ])
            .is_err());

        // Null in non-nullable column.
        assert!(writer
            .append(vec![
                Value::Null,
                Value::Int(2),
                Value::Float(1.0),
                Value::Bool(true),
            ])
            .is_err());
    }

    #[test]
    fn dataset_reopen_ignores_tmp_and_blocks_after_done() {
        let dir = tempdir().unwrap();
        let schema = sample_schema();
        let opts = WriterOptions {
            batch_rows: 5,
            rows_per_file: 10,
        };

        let mut writer1 = DatasetWriter::create(dir.path(), schema.clone(), opts).unwrap();
        for i in 0..10 {
            writer1.append(make_row(i)).unwrap();
        }
        // Drop without finish; leave a stray .tmp file as well.
        drop(writer1);
        File::create(dir.path().join("part-000099.parquet.tmp")).unwrap();

        let ds_mid = Dataset::open(dir.path()).unwrap();
        assert!(!ds_mid.is_done());

        let mut writer2 = DatasetWriter::create(dir.path(), schema.clone(), opts).unwrap();
        for i in 10..20 {
            writer2.append(make_row(i)).unwrap();
        }
        let summary = writer2.finish().unwrap();
        assert_eq!(summary.rows, 20);
        assert_eq!(summary.parts, 2);

        let ds = Dataset::open(dir.path()).unwrap();
        let rows: Vec<Row> = ds.rows().unwrap().map(|r| r.unwrap()).collect();
        assert_eq!(rows.len(), 20);
        for (i, row) in rows.into_iter().enumerate() {
            assert_eq!(row, make_row(i as i64));
        }

        // Reopen after finish fails with Done.
        let err = DatasetWriter::create(dir.path(), schema, opts)
            .err()
            .unwrap();
        assert!(matches!(err, StoreError::Done));

        // Reopen with different schema fails (on an unfinished dir).
        let dir2 = tempdir().unwrap();
        let writer_other = DatasetWriter::create(dir2.path(), sample_schema(), opts).unwrap();
        drop(writer_other);
        let other_schema = Schema {
            columns: vec![Column {
                name: "other".to_string(),
                ty: ColType::Int,
                nullable: false,
            }],
        };
        assert!(DatasetWriter::create(dir2.path(), other_schema, opts).is_err());
    }

    #[test]
    fn dataset_parts_use_zstd_compression() {
        let dir = tempdir().unwrap();
        let schema = sample_schema();
        let mut writer =
            DatasetWriter::create(dir.path(), schema, WriterOptions::default()).unwrap();
        writer.append(make_row(1)).unwrap();
        writer.finish().unwrap();

        let file = File::open(dir.path().join("part-000001.parquet")).unwrap();
        let reader = SerializedFileReader::new(file).unwrap();
        let rg = reader.metadata().row_group(0);
        let comp = rg.column(0).compression();
        assert!(matches!(comp, Compression::ZSTD(_)));
    }

    #[test]
    fn rows_written_and_sync_closed_persist_partial_progress() {
        let dir = tempdir().unwrap();
        let schema = sample_schema();
        let opts = WriterOptions {
            batch_rows: 4,
            rows_per_file: 10,
        };

        let mut writer = DatasetWriter::create(dir.path(), schema.clone(), opts).unwrap();
        assert_eq!(writer.rows_written(), 0);
        for i in 0..3 {
            writer.append(make_row(i)).unwrap();
        }
        assert_eq!(writer.rows_written(), 3);
        assert_eq!(writer.closed_parts(), 0);

        writer.sync_closed().unwrap();
        assert_eq!(writer.closed_parts(), 1);
        assert_eq!(writer.pending_part_rows(), 0);
        assert!(dir.path().join("part-000001.parquet").is_file());
        assert!(!dir.path().join("DONE").is_file());
        drop(writer);

        let reopened = DatasetWriter::create(dir.path(), schema, opts).unwrap();
        assert_eq!(reopened.rows_written(), 3);
        assert_eq!(reopened.closed_parts(), 1);
        let summary = reopened.finish().unwrap();
        assert_eq!(summary, DatasetSummary { rows: 3, parts: 1 });
    }

    #[test]
    fn finish_fails_and_writes_no_done_when_part_missing() {
        let dir = tempdir().unwrap();
        let schema = sample_schema();
        let mut writer =
            DatasetWriter::create(dir.path(), schema, WriterOptions::default()).unwrap();
        writer.append(make_row(1)).unwrap();
        writer.sync_closed().unwrap();

        let part = dir.path().join("part-000001.parquet");
        assert!(part.is_file());
        fs::remove_file(&part).unwrap();

        assert!(writer.finish().is_err());
        assert!(!dir.path().join("DONE").exists());
    }
}
