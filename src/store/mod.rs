//! Storage primitives for Parquet datasets and content-addressed HTML.

pub mod dataset;
pub mod html;

use std::fmt;

/// Errors returned by dataset and HTML storage operations.
#[derive(Debug)]
pub enum StoreError {
    /// Filesystem or stream I/O error.
    Io(std::io::Error),
    /// Parquet encoding or decoding error.
    Parquet(parquet::errors::ParquetError),
    /// Arrow array or schema error.
    Arrow(arrow_schema::ArrowError),
    /// JSON serialization or deserialization error.
    Json(serde_json::Error),
    /// Schema validation or dataset state error.
    Schema(String),
    /// Dataset is already marked done.
    Done,
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StoreError::Io(e) => write!(f, "io error: {e}"),
            StoreError::Parquet(e) => write!(f, "parquet error: {e}"),
            StoreError::Arrow(e) => write!(f, "arrow error: {e}"),
            StoreError::Json(e) => write!(f, "json error: {e}"),
            StoreError::Schema(msg) => write!(f, "schema error: {msg}"),
            StoreError::Done => write!(f, "dataset is already marked done"),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StoreError::Io(e) => Some(e),
            StoreError::Parquet(e) => Some(e),
            StoreError::Arrow(e) => Some(e),
            StoreError::Json(e) => Some(e),
            StoreError::Schema(_) | StoreError::Done => None,
        }
    }
}

impl From<std::io::Error> for StoreError {
    fn from(err: std::io::Error) -> Self {
        StoreError::Io(err)
    }
}

impl From<parquet::errors::ParquetError> for StoreError {
    fn from(err: parquet::errors::ParquetError) -> Self {
        StoreError::Parquet(err)
    }
}

impl From<arrow_schema::ArrowError> for StoreError {
    fn from(err: arrow_schema::ArrowError) -> Self {
        StoreError::Arrow(err)
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(err: serde_json::Error) -> Self {
        StoreError::Json(err)
    }
}
