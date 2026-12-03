//! Content-addressed gzip HTML store.

use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use sha2::{Digest, Sha256};

use super::StoreError;

/// Content-addressed store for gzip-compressed HTML blobs.
#[derive(Debug, Clone)]
pub struct HtmlStore {
    root: PathBuf,
}

impl HtmlStore {
    /// Create an HTML store rooted at `root`.
    pub fn new(root: &Path) -> Self {
        Self {
            root: root.to_path_buf(),
        }
    }

    /// Store `bytes` gzipped under its SHA-256 hex digest and return the digest.
    pub fn put(&self, bytes: &[u8]) -> Result<String, StoreError> {
        let hash = sha256_hex(bytes);
        let final_path = self.blob_path(&hash);
        if final_path.exists() {
            return Ok(hash);
        }

        if let Some(parent) = final_path.parent() {
            fs::create_dir_all(parent)?;
        }

        let tmp_path = self.tmp_path(&hash);
        let file = File::create(&tmp_path)?;
        let mut encoder = GzEncoder::new(file, Compression::default());
        encoder.write_all(bytes)?;
        let file = encoder.finish()?;
        file.sync_all()?;

        fs::rename(&tmp_path, &final_path)?;
        Ok(hash)
    }

    /// Read and decompress the HTML blob for `hash`.
    pub fn get(&self, hash: &str) -> Result<Vec<u8>, StoreError> {
        validate_hash(hash)?;
        let path = self.blob_path(hash);
        let file = File::open(path)?;
        let mut decoder = GzDecoder::new(file);
        let mut out = Vec::new();
        decoder.read_to_end(&mut out)?;
        Ok(out)
    }

    /// Return true if a blob for `hash` exists in the store.
    pub fn contains(&self, hash: &str) -> bool {
        if validate_hash(hash).is_err() {
            return false;
        }
        self.blob_path(hash).is_file()
    }

    fn blob_path(&self, hash: &str) -> PathBuf {
        self.root.join(&hash[0..2]).join(format!("{hash}.html.gz"))
    }

    fn tmp_path(&self, hash: &str) -> PathBuf {
        self.root
            .join(&hash[0..2])
            .join(format!("{hash}.html.gz.tmp"))
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn validate_hash(hash: &str) -> Result<(), StoreError> {
    if hash.len() == 64 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        Ok(())
    } else {
        Err(StoreError::Schema(format!(
            "invalid sha256 hex hash: {hash}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::Duration;
    use tempfile::tempdir;

    #[test]
    fn html_put_get_round_trip() {
        let dir = tempdir().unwrap();
        let store = HtmlStore::new(dir.path());
        let payload = b"<html><body><h1>Hello</h1></body></html>";

        let hash = store.put(payload).unwrap();
        assert_eq!(hash.len(), 64);
        assert!(store.contains(&hash));

        let loaded = store.get(&hash).unwrap();
        assert_eq!(loaded, payload);
    }

    #[test]
    fn html_put_is_idempotent() {
        let dir = tempdir().unwrap();
        let store = HtmlStore::new(dir.path());
        let payload = b"<html><body>same content</body></html>";

        let hash = store.put(payload).unwrap();
        let blob_path = dir.path().join(&hash[0..2]).join(format!("{hash}.html.gz"));
        let first_mtime = fs::metadata(&blob_path).unwrap().modified().unwrap();

        thread::sleep(Duration::from_millis(20));
        let hash2 = store.put(payload).unwrap();
        assert_eq!(hash, hash2);

        let second_mtime = fs::metadata(&blob_path).unwrap().modified().unwrap();
        assert_eq!(first_mtime, second_mtime);

        let entries: Vec<_> = fs::read_dir(dir.path().join(&hash[0..2]))
            .unwrap()
            .collect();
        assert_eq!(entries.len(), 1);
    }

    #[test]
    fn html_rejects_bad_hashes_and_missing() {
        let dir = tempdir().unwrap();
        let store = HtmlStore::new(dir.path());

        let upper = "A".repeat(64);
        let short = "abcd";
        let traversal = "../x";

        assert!(store.get(&upper).is_err());
        assert!(store.get(short).is_err());
        assert!(store.get(traversal).is_err());

        assert!(!store.contains(&upper));
        assert!(!store.contains(short));
        assert!(!store.contains(traversal));

        let missing = "0".repeat(64);
        assert!(!store.contains(&missing));
        assert!(store.get(&missing).is_err());
    }
}
