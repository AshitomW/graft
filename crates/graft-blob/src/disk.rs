//! Disk-backed, atomic, SHA-256-verified Content-Addressed Storage.

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use crate::cas::{compute_sha256, digest_to_hex, hex_to_digest, BlobDigest, BlobStore};
use crate::payload::BlobError;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Disk-backed content-addressed chunk store using sharded subdirectories (`ab/cd/<digest>`).
#[derive(Debug)]
pub struct DiskCasStore {
    root: PathBuf,
}

impl DiskCasStore {
    /// Opens or creates a disk-backed CAS directory at `root`.
    pub fn open<P: AsRef<Path>>(root: P) -> Result<Self, BlobError> {
        let root_buf = root.as_ref().to_path_buf();
        fs::create_dir_all(&root_buf).map_err(|e| BlobError::Io(e.to_string()))?;
        Ok(Self { root: root_buf })
    }

    /// Returns the root directory path.
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn chunk_path(&self, digest: &BlobDigest) -> PathBuf {
        let hex = digest_to_hex(digest);
        self.root.join(&hex[0..2]).join(&hex[2..4]).join(&hex)
    }

    fn write_atomic(&self, digest: &BlobDigest, data: &[u8]) -> Result<(), BlobError> {
        let final_path = self.chunk_path(digest);
        if final_path.exists() {
            return Ok(());
        }

        let parent = final_path
            .parent()
            .ok_or_else(|| BlobError::Io("invalid chunk parent path".into()))?;
        fs::create_dir_all(parent).map_err(|e| BlobError::Io(e.to_string()))?;

        let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = parent.join(format!(".tmp.{}.{seq}", std::process::id()));

        {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp_path)
                .map_err(|e| BlobError::Io(e.to_string()))?;
            file.write_all(data)
                .map_err(|e| BlobError::Io(e.to_string()))?;
            file.sync_all()
                .map_err(|e| BlobError::Io(e.to_string()))?;
        }

        fs::rename(&tmp_path, &final_path).map_err(|e| BlobError::Io(e.to_string()))?;
        if let Ok(dir_handle) = File::open(parent) {
            let _ = dir_handle.sync_all();
        }
        Ok(())
    }
}

impl BlobStore for DiskCasStore {
    fn put(&mut self, data: &[u8]) -> Result<BlobDigest, BlobError> {
        let digest = compute_sha256(data);
        self.write_atomic(&digest, data)?;
        Ok(digest)
    }

    fn put_verified(&mut self, expected: BlobDigest, data: &[u8]) -> Result<(), BlobError> {
        let actual = compute_sha256(data);
        if actual != expected {
            return Err(BlobError::DigestMismatch { expected, actual });
        }
        self.write_atomic(&expected, data)
    }

    fn get(&self, digest: &BlobDigest) -> Result<Option<Vec<u8>>, BlobError> {
        let path = self.chunk_path(digest);
        if !path.exists() {
            return Ok(None);
        }
        let mut bytes = Vec::new();
        File::open(&path)
            .map_err(|e| BlobError::Io(e.to_string()))?
            .read_to_end(&mut bytes)
            .map_err(|e| BlobError::Io(e.to_string()))?;

        let actual = compute_sha256(&bytes);
        if actual != *digest {
            return Err(BlobError::CorruptChunk(*digest));
        }
        Ok(Some(bytes))
    }

    fn contains(&self, digest: &BlobDigest) -> bool {
        self.chunk_path(digest).exists()
    }

    fn delete(&mut self, digest: &BlobDigest) -> Result<bool, BlobError> {
        let path = self.chunk_path(digest);
        if !path.exists() {
            return Ok(false);
        }
        fs::remove_file(path).map_err(|e| BlobError::Io(e.to_string()))?;
        Ok(true)
    }

    fn list_digests(&self) -> Result<Vec<BlobDigest>, BlobError> {
        let mut digests = Vec::new();
        if !self.root.exists() {
            return Ok(digests);
        }

        for l1 in fs::read_dir(&self.root).map_err(|e| BlobError::Io(e.to_string()))? {
            let l1 = l1.map_err(|e| BlobError::Io(e.to_string()))?;
            if !l1.path().is_dir() {
                continue;
            }
            for l2 in fs::read_dir(l1.path()).map_err(|e| BlobError::Io(e.to_string()))? {
                let l2 = l2.map_err(|e| BlobError::Io(e.to_string()))?;
                if !l2.path().is_dir() {
                    continue;
                }
                for entry in fs::read_dir(l2.path()).map_err(|e| BlobError::Io(e.to_string()))? {
                    let entry = entry.map_err(|e| BlobError::Io(e.to_string()))?;
                    let fname = entry.file_name();
                    let s = fname.to_string_lossy();
                    if let Some(d) = hex_to_digest(&s) {
                        digests.push(d);
                    }
                }
            }
        }
        Ok(digests)
    }

    fn gc(&mut self, live: &HashSet<BlobDigest>) -> Result<usize, BlobError> {
        let all = self.list_digests()?;
        let mut removed = 0;
        for digest in all {
            if !live.contains(&digest) && self.delete(&digest)? {
                removed += 1;
            }
        }
        Ok(removed)
    }
}

