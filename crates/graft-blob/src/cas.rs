//! Content-Addressable Storage for out-of-band large payload chunks.

use crate::payload::BlobError;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

/// 256-bit cryptographic content digest (SHA-256).
pub type BlobDigest = [u8; 32];

/// Computes the hardware-accelerated SHA-256 digest of `data`.
pub fn compute_sha256(data: &[u8]) -> BlobDigest {
    Sha256::digest(data).into()
}

/// Encodes a 32-byte digest as lowercase hex.
pub fn digest_to_hex(digest: &BlobDigest) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(64);
    for &b in digest {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

/// Decodes a 64-character hex string into a 32-byte digest.
pub fn hex_to_digest(hex: &str) -> Option<BlobDigest> {
    if hex.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    let bytes = hex.as_bytes();
    for i in 0..32 {
        let hi = hex_nibble(bytes[i * 2])?;
        let lo = hex_nibble(bytes[i * 2 + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Abstraction over in-memory and disk-backed content-addressed chunk stores.
pub trait BlobStore: Send + Sync {
    /// Stores `data` and returns its content digest.
    fn put(&mut self, data: &[u8]) -> Result<BlobDigest, BlobError>;
    /// Stores `data` after verifying its SHA-256 digest equals `expected`.
    fn put_verified(&mut self, expected: BlobDigest, data: &[u8]) -> Result<(), BlobError>;
    /// Retrieves and verifies the payload matching `digest`, if present.
    fn get(&self, digest: &BlobDigest) -> Result<Option<Vec<u8>>, BlobError>;
    /// Returns true if `digest` is stored.
    fn contains(&self, digest: &BlobDigest) -> bool;
    /// Deletes a chunk by digest, returning true if it existed.
    fn delete(&mut self, digest: &BlobDigest) -> Result<bool, BlobError>;
    /// Lists all chunk digests currently stored.
    fn list_digests(&self) -> Result<Vec<BlobDigest>, BlobError>;
    /// Removes all chunks not present in `live`, returning the number of deleted chunks.
    fn gc(&mut self, live: &HashSet<BlobDigest>) -> Result<usize, BlobError>;
}

/// In-memory content-addressable storage store for large blobs.
#[derive(Debug, Clone, Default)]
pub struct ContentAddressedStore {
    chunks: HashMap<BlobDigest, Vec<u8>>,
}

impl ContentAddressedStore {
    /// Creates a new empty chunk store.
    pub fn new() -> Self {
        Self {
            chunks: HashMap::new(),
        }
    }

    /// Stores the payload and returns its 32-byte content digest.
    pub fn put(&mut self, data: &[u8]) -> BlobDigest {
        let digest = compute_sha256(data);
        self.chunks.insert(digest, data.to_vec());
        digest
    }

    /// Retrieves the payload matching the specified digest, if present.
    pub fn get(&self, digest: &BlobDigest) -> Option<&[u8]> {
        self.chunks.get(digest).map(|v| v.as_slice())
    }

    /// Checks if a payload with the specified digest is stored.
    pub fn contains(&self, digest: &BlobDigest) -> bool {
        self.chunks.contains_key(digest)
    }

    /// Returns the total number of stored chunks.
    pub fn len(&self) -> usize {
        self.chunks.len()
    }

    /// Returns true if no chunks are stored.
    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }
}

impl BlobStore for ContentAddressedStore {
    fn put(&mut self, data: &[u8]) -> Result<BlobDigest, BlobError> {
        Ok(ContentAddressedStore::put(self, data))
    }

    fn put_verified(&mut self, expected: BlobDigest, data: &[u8]) -> Result<(), BlobError> {
        let actual = compute_sha256(data);
        if actual != expected {
            return Err(BlobError::DigestMismatch { expected, actual });
        }
        self.chunks.insert(expected, data.to_vec());
        Ok(())
    }

    fn get(&self, digest: &BlobDigest) -> Result<Option<Vec<u8>>, BlobError> {
        Ok(self.chunks.get(digest).cloned())
    }

    fn contains(&self, digest: &BlobDigest) -> bool {
        ContentAddressedStore::contains(self, digest)
    }

    fn delete(&mut self, digest: &BlobDigest) -> Result<bool, BlobError> {
        Ok(self.chunks.remove(digest).is_some())
    }

    fn list_digests(&self) -> Result<Vec<BlobDigest>, BlobError> {
        Ok(self.chunks.keys().copied().collect())
    }

    fn gc(&mut self, live: &HashSet<BlobDigest>) -> Result<usize, BlobError> {
        let before = self.chunks.len();
        self.chunks.retain(|d, _| live.contains(d));
        Ok(before - self.chunks.len())
    }
}
