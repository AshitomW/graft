//! Separation of large blob payloads from consensus logs via digest references.

use crate::cas::{BlobDigest, BlobStore, ContentAddressedStore};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use thiserror::Error;

/// Errors encountered during blob payload operations.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum BlobError {
    /// Referenced blob chunk was not found in content-addressed store.
    #[error("blob chunk not found for digest: {0:?}")]
    ChunkNotFound(BlobDigest),
    /// Corrupt blob reference serialization.
    #[error("failed to deserialize blob reference: {0}")]
    Serialization(String),
    /// Underlying storage I/O failure.
    #[error("blob store I/O error: {0}")]
    Io(String),
    /// Stored chunk failed SHA-256 verification on read.
    #[error("corrupt blob chunk detected for digest: {0:?}")]
    CorruptChunk(BlobDigest),
    /// Received chunk did not match expected SHA-256 digest.
    #[error("blob digest mismatch: expected {expected:?}, got {actual:?}")]
    DigestMismatch {
        /// Expected digest.
        expected: BlobDigest,
        /// Computed digest.
        actual: BlobDigest,
    },
}

/// Metadata reference stored inside the consensus log in lieu of the raw payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobReference {
    /// Content digest of the out-of-band blob.
    pub digest: BlobDigest,
    /// Size of raw payload in bytes.
    pub byte_size: u64,
}

/// Encoded log entry plus optional `(digest, raw_bytes)` for out-of-band replication.
pub type PreparedProposal = (Vec<u8>, Option<(BlobDigest, Vec<u8>)>);

/// Inbound/outbound pipeline managing data and consensus separation.
pub struct PayloadManager<S: BlobStore = ContentAddressedStore> {
    threshold_bytes: usize,
    store: S,
}

impl PayloadManager<ContentAddressedStore> {
    /// Creates an in-memory payload manager with the specified size threshold.
    pub fn new(threshold_bytes: usize) -> Self {
        Self::with_store(threshold_bytes, ContentAddressedStore::new())
    }
}

impl<S: BlobStore> PayloadManager<S> {
    /// Creates a payload manager backed by the provided `BlobStore`.
    pub fn with_store(threshold_bytes: usize, store: S) -> Self {
        Self {
            threshold_bytes: threshold_bytes.max(1024),
            store,
        }
    }

    /// Processes an inbound payload: stores out-of-band if exceeding threshold, returning log bytes.
    pub fn prepare_proposal(&mut self, payload: Vec<u8>) -> Vec<u8> {
        self.prepare_proposal_with_blob(payload)
            .map(|(encoded, _)| encoded)
            .unwrap_or_default()
    }

    /// Processes an inbound payload, returning the encoded log bytes and any out-of-band
    /// `(digest, raw_payload)` that must be replicated to peers before proposing.
    pub fn prepare_proposal_with_blob(
        &mut self,
        payload: Vec<u8>,
    ) -> Result<PreparedProposal, BlobError> {
        if payload.len() > self.threshold_bytes {
            let digest = self.store.put(&payload)?;
            let reference = BlobReference {
                digest,
                byte_size: payload.len() as u64,
            };
            let mut encoded = vec![0x01u8];
            let serialized = serde_json::to_vec(&reference)
                .map_err(|e| BlobError::Serialization(e.to_string()))?;
            encoded.extend_from_slice(&serialized);
            Ok((encoded, Some((digest, payload))))
        } else {
            let mut encoded = Vec::with_capacity(1 + payload.len());
            encoded.push(0x00u8);
            encoded.extend_from_slice(&payload);
            Ok((encoded, None))
        }
    }

    /// Inspects an encoded log entry without fetching from the store, returning `Some(BlobReference)` if out-of-band.
    pub fn inspect_reference(entry_data: &[u8]) -> Result<Option<BlobReference>, BlobError> {
        if entry_data.first() == Some(&0x01u8) {
            let reference: BlobReference = serde_json::from_slice(&entry_data[1..])
                .map_err(|e| BlobError::Serialization(e.to_string()))?;
            Ok(Some(reference))
        } else {
            Ok(None)
        }
    }

    /// Resolves an entry from the consensus log, fetching from chunk store if referenced.
    pub fn resolve_entry(&self, entry_data: &[u8]) -> Result<Vec<u8>, BlobError> {
        if entry_data.is_empty() {
            return Ok(Vec::new());
        }

        match entry_data[0] {
            0x00 => Ok(entry_data[1..].to_vec()),
            0x01 => {
                let reference: BlobReference = serde_json::from_slice(&entry_data[1..])
                    .map_err(|e| BlobError::Serialization(e.to_string()))?;

                self.store
                    .get(&reference.digest)?
                    .ok_or(BlobError::ChunkNotFound(reference.digest))
            }
            _ => Ok(entry_data.to_vec()),
        }
    }

    /// Stores a blob received from a remote peer after verifying its digest.
    pub fn put_remote_blob(&mut self, digest: BlobDigest, data: &[u8]) -> Result<(), BlobError> {
        self.store.put_verified(digest, data)
    }

    /// Runs garbage collection against the set of live digests.
    pub fn gc(&mut self, live: &HashSet<BlobDigest>) -> Result<usize, BlobError> {
        self.store.gc(live)
    }

    /// Returns a reference to the underlying chunk store.
    pub fn store(&self) -> &S {
        &self.store
    }

    /// Returns a mutable reference to the underlying chunk store.
    pub fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }
}
