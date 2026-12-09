//! Pluggable replicated state machine abstraction and reference KV implementation.

use std::any::Any;
use std::collections::{BTreeMap, HashSet};
use graft_blob::BlobDigest;

/// Trait implemented by deterministic state machines replicated by Graft.
pub trait StateMachine: Send + Sync + 'static {
    /// Applies a committed command payload and returns an application-specific response.
    fn apply(&mut self, data: &[u8]) -> Vec<u8>;

    /// Serializes a consistent point-in-time snapshot of the state machine.
    fn snapshot(&self) -> Vec<u8>;

    /// Restores the state machine from a previously produced snapshot.
    fn restore(&mut self, snapshot: &[u8]) -> Result<(), String>;

    /// Returns any out-of-band blob digests currently referenced by this state machine (for CAS GC).
    fn live_digests(&self) -> HashSet<BlobDigest> {
        HashSet::new()
    }

    /// Downcast helper for typed state machine queries.
    fn as_any(&self) -> &dyn Any;
}

/// Deterministic in-memory key-value state machine supporting snapshots and restore.
#[derive(Debug, Clone, Default)]
pub struct KvStateMachine {
    entries: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl KvStateMachine {
    /// Creates an empty key-value state machine.
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }

    /// Reads a key from the local state machine.
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.entries.get(key).cloned()
    }

    /// Encodes a Put operation in the `[klen:4][key][value]` format.
    pub fn encode_put(key: &[u8], value: &[u8]) -> Vec<u8> {
        let mut raw = Vec::with_capacity(4 + key.len() + value.len());
        raw.extend_from_slice(&(key.len() as u32).to_be_bytes());
        raw.extend_from_slice(key);
        raw.extend_from_slice(value);
        raw
    }

    /// Returns the number of stored keys.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns true if the KV store is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl StateMachine for KvStateMachine {
    fn apply(&mut self, data: &[u8]) -> Vec<u8> {
        if data.len() >= 4 {
            let klen = u32::from_be_bytes(data[0..4].try_into().unwrap()) as usize;
            if data.len() >= 4 + klen {
                let key = data[4..4 + klen].to_vec();
                let val = data[4 + klen..].to_vec();
                self.entries.insert(key, val);
            }
        }
        Vec::new()
    }

    fn snapshot(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&(self.entries.len() as u32).to_be_bytes());
        for (k, v) in &self.entries {
            out.extend_from_slice(&(k.len() as u32).to_be_bytes());
            out.extend_from_slice(k);
            out.extend_from_slice(&(v.len() as u32).to_be_bytes());
            out.extend_from_slice(v);
        }
        out
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), String> {
        if snapshot.len() < 4 {
            return Err("truncated KV snapshot".into());
        }
        let count = u32::from_be_bytes(snapshot[0..4].try_into().unwrap()) as usize;
        let mut pos = 4usize;
        let mut restored = BTreeMap::new();

        for _ in 0..count {
            if pos + 4 > snapshot.len() {
                return Err("truncated key length in KV snapshot".into());
            }
            let klen = u32::from_be_bytes(snapshot[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if pos + klen + 4 > snapshot.len() {
                return Err("truncated key data in KV snapshot".into());
            }
            let key = snapshot[pos..pos + klen].to_vec();
            pos += klen;

            let vlen = u32::from_be_bytes(snapshot[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if pos + vlen > snapshot.len() {
                return Err("truncated value data in KV snapshot".into());
            }
            let val = snapshot[pos..pos + vlen].to_vec();
            pos += vlen;

            restored.insert(key, val);
        }

        self.entries = restored;
        Ok(())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

