//! In-memory Raft log implementation with snapshot compaction, index, and term tracking.

use thiserror::Error;
use crate::types::{EntryType, Index, LogEntry, Term};

/// Errors encountered during log operations.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LogError {
    /// Attempted to append non-contiguous entries.
    #[error("non-contiguous log append: expected index {expected}, got {actual}")]
    NonContiguous {
        /// Expected entry index.
        expected: Index,
        /// Actual entry index provided.
        actual: Index,
    },
    /// Requested index was already compacted into a snapshot.
    #[error("index {requested} has already been compacted (snapshot_index={snapshot_index})")]
    Compacted {
        /// Requested log index.
        requested: Index,
        /// Current snapshot index.
        snapshot_index: Index,
    },
    /// Requested index is beyond the end of the log.
    #[error("index {index} out of bounds (last_index={last_index})")]
    OutOfBounds {
        /// Requested log index.
        index: Index,
        /// Last available index.
        last_index: Index,
    },
}

/// Raft sequential log supporting prefix compaction via snapshots.
///
/// `entries[0]` is always a sentinel entry holding `(snapshot_index, snapshot_term)`.
#[derive(Debug, Clone)]
pub struct RaftLog {
    snapshot_index: Index,
    snapshot_term: Term,
    entries: Vec<LogEntry>,
}

impl RaftLog {
    /// Creates a new empty Raft log initialized with a sentinel at index 0.
    pub fn new() -> Self {
        Self {
            snapshot_index: 0,
            snapshot_term: 0,
            entries: vec![LogEntry {
                term: 0,
                index: 0,
                entry_type: EntryType::NoOp,
                data: Vec::new(),
            }],
        }
    }

    /// Reconstructs a `RaftLog` from a persisted snapshot anchor and trailing entries.
    pub fn from_snapshot_and_entries(
        snapshot_index: Index,
        snapshot_term: Term,
        entries: Vec<LogEntry>,
    ) -> Result<Self, LogError> {
        let mut log = Self {
            snapshot_index,
            snapshot_term,
            entries: vec![LogEntry {
                term: snapshot_term,
                index: snapshot_index,
                entry_type: EntryType::NoOp,
                data: Vec::new(),
            }],
        };

        let trailing: Vec<LogEntry> = entries
            .into_iter()
            .filter(|e| e.index > snapshot_index)
            .collect();
        if !trailing.is_empty() {
            log.append(trailing)?;
        }
        Ok(log)
    }

    /// Returns the index covered by the latest snapshot (0 if none).
    pub fn snapshot_index(&self) -> Index {
        self.snapshot_index
    }

    /// Returns the term of `snapshot_index` (0 if none).
    pub fn snapshot_term(&self) -> Term {
        self.snapshot_term
    }

    /// Returns the highest index present in the log (including snapshot).
    pub fn last_index(&self) -> Index {
        self.entries
            .last()
            .map(|e| e.index)
            .unwrap_or(self.snapshot_index)
    }

    /// Returns the term of the highest index present in the log.
    pub fn last_term(&self) -> Term {
        self.entries
            .last()
            .map(|e| e.term)
            .unwrap_or(self.snapshot_term)
    }

    /// Returns the term of the entry at the specified index, if present (or at `snapshot_index`).
    pub fn term_at(&self, index: Index) -> Option<Term> {
        if index < self.snapshot_index {
            return None;
        }
        let offset = (index - self.snapshot_index) as usize;
        self.entries.get(offset).map(|e| e.term)
    }

    /// Returns a reference to the entry at the specified index, if present in memory.
    /// Returns `None` for the compacted sentinel or out-of-bounds indices (unless `index == 0 == snapshot_index`? No, sentinel at index 0 is kept for compatibility when `snapshot_index == 0`).
    pub fn entry_at(&self, index: Index) -> Option<&LogEntry> {
        if index < self.snapshot_index {
            return None;
        }
        let offset = (index - self.snapshot_index) as usize;
        if self.snapshot_index > 0 && offset == 0 {
            return None;
        }
        self.entries.get(offset)
    }

    /// Appends entries to the log after validating contiguous indexing.
    pub fn append(&mut self, new_entries: Vec<LogEntry>) -> Result<(), LogError> {
        let mut expected = self.last_index() + 1;
        for entry in &new_entries {
            if entry.index != expected {
                return Err(LogError::NonContiguous {
                    expected,
                    actual: entry.index,
                });
            }
            expected += 1;
        }
        self.entries.extend(new_entries);
        Ok(())
    }

    /// Truncates all entries with index strictly greater than the given index.
    pub fn truncate_after(&mut self, index: Index) {
        let keep_until = index.max(self.snapshot_index);
        let offset = (keep_until - self.snapshot_index) as usize + 1;
        if offset < self.entries.len() {
            self.entries.truncate(offset);
        }
    }

    /// Returns a slice of entries starting from `from_index` up to `max_entries`.
    pub fn slice(&self, from_index: Index, max_entries: usize) -> Vec<LogEntry> {
        let start_idx = from_index.max(self.snapshot_index + 1);
        let offset = (start_idx - self.snapshot_index) as usize;
        if offset >= self.entries.len() {
            return Vec::new();
        }
        let end = (offset + max_entries).min(self.entries.len());
        self.entries[offset..end].to_vec()
    }

    /// Compacts the log prefix up to and including `index`, leaving `index` as the new snapshot anchor.
    pub fn compact_to(&mut self, index: Index) -> Result<(), LogError> {
        if index <= self.snapshot_index {
            return Ok(());
        }
        let last = self.last_index();
        if index > last {
            return Err(LogError::OutOfBounds {
                index,
                last_index: last,
            });
        }
        let offset = (index - self.snapshot_index) as usize;
        let term = self.entries[offset].term;
        let mut remaining = self.entries.split_off(offset);
        remaining[0] = LogEntry {
            term,
            index,
            entry_type: EntryType::NoOp,
            data: Vec::new(),
        };
        self.snapshot_index = index;
        self.snapshot_term = term;
        self.entries = remaining;
        Ok(())
    }

    /// Resets the log to start at an installed snapshot `(index, term)`.
    pub fn install_snapshot(&mut self, index: Index, term: Term) {
        self.snapshot_index = index;
        self.snapshot_term = term;
        self.entries = vec![LogEntry {
            term,
            index,
            entry_type: EntryType::NoOp,
            data: Vec::new(),
        }];
    }

    /// Returns the lowest index in the in-memory log whose term equals `term`.
    pub fn first_index_of_term(&self, term: Term) -> Option<Index> {
        self.entries
            .iter()
            .skip(1)
            .find(|e| e.term == term)
            .map(|e| e.index)
    }

    /// Returns the highest index in the in-memory log whose term equals `term`.
    pub fn last_index_of_term(&self, term: Term) -> Option<Index> {
        self.entries
            .iter()
            .rev()
            .find(|e| e.term == term)
            .map(|e| e.index)
    }
}

impl Default for RaftLog {
    fn default() -> Self {
        Self::new()
    }
}
