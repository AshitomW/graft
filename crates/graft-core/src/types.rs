//! Fundamental Raft data types and role definitions.

use serde::{Deserialize, Serialize};

/// Monotonically increasing consensus term.
pub type Term = u64;

/// Monotonically increasing consensus log index.
pub type Index = u64;

/// Unique cluster node identifier.
pub type NodeId = u64;

/// Node consensus role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    /// Passive replica following the current leader.
    Follower,
    /// Speculative candidate testing quorum reachability.
    PreCandidate,
    /// Active candidate soliciting votes for a new term.
    Candidate,
    /// Authoritative cluster leader.
    Leader,
}

/// Category of log entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EntryType {
    /// Standard application command.
    Normal,
    /// Cluster membership change.
    Configuration,
    /// Empty entry committed at the start of a leader term.
    NoOp,
}

/// Kind of dynamic cluster membership change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConfChangeKind {
    /// Add a non-voting learner node.
    AddLearner,
    /// Promote an existing learner to a voting peer.
    PromoteVoter,
    /// Add a voting peer directly (or ensure it is a voter).
    AddVoter,
    /// Remove a node from both voters and learners/witnesses.
    RemoveNode,
}

/// Dynamic cluster configuration change payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfChange {
    /// Kind of membership change.
    pub kind: ConfChangeKind,
    /// Target node identifier.
    pub node_id: NodeId,
}

/// Single consensus log entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    /// Term in which this entry was created.
    pub term: Term,
    /// Monotonic log index of this entry.
    pub index: Index,
    /// Entry classification.
    pub entry_type: EntryType,
    /// Serialized payload data.
    pub data: Vec<u8>,
}

impl LogEntry {
    /// Creates a new normal log entry.
    pub fn new_normal(term: Term, index: Index, data: Vec<u8>) -> Self {
        Self {
            term,
            index,
            entry_type: EntryType::Normal,
            data,
        }
    }

    /// Creates a new no-op log entry.
    pub fn new_noop(term: Term, index: Index) -> Self {
        Self {
            term,
            index,
            entry_type: EntryType::NoOp,
            data: Vec::new(),
        }
    }

    /// Creates a new configuration change log entry.
    pub fn new_configuration(term: Term, index: Index, change: &ConfChange) -> Self {
        Self {
            term,
            index,
            entry_type: EntryType::Configuration,
            data: serde_json::to_vec(change).unwrap_or_default(),
        }
    }
}

/// Durable consensus metadata that must be persisted before acknowledging messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct HardState {
    /// Current known term.
    pub term: Term,
    /// Node voted for in the current term.
    pub voted_for: Option<NodeId>,
    /// Highest log entry known to be committed.
    pub commit_index: Index,
}

/// Metadata describing a compacted state-machine snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct SnapshotMeta {
    /// Highest log index included in the snapshot.
    pub last_included_index: Index,
    /// Term of the highest log index included in the snapshot.
    pub last_included_term: Term,
    /// Voting peers at the snapshot index.
    pub voters: Vec<NodeId>,
    /// Non-voting learners at the snapshot index.
    pub learners: Vec<NodeId>,
    /// Witness nodes at the snapshot index.
    pub witnesses: Vec<NodeId>,
}

/// Batch of durable writes, state-machine applications, and outbound messages produced by `RaftEngine`.
///
/// The runtime MUST persist `hard_state`, `truncated_after`, and `entries` to stable storage
/// (calling `sync`) BEFORE transmitting `messages` to peers.
#[derive(Debug, Clone, Default)]
pub struct Ready {
    /// Updated hard state if it changed since the last `take_ready`.
    pub hard_state: Option<HardState>,
    /// True if `term` or `voted_for` changed since the last `take_ready` (forbids parallel message sends).
    pub term_or_vote_changed: bool,
    /// True if `term`, `voted_for`, `truncated_after`, or `entries` require `fdatasync` before sending messages.
    pub needs_sync: bool,
    /// True if a quorum of peers acknowledged a heartbeat or append since the last `take_ready`.
    pub quorum_confirmed: bool,
    /// If set, conflicting WAL entries strictly after this index must be truncated before appending `entries`.
    pub truncated_after: Option<Index>,
    /// Newly appended log entries requiring persistence.
    pub entries: Vec<LogEntry>,
    /// Snapshot received via `InstallSnapshot` that must be persisted and restored into the state machine.
    pub snapshot_to_apply: Option<(SnapshotMeta, Vec<u8>)>,
    /// Newly committed log entries ready for state-machine application.
    pub committed_entries: Vec<LogEntry>,
    /// Outbound consensus messages to send after persistence completes.
    pub messages: Vec<crate::message::Message>,
    /// `(read_ctx, from_node)` acknowledgments gathered from `HeartbeatResponse`s.
    pub read_acks: Vec<(u64, NodeId)>,
}
