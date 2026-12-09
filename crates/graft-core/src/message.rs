//! Consensus protocol message definitions.

use serde::{Deserialize, Serialize};
use crate::types::{Index, LogEntry, NodeId, SnapshotMeta, Term};

/// Raft consensus message envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    /// Originating node.
    pub from: NodeId,
    /// Destination node.
    pub to: NodeId,
    /// Consensus term associated with this message.
    pub term: Term,
    /// Specific payload.
    pub payload: MessagePayload,
}

/// Message payload variants for Raft consensus.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessagePayload {
    /// Request pre-vote before initiating a formal election.
    PreVoteRequest {
        /// Candidate log last index.
        last_log_index: Index,
        /// Candidate log last term.
        last_log_term: Term,
    },
    /// Response to a pre-vote solicitation.
    PreVoteResponse {
        /// True if the respondent would vote for the candidate.
        vote_granted: bool,
    },
    /// Formal vote request for leadership election.
    VoteRequest {
        /// Candidate log last index.
        last_log_index: Index,
        /// Candidate log last term.
        last_log_term: Term,
    },
    /// Response to a formal vote solicitation.
    VoteResponse {
        /// True if vote was granted to the candidate.
        vote_granted: bool,
    },
    /// Log replication request from the leader.
    AppendEntriesRequest {
        /// Index of log entry immediately preceding new ones.
        prev_log_index: Index,
        /// Term of `prev_log_index` entry.
        prev_log_term: Term,
        /// Log entries to store.
        entries: Vec<LogEntry>,
        /// Leader's commit index.
        leader_commit: Index,
    },
    /// Response to log replication request.
    AppendEntriesResponse {
        /// True if follower contained entry matching `prev_log_index` and `prev_log_term`.
        success: bool,
        /// Highest log index replicated/matched by this request.
        match_index: Index,
        /// Term of the conflicting entry on the follower, if any (fast backup optimization).
        conflict_term: Option<Term>,
        /// First index of `conflict_term` or follower's `last_index + 1` (fast backup optimization).
        conflict_index: Option<Index>,
    },
    /// Lightweight periodic heartbeat message from leader.
    HeartbeatRequest {
        /// Leader's commit index.
        commit_index: Index,
        /// Optional ReadIndex correlation identifier.
        read_ctx: Option<u64>,
        /// Monotonic closed timestamp published by the leader for follower reads.
        closed_timestamp: u64,
    },
    /// Acknowledgment of heartbeat.
    HeartbeatResponse {
        /// Echoed ReadIndex correlation identifier, if any.
        read_ctx: Option<u64>,
    },
    /// Immediate election trigger sent during leadership transfer.
    TimeoutNow,
    /// Snapshot transfer request sent when a follower lags behind the leader's compacted log.
    InstallSnapshotRequest {
        /// Snapshot boundary and membership metadata.
        meta: SnapshotMeta,
        /// Serialized state-machine snapshot bytes.
        data: Vec<u8>,
    },
    /// Response to an `InstallSnapshotRequest`.
    InstallSnapshotResponse {
        /// True if snapshot was accepted and installed (or already superseded).
        success: bool,
        /// Snapshot index now present on the follower.
        last_included_index: Index,
    },
}
