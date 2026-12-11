use crate::config::RaftConfig;
use crate::log::RaftLog;
use crate::message::{Message, MessagePayload};
use crate::types::{
    ConfChange, ConfChangeKind, EntryType, HardState, Index, LogEntry, NodeId, Ready, Role,
    SnapshotMeta, Term,
};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::{HashMap, HashSet};

/// Pure deterministic Raft consensus state machine.
pub struct RaftEngine {
    /// Configuration of this node.
    pub config: RaftConfig,
    /// Current consensus role.
    pub role: Role,
    /// Current consensus term.
    pub current_term: Term,
    /// Candidate voted for in current term.
    pub voted_for: Option<NodeId>,
    /// Sequential log (with optional compacted snapshot prefix).
    pub log: RaftLog,
    /// Highest log index known to be committed.
    pub commit_index: Index,
    /// Highest log index applied to state machine.
    pub last_applied: Index,
    /// Known current leader identifier.
    pub leader_id: Option<NodeId>,
    /// Election timer ticks elapsed.
    pub election_elapsed: u64,
    /// Heartbeat timer ticks elapsed.
    pub heartbeat_elapsed: u64,
    /// Randomized election timeout for current cycle.
    pub randomized_election_timeout: u64,
    /// Tracked next log index to send to each peer (leader only).
    pub next_index: HashMap<NodeId, Index>,
    /// Tracked highest log index known to be replicated on each peer (leader only).
    pub match_index: HashMap<NodeId, Index>,
    /// Pre-votes granted during speculative election.
    pub pre_votes: HashSet<NodeId>,
    /// Formal votes granted during election.
    pub votes: HashSet<NodeId>,
    /// Peers that communicated with leader during current election period.
    pub active_peers: HashSet<NodeId>,
    /// Target node for leadership transfer in progress.
    pub lead_transferee: Option<NodeId>,
    /// Messages queued for network transmission.
    pub outbox: Vec<Message>,
    /// When true, health monitor suppresses initiating voluntary election campaigns.
    pub candidacy_suppressed: bool,
    /// Monotonic closed timestamp published by the leader for follower reads.
    pub closed_timestamp: u64,
    /// Highest closed timestamp received from the leader (follower side).
    pub peer_closed_timestamp: u64,

    rng: ChaCha8Rng,
    last_persisted_hard_state: HardState,
    last_persisted_log_index: Index,
    durable_log_index: Index,
    parallel_append: bool,
    pending_truncation: Option<Index>,
    local_snapshot: Option<(SnapshotMeta, Vec<u8>)>,
    pending_snapshot_to_apply: Option<(SnapshotMeta, Vec<u8>)>,
    pending_conf_index: Index,
    pending_read_acks: Vec<(u64, NodeId)>,
    quorum_confirmed: bool,
}

impl RaftEngine {
    /// Creates a new Raft state machine engine with a deterministic seed derived from `config.id`.
    pub fn new(config: RaftConfig) -> Self {
        let seed = config.id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA076_1D64_78BD_642F;
        Self::with_seed(config, seed)
    }

    /// Creates a new Raft state machine engine with an explicit PRNG seed.
    pub fn with_seed(config: RaftConfig, seed: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let election_timeout = Self::sample_election_timeout(&mut rng, config.election_tick);

        Self {
            config,
            role: Role::Follower,
            current_term: 0,
            voted_for: None,
            log: RaftLog::new(),
            commit_index: 0,
            last_applied: 0,
            leader_id: None,
            election_elapsed: 0,
            heartbeat_elapsed: 0,
            randomized_election_timeout: election_timeout,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            pre_votes: HashSet::new(),
            votes: HashSet::new(),
            active_peers: HashSet::new(),
            lead_transferee: None,
            outbox: Vec::new(),
            candidacy_suppressed: false,
            closed_timestamp: 0,
            peer_closed_timestamp: 0,
            rng,
            last_persisted_hard_state: HardState::default(),
            last_persisted_log_index: 0,
            durable_log_index: 0,
            parallel_append: false,
            pending_truncation: None,
            local_snapshot: None,
            pending_snapshot_to_apply: None,
            pending_conf_index: 0,
            pending_read_acks: Vec::new(),
            quorum_confirmed: false,
        }
    }

    /// Reconstructs a `RaftEngine` from persisted durable state (snapshot, hard state, and WAL entries).
    pub fn from_persisted(
        mut config: RaftConfig,
        hard_state: HardState,
        snapshot: Option<(SnapshotMeta, Vec<u8>)>,
        entries: Vec<LogEntry>,
    ) -> Self {
        let (snap_index, snap_term, local_snapshot) = match snapshot {
            Some((meta, data)) => {
                if !meta.voters.is_empty() {
                    config.peers = meta.voters.clone();
                    config.learners = meta.learners.clone();
                    config.witnesses = meta.witnesses.iter().copied().collect();
                }
                let idx = meta.last_included_index;
                let term = meta.last_included_term;
                (idx, term, Some((meta, data)))
            }
            None => (0, 0, None),
        };

        let log = RaftLog::from_snapshot_and_entries(snap_index, snap_term, entries)
            .unwrap_or_else(|_| {
                let mut l = RaftLog::new();
                if snap_index > 0 {
                    l.install_snapshot(snap_index, snap_term);
                }
                l
            });

        let last_log_idx = log.last_index();
        let restored_commit = hard_state.commit_index.max(snap_index).min(last_log_idx);
        let restored_hs = HardState {
            term: hard_state.term,
            voted_for: hard_state.voted_for,
            commit_index: restored_commit,
        };

        let mut engine = Self::new(config);
        engine.current_term = restored_hs.term;
        engine.voted_for = restored_hs.voted_for;
        engine.log = log;
        engine.commit_index = restored_commit;
        engine.last_applied = snap_index;
        engine.last_persisted_hard_state = restored_hs;
        engine.last_persisted_log_index = last_log_idx;
        engine.durable_log_index = last_log_idx;
        engine.local_snapshot = local_snapshot;

        if restored_commit > snap_index {
            engine.apply_committed_conf_changes(snap_index, restored_commit);
        }

        engine
    }

    fn sample_election_timeout(rng: &mut ChaCha8Rng, election_tick: u64) -> u64 {
        let base = election_tick.max(1);
        let spread = election_tick.max(2);
        base + rng.gen_range(0..spread)
    }

    fn reset_election_timeout(&mut self) {
        self.election_elapsed = 0;
        self.randomized_election_timeout =
            Self::sample_election_timeout(&mut self.rng, self.config.election_tick);
    }

    /// Advances internal timers by one logical tick.
    pub fn tick(&mut self) {
        match self.role {
            Role::Follower | Role::PreCandidate | Role::Candidate => {
                self.election_elapsed += 1;
                if self.election_elapsed >= self.randomized_election_timeout {
                    self.reset_election_timeout();
                    let is_voter = self.config.peers.contains(&self.config.id);
                    if is_voter
                        && !self.config.learners.contains(&self.config.id)
                        && !self.candidacy_suppressed
                    {
                        if self.config.pre_vote_enabled {
                            self.campaign_pre_vote();
                        } else {
                            self.campaign_formal_vote();
                        }
                    }
                }
            }
            Role::Leader => {
                self.heartbeat_elapsed += 1;
                if self.heartbeat_elapsed >= self.config.heartbeat_tick {
                    self.heartbeat_elapsed = 0;
                    self.bcast_heartbeat(None);
                }

                if self.config.check_quorum {
                    self.election_elapsed += 1;
                    if self.election_elapsed >= self.config.election_tick {
                        self.election_elapsed = 0;
                        if !self.has_active_quorum() {
                            self.become_follower(self.current_term, None);
                        }
                        self.active_peers.clear();
                        self.active_peers.insert(self.config.id);
                    }
                }
            }
        }
    }

    /// Processes an incoming consensus message.
    pub fn step(&mut self, msg: Message) {
        if msg.term > self.current_term {
            match msg.payload {
                MessagePayload::PreVoteRequest { .. } | MessagePayload::PreVoteResponse { .. } => {}
                _ => {
                    self.become_follower(msg.term, None);
                }
            }
        }

        match msg.payload {
            MessagePayload::PreVoteRequest {
                last_log_index,
                last_log_term,
            } => {
                self.handle_pre_vote_request(msg.from, msg.term, last_log_index, last_log_term);
            }
            MessagePayload::PreVoteResponse { vote_granted } => {
                if self.role == Role::PreCandidate && msg.term == self.current_term + 1 {
                    self.handle_pre_vote_response(msg.from, vote_granted);
                }
            }
            MessagePayload::VoteRequest {
                last_log_index,
                last_log_term,
            } => {
                self.handle_vote_request(msg.from, msg.term, last_log_index, last_log_term);
            }
            MessagePayload::VoteResponse { vote_granted } => {
                if self.role == Role::Candidate && msg.term == self.current_term {
                    self.handle_vote_response(msg.from, vote_granted);
                }
            }
            MessagePayload::AppendEntriesRequest {
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => {
                self.handle_append_entries(
                    msg.from,
                    msg.term,
                    prev_log_index,
                    prev_log_term,
                    entries,
                    leader_commit,
                );
            }
            MessagePayload::AppendEntriesResponse {
                success,
                match_index,
                conflict_term,
                conflict_index,
            } => {
                if self.role == Role::Leader && msg.term == self.current_term {
                    self.handle_append_response(
                        msg.from,
                        success,
                        match_index,
                        conflict_term,
                        conflict_index,
                    );
                }
            }
            MessagePayload::HeartbeatRequest {
                commit_index,
                read_ctx,
                closed_timestamp,
            } => {
                self.handle_heartbeat_request(
                    msg.from,
                    msg.term,
                    commit_index,
                    read_ctx,
                    closed_timestamp,
                );
            }
            MessagePayload::HeartbeatResponse { read_ctx } => {
                if self.role == Role::Leader && msg.term == self.current_term {
                    self.active_peers.insert(msg.from);
                    if self.has_active_quorum() {
                        self.quorum_confirmed = true;
                    }
                    if let Some(ctx) = read_ctx {
                        self.pending_read_acks.push((ctx, msg.from));
                    }
                    if self.match_index.get(&msg.from).copied().unwrap_or(0) < self.log.last_index()
                    {
                        self.send_append_to(msg.from);
                    }
                }
            }
            MessagePayload::TimeoutNow => {
                if self.config.peers.contains(&self.config.id)
                    && !self.config.learners.contains(&self.config.id)
                {
                    self.campaign_formal_vote();
                }
            }
            MessagePayload::InstallSnapshotRequest { meta, data } => {
                self.handle_install_snapshot(msg.from, msg.term, meta, data);
            }
            MessagePayload::InstallSnapshotResponse {
                success,
                last_included_index,
            } => {
                if self.role == Role::Leader && msg.term == self.current_term {
                    self.handle_install_snapshot_response(msg.from, success, last_included_index);
                }
            }
        }
    }

    /// Submits a new normal entry proposal to the leader.
    pub fn propose(&mut self, data: Vec<u8>) -> Result<Index, &'static str> {
        let indices = self.propose_batch(vec![data])?;
        Ok(indices[0])
    }

    /// Submits a batch of normal entry proposals to the leader with a single broadcast.
    pub fn propose_batch(&mut self, batch: Vec<Vec<u8>>) -> Result<Vec<Index>, &'static str> {
        if self.role != Role::Leader {
            return Err("not leader");
        }
        if batch.is_empty() {
            return Ok(Vec::new());
        }

        let start_index = self.log.last_index() + 1;
        let mut indices = Vec::with_capacity(batch.len());
        let mut entries = Vec::with_capacity(batch.len());

        for (offset, data) in batch.into_iter().enumerate() {
            let idx = start_index + offset as u64;
            indices.push(idx);
            entries.push(LogEntry::new_normal(self.current_term, idx, data));
        }

        let last_idx = *indices.last().unwrap_or(&start_index);
        let _ = self.log.append(entries);
        self.finish_append(last_idx);

        Ok(indices)
    }

    /// Proposes a dynamic cluster membership change (single-server change at a time).
    pub fn propose_conf_change(&mut self, change: ConfChange) -> Result<Index, &'static str> {
        if self.role != Role::Leader {
            return Err("not leader");
        }
        if self.pending_conf_index > self.commit_index {
            return Err("pending configuration change already in progress");
        }
        self.validate_conf_change(&change)?;

        let new_index = self.log.last_index() + 1;
        let entry = LogEntry::new_configuration(self.current_term, new_index, &change);
        let _ = self.log.append(vec![entry]);
        self.pending_conf_index = new_index;
        self.finish_append(new_index);

        Ok(new_index)
    }

    /// Configures whether the runtime pipelines local WAL fsync in parallel with `AppendEntries`.
    pub fn set_parallel_append(&mut self, enabled: bool) {
        self.parallel_append = enabled;
        if enabled {
            self.durable_log_index = self.last_persisted_log_index;
        }
    }

    /// Notifies the engine that WAL entries up to `persisted_index` are durably flushed to disk.
    pub fn on_persisted(&mut self, persisted_index: Index) {
        let clamped = persisted_index.min(self.log.last_index());
        if clamped > self.durable_log_index {
            self.durable_log_index = clamped;
        }
        if self.role == Role::Leader {
            let self_id = self.config.id;
            let prev = self.match_index.get(&self_id).copied().unwrap_or(0);
            if self.durable_log_index > prev {
                self.match_index.insert(self_id, self.durable_log_index);
            }
            self.maybe_advance_commit_index();
        }
    }

    fn finish_append(&mut self, last_idx: Index) {
        let self_match = if self.parallel_append {
            self.durable_log_index.min(last_idx)
        } else {
            last_idx
        };
        self.match_index.insert(self.config.id, self_match);
        self.next_index.insert(self.config.id, last_idx + 1);

        if self.is_single_voter_self() && !self.parallel_append {
            let old = self.commit_index;
            self.commit_index = last_idx;
            self.apply_committed_conf_changes(old, last_idx);
        } else if !self.is_single_voter_self() {
            self.bcast_append();
        }
    }

    /// Initiates a `ReadIndex` round by broadcasting a heartbeat carrying `read_ctx`.
    /// Returns the leader's current `commit_index` at the time of the request.
    pub fn request_read_index(&mut self, read_ctx: u64) -> Result<Index, &'static str> {
        if self.role != Role::Leader {
            return Err("not leader");
        }
        self.pending_read_acks.push((read_ctx, self.config.id));
        if !self.is_single_voter_self() {
            self.bcast_heartbeat(Some(read_ctx));
        }
        Ok(self.commit_index)
    }

    /// Registers a state-machine snapshot at `meta.last_included_index` and compacts the log up to it.
    pub fn set_snapshot(&mut self, meta: SnapshotMeta, data: Vec<u8>) {
        let idx = meta.last_included_index;
        if idx > self.log.snapshot_index() && idx <= self.commit_index {
            let _ = self.log.compact_to(idx);
            if self.last_applied < idx {
                self.last_applied = idx;
            }
            if self.last_persisted_log_index < idx {
                self.last_persisted_log_index = idx;
            }
            if self.durable_log_index < idx {
                self.durable_log_index = idx;
            }
            self.local_snapshot = Some((meta, data));
        }
    }

    /// Returns the currently cached snapshot metadata, if any.
    pub fn snapshot_meta(&self) -> Option<&SnapshotMeta> {
        self.local_snapshot.as_ref().map(|(m, _)| m)
    }

    /// Initiates a leadership transfer to the target node.
    pub fn transfer_leadership(&mut self, target: NodeId) -> Result<(), &'static str> {
        if self.role != Role::Leader {
            return Err("not leader");
        }
        if !self.config.peers.contains(&target) || target == self.config.id {
            return Err("invalid target");
        }

        self.lead_transferee = Some(target);
        let target_match = self.match_index.get(&target).copied().unwrap_or(0);
        if target_match >= self.log.last_index() {
            self.send_timeout_now(target);
        } else {
            self.send_append_to(target);
        }
        Ok(())
    }

    /// Returns the current durable consensus state.
    pub fn hard_state(&self) -> HardState {
        HardState {
            term: self.current_term,
            voted_for: self.voted_for,
            commit_index: self.commit_index,
        }
    }

    /// Drains and returns all queued outbound messages.
    pub fn take_outbox(&mut self) -> Vec<Message> {
        std::mem::take(&mut self.outbox)
    }

    /// Advances `last_applied` to `commit_index` and returns all newly committed entries.
    pub fn drain_committed_entries(&mut self) -> Vec<LogEntry> {
        if self.commit_index > self.last_applied {
            let start = self.last_applied + 1;
            let count = (self.commit_index - self.last_applied) as usize;
            let entries = self.log.slice(start, count);
            self.last_applied = self.commit_index;
            entries
        } else {
            Vec::new()
        }
    }

    /// Produces a `Ready` batch containing all durable updates, committed entries, and outbound messages.
    ///
    /// Callers must persist `hard_state`, `truncated_after`, and `entries` before transmitting `messages`.
    pub fn take_ready(&mut self) -> Ready {
        let current_hs = self.hard_state();
        let term_or_vote_changed = current_hs.term != self.last_persisted_hard_state.term
            || current_hs.voted_for != self.last_persisted_hard_state.voted_for;
        let hard_state = if current_hs != self.last_persisted_hard_state {
            self.last_persisted_hard_state = current_hs;
            Some(current_hs)
        } else {
            None
        };

        let truncated_after = self.pending_truncation.take();

        let last_idx = self.log.last_index();
        let entries = if last_idx > self.last_persisted_log_index {
            let start = self.last_persisted_log_index + 1;
            let count = (last_idx - self.last_persisted_log_index) as usize;
            let slice = self.log.slice(start, count);
            self.last_persisted_log_index = last_idx;
            slice
        } else {
            Vec::new()
        };

        let needs_sync = term_or_vote_changed || truncated_after.is_some() || !entries.is_empty();
        let quorum_confirmed = std::mem::take(&mut self.quorum_confirmed);
        let snapshot_to_apply = self.pending_snapshot_to_apply.take();
        let committed_entries = self.drain_committed_entries();
        let messages = self.take_outbox();
        let read_acks = std::mem::take(&mut self.pending_read_acks);

        Ready {
            hard_state,
            term_or_vote_changed,
            needs_sync,
            quorum_confirmed,
            truncated_after,
            entries,
            snapshot_to_apply,
            committed_entries,
            messages,
            read_acks,
        }
    }

    fn is_single_voter_self(&self) -> bool {
        self.config.peers.len() == 1 && self.config.peers[0] == self.config.id
    }

    fn truncate_log_after(&mut self, index: Index) {
        self.log.truncate_after(index);
        if self.durable_log_index > index {
            self.durable_log_index = index;
        }
        if index < self.last_persisted_log_index {
            self.pending_truncation = Some(match self.pending_truncation {
                Some(prev) => prev.min(index),
                None => index,
            });
            self.last_persisted_log_index = index;
        }
    }

    fn campaign_pre_vote(&mut self) {
        self.role = Role::PreCandidate;
        self.leader_id = None;
        self.pre_votes.clear();
        self.pre_votes.insert(self.config.id);

        let pre_term = self.current_term + 1;
        let last_log_index = self.log.last_index();
        let last_log_term = self.log.last_term();

        let peers: Vec<NodeId> = self
            .config
            .peers
            .iter()
            .copied()
            .filter(|&id| id != self.config.id)
            .collect();

        if self
            .config
            .quorum_model
            .is_election_quorum(&self.pre_votes, &self.config.peers)
        {
            self.campaign_formal_vote();
            return;
        }

        for peer in peers {
            self.outbox.push(Message {
                from: self.config.id,
                to: peer,
                term: pre_term,
                payload: MessagePayload::PreVoteRequest {
                    last_log_index,
                    last_log_term,
                },
            });
        }
    }

    fn campaign_formal_vote(&mut self) {
        self.role = Role::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.config.id);
        self.leader_id = None;
        self.reset_election_timeout();
        self.votes.clear();
        self.votes.insert(self.config.id);

        let last_log_index = self.log.last_index();
        let last_log_term = self.log.last_term();

        let peers: Vec<NodeId> = self
            .config
            .peers
            .iter()
            .copied()
            .filter(|&id| id != self.config.id)
            .collect();

        if self
            .config
            .quorum_model
            .is_election_quorum(&self.votes, &self.config.peers)
        {
            self.become_leader();
            return;
        }

        for peer in peers {
            self.outbox.push(Message {
                from: self.config.id,
                to: peer,
                term: self.current_term,
                payload: MessagePayload::VoteRequest {
                    last_log_index,
                    last_log_term,
                },
            });
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.leader_id = Some(self.config.id);
        self.election_elapsed = 0;
        self.heartbeat_elapsed = 0;
        self.active_peers.clear();
        self.active_peers.insert(self.config.id);

        let last_index = self.log.last_index();
        for &peer in &self.config.peers {
            self.next_index.insert(peer, last_index + 1);
            self.match_index.insert(peer, 0);
        }
        for &learner in &self.config.learners {
            self.next_index.insert(learner, last_index + 1);
            self.match_index.insert(learner, 0);
        }

        let noop_index = last_index + 1;
        let noop = LogEntry::new_noop(self.current_term, noop_index);
        let _ = self.log.append(vec![noop]);
        self.finish_append(noop_index);
    }

    fn become_follower(&mut self, term: Term, leader_id: Option<NodeId>) {
        self.role = Role::Follower;
        if term > self.current_term {
            self.current_term = term;
            self.voted_for = None;
        }
        self.leader_id = leader_id;
        self.heartbeat_elapsed = 0;
        self.reset_election_timeout();
        self.lead_transferee = None;
        self.pre_votes.clear();
        self.votes.clear();
    }

    fn handle_pre_vote_request(
        &mut self,
        from: NodeId,
        term: Term,
        candidate_last_index: Index,
        candidate_last_term: Term,
    ) {
        let is_up_to_date = self.is_log_up_to_date(candidate_last_index, candidate_last_term);
        let can_vote = term > self.current_term && is_up_to_date;

        self.outbox.push(Message {
            from: self.config.id,
            to: from,
            term,
            payload: MessagePayload::PreVoteResponse {
                vote_granted: can_vote,
            },
        });
    }

    fn handle_pre_vote_response(&mut self, from: NodeId, granted: bool) {
        if granted {
            self.pre_votes.insert(from);
            if self
                .config
                .quorum_model
                .is_election_quorum(&self.pre_votes, &self.config.peers)
            {
                self.campaign_formal_vote();
            }
        }
    }

    fn handle_vote_request(
        &mut self,
        from: NodeId,
        term: Term,
        candidate_last_index: Index,
        candidate_last_term: Term,
    ) {
        let is_up_to_date = self.is_log_up_to_date(candidate_last_index, candidate_last_term);
        let can_vote = (self.voted_for.is_none() || self.voted_for == Some(from))
            && term == self.current_term
            && is_up_to_date;

        if can_vote {
            self.voted_for = Some(from);
            self.election_elapsed = 0;
        }

        self.outbox.push(Message {
            from: self.config.id,
            to: from,
            term: self.current_term,
            payload: MessagePayload::VoteResponse {
                vote_granted: can_vote,
            },
        });
    }

    fn handle_vote_response(&mut self, from: NodeId, granted: bool) {
        if granted {
            self.votes.insert(from);
            if self
                .config
                .quorum_model
                .is_election_quorum(&self.votes, &self.config.peers)
            {
                self.become_leader();
            }
        }
    }

    fn handle_append_entries(
        &mut self,
        from: NodeId,
        term: Term,
        prev_log_index: Index,
        prev_log_term: Term,
        entries: Vec<LogEntry>,
        leader_commit: Index,
    ) {
        if term < self.current_term {
            self.outbox.push(Message {
                from: self.config.id,
                to: from,
                term: self.current_term,
                payload: MessagePayload::AppendEntriesResponse {
                    success: false,
                    match_index: 0,
                    conflict_term: None,
                    conflict_index: None,
                },
            });
            return;
        }

        self.become_follower(term, Some(from));
        self.election_elapsed = 0;

        let snap_idx = self.log.snapshot_index();
        let last_in_req = entries.last().map(|e| e.index).unwrap_or(prev_log_index);

        if prev_log_index < snap_idx {
            if last_in_req <= snap_idx {
                self.outbox.push(Message {
                    from: self.config.id,
                    to: from,
                    term: self.current_term,
                    payload: MessagePayload::AppendEntriesResponse {
                        success: true,
                        match_index: snap_idx,
                        conflict_term: None,
                        conflict_index: None,
                    },
                });
                return;
            }
        } else if prev_log_index > 0 {
            match self.log.term_at(prev_log_index) {
                Some(t) if t == prev_log_term => {}
                Some(conflict_t) => {
                    let conflict_idx = self
                        .log
                        .first_index_of_term(conflict_t)
                        .unwrap_or(prev_log_index)
                        .max(snap_idx + 1);
                    self.outbox.push(Message {
                        from: self.config.id,
                        to: from,
                        term: self.current_term,
                        payload: MessagePayload::AppendEntriesResponse {
                            success: false,
                            match_index: 0,
                            conflict_term: Some(conflict_t),
                            conflict_index: Some(conflict_idx),
                        },
                    });
                    return;
                }
                None => {
                    self.outbox.push(Message {
                        from: self.config.id,
                        to: from,
                        term: self.current_term,
                        payload: MessagePayload::AppendEntriesResponse {
                            success: false,
                            match_index: 0,
                            conflict_term: None,
                            conflict_index: Some(self.log.last_index() + 1),
                        },
                    });
                    return;
                }
            }
        }

        let is_witness = self.config.witnesses.contains(&self.config.id);

        for mut entry in entries {
            if entry.index <= snap_idx {
                continue;
            }
            if is_witness && entry.entry_type == EntryType::Normal {
                entry.data.clear();
            }

            if let Some(existing_term) = self.log.term_at(entry.index) {
                if existing_term != entry.term {
                    self.truncate_log_after(entry.index - 1);
                    let _ = self.log.append(vec![entry]);
                }
            } else {
                let _ = self.log.append(vec![entry]);
            }
        }

        let matched_index = last_in_req.min(self.log.last_index()).max(snap_idx);

        if leader_commit > self.commit_index {
            let old_commit = self.commit_index;
            let new_commit = leader_commit.min(matched_index).max(old_commit);
            if new_commit > old_commit {
                self.commit_index = new_commit;
                self.apply_committed_conf_changes(old_commit, new_commit);
            }
        }

        self.outbox.push(Message {
            from: self.config.id,
            to: from,
            term: self.current_term,
            payload: MessagePayload::AppendEntriesResponse {
                success: true,
                match_index: matched_index,
                conflict_term: None,
                conflict_index: None,
            },
        });
    }

    fn handle_append_response(
        &mut self,
        from: NodeId,
        success: bool,
        match_index: Index,
        conflict_term: Option<Term>,
        conflict_index: Option<Index>,
    ) {
        self.active_peers.insert(from);
        if self.has_active_quorum() {
            self.quorum_confirmed = true;
        }

        if success {
            let prev_match = self.match_index.get(&from).copied().unwrap_or(0);
            let new_match = prev_match.max(match_index);
            self.match_index.insert(from, new_match);

            let prev_next = self.next_index.get(&from).copied().unwrap_or(1);
            self.next_index.insert(from, prev_next.max(new_match + 1));

            self.maybe_advance_commit_index();

            if let Some(target) = self.lead_transferee
                && target == from
                && new_match >= self.log.last_index()
            {
                self.send_timeout_now(target);
            }
        } else {
            let prev_next = self.next_index.get(&from).copied().unwrap_or(1);
            let floor = self.match_index.get(&from).copied().unwrap_or(0) + 1;

            let candidate = if let Some(ct) = conflict_term {
                if let Some(last_of_ct) = self.log.last_index_of_term(ct) {
                    last_of_ct + 1
                } else {
                    conflict_index.unwrap_or(1)
                }
            } else if let Some(ci) = conflict_index {
                ci
            } else {
                prev_next.saturating_sub(1)
            };

            let new_next = if prev_next > floor {
                candidate.min(prev_next - 1).max(floor).max(1)
            } else {
                floor.max(1)
            };
            self.next_index.insert(from, new_next);
            self.send_append_to(from);
        }
    }

    fn handle_heartbeat_request(
        &mut self,
        from: NodeId,
        term: Term,
        commit_index: Index,
        read_ctx: Option<u64>,
        closed_timestamp: u64,
    ) {
        if term < self.current_term {
            self.outbox.push(Message {
                from: self.config.id,
                to: from,
                term: self.current_term,
                payload: MessagePayload::HeartbeatResponse { read_ctx },
            });
            return;
        }

        self.become_follower(term, Some(from));
        self.election_elapsed = 0;

        if closed_timestamp > self.peer_closed_timestamp {
            self.peer_closed_timestamp = closed_timestamp;
        }

        if commit_index > self.commit_index {
            let old_commit = self.commit_index;
            let new_commit = commit_index.min(self.log.last_index()).max(old_commit);
            if new_commit > old_commit {
                self.commit_index = new_commit;
                self.apply_committed_conf_changes(old_commit, new_commit);
            }
        }

        self.outbox.push(Message {
            from: self.config.id,
            to: from,
            term: self.current_term,
            payload: MessagePayload::HeartbeatResponse { read_ctx },
        });
    }

    fn handle_install_snapshot(
        &mut self,
        from: NodeId,
        term: Term,
        meta: SnapshotMeta,
        data: Vec<u8>,
    ) {
        if term < self.current_term {
            self.outbox.push(Message {
                from: self.config.id,
                to: from,
                term: self.current_term,
                payload: MessagePayload::InstallSnapshotResponse {
                    success: false,
                    last_included_index: self.log.snapshot_index(),
                },
            });
            return;
        }

        self.become_follower(term, Some(from));
        self.election_elapsed = 0;

        if meta.last_included_index <= self.commit_index {
            self.outbox.push(Message {
                from: self.config.id,
                to: from,
                term: self.current_term,
                payload: MessagePayload::InstallSnapshotResponse {
                    success: true,
                    last_included_index: self.commit_index,
                },
            });
            return;
        }

        let snap_idx = meta.last_included_index;
        let snap_term = meta.last_included_term;

        self.log.install_snapshot(snap_idx, snap_term);
        self.commit_index = snap_idx;
        self.last_applied = snap_idx;
        self.last_persisted_log_index = snap_idx;
        self.durable_log_index = snap_idx;
        self.pending_truncation = Some(snap_idx);

        if !meta.voters.is_empty() {
            self.config.peers = meta.voters.clone();
            self.config.learners = meta.learners.clone();
            self.config.witnesses = meta.witnesses.iter().copied().collect();
        }

        self.local_snapshot = Some((meta.clone(), data.clone()));
        self.pending_snapshot_to_apply = Some((meta, data));

        self.outbox.push(Message {
            from: self.config.id,
            to: from,
            term: self.current_term,
            payload: MessagePayload::InstallSnapshotResponse {
                success: true,
                last_included_index: snap_idx,
            },
        });
    }

    fn handle_install_snapshot_response(
        &mut self,
        from: NodeId,
        success: bool,
        last_included_index: Index,
    ) {
        self.active_peers.insert(from);
        if self.has_active_quorum() {
            self.quorum_confirmed = true;
        }
        if success {
            let prev_match = self.match_index.get(&from).copied().unwrap_or(0);
            let new_match = prev_match.max(last_included_index);
            self.match_index.insert(from, new_match);
            let prev_next = self.next_index.get(&from).copied().unwrap_or(1);
            let new_next = prev_next.max(new_match + 1);
            self.next_index.insert(from, new_next);
            self.maybe_advance_commit_index();
            if self.role == Role::Leader && new_next <= self.log.last_index() {
                self.send_append_to(from);
            }
        }
    }

    fn maybe_advance_commit_index(&mut self) {
        let last_log_index = self.log.last_index();
        for candidate_idx in ((self.commit_index + 1)..=last_log_index).rev() {
            if let Some(t) = self.log.term_at(candidate_idx)
                && t == self.current_term
            {
                let mut acks = HashSet::new();
                for &peer in &self.config.peers {
                    if self.match_index.get(&peer).copied().unwrap_or(0) >= candidate_idx {
                        acks.insert(peer);
                    }
                }
                if self
                    .config
                    .quorum_model
                    .is_write_quorum(&acks, &self.config.peers)
                {
                    let old_commit = self.commit_index;
                    self.commit_index = candidate_idx;
                    if self.role == Role::Leader {
                        self.bcast_append();
                    }
                    self.apply_committed_conf_changes(old_commit, candidate_idx);
                    break;
                }
            }
        }
    }

    fn validate_conf_change(&self, change: &ConfChange) -> Result<(), &'static str> {
        let mut simulated_peers = self.config.peers.clone();
        match change.kind {
            ConfChangeKind::AddLearner => return Ok(()),
            ConfChangeKind::PromoteVoter | ConfChangeKind::AddVoter => {
                if !simulated_peers.contains(&change.node_id) {
                    simulated_peers.push(change.node_id);
                }
            }
            ConfChangeKind::RemoveNode => {
                simulated_peers.retain(|&id| id != change.node_id);
            }
        }
        if simulated_peers.is_empty() {
            return Err("cannot remove last voter from cluster");
        }
        self.config
            .quorum_model
            .validate(&simulated_peers)
            .map_err(|_| "configuration change violates quorum model")
    }

    fn apply_committed_conf_changes(&mut self, old_commit: Index, new_commit: Index) {
        for idx in (old_commit + 1)..=new_commit {
            let change_opt = match self.log.entry_at(idx) {
                Some(entry) if entry.entry_type == EntryType::Configuration => {
                    serde_json::from_slice::<ConfChange>(&entry.data).ok()
                }
                _ => None,
            };

            if let Some(change) = change_opt {
                match change.kind {
                    ConfChangeKind::AddLearner => {
                        if !self.config.peers.contains(&change.node_id)
                            && !self.config.learners.contains(&change.node_id)
                        {
                            self.config.learners.push(change.node_id);
                            let last = self.log.last_index();
                            self.next_index.entry(change.node_id).or_insert(last + 1);
                            self.match_index.entry(change.node_id).or_insert(0);
                        }
                    }
                    ConfChangeKind::PromoteVoter | ConfChangeKind::AddVoter => {
                        self.config.learners.retain(|&id| id != change.node_id);
                        if !self.config.peers.contains(&change.node_id) {
                            self.config.peers.push(change.node_id);
                            let last = self.log.last_index();
                            self.next_index.entry(change.node_id).or_insert(last + 1);
                            self.match_index.entry(change.node_id).or_insert(0);
                        }
                    }
                    ConfChangeKind::RemoveNode => {
                        self.config.peers.retain(|&id| id != change.node_id);
                        self.config.learners.retain(|&id| id != change.node_id);
                        self.config.witnesses.remove(&change.node_id);
                        self.next_index.remove(&change.node_id);
                        self.match_index.remove(&change.node_id);
                        self.active_peers.remove(&change.node_id);

                        if change.node_id == self.config.id && self.role == Role::Leader {
                            self.become_follower(self.current_term, None);
                        }
                    }
                }
            }
        }
    }

    fn bcast_append(&mut self) {
        let peers: Vec<NodeId> = self
            .config
            .peers
            .iter()
            .chain(self.config.learners.iter())
            .copied()
            .filter(|&id| id != self.config.id)
            .collect();

        for peer in peers {
            self.send_append_to(peer);
        }
    }

    fn send_append_to(&mut self, to: NodeId) {
        let next = self.next_index.get(&to).copied().unwrap_or(1).max(1);
        let snap_idx = self.log.snapshot_index();

        if next <= snap_idx
            && let Some((meta, data)) = &self.local_snapshot
        {
            self.outbox.push(Message {
                from: self.config.id,
                to,
                term: self.current_term,
                payload: MessagePayload::InstallSnapshotRequest {
                    meta: meta.clone(),
                    data: data.clone(),
                },
            });
            return;
        }

        let prev_log_index = (next - 1).max(snap_idx);
        let prev_log_term = self.log.term_at(prev_log_index).unwrap_or(0);
        let entries = self.log.slice(prev_log_index + 1, 100);

        self.outbox.push(Message {
            from: self.config.id,
            to,
            term: self.current_term,
            payload: MessagePayload::AppendEntriesRequest {
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
            },
        });
    }

    fn bcast_heartbeat(&mut self, read_ctx: Option<u64>) {
        let peers: Vec<NodeId> = self
            .config
            .peers
            .iter()
            .chain(self.config.learners.iter())
            .copied()
            .filter(|&id| id != self.config.id)
            .collect();

        for peer in peers {
            self.outbox.push(Message {
                from: self.config.id,
                to: peer,
                term: self.current_term,
                payload: MessagePayload::HeartbeatRequest {
                    commit_index: self.commit_index,
                    read_ctx,
                    closed_timestamp: self.closed_timestamp,
                },
            });
        }
    }

    fn send_timeout_now(&mut self, to: NodeId) {
        self.outbox.push(Message {
            from: self.config.id,
            to,
            term: self.current_term,
            payload: MessagePayload::TimeoutNow,
        });
        self.lead_transferee = None;
    }

    fn is_log_up_to_date(&self, candidate_last_index: Index, candidate_last_term: Term) -> bool {
        let my_last_index = self.log.last_index();
        let my_last_term = self.log.last_term();

        candidate_last_term > my_last_term
            || (candidate_last_term == my_last_term && candidate_last_index >= my_last_index)
    }

    /// Returns `true` if a quorum of voting peers has communicated recently.
    pub fn has_active_quorum(&self) -> bool {
        self.config
            .quorum_model
            .is_election_quorum(&self.active_peers, &self.config.peers)
    }
}
