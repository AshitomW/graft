//! Multi-group message router and tick coordinator.

use crate::coalesced::CoalescedBatch;
use crate::group::{GroupId, GroupState, GroupStatus};
use graft_core::{ConfChange, Index, Message, MessagePayload, NodeId, RaftEngine};
use std::collections::{BTreeMap, HashMap};

/// Coordinator managing multiple co-located Raft consensus groups with shared coalesced transport.
pub struct MultiGroupRouter {
    groups: BTreeMap<GroupId, GroupState>,
}

impl MultiGroupRouter {
    /// Creates an empty multi-group router.
    pub fn new() -> Self {
        Self {
            groups: BTreeMap::new(),
        }
    }

    /// Registers a new consensus group with quiescence threshold.
    pub fn add_group(&mut self, group_id: GroupId, engine: RaftEngine, max_idle_ticks: u64) {
        self.groups
            .insert(group_id, GroupState::new(engine, max_idle_ticks));
    }

    /// Removes and returns a registered consensus group, if present.
    pub fn remove_group(&mut self, group_id: GroupId) -> Option<GroupState> {
        self.groups.remove(&group_id)
    }

    /// Routes an incoming message to the specified group, waking it on state-changing messages.
    pub fn step(&mut self, group_id: GroupId, msg: Message) -> Result<(), &'static str> {
        let group = self.groups.get_mut(&group_id).ok_or("group not found")?;
        let should_wake = match &msg.payload {
            MessagePayload::HeartbeatResponse { read_ctx } => read_ctx.is_some(),
            MessagePayload::HeartbeatRequest {
                commit_index,
                read_ctx,
                ..
            } => read_ctx.is_some() || *commit_index > group.engine.commit_index,
            MessagePayload::AppendEntriesResponse { .. } => {
                group.engine.commit_index < group.engine.log.last_index()
            }
            MessagePayload::AppendEntriesRequest {
                entries,
                leader_commit,
                ..
            } => !entries.is_empty() || *leader_commit > group.engine.commit_index,
            _ => true,
        };
        if should_wake {
            group.wake();
        }
        group.engine.step(msg);
        Ok(())
    }

    /// Submits a proposal to the specified group, waking it if quiescent.
    pub fn propose(&mut self, group_id: GroupId, data: Vec<u8>) -> Result<Index, &'static str> {
        let group = self.groups.get_mut(&group_id).ok_or("group not found")?;
        group.wake();
        group.engine.propose(data)
    }

    /// Submits a batch of proposals to the specified group with a single broadcast.
    pub fn propose_batch(
        &mut self,
        group_id: GroupId,
        batch: Vec<Vec<u8>>,
    ) -> Result<Vec<Index>, &'static str> {
        let group = self.groups.get_mut(&group_id).ok_or("group not found")?;
        group.wake();
        group.engine.propose_batch(batch)
    }

    /// Submits a configuration change proposal to the specified group, waking it if quiescent.
    pub fn propose_conf_change(
        &mut self,
        group_id: GroupId,
        change: ConfChange,
    ) -> Result<Index, &'static str> {
        let group = self.groups.get_mut(&group_id).ok_or("group not found")?;
        group.wake();
        group.engine.propose_conf_change(change)
    }

    /// Advances logical tick across all active groups without draining outboxes.
    pub fn tick_only(&mut self) {
        for group in self.groups.values_mut() {
            group.tick();
        }
    }

    /// Drains outboxes from all groups and coalesces messages by target physical node.
    pub fn collect_batches(&mut self) -> Vec<CoalescedBatch> {
        let mut node_batches: HashMap<NodeId, CoalescedBatch> = HashMap::new();
        for (&group_id, group) in self.groups.iter_mut() {
            for msg in group.engine.take_outbox() {
                node_batches
                    .entry(msg.to)
                    .or_insert_with(|| CoalescedBatch::new(msg.to))
                    .push(group_id, msg);
            }
        }
        node_batches.into_values().collect()
    }

    /// Advances logical tick across all groups and returns coalesced network message batches.
    pub fn tick(&mut self) -> Vec<CoalescedBatch> {
        let mut node_batches: HashMap<NodeId, CoalescedBatch> = HashMap::new();

        for (&group_id, group) in self.groups.iter_mut() {
            let active = group.tick();
            if active {
                for msg in group.engine.take_outbox() {
                    node_batches
                        .entry(msg.to)
                        .or_insert_with(|| CoalescedBatch::new(msg.to))
                        .push(group_id, msg);
                }
            }
        }

        node_batches.into_values().collect()
    }

    /// Returns all registered group identifiers in deterministic order.
    pub fn group_ids(&self) -> Vec<GroupId> {
        self.groups.keys().copied().collect()
    }

    /// Returns the current activity status of a group.
    pub fn group_status(&self, group_id: GroupId) -> Option<GroupStatus> {
        self.groups.get(&group_id).map(|g| g.status)
    }

    /// Returns an immutable reference to a group's state container.
    pub fn group(&self, group_id: GroupId) -> Option<&GroupState> {
        self.groups.get(&group_id)
    }

    /// Returns a mutable reference to a group's state container.
    pub fn group_mut(&mut self, group_id: GroupId) -> Option<&mut GroupState> {
        self.groups.get_mut(&group_id)
    }

    /// Returns an immutable reference to an internal engine.
    pub fn engine(&self, group_id: GroupId) -> Option<&RaftEngine> {
        self.groups.get(&group_id).map(|g| &g.engine)
    }

    /// Returns a mutable reference to an internal engine.
    pub fn engine_mut(&mut self, group_id: GroupId) -> Option<&mut RaftEngine> {
        self.groups.get_mut(&group_id).map(|g| &mut g.engine)
    }

    /// Returns the count of managed groups.
    pub fn len(&self) -> usize {
        self.groups.len()
    }

    /// Returns true if no groups are registered.
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }
}

impl Default for MultiGroupRouter {
    fn default() -> Self {
        Self::new()
    }
}
