//! Dedicated blocking WAL worker thread with cross-batch group commit.

use crate::transport::WireMessage;
use graft_core::{HardState, Index, LogEntry, NodeId};
use graft_multigroup::{CoalescedBatch, GroupId};
use graft_storage::{SharedWal, WalError};
use std::collections::HashMap;
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::UnboundedSender;

/// Individual WAL mutation operation executed in order by the worker thread.
pub enum WalOp {
    /// Persist hard state update for `group_id`.
    SaveHardState(GroupId, HardState),
    /// Truncate log entries strictly after `Index` for `group_id`.
    TruncateAfter(GroupId, Index),
    /// Append contiguous log entries for `group_id`.
    Append(GroupId, Vec<LogEntry>),
}

/// Asynchronous write batch submitted to the WAL worker.
pub struct WalWriteBatch {
    /// Ordered WAL mutations across dirty groups.
    pub ops: Vec<WalOp>,
    /// True if `sync_data()` must complete before persisting completion or sending deferred messages.
    pub needs_sync: bool,
    /// Optional artificial delay after sync (simulating gray-failure slow disks).
    pub simulated_delay_us: u64,
    /// `(group_id, max_appended_index)` notifications to trigger `on_persisted`.
    pub persisted: Vec<(GroupId, Index)>,
    /// Outbound `(group_id, msg)` items that must wait until WAL durability completes.
    pub after_sync_msgs: Vec<(GroupId, graft_core::Message)>,
}

/// Completion notification emitted by the WAL worker after flushing a coalesced batch.
pub struct WalBatchDone {
    /// Flushed `(group_id, max_appended_index)` pairs.
    pub persisted: Vec<(GroupId, Index)>,
    /// Outbound consensus messages ready to send now that WAL persistence succeeded.
    pub after_sync_msgs: Vec<(GroupId, graft_core::Message)>,
    /// Elapsed microseconds spent persisting and syncing the batch.
    pub sync_elapsed_us: u64,
    /// True if at least one `sync_data()` barrier ran for this completion.
    pub did_sync: bool,
    /// Number of coalesced `WriteBatch`es whose `needs_sync` flag was true.
    pub sync_batches: usize,
}

enum WalCmd {
    WriteBatch(WalWriteBatch),
    ReadGroup {
        group_id: GroupId,
        reply: SyncSender<(Option<HardState>, Vec<LogEntry>)>,
    },
    CompactAndSync {
        group_id: GroupId,
        index: Index,
        reply: SyncSender<Result<(), WalError>>,
    },
    Shutdown,
}

/// Handle to the dedicated blocking WAL writer thread.
pub struct WalHandle {
    tx: Sender<WalCmd>,
    join_handle: Option<JoinHandle<()>>,
}

impl WalHandle {
    /// Spawns a dedicated WAL worker thread owning `wal` and reporting completions on `done_tx`.
    pub fn spawn(wal: SharedWal, done_tx: UnboundedSender<WalBatchDone>) -> Self {
        let (tx, rx) = mpsc::channel();
        let join_handle = thread::Builder::new()
            .name("graft-wal-worker".into())
            .spawn(move || Self::worker_loop(wal, rx, done_tx))
            .ok();
        Self { tx, join_handle }
    }

    fn worker_loop(
        mut wal: SharedWal,
        rx: Receiver<WalCmd>,
        done_tx: UnboundedSender<WalBatchDone>,
    ) {
        let mut deferred: Option<WalCmd> = None;

        loop {
            let first = if let Some(cmd) = deferred.take() {
                cmd
            } else {
                match rx.recv() {
                    Ok(c) => c,
                    Err(_) => break,
                }
            };

            match first {
                WalCmd::WriteBatch(first_batch) => {
                    let mut batches = vec![first_batch];
                    while let Ok(next_cmd) = rx.try_recv() {
                        match next_cmd {
                            WalCmd::WriteBatch(b) => batches.push(b),
                            other => {
                                deferred = Some(other);
                                break;
                            }
                        }
                    }

                    let start = Instant::now();
                    let mut any_needs_sync = false;
                    let mut sync_batches = 0usize;
                    let mut max_delay_us = 0u64;
                    let mut persisted = Vec::new();
                    let mut after_sync_msgs = Vec::new();

                    for batch in batches {
                        if batch.needs_sync {
                            any_needs_sync = true;
                            sync_batches += 1;
                        }
                        max_delay_us = max_delay_us.max(batch.simulated_delay_us);
                        for op in batch.ops {
                            match op {
                                WalOp::SaveHardState(gid, hs) => {
                                    let _ = wal.save_hard_state(gid, hs);
                                }
                                WalOp::TruncateAfter(gid, idx) => {
                                    let _ = wal.truncate_group_after(gid, idx);
                                }
                                WalOp::Append(gid, entries) => {
                                    let _ = wal.append(gid, &entries);
                                }
                            }
                        }
                        persisted.extend(batch.persisted);
                        after_sync_msgs.extend(batch.after_sync_msgs);
                    }

                    if any_needs_sync {
                        let _ = wal.sync();
                        if max_delay_us > 0 {
                            thread::sleep(Duration::from_micros(max_delay_us));
                        }
                    }

                    let sync_elapsed_us = start.elapsed().as_micros() as u64;
                    if !persisted.is_empty() || !after_sync_msgs.is_empty() || any_needs_sync {
                        let _ = done_tx.send(WalBatchDone {
                            persisted,
                            after_sync_msgs,
                            sync_elapsed_us,
                            did_sync: any_needs_sync,
                            sync_batches,
                        });
                    }
                }
                WalCmd::ReadGroup { group_id, reply } => {
                    let hs = wal.read_hard_state(group_id);
                    let entries = wal.read_group(group_id);
                    let _ = reply.send((hs, entries));
                }
                WalCmd::CompactAndSync {
                    group_id,
                    index,
                    reply,
                } => {
                    let res = wal
                        .compact_group_up_to(group_id, index)
                        .and_then(|()| wal.sync());
                    let _ = reply.send(res);
                }
                WalCmd::Shutdown => break,
            }
        }
    }

    /// Reads the persisted hard state and log entries for `group_id`, fenced after prior writes.
    pub fn read_group_state(&self, group_id: GroupId) -> (Option<HardState>, Vec<LogEntry>) {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        if self
            .tx
            .send(WalCmd::ReadGroup {
                group_id,
                reply: reply_tx,
            })
            .is_err()
        {
            return (None, Vec::new());
        }
        reply_rx.recv().unwrap_or((None, Vec::new()))
    }

    /// Enqueues an asynchronous WAL write/sync batch onto the dedicated writer thread.
    pub fn enqueue_write_batch(&self, batch: WalWriteBatch) {
        let _ = self.tx.send(WalCmd::WriteBatch(batch));
    }

    /// Records log compaction up to `index` for `group_id` and waits for `sync_data()`.
    pub fn compact_and_sync(&self, group_id: GroupId, index: Index) -> Result<(), WalError> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.tx
            .send(WalCmd::CompactAndSync {
                group_id,
                index,
                reply: reply_tx,
            })
            .map_err(|_| {
                WalError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "WAL worker stopped",
                ))
            })?;
        reply_rx.recv().unwrap_or_else(|_| {
            Err(WalError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "WAL worker dropped reply",
            )))
        })
    }

    /// Signals the WAL worker to flush pending work and exit, joining its thread.
    pub fn shutdown(&mut self) {
        if let Some(handle) = self.join_handle.take() {
            let _ = self.tx.send(WalCmd::Shutdown);
            let _ = handle.join();
        }
    }
}

impl Drop for WalHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Coalesces `(group_id, msg)` pairs into one `WireMessage::RaftBatch` per target node and sends.
pub fn send_coalesced_msgs(
    msgs: Vec<(GroupId, graft_core::Message)>,
    peer_addresses: &HashMap<NodeId, std::net::SocketAddr>,
    transport: &crate::transport::TcpTransport,
) {
    if msgs.is_empty() {
        return;
    }
    let mut coalesced: HashMap<NodeId, CoalescedBatch> = HashMap::new();
    for (gid, msg) in msgs {
        coalesced
            .entry(msg.to)
            .or_insert_with(|| CoalescedBatch::new(msg.to))
            .push(gid, msg);
    }
    for (target_id, batch) in coalesced {
        if let Some(&addr) = peer_addresses.get(&target_id) {
            let _ = transport.send_wire(addr, &WireMessage::RaftBatch(batch));
        }
    }
}
