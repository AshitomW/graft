//! Production-grade consensus node server orchestrating multi-group routing,
//! coalesced TCP transport, crash-safe WAL + snapshots, disk-backed CAS,
//! linearizable/follower reads, dynamic membership, and health-aware leadership.

use crate::state_machine::{KvStateMachine, StateMachine};
use crate::transport::{NetworkFaultConfig, TcpTransport, TransportError, WireMessage};
use crate::wal_worker::{WalBatchDone, WalHandle, WalOp, WalWriteBatch, send_coalesced_msgs};
use graft_blob::{BlobDigest, BlobError, BlobStore, DiskCasStore, PayloadManager};
use graft_core::{
    CommitApplyPipeline, ConfChange, EntryType, Index, LogEntry, MessagePayload, NodeId,
    QuorumModel, RaftConfig, RaftEngine, Role, SnapshotMeta, Term,
};
use graft_health::{HealthMonitor, HealthSignal, HealthThresholds, MonitorConfig};
use graft_multigroup::{GroupId, GroupStatus, MetadataRouter, MultiGroupRouter};
use graft_reads::{ClosedTimestampManager, LeaseConfig, LeaseManager, ReadIndexManager};
use graft_storage::{SharedWal, SnapshotError, SnapshotStore, WalError};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::sync::{Mutex, mpsc, oneshot};

/// Server runtime errors.
#[derive(Debug, Error)]
pub enum ServerError {
    /// Standard I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Network transport failure.
    #[error("transport error: {0}")]
    Transport(#[from] TransportError),
    /// WAL storage error.
    #[error("storage error: {0}")]
    Storage(#[from] WalError),
    /// Snapshot store error.
    #[error("snapshot error: {0}")]
    Snapshot(#[from] SnapshotError),
    /// Out-of-band blob store error.
    #[error("blob error: {0}")]
    Blob(#[from] BlobError),
    /// Node is not the current leader.
    #[error("not current leader (hint: {leader_hint:?})")]
    NotLeader {
        /// Known current leader ID, if any.
        leader_hint: Option<NodeId>,
    },
    /// Specified consensus group is not hosted on this node.
    #[error("group {0} not found")]
    GroupNotFound(GroupId),
    /// Configuration change rejected.
    #[error("configuration change failed: {0}")]
    ConfChange(String),
    /// Linearizable or follower read could not be satisfied.
    #[error("read failed: {0}")]
    ReadFailed(String),
    /// Operation timed out waiting for consensus or peer acknowledgments.
    #[error("operation timed out")]
    Timeout,
}

type ProposalResponder = oneshot::Sender<Result<(Index, Vec<u8>), ServerError>>;

const INLINE_BLOB_THRESHOLD: usize = 64 * 1024;

struct FastGroupState {
    state_machine: Arc<std::sync::RwLock<Box<dyn StateMachine>>>,
    is_leader: AtomicBool,
    lease_valid_until_ns: AtomicU64,
    commit_index: AtomicU64,
    applied_index: AtomicU64,
    closed_ts: AtomicU64,
    is_single_node: AtomicBool,
}

impl FastGroupState {
    fn new(
        state_machine: Box<dyn StateMachine>,
        applied_index: Index,
        commit_index: Index,
        is_single_node: bool,
    ) -> Self {
        Self {
            state_machine: Arc::new(std::sync::RwLock::new(state_machine)),
            is_leader: AtomicBool::new(false),
            lease_valid_until_ns: AtomicU64::new(0),
            commit_index: AtomicU64::new(commit_index),
            applied_index: AtomicU64::new(applied_index),
            closed_ts: AtomicU64::new(0),
            is_single_node: AtomicBool::new(is_single_node),
        }
    }
}

/// Lock-free / shared read and inline-proposal handle bypassing `Mutex<GraftServer>`.
#[derive(Clone)]
pub struct GraftReadHandle {
    groups: Arc<std::sync::RwLock<HashMap<GroupId, Arc<FastGroupState>>>>,
    start_instant: Instant,
    propose_tx: mpsc::Sender<QueuedProposal>,
}

impl GraftReadHandle {
    /// Attempts a zero-mutex linearizable read using cached lease validity and applied-index state.
    ///
    /// Returns `None` if leadership, lease freshness, or apply progress cannot be proven locally,
    /// in which case callers should fall back to `GraftServer::read_state_linearizable`.
    pub fn try_read_linearizable<F, R>(
        &self,
        group_id: GroupId,
        f: F,
    ) -> Option<Result<R, ServerError>>
    where
        F: FnOnce(&dyn StateMachine) -> R,
    {
        let fast = {
            let guard = self.groups.read().ok()?;
            match guard.get(&group_id) {
                Some(g) => g.clone(),
                None => return Some(Err(ServerError::GroupNotFound(group_id))),
            }
        };

        if !fast.is_leader.load(Ordering::Acquire) {
            return None;
        }

        let now_ns = self.start_instant.elapsed().as_nanos() as u64;
        let lease_ok = fast.is_single_node.load(Ordering::Acquire)
            || now_ns < fast.lease_valid_until_ns.load(Ordering::Acquire);
        if !lease_ok {
            return None;
        }

        let sm = fast.state_machine.read().ok()?;
        let applied = fast.applied_index.load(Ordering::Acquire);
        let commit = fast.commit_index.load(Ordering::Acquire);
        if applied < commit {
            return None;
        }

        Some(Ok(f(&**sm)))
    }

    /// Executes a consistent follower snapshot read without acquiring `Mutex<GraftServer>`.
    pub fn read_follower<F, R>(
        &self,
        group_id: GroupId,
        read_ts: u64,
        f: F,
    ) -> Result<R, ServerError>
    where
        F: FnOnce(&dyn StateMachine) -> R,
    {
        let fast = {
            let guard = self
                .groups
                .read()
                .map_err(|_| ServerError::ReadFailed("fast group map lock poisoned".into()))?;
            guard
                .get(&group_id)
                .cloned()
                .ok_or(ServerError::GroupNotFound(group_id))?
        };
        let closed = fast.closed_ts.load(Ordering::Acquire);
        if read_ts > closed {
            return Err(ServerError::ReadFailed(format!(
                "requested read_ts {read_ts} exceeds closed_timestamp {closed}"
            )));
        }
        let sm = fast
            .state_machine
            .read()
            .map_err(|_| ServerError::ReadFailed("state machine lock poisoned".into()))?;
        Ok(f(&**sm))
    }

    /// Enqueues a small (`<= 64 KiB`) proposal directly into the Raft batch loop without
    /// acquiring `Mutex<GraftServer>`. Returns `None` if payload exceeds the inline threshold.
    pub async fn propose_inline_fast(
        &self,
        group_id: GroupId,
        raw_payload: Vec<u8>,
    ) -> Option<Result<(Index, Vec<u8>), ServerError>> {
        if raw_payload.len() > INLINE_BLOB_THRESHOLD {
            return None;
        }
        let mut prepared = Vec::with_capacity(1 + raw_payload.len());
        prepared.push(0x00u8);
        prepared.extend_from_slice(&raw_payload);

        let (resp_tx, resp_rx) = oneshot::channel();
        if self
            .propose_tx
            .send(QueuedProposal {
                group_id,
                prepared,
                resp_tx,
            })
            .await
            .is_err()
        {
            return Some(Err(ServerError::Timeout));
        }

        Some(
            match tokio::time::timeout(Duration::from_secs(10), resp_rx).await {
                Ok(Ok(res)) => res,
                _ => Err(ServerError::Timeout),
            },
        )
    }
}

struct GroupRuntime {
    fast: Arc<FastGroupState>,
    pipeline: CommitApplyPipeline,
    applied_index: Index,
    blocked_tail: VecDeque<LogEntry>,
    requested_blobs: HashSet<BlobDigest>,
    read_index: ReadIndexManager,
    lease: LeaseManager,
    closed_ts: ClosedTimestampManager,
    pending_proposals: HashMap<Index, (Term, ProposalResponder)>,
    pending_reads: HashMap<u64, oneshot::Sender<Result<(), ServerError>>>,
}

impl GroupRuntime {
    fn new(fast: Arc<FastGroupState>, applied_index: Index) -> Self {
        Self {
            fast,
            pipeline: CommitApplyPipeline::new(applied_index, 5000),
            applied_index,
            blocked_tail: VecDeque::new(),
            requested_blobs: HashSet::new(),
            read_index: ReadIndexManager::new(),
            lease: LeaseManager::new(LeaseConfig::default()),
            closed_ts: ClosedTimestampManager::new(),
            pending_proposals: HashMap::new(),
            pending_reads: HashMap::new(),
        }
    }
}

struct QueuedProposal {
    group_id: GroupId,
    prepared: Vec<u8>,
    resp_tx: ProposalResponder,
}

struct BlobPutWaiter {
    acks: HashSet<NodeId>,
    needed_acks: usize,
    notify: Option<oneshot::Sender<Result<(), ServerError>>>,
}

/// Standalone multi-group consensus node server instance.
pub struct GraftServer {
    /// Node unique identifier.
    pub id: NodeId,
    router: MultiGroupRouter,
    groups: HashMap<GroupId, GroupRuntime>,
    fast_groups: Arc<std::sync::RwLock<HashMap<GroupId, Arc<FastGroupState>>>>,
    metadata: MetadataRouter,
    wal: WalHandle,
    snapshots: SnapshotStore,
    payloads: PayloadManager<DiskCasStore>,
    health: HealthMonitor,
    last_local_signal: Option<HealthSignal>,
    transport: TcpTransport,
    peer_addresses: HashMap<NodeId, SocketAddr>,
    running: Arc<AtomicBool>,
    snapshot_interval: u64,
    start_instant: Instant,
    tick_counter: u64,
    next_req_id: AtomicU64,
    pending_blob_puts: HashMap<u64, BlobPutWaiter>,
    propose_tx: mpsc::Sender<QueuedProposal>,
    dirty_groups: HashSet<GroupId>,
    pending_apply_groups: HashSet<GroupId>,
    simulated_wal_delay_us: Arc<AtomicU64>,
    wal_sync_in_flight: usize,
    wal_sync_started_at: Option<Instant>,
}

impl GraftServer {
    /// Instantiates and initializes a new server with a default KV state machine on group 1.
    pub async fn start<P: AsRef<Path>>(
        config: RaftConfig,
        wal_path: P,
        listen_addr: SocketAddr,
        peer_addresses: HashMap<NodeId, SocketAddr>,
    ) -> Result<Arc<Mutex<Self>>, ServerError> {
        let listener = tokio::net::TcpListener::bind(listen_addr).await?;
        Self::start_with_listener(config, wal_path, listener, peer_addresses)
    }

    /// Instantiates a server from an already-bound TCP listener with a default KV state machine on group 1.
    pub fn start_with_listener<P: AsRef<Path>>(
        config: RaftConfig,
        wal_path: P,
        listener: tokio::net::TcpListener,
        peer_addresses: HashMap<NodeId, SocketAddr>,
    ) -> Result<Arc<Mutex<Self>>, ServerError> {
        Self::start_with_state_machine(config, wal_path, listener, peer_addresses, |_| {
            Box::new(KvStateMachine::new())
        })
    }

    /// Instantiates a server with a custom `StateMachine` factory per group.
    pub fn start_with_state_machine<P, F>(
        config: RaftConfig,
        wal_path: P,
        listener: tokio::net::TcpListener,
        peer_addresses: HashMap<NodeId, SocketAddr>,
        mut sm_factory: F,
    ) -> Result<Arc<Mutex<Self>>, ServerError>
    where
        P: AsRef<Path>,
        F: FnMut(GroupId) -> Box<dyn StateMachine>,
    {
        let id = config.id;
        let wal_p = wal_path.as_ref();
        let raw_wal = if wal_p.is_dir() {
            SharedWal::open_dir(wal_p, 4 * 1024 * 1024)?
        } else {
            SharedWal::open(wal_p)?
        };
        let (wal_done_tx, mut wal_done_rx) = tokio::sync::mpsc::unbounded_channel();
        let wal = WalHandle::spawn(raw_wal, wal_done_tx);

        let snap_dir = Self::companion_dir(wal_p, "snapshots");
        let blob_dir = Self::companion_dir(wal_p, "blobs");
        let snapshots = SnapshotStore::open(snap_dir)?;
        let cas = DiskCasStore::open(blob_dir)?;
        let payloads = PayloadManager::with_store(INLINE_BLOB_THRESHOLD, cas);

        let health = HealthMonitor::new(id, MonitorConfig::default(), HealthThresholds::default());
        let (transport, mut inbound_rx) = TcpTransport::from_listener(listener)?;
        let (propose_tx, mut propose_rx) = mpsc::channel::<QueuedProposal>(4096);
        let running = Arc::new(AtomicBool::new(true));

        let initial_peers = config.peers.clone();
        let mut server_inner = Self {
            id,
            router: MultiGroupRouter::new(),
            groups: HashMap::new(),
            fast_groups: Arc::new(std::sync::RwLock::new(HashMap::new())),
            metadata: MetadataRouter::new_with_root(1, initial_peers),
            wal,
            snapshots,
            payloads,
            health,
            last_local_signal: None,
            transport,
            peer_addresses,
            running: running.clone(),
            snapshot_interval: 500,
            start_instant: Instant::now(),
            tick_counter: 0,
            next_req_id: AtomicU64::new(1),
            pending_blob_puts: HashMap::new(),
            propose_tx,
            dirty_groups: HashSet::new(),
            pending_apply_groups: HashSet::new(),
            simulated_wal_delay_us: Arc::new(AtomicU64::new(0)),
            wal_sync_in_flight: 0,
            wal_sync_started_at: None,
        };

        let sm = sm_factory(1);
        server_inner.recover_and_register_group(1, config, 50, sm)?;

        let server = Arc::new(Mutex::new(server_inner));

        let loop_server = server.clone();
        let loop_running = running.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(20));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            while loop_running.load(Ordering::Relaxed) {
                tokio::select! {
                    _ = ticker.tick() => {
                        if !loop_running.load(Ordering::Relaxed) {
                            break;
                        }
                        let mut s = loop_server.lock().await;
                        let _ = s.process_tick().await;
                    }
                    Some(first_prop) = propose_rx.recv() => {
                        let mut batch = Vec::with_capacity(64);
                        batch.push(first_prop);
                        while batch.len() < 256 {
                            match propose_rx.try_recv() {
                                Ok(p) => batch.push(p),
                                Err(_) => break,
                            }
                        }
                        let mut s = loop_server.lock().await;
                        s.process_proposal_batch(batch).await;
                    }
                    Some(first_msg) = inbound_rx.recv() => {
                        if !loop_running.load(Ordering::Relaxed) {
                            break;
                        }
                        let mut msgs = Vec::with_capacity(32);
                        msgs.push(first_msg);
                        while msgs.len() < 64 {
                            match inbound_rx.try_recv() {
                                Ok(m) => msgs.push(m),
                                Err(_) => break,
                            }
                        }
                        let mut s = loop_server.lock().await;
                        s.handle_wire_batch(msgs).await;
                    }
                    Some(first_done) = wal_done_rx.recv() => {
                        if !loop_running.load(Ordering::Relaxed) {
                            break;
                        }
                        let mut dones = Vec::with_capacity(16);
                        dones.push(first_done);
                        while dones.len() < 64 {
                            match wal_done_rx.try_recv() {
                                Ok(d) => dones.push(d),
                                Err(_) => break,
                            }
                        }
                        let mut s = loop_server.lock().await;
                        s.handle_wal_done_batch(dones).await;
                    }
                }
            }
        });

        Ok(server)
    }

    /// Returns a lock-free / shared handle for fast lease reads and inline write proposals.
    pub fn read_handle(&self) -> GraftReadHandle {
        GraftReadHandle {
            groups: self.fast_groups.clone(),
            start_instant: self.start_instant,
            propose_tx: self.propose_tx.clone(),
        }
    }

    fn companion_dir(wal_path: &Path, suffix: &str) -> PathBuf {
        if wal_path.is_dir() {
            wal_path.join(suffix)
        } else {
            PathBuf::from(format!("{}.{suffix}", wal_path.display()))
        }
    }

    fn recover_and_register_group(
        &mut self,
        group_id: GroupId,
        config: RaftConfig,
        max_idle_ticks: u64,
        mut sm: Box<dyn StateMachine>,
    ) -> Result<(), ServerError> {
        let snap = self.snapshots.load_latest_snapshot(group_id)?;
        let snap_index = if let Some((ref meta, ref data)) = snap {
            sm.restore(data)
                .map_err(|e| ServerError::ReadFailed(format!("snapshot restore failed: {e}")))?;
            meta.last_included_index
        } else {
            0
        };

        let (hs_opt, wal_entries) = self.wal.read_group_state(group_id);
        let hs = hs_opt.unwrap_or_default();
        let mut engine = RaftEngine::from_persisted(config, hs, snap, wal_entries);
        engine.set_parallel_append(true);

        let is_single_node = engine.config.peers.len() == 1 && engine.config.peers[0] == self.id;
        let commit_idx = engine.commit_index;
        let committed = engine.drain_committed_entries();
        let mut applied_index = snap_index;
        for entry in committed {
            if entry.entry_type == EntryType::Normal
                && let Ok(resolved) = self.payloads.resolve_entry(&entry.data)
            {
                sm.apply(&resolved);
            }
            applied_index = entry.index;
        }

        let fast = Arc::new(FastGroupState::new(
            sm,
            applied_index,
            commit_idx,
            is_single_node,
        ));
        if let Ok(mut guard) = self.fast_groups.write() {
            guard.insert(group_id, fast.clone());
        }

        self.router.add_group(group_id, engine, max_idle_ticks);
        self.groups
            .insert(group_id, GroupRuntime::new(fast, applied_index));
        self.dirty_groups.insert(group_id);
        Ok(())
    }

    /// Registers an additional consensus group on this server with a KV state machine.
    pub fn add_group(
        &mut self,
        group_id: GroupId,
        config: RaftConfig,
        max_idle_ticks: u64,
    ) -> Result<(), ServerError> {
        self.add_group_with_state_machine(
            group_id,
            config,
            max_idle_ticks,
            Box::new(KvStateMachine::new()),
        )
    }

    /// Registers an additional consensus group with a custom `StateMachine`.
    pub fn add_group_with_state_machine(
        &mut self,
        group_id: GroupId,
        config: RaftConfig,
        max_idle_ticks: u64,
        sm: Box<dyn StateMachine>,
    ) -> Result<(), ServerError> {
        self.recover_and_register_group(group_id, config, max_idle_ticks, sm)
    }

    /// Registers or updates the TCP socket address of a peer node.
    pub fn set_peer_address(&mut self, node_id: NodeId, addr: SocketAddr) {
        self.peer_addresses.insert(node_id, addr);
    }

    /// Sets how many applied entries elapse between automatic snapshots for each group.
    pub fn set_snapshot_interval(&mut self, interval: u64) {
        self.snapshot_interval = interval.max(1);
    }

    /// Submits a key-value write proposal to group 1 (non-blocking on commit).
    pub async fn propose_kv(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<Index, ServerError> {
        self.propose_kv_in_group(1, key, value).await
    }

    /// Submits a key-value write proposal to `group_id` (non-blocking on commit).
    pub async fn propose_kv_in_group(
        &mut self,
        group_id: GroupId,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<Index, ServerError> {
        let engine = self
            .router
            .engine(group_id)
            .ok_or(ServerError::GroupNotFound(group_id))?;
        if engine.role != Role::Leader {
            return Err(ServerError::NotLeader {
                leader_hint: engine.leader_id,
            });
        }

        let raw = KvStateMachine::encode_put(&key, &value);
        let (prepared, out_of_band) = self.payloads.prepare_proposal_with_blob(raw)?;

        if let Some((digest, blob_data)) = out_of_band {
            let targets = self.group_remote_targets(group_id);
            let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
            let msg = WireMessage::BlobPut {
                request_id: req_id,
                from: self.id,
                reply_addr: self.transport.local_addr(),
                digest,
                data: blob_data,
            };
            for addr in targets {
                let _ = self.transport.send_wire(addr, &msg);
            }
        }

        let index = self
            .router
            .propose(group_id, prepared)
            .map_err(|_| ServerError::NotLeader { leader_hint: None })?;

        self.dirty_groups.insert(group_id);
        self.flush_and_send().await;
        Ok(index)
    }

    /// Proposes an arbitrary command payload to `group_id`, replicates any large blob to a
    /// write quorum beforehand, and awaits consensus commit + state-machine application.
    pub async fn propose_command(
        server: &Arc<Mutex<Self>>,
        group_id: GroupId,
        raw_payload: Vec<u8>,
    ) -> Result<(Index, Vec<u8>), ServerError> {
        let (prepared, blob_rx, propose_tx) = {
            let mut s = server.lock().await;
            let (voters, quorum_model, leader_hint, is_leader) = {
                let engine = s
                    .router
                    .engine(group_id)
                    .ok_or(ServerError::GroupNotFound(group_id))?;
                (
                    engine.config.peers.clone(),
                    engine.config.quorum_model.clone(),
                    engine.leader_id,
                    engine.role == Role::Leader,
                )
            };
            if !is_leader {
                return Err(ServerError::NotLeader { leader_hint });
            }

            let (prepared, out_of_band) = s.payloads.prepare_proposal_with_blob(raw_payload)?;

            let blob_rx = if let Some((digest, blob_data)) = out_of_band {
                let write_quorum = match quorum_model {
                    QuorumModel::Majority => (voters.len() / 2) + 1,
                    QuorumModel::Flexible { write_quorum, .. } => write_quorum,
                };
                let needed_remote = write_quorum.saturating_sub(1);

                if needed_remote > 0 {
                    let req_id = s.next_req_id.fetch_add(1, Ordering::Relaxed);
                    let (tx, rx) = oneshot::channel();
                    s.pending_blob_puts.insert(
                        req_id,
                        BlobPutWaiter {
                            acks: HashSet::new(),
                            needed_acks: needed_remote,
                            notify: Some(tx),
                        },
                    );
                    let targets = s.group_remote_targets(group_id);
                    let msg = WireMessage::BlobPut {
                        request_id: req_id,
                        from: s.id,
                        reply_addr: s.transport.local_addr(),
                        digest,
                        data: blob_data,
                    };
                    for addr in targets {
                        let _ = s.transport.send_wire(addr, &msg);
                    }
                    Some(rx)
                } else {
                    None
                }
            } else {
                None
            };

            (prepared, blob_rx, s.propose_tx.clone())
        };

        if let Some(rx) = blob_rx {
            match tokio::time::timeout(Duration::from_secs(5), rx).await {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(e))) => return Err(e),
                _ => return Err(ServerError::Timeout),
            }
        }

        let (resp_tx, resp_rx) = oneshot::channel();
        propose_tx
            .send(QueuedProposal {
                group_id,
                prepared,
                resp_tx,
            })
            .await
            .map_err(|_| ServerError::Timeout)?;

        match tokio::time::timeout(Duration::from_secs(10), resp_rx).await {
            Ok(Ok(Ok((index, resp)))) => Ok((index, resp)),
            Ok(Ok(Err(e))) => Err(e),
            _ => Err(ServerError::Timeout),
        }
    }

    /// Submits a key-value write to `group_id`, replicates any large blob to a write quorum
    /// beforehand, and awaits consensus commit + state-machine application.
    pub async fn propose_kv_committed(
        server: &Arc<Mutex<Self>>,
        group_id: GroupId,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<Index, ServerError> {
        let raw = KvStateMachine::encode_put(&key, &value);
        let (index, _) = Self::propose_command(server, group_id, raw).await?;
        Ok(index)
    }

    /// Performs a linearizable read query against `group_id`'s `StateMachine` using
    /// `LeaseManager` when valid, falling back to `ReadIndex` quorum heartbeat + apply barrier.
    pub async fn read_state_linearizable<F, R>(
        server: &Arc<Mutex<Self>>,
        group_id: GroupId,
        f: F,
    ) -> Result<R, ServerError>
    where
        F: FnOnce(&dyn StateMachine) -> R,
    {
        let mut reader = Some(f);
        let read_rx = {
            let mut s = server.lock().await;
            let now = s.start_instant.elapsed();
            let (is_leader, leader_hint, commit_idx, is_single_node) = {
                let engine = s
                    .router
                    .engine(group_id)
                    .ok_or(ServerError::GroupNotFound(group_id))?;
                let single = engine.config.peers.len() == 1 && engine.config.peers[0] == s.id;
                (
                    engine.role == Role::Leader,
                    engine.leader_id,
                    engine.commit_index,
                    single,
                )
            };

            if !is_leader {
                return Err(ServerError::NotLeader { leader_hint });
            }

            if let Some(grp) = s.groups.get(&group_id) {
                let lease_ok = grp.lease.is_valid_at(now) || is_single_node;
                if lease_ok
                    && grp.applied_index >= commit_idx
                    && let Some(op) = reader.take()
                {
                    let sm = grp.fast.state_machine.read().map_err(|_| {
                        ServerError::ReadFailed("state machine lock poisoned".into())
                    })?;
                    return Ok(op(&**sm));
                }
            }

            let req_id = s.next_req_id.fetch_add(1, Ordering::Relaxed);
            let read_idx = {
                let engine = s
                    .router
                    .engine_mut(group_id)
                    .ok_or(ServerError::GroupNotFound(group_id))?;
                engine
                    .request_read_index(req_id)
                    .map_err(|_| ServerError::NotLeader { leader_hint })?
            };

            let self_id = s.id;
            let (tx, rx) = oneshot::channel();
            if let Some(grp) = s.groups.get_mut(&group_id) {
                grp.read_index.initiate_read(req_id, read_idx, self_id);
                grp.pending_reads.insert(req_id, tx);
            }
            s.dirty_groups.insert(group_id);
            s.flush_and_send().await;
            rx
        };

        match tokio::time::timeout(Duration::from_secs(5), read_rx).await {
            Ok(Ok(Ok(()))) => {
                let s = server.lock().await;
                let grp = s
                    .groups
                    .get(&group_id)
                    .ok_or(ServerError::GroupNotFound(group_id))?;
                let op = reader
                    .take()
                    .ok_or_else(|| ServerError::ReadFailed("reader consumed".into()))?;
                let sm =
                    grp.fast.state_machine.read().map_err(|_| {
                        ServerError::ReadFailed("state machine lock poisoned".into())
                    })?;
                Ok(op(&**sm))
            }
            Ok(Ok(Err(e))) => Err(e),
            _ => Err(ServerError::Timeout),
        }
    }

    /// Performs a linearizable read on `group_id` using `LeaseManager` when valid,
    /// falling back to `ReadIndex` quorum heartbeat + apply barrier.
    pub async fn read_kv_linearizable(
        server: &Arc<Mutex<Self>>,
        group_id: GroupId,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, ServerError> {
        Self::read_state_linearizable(server, group_id, |sm| {
            sm.as_any()
                .downcast_ref::<KvStateMachine>()
                .and_then(|m| m.get(key))
        })
        .await
    }

    /// Serves a consistent snapshot query from a follower (or leader) if `read_ts <= closed_timestamp`.
    pub fn read_state_follower<F, R>(
        &self,
        group_id: GroupId,
        read_ts: u64,
        f: F,
    ) -> Result<R, ServerError>
    where
        F: FnOnce(&dyn StateMachine) -> R,
    {
        let grp = self
            .groups
            .get(&group_id)
            .ok_or(ServerError::GroupNotFound(group_id))?;
        if !grp.closed_ts.can_serve_read(read_ts) {
            return Err(ServerError::ReadFailed(format!(
                "requested read_ts {read_ts} exceeds closed_timestamp {}",
                grp.closed_ts.current()
            )));
        }
        let sm = grp
            .fast
            .state_machine
            .read()
            .map_err(|_| ServerError::ReadFailed("state machine lock poisoned".into()))?;
        Ok(f(&**sm))
    }

    /// Serves a consistent snapshot read from a follower (or leader) if `read_ts <= closed_timestamp`.
    pub fn read_kv_follower(
        &self,
        group_id: GroupId,
        key: &[u8],
        read_ts: u64,
    ) -> Result<Option<Vec<u8>>, ServerError> {
        self.read_state_follower(group_id, read_ts, |sm| {
            sm.as_any()
                .downcast_ref::<KvStateMachine>()
                .and_then(|m| m.get(key))
        })
    }

    /// Runs a local read closure against `group_id`'s `StateMachine`.
    pub fn read_state_local<F, R>(&self, group_id: GroupId, f: F) -> Result<R, ServerError>
    where
        F: FnOnce(&dyn StateMachine) -> R,
    {
        let grp = self
            .groups
            .get(&group_id)
            .ok_or(ServerError::GroupNotFound(group_id))?;
        let sm = grp
            .fast
            .state_machine
            .read()
            .map_err(|_| ServerError::ReadFailed("state machine lock poisoned".into()))?;
        Ok(f(&**sm))
    }

    /// Returns the current closed timestamp known to `group_id`.
    pub fn closed_timestamp(&self, group_id: GroupId) -> Option<u64> {
        self.groups.get(&group_id).map(|g| g.closed_ts.current())
    }

    /// Proposes a dynamic membership change on `group_id` and awaits its commit.
    pub async fn propose_conf_change(
        server: &Arc<Mutex<Self>>,
        group_id: GroupId,
        change: ConfChange,
        peer_addr: Option<SocketAddr>,
    ) -> Result<Index, ServerError> {
        let (idx, rx) = {
            let mut s = server.lock().await;
            if let Some(addr) = peer_addr {
                s.peer_addresses.insert(change.node_id, addr);
            }
            let (leader_hint, propose_term) = match s.router.engine(group_id) {
                Some(e) => (e.leader_id, e.current_term),
                None => (None, 0),
            };
            let idx = s
                .router
                .propose_conf_change(group_id, change)
                .map_err(|e| {
                    if e == "not leader" {
                        ServerError::NotLeader { leader_hint }
                    } else {
                        ServerError::ConfChange(e.to_string())
                    }
                })?;

            let (tx, rx) = oneshot::channel();
            if let Some(grp) = s.groups.get_mut(&group_id) {
                grp.pending_proposals.insert(idx, (propose_term, tx));
            }
            s.dirty_groups.insert(group_id);
            s.flush_and_send().await;
            (idx, rx)
        };

        match tokio::time::timeout(Duration::from_secs(10), rx).await {
            Ok(Ok(Ok(_))) => Ok(idx),
            Ok(Ok(Err(e))) => Err(e),
            _ => Err(ServerError::Timeout),
        }
    }

    /// Triggers an immediate snapshot and WAL compaction for `group_id`.
    pub fn trigger_snapshot(&mut self, group_id: GroupId) -> Result<SnapshotMeta, ServerError> {
        self.trigger_snapshot_internal(group_id)
    }

    fn trigger_snapshot_internal(
        &mut self,
        group_id: GroupId,
    ) -> Result<SnapshotMeta, ServerError> {
        let grp = self
            .groups
            .get(&group_id)
            .ok_or(ServerError::GroupNotFound(group_id))?;
        let applied_idx = grp.applied_index;
        let sm_bytes = grp
            .fast
            .state_machine
            .read()
            .map_err(|_| ServerError::ReadFailed("state machine lock poisoned".into()))?
            .snapshot();

        let engine = self
            .router
            .engine(group_id)
            .ok_or(ServerError::GroupNotFound(group_id))?;
        let term = engine
            .log
            .term_at(applied_idx)
            .unwrap_or(engine.log.snapshot_term());

        let meta = SnapshotMeta {
            last_included_index: applied_idx,
            last_included_term: term,
            voters: engine.config.peers.clone(),
            learners: engine.config.learners.clone(),
            witnesses: engine.config.witnesses.iter().copied().collect(),
        };

        self.snapshots.save_snapshot(group_id, &meta, &sm_bytes)?;
        self.wal.compact_and_sync(group_id, applied_idx)?;

        if let Some(engine_mut) = self.router.engine_mut(group_id) {
            engine_mut.set_snapshot(meta.clone(), sm_bytes);
        }
        Ok(meta)
    }

    /// Reads a value from the local state machine of group 1.
    pub fn read_local(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.read_local_in_group(1, key)
    }

    /// Reads a value from the local state machine of `group_id`.
    pub fn read_local_in_group(&self, group_id: GroupId, key: &[u8]) -> Option<Vec<u8>> {
        let grp = self.groups.get(&group_id)?;
        let sm = grp.fast.state_machine.read().ok()?;
        let kv = sm.as_any().downcast_ref::<KvStateMachine>()?;
        kv.get(key)
    }

    /// Returns the current consensus role of group 1.
    pub fn role(&self) -> Role {
        self.group_role(1).unwrap_or(Role::Follower)
    }

    /// Returns the current consensus role of `group_id`.
    pub fn group_role(&self, group_id: GroupId) -> Option<Role> {
        self.router.engine(group_id).map(|e| e.role)
    }

    /// Returns the current consensus term of group 1.
    pub fn term(&self) -> u64 {
        self.router.engine(1).map(|e| e.current_term).unwrap_or(0)
    }

    /// Returns the commit index of group 1.
    pub fn commit_index(&self) -> Index {
        self.group_commit_index(1)
    }

    /// Returns the commit index of `group_id`.
    pub fn group_commit_index(&self, group_id: GroupId) -> Index {
        self.router
            .engine(group_id)
            .map(|e| e.commit_index)
            .unwrap_or(0)
    }

    /// Returns the applied index of `group_id`.
    pub fn last_applied(&self, group_id: GroupId) -> Index {
        self.groups
            .get(&group_id)
            .map(|g| g.applied_index)
            .unwrap_or(0)
    }

    /// Returns the activity status (`Active` or `Quiescent`) of `group_id`.
    pub fn group_status(&self, group_id: GroupId) -> Option<GroupStatus> {
        self.router.group_status(group_id)
    }

    /// Returns the voting peers of `group_id`.
    pub fn group_peers(&self, group_id: GroupId) -> Option<Vec<NodeId>> {
        self.router.engine(group_id).map(|e| e.config.peers.clone())
    }

    /// Returns the known current leader node ID for `group_id`.
    pub fn leader_id(&self, group_id: GroupId) -> Option<NodeId> {
        self.router.engine(group_id).and_then(|e| e.leader_id)
    }

    /// Returns the smoothed local health score in `[0.0, 1.0]` (defaults to `1.0`).
    pub fn health_score(&self) -> f64 {
        self.health.local_score().unwrap_or(1.0)
    }

    /// Returns a reference to the Range 0 `MetadataRouter`.
    pub fn metadata_router(&self) -> &MetadataRouter {
        &self.metadata
    }

    /// Returns a mutable reference to the Range 0 `MetadataRouter`.
    pub fn metadata_router_mut(&mut self) -> &mut MetadataRouter {
        &mut self.metadata
    }

    /// Returns a mutable reference to the health monitor.
    pub fn health_mut(&mut self) -> &mut HealthMonitor {
        &mut self.health
    }

    /// Returns the number of currently active consensus groups.
    pub fn active_group_count(&self) -> usize {
        self.router.active_count()
    }

    /// Returns the number of currently quiescent consensus groups.
    pub fn quiescent_group_count(&self) -> usize {
        self.router.quiescent_count()
    }

    /// Returns the total number of registered consensus groups.
    pub fn total_group_count(&self) -> usize {
        self.router.len()
    }

    /// Injects an artificial WAL fsync delay (simulating slow-disk gray failure).
    pub fn set_simulated_wal_delay(&self, delay: Duration) {
        self.simulated_wal_delay_us
            .store(delay.as_micros() as u64, Ordering::Relaxed);
    }

    /// Configures real-TCP fault injection (WAN RTT, jitter, packet drop, partitions).
    pub fn set_network_faults(&self, cfg: NetworkFaultConfig) {
        self.transport.set_fault_config(cfg);
    }

    /// Clears active real-TCP fault injection on this server's transport.
    pub fn clear_network_faults(&self) {
        self.transport.clear_faults();
    }

    /// Returns the local TCP listen address of this node's consensus transport.
    pub fn local_addr(&self) -> SocketAddr {
        self.transport.local_addr()
    }

    /// Gracefully stops the server runtime and transport background tasks.
    pub fn stop(&mut self) {
        self.running.store(false, Ordering::Relaxed);
        self.transport.shutdown();
        for grp in self.groups.values_mut() {
            grp.fast.is_leader.store(false, Ordering::Release);
            grp.fast.lease_valid_until_ns.store(0, Ordering::Release);
            for (_, (_, tx)) in grp.pending_proposals.drain() {
                let _ = tx.send(Err(ServerError::NotLeader { leader_hint: None }));
            }
            for (_, tx) in grp.pending_reads.drain() {
                let _ = tx.send(Err(ServerError::NotLeader { leader_hint: None }));
            }
        }
        self.wal_sync_in_flight = 0;
        self.wal_sync_started_at = None;
        self.wal.shutdown();
    }

    fn total_pending_apply(&self) -> usize {
        self.pending_apply_groups
            .iter()
            .filter_map(|gid| self.groups.get(gid))
            .map(|g| g.pipeline.pending_count())
            .sum()
    }

    /// Manually triggers a logical consensus tick, health check, gossip, and message delivery (`O(active)`).
    pub async fn process_tick(&mut self) -> Result<(), ServerError> {
        self.tick_counter += 1;
        self.health.tick();
        if self.wal_sync_in_flight > 0
            && self.tick_counter.is_multiple_of(2)
            && let Some(started) = self.wal_sync_started_at
        {
            let elapsed_us = started.elapsed().as_micros() as u64;
            if elapsed_us >= 65_000 {
                let signal = HealthSignal::new(
                    self.id,
                    elapsed_us,
                    0,
                    self.total_pending_apply(),
                    elapsed_us / 1000,
                );
                self.health.record_local_sample(&signal);
                self.last_local_signal = Some(signal);
            }
        }
        let suppressed = self.health.should_suppress_candidacy();

        let now_ms = self.start_instant.elapsed().as_millis() as u64;
        let active_ids = self.router.active_group_ids();
        for &gid in &active_ids {
            if let Some(engine) = self.router.engine_mut(gid) {
                engine.candidacy_suppressed = suppressed;
                if engine.role == Role::Leader {
                    engine.closed_timestamp = now_ms;
                    if let Some(grp) = self.groups.get_mut(&gid) {
                        let _ = grp.closed_ts.update(now_ms);
                        grp.fast
                            .closed_ts
                            .store(grp.closed_ts.current(), Ordering::Release);
                    }
                } else if let Some(grp) = self.groups.get(&gid) {
                    grp.fast.is_leader.store(false, Ordering::Release);
                    grp.fast.lease_valid_until_ns.store(0, Ordering::Release);
                }
            }
            self.dirty_groups.insert(gid);
        }

        self.router.tick_only();

        if let Some(target) = self.health.should_step_down() {
            for gid in self.router.group_ids() {
                if let Some(engine) = self.router.engine_mut(gid)
                    && engine.role == Role::Leader
                    && engine.config.peers.contains(&target)
                    && engine.transfer_leadership(target).is_ok()
                {
                    self.router.wake_group(gid);
                    self.dirty_groups.insert(gid);
                }
            }
        }

        if self.tick_counter.is_multiple_of(5) {
            let signal = self.last_local_signal.take().unwrap_or_else(|| {
                HealthSignal::new(self.id, 500, 0, self.total_pending_apply(), 100)
            });
            let gossip = WireMessage::HealthGossip(signal);
            for (&peer_id, &addr) in &self.peer_addresses {
                if peer_id != self.id {
                    let _ = self.transport.send_wire(addr, &gossip);
                }
            }
        }

        self.flush_and_send().await;
        Ok(())
    }

    async fn process_proposal_batch(&mut self, batch: Vec<QueuedProposal>) {
        let mut by_group: HashMap<GroupId, Vec<QueuedProposal>> = HashMap::new();
        for prop in batch {
            by_group.entry(prop.group_id).or_default().push(prop);
        }

        let mut any_proposed = false;
        for (gid, props) in by_group {
            let (is_leader, leader_hint, current_term) = match self.router.engine(gid) {
                Some(e) => (e.role == Role::Leader, e.leader_id, e.current_term),
                None => {
                    for p in props {
                        let _ = p.resp_tx.send(Err(ServerError::GroupNotFound(gid)));
                    }
                    continue;
                }
            };

            if !is_leader {
                for p in props {
                    let _ = p.resp_tx.send(Err(ServerError::NotLeader { leader_hint }));
                }
                continue;
            }

            let mut payloads = Vec::with_capacity(props.len());
            let mut senders = Vec::with_capacity(props.len());
            for p in props {
                payloads.push(p.prepared);
                senders.push(p.resp_tx);
            }

            match self.router.propose_batch(gid, payloads) {
                Ok(indices) => {
                    any_proposed = true;
                    self.dirty_groups.insert(gid);
                    if let Some(grp) = self.groups.get_mut(&gid) {
                        for (idx, tx) in indices.into_iter().zip(senders.into_iter()) {
                            grp.pending_proposals.insert(idx, (current_term, tx));
                        }
                    }
                }
                Err(_) => {
                    for tx in senders {
                        let _ = tx.send(Err(ServerError::NotLeader { leader_hint }));
                    }
                }
            }
        }

        if any_proposed {
            self.flush_and_send().await;
        }
    }

    async fn handle_wire_batch(&mut self, msgs: Vec<WireMessage>) {
        let mut any_stepped = false;
        for wire_msg in msgs {
            if self.handle_wire_message_inner(wire_msg) {
                any_stepped = true;
            }
        }
        if any_stepped {
            self.flush_and_send().await;
        }
    }

    fn handle_wire_message_inner(&mut self, wire_msg: WireMessage) -> bool {
        match wire_msg {
            WireMessage::RaftBatch(batch) => {
                let mut stepped = false;
                for (gid, msg) in batch.messages {
                    if self.router.step(gid, msg).is_ok() {
                        self.dirty_groups.insert(gid);
                        stepped = true;
                    }
                }
                stepped
            }
            WireMessage::HealthGossip(signal) => {
                self.health.record_peer_signal(&signal);
                false
            }
            WireMessage::BlobPut {
                request_id,
                from,
                reply_addr,
                digest,
                data,
            } => {
                let ok = self.payloads.put_remote_blob(digest, &data).is_ok();
                let ack = WireMessage::BlobPutAck {
                    request_id,
                    from: self.id,
                    digest,
                    ok,
                };
                let target = self
                    .peer_addresses
                    .get(&from)
                    .copied()
                    .unwrap_or(reply_addr);
                let _ = self.transport.send_wire(target, &ack);
                if ok {
                    let blocked: Vec<GroupId> = self
                        .groups
                        .iter()
                        .filter(|(_, g)| !g.blocked_tail.is_empty())
                        .map(|(&gid, _)| gid)
                        .collect();
                    self.pending_apply_groups.extend(blocked);
                    self.apply_pending_groups();
                }
                false
            }
            WireMessage::BlobPutAck {
                request_id,
                from,
                ok,
                ..
            } => {
                if let Some(waiter) = self.pending_blob_puts.get_mut(&request_id)
                    && ok
                {
                    waiter.acks.insert(from);
                    if waiter.acks.len() >= waiter.needed_acks
                        && let Some(tx) = waiter.notify.take()
                    {
                        let _ = tx.send(Ok(()));
                    }
                }
                if self
                    .pending_blob_puts
                    .get(&request_id)
                    .map(|w| w.notify.is_none())
                    .unwrap_or(false)
                {
                    self.pending_blob_puts.remove(&request_id);
                }
                false
            }
            WireMessage::BlobGet {
                request_id,
                from,
                reply_addr,
                digest,
            } => {
                let data = self.payloads.store().get(&digest).ok().flatten();
                let resp = WireMessage::BlobGetResponse {
                    request_id,
                    from: self.id,
                    digest,
                    data,
                };
                let target = self
                    .peer_addresses
                    .get(&from)
                    .copied()
                    .unwrap_or(reply_addr);
                let _ = self.transport.send_wire(target, &resp);
                false
            }
            WireMessage::BlobGetResponse { digest, data, .. } => {
                if let Some(bytes) = data
                    && self.payloads.put_remote_blob(digest, &bytes).is_ok()
                {
                    for (&gid, grp) in &mut self.groups {
                        if grp.requested_blobs.remove(&digest) || !grp.blocked_tail.is_empty() {
                            self.pending_apply_groups.insert(gid);
                        }
                    }
                    self.apply_pending_groups();
                }
                false
            }
        }
    }

    fn group_remote_targets(&self, group_id: GroupId) -> Vec<SocketAddr> {
        let Some(engine) = self.router.engine(group_id) else {
            return Vec::new();
        };
        engine
            .config
            .peers
            .iter()
            .chain(engine.config.learners.iter())
            .copied()
            .filter(|&pid| pid != self.id)
            .filter_map(|pid| self.peer_addresses.get(&pid).copied())
            .collect()
    }

    fn is_parallel_safe_msg(msg: &graft_core::Message) -> bool {
        matches!(
            msg.payload,
            MessagePayload::AppendEntriesRequest { .. }
                | MessagePayload::HeartbeatRequest { .. }
                | MessagePayload::HeartbeatResponse { .. }
                | MessagePayload::PreVoteRequest { .. }
                | MessagePayload::PreVoteResponse { .. }
        )
    }

    async fn handle_wal_done_batch(&mut self, dones: Vec<WalBatchDone>) {
        let mut after_sync_msgs = Vec::new();
        let mut any_dirty = false;

        for done in dones {
            if done.sync_batches > 0 {
                self.wal_sync_in_flight = self.wal_sync_in_flight.saturating_sub(done.sync_batches);
            }
            if done.did_sync {
                let signal = HealthSignal::new(
                    self.id,
                    done.sync_elapsed_us,
                    0,
                    self.total_pending_apply(),
                    done.sync_elapsed_us / 1000,
                );
                self.health.record_local_sample(&signal);
                self.last_local_signal = Some(signal);
            }
            for (gid, idx) in done.persisted {
                if let Some(engine) = self.router.engine_mut(gid) {
                    engine.on_persisted(idx);
                    self.dirty_groups.insert(gid);
                    any_dirty = true;
                }
            }
            after_sync_msgs.extend(done.after_sync_msgs);
        }

        if self.wal_sync_in_flight == 0 {
            self.wal_sync_started_at = None;
        } else {
            self.wal_sync_started_at = Some(Instant::now());
        }

        if !after_sync_msgs.is_empty() {
            send_coalesced_msgs(after_sync_msgs, &self.peer_addresses, &self.transport);
        }
        if any_dirty {
            self.flush_and_send().await;
        }
    }

    async fn flush_and_send(&mut self) {
        let group_ids: Vec<GroupId> = self.dirty_groups.drain().collect();
        if group_ids.is_empty() {
            if !self.pending_apply_groups.is_empty() {
                self.apply_pending_groups();
            }
            return;
        }

        let mut readies = Vec::with_capacity(group_ids.len());
        let mut wal_ops = Vec::new();
        let mut persisted = Vec::new();
        let mut any_needs_sync = false;

        for &gid in &group_ids {
            if let Some(engine) = self.router.engine_mut(gid) {
                let ready = engine.take_ready();
                if let Some(hs) = ready.hard_state {
                    wal_ops.push(WalOp::SaveHardState(gid, hs));
                }
                if let Some(trunc_idx) = ready.truncated_after {
                    wal_ops.push(WalOp::TruncateAfter(gid, trunc_idx));
                }
                if !ready.entries.is_empty() {
                    if let Some(last) = ready.entries.last() {
                        persisted.push((gid, last.index));
                    }
                    wal_ops.push(WalOp::Append(gid, ready.entries.clone()));
                }
                if ready.needs_sync {
                    any_needs_sync = true;
                }
                readies.push((gid, ready));
            }
        }

        // Split messages: leader AppendEntries & same-term Heartbeats/PreVotes pipeline in parallel
        // with WAL fsync; votes, AppendEntriesResponse, and term/vote changes wait for WAL durability.
        let mut immediate_msgs = Vec::new();
        let mut after_sync_msgs = Vec::new();
        for (gid, ready) in &mut readies {
            let group_allows_parallel =
                !ready.term_or_vote_changed && ready.truncated_after.is_none();
            for msg in ready.messages.drain(..) {
                if !any_needs_sync || (group_allows_parallel && Self::is_parallel_safe_msg(&msg)) {
                    immediate_msgs.push((*gid, msg));
                } else {
                    after_sync_msgs.push((*gid, msg));
                }
            }
        }

        if !immediate_msgs.is_empty() {
            send_coalesced_msgs(immediate_msgs, &self.peer_addresses, &self.transport);
        }

        if !wal_ops.is_empty() || !persisted.is_empty() || !after_sync_msgs.is_empty() {
            if any_needs_sync {
                self.wal_sync_in_flight += 1;
                if self.wal_sync_started_at.is_none() {
                    self.wal_sync_started_at = Some(Instant::now());
                }
            }
            self.wal.enqueue_write_batch(WalWriteBatch {
                ops: wal_ops,
                needs_sync: any_needs_sync,
                simulated_delay_us: self.simulated_wal_delay_us.load(Ordering::Relaxed),
                persisted,
                after_sync_msgs,
            });
        }

        // Process snapshots, read acks, closed timestamps, and committed entries.
        let now = self.start_instant.elapsed();
        for (gid, mut ready) in readies {
            let leader_hint = self.router.engine(gid).and_then(|e| e.leader_id);
            if let Some(trunc_idx) = ready.truncated_after
                && let Some(grp) = self.groups.get_mut(&gid)
            {
                let stale: Vec<Index> = grp
                    .pending_proposals
                    .keys()
                    .copied()
                    .filter(|&idx| idx > trunc_idx)
                    .collect();
                for idx in stale {
                    if let Some((_, tx)) = grp.pending_proposals.remove(&idx) {
                        let _ = tx.send(Err(ServerError::NotLeader { leader_hint }));
                    }
                }
            }
            if let Some((meta, snap_data)) = ready.snapshot_to_apply.take() {
                let _ = self.snapshots.save_snapshot(gid, &meta, &snap_data);
                let _ = self.wal.compact_and_sync(gid, meta.last_included_index);
                if let Some(grp) = self.groups.get_mut(&gid) {
                    if let Ok(mut sm) = grp.fast.state_machine.write() {
                        let _ = sm.restore(&snap_data);
                    }
                    grp.pipeline = CommitApplyPipeline::new(meta.last_included_index, 5000);
                    grp.applied_index = meta.last_included_index;
                    grp.fast
                        .applied_index
                        .store(meta.last_included_index, Ordering::Release);
                    grp.fast
                        .commit_index
                        .store(meta.last_included_index, Ordering::Release);
                    grp.blocked_tail.clear();
                    let covered: Vec<Index> = grp
                        .pending_proposals
                        .keys()
                        .copied()
                        .filter(|&idx| idx <= meta.last_included_index)
                        .collect();
                    for idx in covered {
                        if let Some((_, tx)) = grp.pending_proposals.remove(&idx) {
                            let _ = tx.send(Err(ServerError::NotLeader { leader_hint }));
                        }
                    }
                    self.pending_apply_groups.insert(gid);
                }
            }

            let (voters, quorum_model, peer_closed_ts, is_leader, commit_idx, is_single) =
                match self.router.engine(gid) {
                    Some(e) => (
                        e.config.peers.clone(),
                        e.config.quorum_model.clone(),
                        e.peer_closed_timestamp,
                        e.role == Role::Leader,
                        e.commit_index,
                        e.config.peers.len() == 1 && e.config.peers[0] == self.id,
                    ),
                    None => continue,
                };

            if let Some(grp) = self.groups.get_mut(&gid) {
                grp.fast.is_single_node.store(is_single, Ordering::Release);
                grp.fast.commit_index.store(commit_idx, Ordering::Release);
                if is_leader {
                    grp.fast.is_leader.store(true, Ordering::Release);
                } else {
                    grp.fast.is_leader.store(false, Ordering::Release);
                    grp.fast.lease_valid_until_ns.store(0, Ordering::Release);
                }

                if !is_leader && peer_closed_ts > grp.closed_ts.current() {
                    let _ = grp.closed_ts.update(peer_closed_ts);
                    grp.fast
                        .closed_ts
                        .store(grp.closed_ts.current(), Ordering::Release);
                }

                let had_acks = !ready.read_acks.is_empty();
                let mut heartbeat_acks: HashSet<NodeId> = HashSet::new();
                for (ctx, from) in ready.read_acks {
                    heartbeat_acks.insert(from);
                    grp.read_index.record_ack(ctx, from, &voters, &quorum_model);
                }
                if is_leader
                    && (ready.quorum_confirmed
                        || quorum_model.is_election_quorum(&heartbeat_acks, &voters))
                {
                    grp.lease.renew(now);
                    let valid_until_ns = grp.lease.valid_until(now).as_nanos() as u64;
                    grp.fast
                        .lease_valid_until_ns
                        .store(valid_until_ns, Ordering::Release);
                }

                if had_acks || !grp.pending_reads.is_empty() {
                    self.pending_apply_groups.insert(gid);
                }

                if !ready.committed_entries.is_empty() {
                    self.router.wake_group(gid);
                    grp.pipeline.enqueue_committed(ready.committed_entries);
                    self.pending_apply_groups.insert(gid);
                }
            }
        }

        if !self.pending_apply_groups.is_empty() {
            self.apply_pending_groups();
        }
    }

    fn apply_pending_groups(&mut self) {
        let group_ids: Vec<GroupId> = self.pending_apply_groups.drain().collect();
        let mut to_snapshot = Vec::new();
        let mut blob_gets = Vec::new();

        for gid in group_ids {
            let (is_witness, snap_idx, targets, leader_hint, commit_idx) = {
                let Some(engine) = self.router.engine(gid) else {
                    continue;
                };
                (
                    engine.config.witnesses.contains(&self.id),
                    engine.log.snapshot_index(),
                    self.group_remote_targets(gid),
                    engine.leader_id,
                    engine.commit_index,
                )
            };

            let Some(grp) = self.groups.get_mut(&gid) else {
                continue;
            };
            grp.fast.commit_index.store(commit_idx, Ordering::Release);

            if grp.blocked_tail.is_empty() && grp.pipeline.pending_count() > 0 {
                let popped = grp.pipeline.pop_batch(512);
                grp.blocked_tail.extend(popped);
            }

            if !grp.blocked_tail.is_empty()
                && let Ok(mut sm) = grp.fast.state_machine.write()
            {
                while let Some(entry) = grp.blocked_tail.pop_front() {
                    if entry.entry_type == EntryType::Normal && !is_witness {
                        if let Ok(Some(reference)) =
                            PayloadManager::<DiskCasStore>::inspect_reference(&entry.data)
                            && !self.payloads.store().contains(&reference.digest)
                        {
                            if grp.requested_blobs.insert(reference.digest) {
                                let req_id = self.next_req_id.fetch_add(1, Ordering::Relaxed);
                                let msg = WireMessage::BlobGet {
                                    request_id: req_id,
                                    from: self.id,
                                    reply_addr: self.transport.local_addr(),
                                    digest: reference.digest,
                                };
                                blob_gets.push((targets.clone(), msg));
                            }
                            grp.blocked_tail.push_front(entry);
                            break;
                        }

                        let resp = match self.payloads.resolve_entry(&entry.data) {
                            Ok(resolved) => sm.apply(&resolved),
                            Err(e) => {
                                if let Some((_, tx)) = grp.pending_proposals.remove(&entry.index) {
                                    let _ = tx.send(Err(ServerError::Blob(e)));
                                }
                                grp.applied_index = entry.index;
                                continue;
                            }
                        };

                        grp.applied_index = entry.index;
                        if let Some((expected_term, tx)) =
                            grp.pending_proposals.remove(&entry.index)
                        {
                            if entry.term == expected_term {
                                let _ = tx.send(Ok((entry.index, resp)));
                            } else {
                                let _ = tx.send(Err(ServerError::NotLeader { leader_hint }));
                            }
                        }
                    } else {
                        grp.applied_index = entry.index;
                        if let Some((expected_term, tx)) =
                            grp.pending_proposals.remove(&entry.index)
                        {
                            if entry.term == expected_term && entry.entry_type != EntryType::NoOp {
                                let _ = tx.send(Ok((entry.index, Vec::new())));
                            } else {
                                let _ = tx.send(Err(ServerError::NotLeader { leader_hint }));
                            }
                        }
                    }
                }
                grp.fast
                    .applied_index
                    .store(grp.applied_index, Ordering::Release);
            }

            let ready_read_ids = grp.read_index.ready_reads(grp.applied_index);
            for rid in ready_read_ids {
                if let Some(tx) = grp.pending_reads.remove(&rid) {
                    let _ = tx.send(Ok(()));
                }
            }

            if !grp.blocked_tail.is_empty()
                || grp.pipeline.pending_count() > 0
                || !grp.pending_reads.is_empty()
            {
                self.pending_apply_groups.insert(gid);
            }

            if grp.applied_index.saturating_sub(snap_idx) >= self.snapshot_interval {
                to_snapshot.push(gid);
            }
        }

        for (targets, msg) in blob_gets {
            for addr in targets {
                let _ = self.transport.send_wire(addr, &msg);
            }
        }

        for gid in to_snapshot {
            let _ = self.trigger_snapshot_internal(gid);
        }
    }
}
