//! Real OS TCP socket transport with multiplexed wire envelopes, frame limits,
//! and non-blocking per-peer background writer tasks.

use graft_blob::BlobDigest;
use graft_core::{Message, NodeId};
use graft_health::HealthSignal;
use graft_multigroup::CoalescedBatch;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};

/// Maximum permitted incoming frame length (64 MiB).
pub const MAX_FRAME_SIZE: usize = 64 * 1024 * 1024;

/// Multiplexed wire protocol message over TCP.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireMessage {
    /// Coalesced multi-group Raft consensus messages.
    RaftBatch(CoalescedBatch),
    /// Periodic node health signal gossip.
    HealthGossip(HealthSignal),
    /// Out-of-band blob replication push.
    BlobPut {
        /// Request identifier for ack correlation.
        request_id: u64,
        /// Originating node ID.
        from: NodeId,
        /// Sender listening address for direct ack routing.
        reply_addr: SocketAddr,
        /// Expected SHA-256 content digest.
        digest: BlobDigest,
        /// Raw blob payload.
        data: Vec<u8>,
    },
    /// Acknowledgment of a `BlobPut` request.
    BlobPutAck {
        /// Request identifier echoed from `BlobPut`.
        request_id: u64,
        /// Responding node ID.
        from: NodeId,
        /// Blob digest.
        digest: BlobDigest,
        /// True if stored and verified successfully.
        ok: bool,
    },
    /// Pull request for a missing out-of-band blob.
    BlobGet {
        /// Request identifier.
        request_id: u64,
        /// Requesting node ID.
        from: NodeId,
        /// Requester listening address for direct response routing.
        reply_addr: SocketAddr,
        /// Requested SHA-256 digest.
        digest: BlobDigest,
    },
    /// Response to a `BlobGet` request.
    BlobGetResponse {
        /// Request identifier.
        request_id: u64,
        /// Responding node ID.
        from: NodeId,
        /// Blob digest.
        digest: BlobDigest,
        /// Blob bytes if found locally.
        data: Option<Vec<u8>>,
    },
}

/// Transport network errors.
#[derive(Debug, Error)]
pub enum TransportError {
    /// Standard I/O socket error.
    #[error("TCP socket I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Message serialization or deserialization failure.
    #[error("message serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    /// Frame exceeded `MAX_FRAME_SIZE`.
    #[error("frame size {0} exceeds maximum permitted {MAX_FRAME_SIZE}")]
    FrameTooLarge(usize),
    /// Outbound peer channel is full or closed.
    #[error("outbound send queue full or closed for {0}")]
    QueueFull(SocketAddr),
    /// Connection closed prematurely.
    #[error("remote connection closed")]
    ConnectionClosed,
}

/// Configurable real-TCP fault injection profile for WAN, jitter, packet drop, and partitions.
#[derive(Debug, Clone, Default)]
pub struct NetworkFaultConfig {
    /// Base one-way delay added to all outbound frames (milliseconds).
    pub base_delay_ms: u64,
    /// Maximum uniform random jitter added on top of delay (milliseconds).
    pub jitter_ms: u64,
    /// Probability in `[0.0, 1.0]` of dropping an outbound frame.
    pub drop_rate: f64,
    /// Additional per-peer one-way delay overrides indexed by peer socket address.
    pub peer_delays_ms: HashMap<SocketAddr, u64>,
    /// Peer socket addresses to completely isolate (all outbound frames dropped).
    pub blocked_peers: HashSet<SocketAddr>,
}

type PeerQueueMap = Arc<StdMutex<HashMap<SocketAddr, mpsc::Sender<(Instant, Vec<u8>)>>>>;

/// Asynchronous TCP network transport managing non-blocking per-peer writer tasks.
pub struct TcpTransport {
    local_addr: SocketAddr,
    peer_queues: PeerQueueMap,
    running: Arc<AtomicBool>,
    stop_notify: Arc<Notify>,
    faults_enabled: Arc<AtomicBool>,
    fault_config: Arc<StdMutex<NetworkFaultConfig>>,
}

impl TcpTransport {
    /// Constructs a transport from an already-bound TCP listener.
    pub fn from_listener(
        listener: TcpListener,
    ) -> Result<(Self, mpsc::Receiver<WireMessage>), TransportError> {
        let local_addr = listener.local_addr()?;
        let (inbound_tx, inbound_rx) = mpsc::channel(8192);
        let running = Arc::new(AtomicBool::new(true));
        let stop_notify = Arc::new(Notify::new());
        let accept_running = running.clone();
        let accept_notify = stop_notify.clone();

        tokio::spawn(async move {
            loop {
                if !accept_running.load(Ordering::Relaxed) {
                    break;
                }
                let accepted = tokio::select! {
                    _ = accept_notify.notified() => break,
                    res = listener.accept() => res,
                };
                match accepted {
                    Ok((mut socket, _)) => {
                        let tx = inbound_tx.clone();
                        let conn_running = accept_running.clone();
                        let conn_notify = accept_notify.clone();
                        tokio::spawn(async move {
                            while conn_running.load(Ordering::Relaxed) {
                                let read = tokio::select! {
                                    _ = conn_notify.notified() => break,
                                    res = Self::read_frame(&mut socket) => res,
                                };
                                match read {
                                    Ok(msg) => {
                                        if tx.send(msg).await.is_err() {
                                            break;
                                        }
                                    }
                                    Err(_) => break,
                                }
                            }
                        });
                    }
                    Err(_) => break,
                }
            }
        });

        Ok((
            Self {
                local_addr,
                peer_queues: Arc::new(StdMutex::new(HashMap::new())),
                running,
                stop_notify,
                faults_enabled: Arc::new(AtomicBool::new(false)),
                fault_config: Arc::new(StdMutex::new(NetworkFaultConfig::default())),
            },
            inbound_rx,
        ))
    }

    /// Configures outbound network faults (latency, jitter, packet drop, partitions).
    pub fn set_fault_config(&self, cfg: NetworkFaultConfig) {
        if let Ok(mut guard) = self.fault_config.lock() {
            *guard = cfg;
        }
        self.faults_enabled.store(true, Ordering::Relaxed);
    }

    /// Clears all active network faults and restores zero-overhead loopback/TCP delivery.
    pub fn clear_faults(&self) {
        if let Ok(mut guard) = self.fault_config.lock() {
            *guard = NetworkFaultConfig::default();
        }
        self.faults_enabled.store(false, Ordering::Relaxed);
    }

    /// Binds a TCP listener on the specified local address, returning transport and inbound message channel.
    pub async fn bind(
        addr: SocketAddr,
    ) -> Result<(Self, mpsc::Receiver<WireMessage>), TransportError> {
        let listener = TcpListener::bind(addr).await?;
        Self::from_listener(listener)
    }

    /// Returns the local bound address.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Signals background transport tasks to stop.
    pub fn shutdown(&self) {
        self.running.store(false, Ordering::Relaxed);
        self.stop_notify.notify_waiters();
        if let Ok(mut map) = self.peer_queues.lock() {
            map.clear();
        }
    }

    /// Enqueues a single consensus message wrapped in a `CoalescedBatch` for group 1.
    pub async fn send_message(
        &self,
        target: SocketAddr,
        msg: &Message,
    ) -> Result<(), TransportError> {
        let mut batch = CoalescedBatch::new(msg.to);
        batch.push(1, msg.clone());
        self.send_wire(target, &WireMessage::RaftBatch(batch))
    }

    /// Non-blockingly enqueues a `WireMessage` onto the target peer's dedicated writer task.
    pub fn send_wire(&self, target: SocketAddr, msg: &WireMessage) -> Result<(), TransportError> {
        let payload = serde_json::to_vec(msg)?;
        if payload.len() > MAX_FRAME_SIZE {
            return Err(TransportError::FrameTooLarge(payload.len()));
        }

        let mut framed = Vec::with_capacity(4 + payload.len());
        framed.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        framed.extend_from_slice(&payload);

        let tx = {
            let mut queues = self
                .peer_queues
                .lock()
                .map_err(|_| TransportError::ConnectionClosed)?;
            let needs_spawn = queues
                .get(&target)
                .map(|sender| sender.is_closed())
                .unwrap_or(true);
            if needs_spawn {
                let (tx, rx) = mpsc::channel(2048);
                Self::spawn_peer_writer(
                    target,
                    rx,
                    self.running.clone(),
                    self.faults_enabled.clone(),
                    self.fault_config.clone(),
                );
                queues.insert(target, tx.clone());
                tx
            } else {
                queues.get(&target).unwrap().clone()
            }
        };

        tx.try_send((Instant::now(), framed))
            .map_err(|_| TransportError::QueueFull(target))
    }

    fn next_rand_u64(state: &mut u64) -> u64 {
        let mut x = *state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *state = x;
        x
    }

    fn spawn_peer_writer(
        target: SocketAddr,
        mut rx: mpsc::Receiver<(Instant, Vec<u8>)>,
        running: Arc<AtomicBool>,
        faults_enabled: Arc<AtomicBool>,
        fault_config: Arc<StdMutex<NetworkFaultConfig>>,
    ) {
        tokio::spawn(async move {
            let mut stream: Option<TcpStream> = None;
            let mut rng_state: u64 = 0x9E37_79B9_7F4A_7C15 ^ (target.port() as u64).max(1);

            while running.load(Ordering::Relaxed) {
                let Some((enqueued_at, frame)) = rx.recv().await else {
                    break;
                };

                if faults_enabled.load(Ordering::Relaxed) {
                    let (blocked, drop_rate, base_delay, peer_delay, jitter) =
                        if let Ok(cfg) = fault_config.lock() {
                            (
                                cfg.blocked_peers.contains(&target),
                                cfg.drop_rate,
                                cfg.base_delay_ms,
                                cfg.peer_delays_ms.get(&target).copied().unwrap_or(0),
                                cfg.jitter_ms,
                            )
                        } else {
                            (false, 0.0, 0, 0, 0)
                        };
                    if blocked {
                        continue;
                    }
                    if drop_rate > 0.0 {
                        let r = Self::next_rand_u64(&mut rng_state);
                        let unit = (r >> 11) as f64 / ((1u64 << 53) as f64);
                        if unit < drop_rate {
                            continue;
                        }
                    }
                    let jitter_extra = if jitter > 0 {
                        Self::next_rand_u64(&mut rng_state) % (jitter + 1)
                    } else {
                        0
                    };
                    let delay_ms = base_delay
                        .saturating_add(peer_delay)
                        .saturating_add(jitter_extra);
                    if delay_ms > 0 {
                        let deliver_at = enqueued_at + Duration::from_millis(delay_ms);
                        let remaining = deliver_at.saturating_duration_since(Instant::now());
                        if !remaining.is_zero() {
                            tokio::time::sleep(remaining).await;
                            if !running.load(Ordering::Relaxed) {
                                break;
                            }
                        }
                    }
                }

                if stream.is_none() {
                    if let Ok(Ok(connected)) =
                        tokio::time::timeout(Duration::from_millis(500), TcpStream::connect(target))
                            .await
                    {
                        let _ = connected.set_nodelay(true);
                        stream = Some(connected);
                    } else {
                        continue;
                    }
                }

                if let Some(s) = stream.as_mut()
                    && Self::write_raw(s, &frame).await.is_err()
                {
                    stream = None;
                }
            }
        });
    }

    async fn write_raw(stream: &mut TcpStream, framed: &[u8]) -> Result<(), TransportError> {
        stream.write_all(framed).await?;
        stream.flush().await?;
        Ok(())
    }

    async fn read_frame(stream: &mut TcpStream) -> Result<WireMessage, TransportError> {
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await?;
        let len = u32::from_be_bytes(len_buf) as usize;
        if len > MAX_FRAME_SIZE {
            return Err(TransportError::FrameTooLarge(len));
        }

        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf).await?;
        let msg: WireMessage = serde_json::from_slice(&buf)?;
        Ok(msg)
    }
}
