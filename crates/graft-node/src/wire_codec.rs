//! Compact binary wire codec for `WireMessage` (`RaftBatch` and out-of-band blobs),
//! eliminating JSON integer-array overhead on Raft log payloads and CAS blobs.

use crate::transport::{TransportError, WireMessage};
use graft_blob::BlobDigest;
use graft_core::{EntryType, Index, LogEntry, Message, MessagePayload, NodeId, SnapshotMeta, Term};
use graft_multigroup::CoalescedBatch;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

const WIRE_TAG_JSON: u8 = 0x00;
const WIRE_TAG_RAFT_BATCH: u8 = 0x01;
const WIRE_TAG_BLOB_PUT: u8 = 0x02;
const WIRE_TAG_BLOB_GET_RESP: u8 = 0x03;

fn bad_wire(msg: &'static str) -> TransportError {
    TransportError::Io(io::Error::new(io::ErrorKind::InvalidData, msg))
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], TransportError> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| bad_wire("wire offset overflow"))?;
        let slice = self
            .buf
            .get(self.pos..end)
            .ok_or_else(|| bad_wire("truncated binary wire frame"))?;
        self.pos = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, TransportError> {
        Ok(self.take(1)?[0])
    }

    fn bool(&mut self) -> Result<bool, TransportError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(bad_wire("invalid bool tag")),
        }
    }

    fn u16(&mut self) -> Result<u16, TransportError> {
        let b: [u8; 2] = self.take(2)?.try_into().map_err(|_| bad_wire("bad u16"))?;
        Ok(u16::from_le_bytes(b))
    }

    fn u32(&mut self) -> Result<u32, TransportError> {
        let b: [u8; 4] = self.take(4)?.try_into().map_err(|_| bad_wire("bad u32"))?;
        Ok(u32::from_le_bytes(b))
    }

    fn u64(&mut self) -> Result<u64, TransportError> {
        let b: [u8; 8] = self.take(8)?.try_into().map_err(|_| bad_wire("bad u64"))?;
        Ok(u64::from_le_bytes(b))
    }

    fn opt_u64(&mut self) -> Result<Option<u64>, TransportError> {
        if self.bool()? {
            Ok(Some(self.u64()?))
        } else {
            Ok(None)
        }
    }

    fn bytes_vec(&mut self) -> Result<Vec<u8>, TransportError> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }

    fn u64_vec(&mut self) -> Result<Vec<u64>, TransportError> {
        let count = self.u32()? as usize;
        let byte_len = count
            .checked_mul(8)
            .ok_or_else(|| bad_wire("u64 vec overflow"))?;
        if self.pos + byte_len > self.buf.len() {
            return Err(bad_wire("truncated u64 vec"));
        }
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            out.push(self.u64()?);
        }
        Ok(out)
    }

    fn digest(&mut self) -> Result<BlobDigest, TransportError> {
        self.take(32)?
            .try_into()
            .map_err(|_| bad_wire("bad digest"))
    }

    fn socket_addr(&mut self) -> Result<SocketAddr, TransportError> {
        match self.u8()? {
            4 => {
                let ip: [u8; 4] = self.take(4)?.try_into().map_err(|_| bad_wire("bad ipv4"))?;
                let port = self.u16()?;
                Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::from(ip)), port))
            }
            6 => {
                let ip: [u8; 16] = self
                    .take(16)?
                    .try_into()
                    .map_err(|_| bad_wire("bad ipv6"))?;
                let port = self.u16()?;
                Ok(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(ip)), port))
            }
            _ => Err(bad_wire("invalid socket addr tag")),
        }
    }
}

fn push_opt_u64(out: &mut Vec<u8>, val: Option<u64>) {
    match val {
        Some(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        None => out.push(0),
    }
}

fn push_bytes(out: &mut Vec<u8>, data: &[u8]) -> Result<(), TransportError> {
    let len = u32::try_from(data.len()).map_err(|_| bad_wire("byte slice exceeds u32"))?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(data);
    Ok(())
}

fn push_u64_vec(out: &mut Vec<u8>, vals: &[u64]) -> Result<(), TransportError> {
    let len = u32::try_from(vals.len()).map_err(|_| bad_wire("u64 vec exceeds u32"))?;
    out.extend_from_slice(&len.to_le_bytes());
    for v in vals {
        out.extend_from_slice(&v.to_le_bytes());
    }
    Ok(())
}

fn push_socket_addr(out: &mut Vec<u8>, addr: SocketAddr) {
    match addr.ip() {
        IpAddr::V4(v4) => {
            out.push(4);
            out.extend_from_slice(&v4.octets());
        }
        IpAddr::V6(v6) => {
            out.push(6);
            out.extend_from_slice(&v6.octets());
        }
    }
    out.extend_from_slice(&addr.port().to_le_bytes());
}

fn encode_payload(out: &mut Vec<u8>, payload: &MessagePayload) -> Result<(), TransportError> {
    match payload {
        MessagePayload::PreVoteRequest {
            last_log_index,
            last_log_term,
        } => {
            out.push(1);
            out.extend_from_slice(&last_log_index.to_le_bytes());
            out.extend_from_slice(&last_log_term.to_le_bytes());
        }
        MessagePayload::PreVoteResponse { vote_granted } => {
            out.push(2);
            out.push(u8::from(*vote_granted));
        }
        MessagePayload::VoteRequest {
            last_log_index,
            last_log_term,
        } => {
            out.push(3);
            out.extend_from_slice(&last_log_index.to_le_bytes());
            out.extend_from_slice(&last_log_term.to_le_bytes());
        }
        MessagePayload::VoteResponse { vote_granted } => {
            out.push(4);
            out.push(u8::from(*vote_granted));
        }
        MessagePayload::AppendEntriesRequest {
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
        } => {
            out.push(5);
            out.extend_from_slice(&prev_log_index.to_le_bytes());
            out.extend_from_slice(&prev_log_term.to_le_bytes());
            out.extend_from_slice(&leader_commit.to_le_bytes());
            let count = u32::try_from(entries.len()).map_err(|_| bad_wire("too many entries"))?;
            out.extend_from_slice(&count.to_le_bytes());
            for entry in entries {
                out.extend_from_slice(&entry.term.to_le_bytes());
                out.extend_from_slice(&entry.index.to_le_bytes());
                out.push(match entry.entry_type {
                    EntryType::Normal => 0,
                    EntryType::Configuration => 1,
                    EntryType::NoOp => 2,
                });
                push_bytes(out, &entry.data)?;
            }
        }
        MessagePayload::AppendEntriesResponse {
            success,
            match_index,
            conflict_term,
            conflict_index,
        } => {
            out.push(6);
            out.push(u8::from(*success));
            out.extend_from_slice(&match_index.to_le_bytes());
            push_opt_u64(out, *conflict_term);
            push_opt_u64(out, *conflict_index);
        }
        MessagePayload::HeartbeatRequest {
            commit_index,
            read_ctx,
            closed_timestamp,
        } => {
            out.push(7);
            out.extend_from_slice(&commit_index.to_le_bytes());
            push_opt_u64(out, *read_ctx);
            out.extend_from_slice(&closed_timestamp.to_le_bytes());
        }
        MessagePayload::HeartbeatResponse { read_ctx } => {
            out.push(8);
            push_opt_u64(out, *read_ctx);
        }
        MessagePayload::TimeoutNow => {
            out.push(9);
        }
        MessagePayload::InstallSnapshotRequest { meta, data } => {
            out.push(10);
            out.extend_from_slice(&meta.last_included_index.to_le_bytes());
            out.extend_from_slice(&meta.last_included_term.to_le_bytes());
            push_u64_vec(out, &meta.voters)?;
            push_u64_vec(out, &meta.learners)?;
            push_u64_vec(out, &meta.witnesses)?;
            push_bytes(out, data)?;
        }
        MessagePayload::InstallSnapshotResponse {
            success,
            last_included_index,
        } => {
            out.push(11);
            out.push(u8::from(*success));
            out.extend_from_slice(&last_included_index.to_le_bytes());
        }
    }
    Ok(())
}

fn decode_payload(r: &mut Reader<'_>) -> Result<MessagePayload, TransportError> {
    match r.u8()? {
        1 => Ok(MessagePayload::PreVoteRequest {
            last_log_index: r.u64()?,
            last_log_term: r.u64()?,
        }),
        2 => Ok(MessagePayload::PreVoteResponse {
            vote_granted: r.bool()?,
        }),
        3 => Ok(MessagePayload::VoteRequest {
            last_log_index: r.u64()?,
            last_log_term: r.u64()?,
        }),
        4 => Ok(MessagePayload::VoteResponse {
            vote_granted: r.bool()?,
        }),
        5 => {
            let prev_log_index: Index = r.u64()?;
            let prev_log_term: Term = r.u64()?;
            let leader_commit: Index = r.u64()?;
            let count = r.u32()? as usize;
            let mut entries = Vec::with_capacity(count.min(4096));
            for _ in 0..count {
                let term = r.u64()?;
                let index = r.u64()?;
                let entry_type = match r.u8()? {
                    0 => EntryType::Normal,
                    1 => EntryType::Configuration,
                    2 => EntryType::NoOp,
                    _ => return Err(bad_wire("invalid EntryType tag")),
                };
                let data = r.bytes_vec()?;
                entries.push(LogEntry {
                    term,
                    index,
                    entry_type,
                    data,
                });
            }
            Ok(MessagePayload::AppendEntriesRequest {
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            })
        }
        6 => Ok(MessagePayload::AppendEntriesResponse {
            success: r.bool()?,
            match_index: r.u64()?,
            conflict_term: r.opt_u64()?,
            conflict_index: r.opt_u64()?,
        }),
        7 => Ok(MessagePayload::HeartbeatRequest {
            commit_index: r.u64()?,
            read_ctx: r.opt_u64()?,
            closed_timestamp: r.u64()?,
        }),
        8 => Ok(MessagePayload::HeartbeatResponse {
            read_ctx: r.opt_u64()?,
        }),
        9 => Ok(MessagePayload::TimeoutNow),
        10 => {
            let meta = SnapshotMeta {
                last_included_index: r.u64()?,
                last_included_term: r.u64()?,
                voters: r.u64_vec()?,
                learners: r.u64_vec()?,
                witnesses: r.u64_vec()?,
            };
            let data = r.bytes_vec()?;
            Ok(MessagePayload::InstallSnapshotRequest { meta, data })
        }
        11 => Ok(MessagePayload::InstallSnapshotResponse {
            success: r.bool()?,
            last_included_index: r.u64()?,
        }),
        _ => Err(bad_wire("unknown MessagePayload tag")),
    }
}

pub(crate) fn encode_wire(msg: &WireMessage) -> Result<Vec<u8>, TransportError> {
    match msg {
        WireMessage::RaftBatch(batch) => {
            let mut out = Vec::with_capacity(64 + batch.messages.len() * 64);
            out.push(WIRE_TAG_RAFT_BATCH);
            out.extend_from_slice(&batch.target_node.to_le_bytes());
            let count =
                u32::try_from(batch.messages.len()).map_err(|_| bad_wire("batch too large"))?;
            out.extend_from_slice(&count.to_le_bytes());
            for (gid, m) in &batch.messages {
                out.extend_from_slice(&gid.to_le_bytes());
                out.extend_from_slice(&m.from.to_le_bytes());
                out.extend_from_slice(&m.to.to_le_bytes());
                out.extend_from_slice(&m.term.to_le_bytes());
                encode_payload(&mut out, &m.payload)?;
            }
            Ok(out)
        }
        WireMessage::BlobPut {
            request_id,
            from,
            reply_addr,
            digest,
            data,
        } => {
            let mut out = Vec::with_capacity(72 + data.len());
            out.push(WIRE_TAG_BLOB_PUT);
            out.extend_from_slice(&request_id.to_le_bytes());
            out.extend_from_slice(&from.to_le_bytes());
            push_socket_addr(&mut out, *reply_addr);
            out.extend_from_slice(digest);
            push_bytes(&mut out, data)?;
            Ok(out)
        }
        WireMessage::BlobGetResponse {
            request_id,
            from,
            digest,
            data,
        } => {
            let cap = 64 + data.as_ref().map(|d| d.len()).unwrap_or(0);
            let mut out = Vec::with_capacity(cap);
            out.push(WIRE_TAG_BLOB_GET_RESP);
            out.extend_from_slice(&request_id.to_le_bytes());
            out.extend_from_slice(&from.to_le_bytes());
            out.extend_from_slice(digest);
            match data {
                Some(bytes) => {
                    out.push(1);
                    push_bytes(&mut out, bytes)?;
                }
                None => out.push(0),
            }
            Ok(out)
        }
        other => {
            let mut out = Vec::with_capacity(128);
            out.push(WIRE_TAG_JSON);
            serde_json::to_writer(&mut out, other)?;
            Ok(out)
        }
    }
}

pub(crate) fn decode_wire(buf: &[u8]) -> Result<WireMessage, TransportError> {
    let Some(&tag) = buf.first() else {
        return Err(bad_wire("empty wire payload"));
    };
    if tag == b'{' {
        return Ok(serde_json::from_slice(buf)?);
    }
    let mut r = Reader::new(&buf[1..]);
    match tag {
        WIRE_TAG_JSON => Ok(serde_json::from_slice(&buf[1..])?),
        WIRE_TAG_RAFT_BATCH => {
            let target_node: NodeId = r.u64()?;
            let count = r.u32()? as usize;
            let mut batch = CoalescedBatch::new(target_node);
            batch.messages.reserve(count.min(4096));
            for _ in 0..count {
                let gid = r.u64()?;
                let from = r.u64()?;
                let to = r.u64()?;
                let term = r.u64()?;
                let payload = decode_payload(&mut r)?;
                batch.push(
                    gid,
                    Message {
                        from,
                        to,
                        term,
                        payload,
                    },
                );
            }
            Ok(WireMessage::RaftBatch(batch))
        }
        WIRE_TAG_BLOB_PUT => Ok(WireMessage::BlobPut {
            request_id: r.u64()?,
            from: r.u64()?,
            reply_addr: r.socket_addr()?,
            digest: r.digest()?,
            data: r.bytes_vec()?,
        }),
        WIRE_TAG_BLOB_GET_RESP => {
            let request_id = r.u64()?;
            let from = r.u64()?;
            let digest = r.digest()?;
            let data = if r.bool()? {
                Some(r.bytes_vec()?)
            } else {
                None
            };
            Ok(WireMessage::BlobGetResponse {
                request_id,
                from,
                digest,
                data,
            })
        }
        _ => Err(bad_wire("unknown wire frame tag")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use graft_health::HealthSignal;

    #[test]
    fn wire_codec_roundtrip_all_variants() {
        let mut batch = CoalescedBatch::new(2);
        let payloads = vec![
            MessagePayload::PreVoteRequest {
                last_log_index: 10,
                last_log_term: 3,
            },
            MessagePayload::PreVoteResponse { vote_granted: true },
            MessagePayload::VoteRequest {
                last_log_index: 11,
                last_log_term: 4,
            },
            MessagePayload::VoteResponse {
                vote_granted: false,
            },
            MessagePayload::AppendEntriesRequest {
                prev_log_index: 5,
                prev_log_term: 2,
                entries: vec![
                    LogEntry::new_normal(3, 6, vec![0xDE, 0xAD, 0xBE, 0xEF]),
                    LogEntry::new_noop(3, 7),
                ],
                leader_commit: 6,
            },
            MessagePayload::AppendEntriesResponse {
                success: false,
                match_index: 5,
                conflict_term: Some(2),
                conflict_index: Some(4),
            },
            MessagePayload::HeartbeatRequest {
                commit_index: 7,
                read_ctx: Some(99),
                closed_timestamp: 123_456,
            },
            MessagePayload::HeartbeatResponse { read_ctx: None },
            MessagePayload::TimeoutNow,
            MessagePayload::InstallSnapshotRequest {
                meta: SnapshotMeta {
                    last_included_index: 50,
                    last_included_term: 4,
                    voters: vec![1, 2, 3],
                    learners: vec![4],
                    witnesses: vec![5],
                },
                data: vec![1, 2, 3, 4, 5],
            },
            MessagePayload::InstallSnapshotResponse {
                success: true,
                last_included_index: 50,
            },
        ];

        for (i, payload) in payloads.into_iter().enumerate() {
            batch.push(
                (i as u64) + 1,
                Message {
                    from: 1,
                    to: 2,
                    term: 4,
                    payload,
                },
            );
        }

        let msgs = vec![
            WireMessage::RaftBatch(batch),
            WireMessage::HealthGossip(HealthSignal::new(1, 500, 0, 2, 100)),
            WireMessage::BlobPut {
                request_id: 77,
                from: 1,
                reply_addr: "127.0.0.1:7001".parse().expect("valid addr"),
                digest: [0x42; 32],
                data: vec![0xAA; 1024],
            },
            WireMessage::BlobPutAck {
                request_id: 77,
                from: 2,
                digest: [0x42; 32],
                ok: true,
            },
            WireMessage::BlobGet {
                request_id: 88,
                from: 3,
                reply_addr: "[::1]:7003".parse().expect("valid v6 addr"),
                digest: [0x42; 32],
            },
            WireMessage::BlobGetResponse {
                request_id: 88,
                from: 1,
                digest: [0x42; 32],
                data: Some(vec![7, 8, 9]),
            },
            WireMessage::BlobGetResponse {
                request_id: 89,
                from: 1,
                digest: [0x42; 32],
                data: None,
            },
        ];

        for m in msgs {
            let encoded = encode_wire(&m).expect("encode");
            let decoded = decode_wire(&encoded).expect("decode");
            assert_eq!(format!("{decoded:?}"), format!("{m:?}"));
        }
    }
}
