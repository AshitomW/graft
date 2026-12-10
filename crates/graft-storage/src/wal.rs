//! Shared sequential append-only Write-Ahead Log with CRC32 integrity,
//! durable HardState/truncation records, and segmented log reclamation.

use crate::crc::crc32;
use graft_core::{EntryType, HardState, Index, LogEntry};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use thiserror::Error;

const RECORD_MAGIC: [u8; 2] = *b"GW";
const HEADER_LEN: usize = 15; // 2B magic + 1B rec_type + 8B group_id + 4B payload_len
const MAX_RECORD_PAYLOAD: usize = 128 * 1024 * 1024;

const REC_LOG_ENTRY: u8 = 1;
const REC_HARD_STATE: u8 = 2;
const REC_TRUNCATE_AFTER: u8 = 3;
const REC_COMPACT_UP_TO: u8 = 4;

/// WAL storage and recovery errors.
#[derive(Debug, Error)]
pub enum WalError {
    /// Standard I/O failure.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Corrupt record detected (bad magic or CRC mismatch).
    #[error("corrupt WAL entry at offset {offset}")]
    CorruptRecord {
        /// Byte offset in WAL segment file.
        offset: u64,
    },
}

#[derive(Debug)]
struct SegmentMeta {
    id: u64,
    path: PathBuf,
    size: u64,
    max_group_indices: HashMap<u64, Index>,
}

enum WalMode {
    SingleFile {
        path: PathBuf,
    },
    Segmented {
        dir: PathBuf,
        max_segment_bytes: u64,
        closed_segments: Vec<SegmentMeta>,
        active: SegmentMeta,
    },
}

/// Disk-backed shared Write-Ahead Log storing interleaved entries, HardStates,
/// truncations, and compaction markers for multiple consensus groups.
pub struct SharedWal {
    mode: WalMode,
    file: File,
    index: BTreeMap<u64, Vec<LogEntry>>,
    hard_states: BTreeMap<u64, HardState>,
    compacted_up_to: BTreeMap<u64, Index>,
}

impl SharedWal {
    /// Opens or creates a single-file shared WAL at the given filesystem path.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, WalError> {
        let path_buf = path.as_ref().to_path_buf();
        if let Some(parent) = path_buf.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }

        let mut index = BTreeMap::new();
        let mut hard_states = BTreeMap::new();
        let mut compacted_up_to = BTreeMap::new();
        let mut max_group_indices = HashMap::new();

        let (file, _size) = Self::recover_segment(
            &path_buf,
            true,
            &mut index,
            &mut hard_states,
            &mut compacted_up_to,
            &mut max_group_indices,
        )?;

        Ok(Self {
            mode: WalMode::SingleFile { path: path_buf },
            file,
            index,
            hard_states,
            compacted_up_to,
        })
    }

    /// Opens or creates a segmented shared WAL inside `dir`, rotating segments once they exceed `max_segment_bytes`.
    pub fn open_dir<P: AsRef<Path>>(dir: P, max_segment_bytes: u64) -> Result<Self, WalError> {
        let dir_buf = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir_buf)?;

        let mut segments: Vec<(u64, PathBuf)> = Vec::new();
        for entry in fs::read_dir(&dir_buf)? {
            let entry = entry?;
            let fname = entry.file_name();
            let s = fname.to_string_lossy();
            if let Some(id) = Self::parse_segment_name(&s) {
                segments.push((id, entry.path()));
            }
        }
        segments.sort_by_key(|(id, _)| *id);

        if segments.is_empty() {
            let seg_path = dir_buf.join(Self::segment_filename(1));
            segments.push((1, seg_path));
        }

        let mut index = BTreeMap::new();
        let mut hard_states = BTreeMap::new();
        let mut compacted_up_to = BTreeMap::new();
        let mut closed_segments = Vec::new();
        let last_idx = segments.len() - 1;
        let mut active_file = None;
        let mut active_meta = None;

        for (i, (seg_id, seg_path)) in segments.into_iter().enumerate() {
            let is_last = i == last_idx;
            let mut max_group_indices = HashMap::new();
            let (file, size) = Self::recover_segment(
                &seg_path,
                is_last,
                &mut index,
                &mut hard_states,
                &mut compacted_up_to,
                &mut max_group_indices,
            )?;

            let meta = SegmentMeta {
                id: seg_id,
                path: seg_path,
                size,
                max_group_indices,
            };

            if is_last {
                active_file = Some(file);
                active_meta = Some(meta);
            } else {
                closed_segments.push(meta);
            }
        }

        Ok(Self {
            mode: WalMode::Segmented {
                dir: dir_buf,
                max_segment_bytes: max_segment_bytes.max(4096),
                closed_segments,
                active: active_meta.expect("at least one segment exists"),
            },
            file: active_file.expect("active file opened"),
            index,
            hard_states,
            compacted_up_to,
        })
    }

    fn segment_filename(id: u64) -> String {
        format!("wal-{id:06}.log")
    }

    fn parse_segment_name(name: &str) -> Option<u64> {
        let rest = name.strip_prefix("wal-")?.strip_suffix(".log")?;
        rest.parse::<u64>().ok()
    }

    fn recover_segment(
        path: &Path,
        allow_tail_truncate: bool,
        index: &mut BTreeMap<u64, Vec<LogEntry>>,
        hard_states: &mut BTreeMap<u64, HardState>,
        compacted_up_to: &mut BTreeMap<u64, Index>,
        max_group_indices: &mut HashMap<u64, Index>,
    ) -> Result<(File, u64), WalError> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;

        let mut offset = 0u64;
        let file_len = file.metadata()?.len();
        file.seek(SeekFrom::Start(0))?;

        while offset < file_len {
            let mut header = [0u8; HEADER_LEN];
            match file.read_exact(&mut header) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof && allow_tail_truncate => {
                    file.set_len(offset)?;
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Err(WalError::CorruptRecord { offset });
                }
                Err(e) => return Err(WalError::Io(e)),
            }

            if header[0..2] != RECORD_MAGIC {
                return Err(WalError::CorruptRecord { offset });
            }

            let rec_type = header[2];
            let group_id = u64::from_be_bytes(header[3..11].try_into().unwrap());
            let payload_len = u32::from_be_bytes(header[11..15].try_into().unwrap()) as usize;

            if payload_len > MAX_RECORD_PAYLOAD {
                return Err(WalError::CorruptRecord { offset });
            }

            let mut payload = vec![0u8; payload_len];
            match file.read_exact(&mut payload) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof && allow_tail_truncate => {
                    file.set_len(offset)?;
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Err(WalError::CorruptRecord { offset });
                }
                Err(e) => return Err(WalError::Io(e)),
            }

            let mut crc_buf = [0u8; 4];
            match file.read_exact(&mut crc_buf) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof && allow_tail_truncate => {
                    file.set_len(offset)?;
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    return Err(WalError::CorruptRecord { offset });
                }
                Err(e) => return Err(WalError::Io(e)),
            }

            let stored_crc = u32::from_be_bytes(crc_buf);
            let mut body_for_crc = Vec::with_capacity(HEADER_LEN + payload_len);
            body_for_crc.extend_from_slice(&header);
            body_for_crc.extend_from_slice(&payload);
            let computed_crc = crc32(&body_for_crc);
            if stored_crc != computed_crc {
                return Err(WalError::CorruptRecord { offset });
            }

            match rec_type {
                REC_LOG_ENTRY => {
                    if payload.len() < 17 {
                        return Err(WalError::CorruptRecord { offset });
                    }
                    let term = u64::from_be_bytes(payload[0..8].try_into().unwrap());
                    let log_index = u64::from_be_bytes(payload[8..16].try_into().unwrap());
                    let entry_type = match payload[16] {
                        0 => EntryType::Normal,
                        1 => EntryType::Configuration,
                        _ => EntryType::NoOp,
                    };
                    let data = payload[17..].to_vec();

                    let entry = LogEntry {
                        term,
                        index: log_index,
                        entry_type,
                        data,
                    };

                    let entries = index.entry(group_id).or_default();
                    entries.retain(|e| e.index < log_index);
                    entries.push(entry);

                    let max_idx = max_group_indices.entry(group_id).or_insert(0);
                    *max_idx = (*max_idx).max(log_index);
                }
                REC_HARD_STATE => {
                    if payload.len() != 25 {
                        return Err(WalError::CorruptRecord { offset });
                    }
                    let term = u64::from_be_bytes(payload[0..8].try_into().unwrap());
                    let has_vote = payload[8] != 0;
                    let vote_val = u64::from_be_bytes(payload[9..17].try_into().unwrap());
                    let commit_index = u64::from_be_bytes(payload[17..25].try_into().unwrap());
                    hard_states.insert(
                        group_id,
                        HardState {
                            term,
                            voted_for: if has_vote { Some(vote_val) } else { None },
                            commit_index,
                        },
                    );
                }
                REC_TRUNCATE_AFTER => {
                    if payload.len() != 8 {
                        return Err(WalError::CorruptRecord { offset });
                    }
                    let keep_until = u64::from_be_bytes(payload[0..8].try_into().unwrap());
                    if let Some(entries) = index.get_mut(&group_id) {
                        entries.retain(|e| e.index <= keep_until);
                    }
                }
                REC_COMPACT_UP_TO => {
                    if payload.len() != 8 {
                        return Err(WalError::CorruptRecord { offset });
                    }
                    let compact_idx = u64::from_be_bytes(payload[0..8].try_into().unwrap());
                    let prev = compacted_up_to.entry(group_id).or_insert(0);
                    *prev = (*prev).max(compact_idx);
                    if let Some(entries) = index.get_mut(&group_id) {
                        entries.retain(|e| e.index > compact_idx);
                    }
                }
                _ => return Err(WalError::CorruptRecord { offset }),
            }

            offset += (HEADER_LEN + payload_len + 4) as u64;
        }

        let final_len = file.metadata()?.len();
        file.seek(SeekFrom::End(0))?;
        Ok((file, final_len))
    }

    fn encode_record(rec_type: u8, group_id: u64, payload: &[u8]) -> Vec<u8> {
        let mut frame = Vec::with_capacity(HEADER_LEN + payload.len() + 4);
        frame.extend_from_slice(&RECORD_MAGIC);
        frame.push(rec_type);
        frame.extend_from_slice(&group_id.to_be_bytes());
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(payload);
        let checksum = crc32(&frame);
        frame.extend_from_slice(&checksum.to_be_bytes());
        frame
    }

    fn write_frame(&mut self, frame: &[u8]) -> Result<(), WalError> {
        self.file.write_all(frame)?;
        if let WalMode::Segmented { active, .. } = &mut self.mode {
            active.size += frame.len() as u64;
        }
        Ok(())
    }

    fn maybe_rotate(&mut self) -> Result<(), WalError> {
        let should_rotate = match &self.mode {
            WalMode::SingleFile { .. } => false,
            WalMode::Segmented {
                active,
                max_segment_bytes,
                ..
            } => active.size >= *max_segment_bytes,
        };

        if !should_rotate {
            return Ok(());
        }

        self.file.sync_all()?;

        let (next_id, next_path) = match &mut self.mode {
            WalMode::Segmented {
                dir,
                closed_segments,
                active,
                ..
            } => {
                let prev = std::mem::replace(
                    active,
                    SegmentMeta {
                        id: active.id + 1,
                        path: dir.join(Self::segment_filename(active.id + 1)),
                        size: 0,
                        max_group_indices: HashMap::new(),
                    },
                );
                let next_id = active.id;
                let next_path = active.path.clone();
                closed_segments.push(prev);
                (next_id, next_path)
            }
            WalMode::SingleFile { .. } => return Ok(()),
        };

        let _ = next_id;
        self.file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&next_path)?;

        // Re-checkpoint latest HardState and compaction markers into the new segment
        // so closed segments remain safely reclaimable without losing state.
        let hs_snapshot: Vec<(u64, HardState)> =
            self.hard_states.iter().map(|(&g, &h)| (g, h)).collect();
        for (gid, hs) in hs_snapshot {
            let payload = Self::encode_hard_state_payload(&hs);
            let frame = Self::encode_record(REC_HARD_STATE, gid, &payload);
            self.write_frame(&frame)?;
        }

        let compact_snapshot: Vec<(u64, Index)> =
            self.compacted_up_to.iter().map(|(&g, &i)| (g, i)).collect();
        for (gid, idx) in compact_snapshot {
            let frame = Self::encode_record(REC_COMPACT_UP_TO, gid, &idx.to_be_bytes());
            self.write_frame(&frame)?;
        }

        Ok(())
    }

    fn encode_hard_state_payload(hs: &HardState) -> [u8; 25] {
        let mut payload = [0u8; 25];
        payload[0..8].copy_from_slice(&hs.term.to_be_bytes());
        match hs.voted_for {
            Some(v) => {
                payload[8] = 1;
                payload[9..17].copy_from_slice(&v.to_be_bytes());
            }
            None => {
                payload[8] = 0;
                payload[9..17].copy_from_slice(&0u64.to_be_bytes());
            }
        }
        payload[17..25].copy_from_slice(&hs.commit_index.to_be_bytes());
        payload
    }

    /// Appends a batch of entries belonging to the specified group to the WAL in one batched write.
    pub fn append(&mut self, group_id: u64, entries: &[LogEntry]) -> Result<(), WalError> {
        if entries.is_empty() {
            return Ok(());
        }

        self.maybe_rotate()?;

        let total_hint: usize = entries
            .iter()
            .map(|e| HEADER_LEN + 17 + e.data.len() + 4)
            .sum();
        let mut batch_buf = Vec::with_capacity(total_hint);
        let mut max_entry_idx = 0u64;

        for entry in entries {
            let payload_len = 17 + entry.data.len();
            let rec_start = batch_buf.len();
            batch_buf.extend_from_slice(&RECORD_MAGIC);
            batch_buf.push(REC_LOG_ENTRY);
            batch_buf.extend_from_slice(&group_id.to_be_bytes());
            batch_buf.extend_from_slice(&(payload_len as u32).to_be_bytes());
            batch_buf.extend_from_slice(&entry.term.to_be_bytes());
            batch_buf.extend_from_slice(&entry.index.to_be_bytes());
            let type_byte = match entry.entry_type {
                EntryType::Normal => 0u8,
                EntryType::Configuration => 1u8,
                EntryType::NoOp => 2u8,
            };
            batch_buf.push(type_byte);
            batch_buf.extend_from_slice(&entry.data);
            let checksum = crc32(&batch_buf[rec_start..]);
            batch_buf.extend_from_slice(&checksum.to_be_bytes());

            max_entry_idx = max_entry_idx.max(entry.index);

            let group_entries = self.index.entry(group_id).or_default();
            if group_entries
                .last()
                .map(|last| last.index >= entry.index)
                .unwrap_or(false)
            {
                group_entries.retain(|e| e.index < entry.index);
            }
            group_entries.push(entry.clone());
        }

        self.write_frame(&batch_buf)?;

        if let WalMode::Segmented { active, .. } = &mut self.mode {
            let max_idx = active.max_group_indices.entry(group_id).or_insert(0);
            *max_idx = (*max_idx).max(max_entry_idx);
        }
        Ok(())
    }

    /// Persists the durable `HardState` for the specified group.
    pub fn save_hard_state(&mut self, group_id: u64, hs: HardState) -> Result<(), WalError> {
        self.maybe_rotate()?;
        let payload = Self::encode_hard_state_payload(&hs);
        let frame = Self::encode_record(REC_HARD_STATE, group_id, &payload);
        self.write_frame(&frame)?;
        self.hard_states.insert(group_id, hs);
        Ok(())
    }

    /// Durably truncates entries for a group strictly after the specified index.
    pub fn truncate_group_after(&mut self, group_id: u64, index: Index) -> Result<(), WalError> {
        let frame = Self::encode_record(REC_TRUNCATE_AFTER, group_id, &index.to_be_bytes());
        self.write_frame(&frame)?;
        if let Some(entries) = self.index.get_mut(&group_id) {
            entries.retain(|e| e.index <= index);
        }
        Ok(())
    }

    /// Durably records log compaction up to `index` for a group and reclaims obsolete WAL segments.
    pub fn compact_group_up_to(&mut self, group_id: u64, index: Index) -> Result<(), WalError> {
        let frame = Self::encode_record(REC_COMPACT_UP_TO, group_id, &index.to_be_bytes());
        self.write_frame(&frame)?;
        let prev = self.compacted_up_to.entry(group_id).or_insert(0);
        *prev = (*prev).max(index);
        if let Some(entries) = self.index.get_mut(&group_id) {
            entries.retain(|e| e.index > index);
        }
        self.gc_segments()?;
        Ok(())
    }

    /// Deletes closed WAL segments whose entries have all been superseded by group compaction.
    pub fn gc_segments(&mut self) -> Result<usize, WalError> {
        let WalMode::Segmented {
            closed_segments, ..
        } = &mut self.mode
        else {
            return Ok(0);
        };

        let mut removed = 0;
        let mut retained = Vec::with_capacity(closed_segments.len());

        for seg in closed_segments.drain(..) {
            let reclaimable = seg.max_group_indices.iter().all(|(gid, &max_idx)| {
                self.compacted_up_to.get(gid).copied().unwrap_or(0) >= max_idx
            });
            if reclaimable {
                let _ = fs::remove_file(&seg.path);
                removed += 1;
            } else {
                retained.push(seg);
            }
        }

        *closed_segments = retained;
        Ok(removed)
    }

    /// Forces physical synchronization of pending data writes to disk (`sync_data`).
    pub fn sync(&mut self) -> Result<(), WalError> {
        self.file.sync_data()?;
        Ok(())
    }

    /// Retrieves all uncompacted entries recorded for the specified group.
    pub fn read_group(&self, group_id: u64) -> Vec<LogEntry> {
        self.index.get(&group_id).cloned().unwrap_or_default()
    }

    /// Retrieves the latest persisted `HardState` for the specified group, if any.
    pub fn read_hard_state(&self, group_id: u64) -> Option<HardState> {
        self.hard_states.get(&group_id).copied()
    }

    /// Returns the highest compacted log index recorded for the specified group.
    pub fn compacted_index(&self, group_id: u64) -> Index {
        self.compacted_up_to.get(&group_id).copied().unwrap_or(0)
    }

    /// Returns the number of WAL segment files currently on disk (1 in single-file mode).
    pub fn segment_count(&self) -> usize {
        match &self.mode {
            WalMode::SingleFile { .. } => 1,
            WalMode::Segmented {
                closed_segments, ..
            } => closed_segments.len() + 1,
        }
    }

    /// Returns the filesystem path to the active WAL file or directory.
    pub fn path(&self) -> &Path {
        match &self.mode {
            WalMode::SingleFile { path } => path,
            WalMode::Segmented { dir, .. } => dir,
        }
    }
}
