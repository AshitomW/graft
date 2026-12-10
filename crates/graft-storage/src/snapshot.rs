//! Atomic, CRC32-verified snapshot persistence for consensus groups.

use crate::crc::crc32;
use graft_core::{Index, SnapshotMeta, Term};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use thiserror::Error;

const SNAPSHOT_MAGIC: [u8; 2] = *b"GS";

/// Errors during snapshot persistence or recovery.
#[derive(Debug, Error)]
pub enum SnapshotError {
    /// Standard I/O failure.
    #[error("snapshot I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Metadata serialization failure.
    #[error("snapshot metadata serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    /// Corrupt snapshot magic, truncation, or CRC mismatch.
    #[error("corrupt snapshot file: {0}")]
    CorruptSnapshot(PathBuf),
}

/// Disk-backed atomic snapshot store organized per consensus group.
pub struct SnapshotStore {
    root: PathBuf,
}

impl SnapshotStore {
    /// Opens or creates a snapshot directory at `root`.
    pub fn open<P: AsRef<Path>>(root: P) -> Result<Self, SnapshotError> {
        let root_buf = root.as_ref().to_path_buf();
        fs::create_dir_all(&root_buf)?;
        Ok(Self { root: root_buf })
    }

    fn group_dir(&self, group_id: u64) -> PathBuf {
        self.root.join(format!("group-{group_id}"))
    }

    fn parse_snapshot_name(name: &str) -> Option<(Index, Term)> {
        let rest = name.strip_prefix("snap-")?.strip_suffix(".bin")?;
        let (idx_s, term_s) = rest.split_once('-')?;
        let idx = idx_s.parse::<Index>().ok()?;
        let term = term_s.parse::<Term>().ok()?;
        Some((idx, term))
    }

    /// Atomically saves a snapshot (`write tmp -> sync_all -> rename -> dir sync`) and prunes older snapshots.
    pub fn save_snapshot(
        &self,
        group_id: u64,
        meta: &SnapshotMeta,
        data: &[u8],
    ) -> Result<PathBuf, SnapshotError> {
        let gdir = self.group_dir(group_id);
        fs::create_dir_all(&gdir)?;

        let stem = format!(
            "snap-{:020}-{:020}",
            meta.last_included_index, meta.last_included_term
        );
        let tmp_path = gdir.join(format!("{stem}.tmp"));
        let final_path = gdir.join(format!("{stem}.bin"));

        let meta_bytes = serde_json::to_vec(meta)?;
        let mut buf = Vec::with_capacity(2 + 4 + meta_bytes.len() + 8 + data.len() + 4);
        buf.extend_from_slice(&SNAPSHOT_MAGIC);
        buf.extend_from_slice(&(meta_bytes.len() as u32).to_be_bytes());
        buf.extend_from_slice(&meta_bytes);
        buf.extend_from_slice(&(data.len() as u64).to_be_bytes());
        buf.extend_from_slice(data);
        let checksum = crc32(&buf);
        buf.extend_from_slice(&checksum.to_be_bytes());

        {
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp_path)?;
            file.write_all(&buf)?;
            file.sync_all()?;
        }

        fs::rename(&tmp_path, &final_path)?;
        if let Ok(dir_handle) = File::open(&gdir) {
            let _ = dir_handle.sync_all();
        }

        // Prune older snapshots for this group.
        if let Ok(entries) = fs::read_dir(&gdir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p != final_path
                    && let Some(name) = p.file_name().and_then(|n| n.to_str())
                    && name.starts_with("snap-")
                    && (name.ends_with(".bin") || name.ends_with(".tmp"))
                {
                    let _ = fs::remove_file(p);
                }
            }
        }

        Ok(final_path)
    }

    /// Loads and verifies the latest persisted snapshot for `group_id`, if one exists.
    pub fn load_latest_snapshot(
        &self,
        group_id: u64,
    ) -> Result<Option<(SnapshotMeta, Vec<u8>)>, SnapshotError> {
        let gdir = self.group_dir(group_id);
        if !gdir.exists() {
            return Ok(None);
        }

        let mut candidates: Vec<(Index, Term, PathBuf)> = Vec::new();
        for entry in fs::read_dir(&gdir)? {
            let entry = entry?;
            let fname = entry.file_name();
            if let Some((idx, term)) = Self::parse_snapshot_name(&fname.to_string_lossy()) {
                candidates.push((idx, term, entry.path()));
            }
        }

        if candidates.is_empty() {
            return Ok(None);
        }

        candidates.sort_by_key(|(idx, term, _)| (*idx, *term));
        let (_, _, latest_path) = candidates.pop().unwrap();

        let mut raw = Vec::new();
        File::open(&latest_path)?.read_to_end(&mut raw)?;

        if raw.len() < 2 + 4 + 8 + 4 || raw[0..2] != SNAPSHOT_MAGIC {
            return Err(SnapshotError::CorruptSnapshot(latest_path));
        }

        let payload_end = raw.len() - 4;
        let stored_crc = u32::from_be_bytes(raw[payload_end..].try_into().unwrap());
        if crc32(&raw[..payload_end]) != stored_crc {
            return Err(SnapshotError::CorruptSnapshot(latest_path));
        }

        let meta_len = u32::from_be_bytes(raw[2..6].try_into().unwrap()) as usize;
        if 6 + meta_len + 8 > payload_end {
            return Err(SnapshotError::CorruptSnapshot(latest_path));
        }

        let meta: SnapshotMeta = serde_json::from_slice(&raw[6..6 + meta_len])?;
        let data_len_offset = 6 + meta_len;
        let data_len = u64::from_be_bytes(
            raw[data_len_offset..data_len_offset + 8]
                .try_into()
                .unwrap(),
        ) as usize;
        let data_start = data_len_offset + 8;
        if data_start + data_len != payload_end {
            return Err(SnapshotError::CorruptSnapshot(latest_path));
        }

        let data = raw[data_start..data_start + data_len].to_vec();
        Ok(Some((meta, data)))
    }
}
