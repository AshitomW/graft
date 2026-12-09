//! Shared storage engine, CRC32 integrity, atomic snapshots, and Write-Ahead Log.
#![forbid(unsafe_code)]

pub mod crc;
pub mod snapshot;
pub mod wal;

pub use crc::crc32;
pub use snapshot::{SnapshotError, SnapshotStore};
pub use wal::{SharedWal, WalError};
