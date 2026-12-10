use graft_core::{HardState, LogEntry, SnapshotMeta};
use graft_storage::{SharedWal, SnapshotError, SnapshotStore, WalError, crc32};
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use tempfile::{NamedTempFile, tempdir};

#[test]
fn test_crc32_standard_vector() {
    assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
}

#[test]
fn test_shared_wal_multi_group_and_recovery() {
    let tmp = NamedTempFile::new().unwrap();
    let path = tmp.path().to_path_buf();

    {
        let mut wal = SharedWal::open(&path).unwrap();
        wal.append(
            1,
            &[
                LogEntry::new_normal(1, 1, b"g1-e1".to_vec()),
                LogEntry::new_normal(1, 2, b"g1-e2".to_vec()),
            ],
        )
        .unwrap();

        wal.append(2, &[LogEntry::new_normal(1, 1, b"g2-e1".to_vec())])
            .unwrap();

        wal.append(1, &[LogEntry::new_normal(1, 3, b"g1-e3".to_vec())])
            .unwrap();

        wal.sync().unwrap();
    }

    {
        let wal = SharedWal::open(&path).unwrap();
        let g1_entries = wal.read_group(1);
        let g2_entries = wal.read_group(2);

        assert_eq!(g1_entries.len(), 3);
        assert_eq!(g1_entries[0].data, b"g1-e1");
        assert_eq!(g1_entries[1].data, b"g1-e2");
        assert_eq!(g1_entries[2].data, b"g1-e3");

        assert_eq!(g2_entries.len(), 1);
        assert_eq!(g2_entries[0].data, b"g2-e1");
    }
}

#[test]
fn test_wal_hard_state_and_durable_truncation() {
    let tmp = NamedTempFile::new().unwrap();
    let path = tmp.path().to_path_buf();

    {
        let mut wal = SharedWal::open(&path).unwrap();
        let hs = HardState {
            term: 4,
            voted_for: Some(2),
            commit_index: 2,
        };
        wal.save_hard_state(1, hs).unwrap();
        wal.append(
            1,
            &[
                LogEntry::new_normal(1, 1, b"keep-1".to_vec()),
                LogEntry::new_normal(1, 2, b"keep-2".to_vec()),
                LogEntry::new_normal(2, 3, b"stale-3".to_vec()),
            ],
        )
        .unwrap();
        wal.truncate_group_after(1, 2).unwrap();
        wal.append(1, &[LogEntry::new_normal(4, 3, b"new-3".to_vec())])
            .unwrap();
        wal.sync().unwrap();
    }

    let wal = SharedWal::open(&path).unwrap();
    assert_eq!(
        wal.read_hard_state(1),
        Some(HardState {
            term: 4,
            voted_for: Some(2),
            commit_index: 2,
        })
    );
    let entries = wal.read_group(1);
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[2].term, 4);
    assert_eq!(entries[2].data, b"new-3");
}

#[test]
fn test_wal_torn_tail_vs_mid_file_corruption() {
    let tmp = NamedTempFile::new().unwrap();
    let path = tmp.path().to_path_buf();

    {
        let mut wal = SharedWal::open(&path).unwrap();
        wal.append(
            1,
            &[
                LogEntry::new_normal(1, 1, b"first-entry".to_vec()),
                LogEntry::new_normal(1, 2, b"second-entry".to_vec()),
            ],
        )
        .unwrap();
        wal.sync().unwrap();
    }

    // Append partial/torn bytes at tail -> recovery should truncate tail cleanly.
    {
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"GW\x01\x00\x00\x00").unwrap();
        file.sync_all().unwrap();
    }
    {
        let wal = SharedWal::open(&path).unwrap();
        assert_eq!(wal.read_group(1).len(), 2);
    }

    // Flip a byte inside the first record's payload -> recovery must fail with CorruptRecord.
    {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.seek(SeekFrom::Start(33)).unwrap();
        let mut b = [0u8; 1];
        file.read_exact(&mut b).unwrap();
        b[0] ^= 0xFF;
        file.seek(SeekFrom::Start(33)).unwrap();
        file.write_all(&b).unwrap();
        file.sync_all().unwrap();
    }

    let err = SharedWal::open(&path).err().unwrap();
    assert!(matches!(err, WalError::CorruptRecord { offset: 0 }));
}

#[test]
fn test_segmented_wal_rotation_and_gc() {
    let dir = tempdir().unwrap();
    let mut wal = SharedWal::open_dir(dir.path(), 4096).unwrap();

    wal.save_hard_state(
        1,
        HardState {
            term: 3,
            voted_for: Some(1),
            commit_index: 5,
        },
    )
    .unwrap();

    for i in 1..=20 {
        wal.append(1, &[LogEntry::new_normal(3, i, vec![0xAB; 512])])
            .unwrap();
    }
    wal.sync().unwrap();
    assert!(wal.segment_count() >= 3);

    // Compact up to index 18 -> old segments should be reclaimed while preserving HardState.
    wal.compact_group_up_to(1, 18).unwrap();
    wal.sync().unwrap();

    let reopened = SharedWal::open_dir(dir.path(), 4096).unwrap();
    assert_eq!(
        reopened.read_hard_state(1),
        Some(HardState {
            term: 3,
            voted_for: Some(1),
            commit_index: 5,
        })
    );
    assert_eq!(reopened.compacted_index(1), 18);
    let remaining = reopened.read_group(1);
    assert_eq!(remaining.len(), 2);
    assert_eq!(remaining[0].index, 19);
    assert_eq!(remaining[1].index, 20);
}

#[test]
fn test_snapshot_store_atomic_save_prune_and_corruption() {
    let dir = tempdir().unwrap();
    let store = SnapshotStore::open(dir.path()).unwrap();
    assert!(store.load_latest_snapshot(1).unwrap().is_none());

    let meta1 = SnapshotMeta {
        last_included_index: 10,
        last_included_term: 2,
        voters: vec![1, 2, 3],
        learners: Vec::new(),
        witnesses: Vec::new(),
    };
    let p1 = store.save_snapshot(1, &meta1, b"snap-10").unwrap();
    assert!(p1.exists());

    let meta2 = SnapshotMeta {
        last_included_index: 25,
        last_included_term: 3,
        voters: vec![1, 2, 3],
        learners: Vec::new(),
        witnesses: Vec::new(),
    };
    let p2 = store.save_snapshot(1, &meta2, b"snap-25").unwrap();
    assert!(p2.exists());
    assert!(!p1.exists(), "older snapshot should have been pruned");

    let (loaded_meta, loaded_data) = store.load_latest_snapshot(1).unwrap().unwrap();
    assert_eq!(loaded_meta, meta2);
    assert_eq!(loaded_data, b"snap-25");

    // Corrupt snapshot byte and ensure CRC detects it.
    let mut f = OpenOptions::new().read(true).write(true).open(&p2).unwrap();
    f.seek(SeekFrom::Start(10)).unwrap();
    let mut b = [0u8; 1];
    f.read_exact(&mut b).unwrap();
    b[0] ^= 0x55;
    f.seek(SeekFrom::Start(10)).unwrap();
    f.write_all(&b).unwrap();
    f.sync_all().unwrap();

    let err = store.load_latest_snapshot(1).unwrap_err();
    assert!(matches!(err, SnapshotError::CorruptSnapshot(_)));
}
