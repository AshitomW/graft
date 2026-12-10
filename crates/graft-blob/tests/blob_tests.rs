use graft_blob::{
    BlobError, BlobStore, DiskCasStore, PayloadManager, compute_sha256, digest_to_hex,
    hex_to_digest,
};
use std::collections::HashSet;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use tempfile::tempdir;

#[test]
fn test_small_payload_inline() {
    let mut manager = PayloadManager::new(4096);
    let small_data = b"small inline command".to_vec();

    let encoded = manager.prepare_proposal(small_data.clone());
    assert_eq!(encoded[0], 0x00);
    assert_eq!(manager.store().len(), 0);

    let resolved = manager.resolve_entry(&encoded).unwrap();
    assert_eq!(resolved, small_data);
}

#[test]
fn test_large_payload_out_of_band() {
    let mut manager = PayloadManager::new(1024);
    let large_data = vec![42u8; 8192];

    let encoded = manager.prepare_proposal(large_data.clone());
    assert_eq!(encoded[0], 0x01);
    assert_eq!(manager.store().len(), 1);
    assert!(encoded.len() < 200);

    let resolved = manager.resolve_entry(&encoded).unwrap();
    assert_eq!(resolved, large_data);
}

#[test]
fn test_sha256_nist_vectors() {
    assert_eq!(
        digest_to_hex(&compute_sha256(b"")),
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
    );
    assert_eq!(
        digest_to_hex(&compute_sha256(b"abc")),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
        digest_to_hex(&compute_sha256(
            b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
        )),
        "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
    );
}

#[test]
fn test_disk_cas_persistence_corruption_and_gc() {
    let dir = tempdir().unwrap();
    let payload_a = vec![0xAAu8; 4096];
    let payload_b = vec![0xBBu8; 4096];

    let (digest_a, digest_b) = {
        let cas = DiskCasStore::open(dir.path()).unwrap();
        let mut manager = PayloadManager::with_store(1024, cas);

        let (enc_a, blob_a) = manager
            .prepare_proposal_with_blob(payload_a.clone())
            .unwrap();
        let (da, _) = blob_a.unwrap();

        let (enc_b, blob_b) = manager
            .prepare_proposal_with_blob(payload_b.clone())
            .unwrap();
        let (db, _) = blob_b.unwrap();

        assert_eq!(manager.resolve_entry(&enc_a).unwrap(), payload_a);
        assert_eq!(manager.resolve_entry(&enc_b).unwrap(), payload_b);
        (da, db)
    };

    // Reopen DiskCasStore and verify chunks persist and GC works.
    {
        let mut cas = DiskCasStore::open(dir.path()).unwrap();
        assert!(cas.contains(&digest_a));
        assert!(cas.contains(&digest_b));
        assert_eq!(cas.get(&digest_a).unwrap(), Some(payload_a.clone()));

        let mut live = HashSet::new();
        live.insert(digest_a);
        let removed = cas.gc(&live).unwrap();
        assert_eq!(removed, 1);
        assert!(cas.contains(&digest_a));
        assert!(!cas.contains(&digest_b));

        // Corrupt chunk A on disk and verify read catches bit-rot.
        let hex = digest_to_hex(&digest_a);
        assert_eq!(hex_to_digest(&hex), Some(digest_a));
        let path_a = dir.path().join(&hex[0..2]).join(&hex[2..4]).join(&hex);
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path_a)
            .unwrap();
        f.seek(SeekFrom::Start(0)).unwrap();
        let mut b = [0u8; 1];
        f.read_exact(&mut b).unwrap();
        b[0] ^= 0xFF;
        f.seek(SeekFrom::Start(0)).unwrap();
        f.write_all(&b).unwrap();
        f.sync_all().unwrap();

        let err = cas.get(&digest_a).unwrap_err();
        assert_eq!(err, BlobError::CorruptChunk(digest_a));
    }
}
