//! Content-Addressable Storage for out-of-band large payload chunks.

use std::collections::{HashMap, HashSet};
use crate::payload::BlobError;

/// 256-bit cryptographic content digest (SHA-256).
pub type BlobDigest = [u8; 32];

/// Computes the SHA-256 digest of `data`.
pub fn compute_sha256(data: &[u8]) -> BlobDigest {
    let mut h = [
        0x6a09_e667u32,
        0xbb67_ae85u32,
        0x3c6e_f372u32,
        0xa54f_f53au32,
        0x510e_527fu32,
        0x9b05_688cu32,
        0x1f83_d9abu32,
        0x5be0_cd19u32,
    ];

    let length_bits = (data.len() as u64) * 8;
    let mut padded = data.to_vec();
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0x00);
    }
    padded.extend_from_slice(&length_bits.to_be_bytes());

    const K: [u32; 64] = [
        0x428a_2f98, 0x7137_4491, 0xb5c0_fbcf, 0xe9b5_dba5, 0x3956_c25b, 0x59f1_11f1,
        0x923f_82a4, 0xab1c_5ed5, 0xd807_aa98, 0x1283_5b01, 0x2431_85be, 0x550c_7dc3,
        0x72be_5d74, 0x80de_b1fe, 0x9bdc_06a7, 0xc19b_f174, 0xe49b_69c1, 0xefbe_4786,
        0x0fc1_9dc6, 0x240c_a1cc, 0x2de9_2c6f, 0x4a74_84aa, 0x5cb0_a9dc, 0x76f9_88da,
        0x983e_5152, 0xa831_c66d, 0xb003_27c8, 0xbf59_7fc7, 0xc6e0_0bf3, 0xd5a7_9147,
        0x06ca_6351, 0x1429_2967, 0x27b7_0a85, 0x2e1b_2138, 0x4d2c_6dfc, 0x5338_0d13,
        0x650a_7354, 0x766a_0abb, 0x81c2_c92e, 0x9272_2c85, 0xa2bf_e8a1, 0xa81a_664b,
        0xc24b_8b70, 0xc76c_51a3, 0xd192_e819, 0xd699_0624, 0xf40e_3585, 0x106a_a070,
        0x19a4_c116, 0x1e37_6c08, 0x2748_774c, 0x34b0_bcb5, 0x391c_0cb3, 0x4ed8_aa4a,
        0x5b9c_ca4f, 0x682e_6ff3, 0x748f_82ee, 0x78a5_636f, 0x84c8_7814, 0x8cc7_0208,
        0x90be_fffa, 0xa450_6ceb, 0xbef9_a3f7, 0xc671_78f2,
    ];

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes(chunk[i * 4..(i + 1) * 4].try_into().unwrap());
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let mut a = h[0];
        let mut b = h[1];
        let mut c = h[2];
        let mut d = h[3];
        let mut e = h[4];
        let mut f = h[5];
        let mut g = h[6];
        let mut h_val = h[7];

        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h_val
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h_val = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(h_val);
    }

    let mut out = [0u8; 32];
    for i in 0..8 {
        out[i * 4..(i + 1) * 4].copy_from_slice(&h[i].to_be_bytes());
    }
    out
}

/// Encodes a 32-byte digest as lowercase hex.
pub fn digest_to_hex(digest: &BlobDigest) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(64);
    for &b in digest {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

/// Decodes a 64-character hex string into a 32-byte digest.
pub fn hex_to_digest(hex: &str) -> Option<BlobDigest> {
    if hex.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    let bytes = hex.as_bytes();
    for i in 0..32 {
        let hi = hex_nibble(bytes[i * 2])?;
        let lo = hex_nibble(bytes[i * 2 + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Abstraction over in-memory and disk-backed content-addressed chunk stores.
pub trait BlobStore: Send + Sync {
    /// Stores `data` and returns its content digest.
    fn put(&mut self, data: &[u8]) -> Result<BlobDigest, BlobError>;
    /// Stores `data` after verifying its SHA-256 digest equals `expected`.
    fn put_verified(&mut self, expected: BlobDigest, data: &[u8]) -> Result<(), BlobError>;
    /// Retrieves and verifies the payload matching `digest`, if present.
    fn get(&self, digest: &BlobDigest) -> Result<Option<Vec<u8>>, BlobError>;
    /// Returns true if `digest` is stored.
    fn contains(&self, digest: &BlobDigest) -> bool;
    /// Deletes a chunk by digest, returning true if it existed.
    fn delete(&mut self, digest: &BlobDigest) -> Result<bool, BlobError>;
    /// Lists all chunk digests currently stored.
    fn list_digests(&self) -> Result<Vec<BlobDigest>, BlobError>;
    /// Removes all chunks not present in `live`, returning the number of deleted chunks.
    fn gc(&mut self, live: &HashSet<BlobDigest>) -> Result<usize, BlobError>;
}

/// In-memory content-addressable storage store for large blobs.
#[derive(Debug, Clone, Default)]
pub struct ContentAddressedStore {
    chunks: HashMap<BlobDigest, Vec<u8>>,
}

impl ContentAddressedStore {
    /// Creates a new empty chunk store.
    pub fn new() -> Self {
        Self {
            chunks: HashMap::new(),
        }
    }

    /// Stores the payload and returns its 32-byte content digest.
    pub fn put(&mut self, data: &[u8]) -> BlobDigest {
        let digest = compute_sha256(data);
        self.chunks.insert(digest, data.to_vec());
        digest
    }

    /// Retrieves the payload matching the specified digest, if present.
    pub fn get(&self, digest: &BlobDigest) -> Option<&[u8]> {
        self.chunks.get(digest).map(|v| v.as_slice())
    }

    /// Checks if a payload with the specified digest is stored.
    pub fn contains(&self, digest: &BlobDigest) -> bool {
        self.chunks.contains_key(digest)
    }

    /// Returns the total number of stored chunks.
    pub fn len(&self) -> usize {
        self.chunks.len()
    }

    /// Returns true if no chunks are stored.
    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }
}

impl BlobStore for ContentAddressedStore {
    fn put(&mut self, data: &[u8]) -> Result<BlobDigest, BlobError> {
        Ok(ContentAddressedStore::put(self, data))
    }

    fn put_verified(&mut self, expected: BlobDigest, data: &[u8]) -> Result<(), BlobError> {
        let actual = compute_sha256(data);
        if actual != expected {
            return Err(BlobError::DigestMismatch { expected, actual });
        }
        self.chunks.insert(expected, data.to_vec());
        Ok(())
    }

    fn get(&self, digest: &BlobDigest) -> Result<Option<Vec<u8>>, BlobError> {
        Ok(self.chunks.get(digest).cloned())
    }

    fn contains(&self, digest: &BlobDigest) -> bool {
        ContentAddressedStore::contains(self, digest)
    }

    fn delete(&mut self, digest: &BlobDigest) -> Result<bool, BlobError> {
        Ok(self.chunks.remove(digest).is_some())
    }

    fn list_digests(&self) -> Result<Vec<BlobDigest>, BlobError> {
        Ok(self.chunks.keys().copied().collect())
    }

    fn gc(&mut self, live: &HashSet<BlobDigest>) -> Result<usize, BlobError> {
        let before = self.chunks.len();
        self.chunks.retain(|d, _| live.contains(d));
        Ok(before - self.chunks.len())
    }
}
