//! Data and consensus separation via out-of-band content-addressed chunk store.
#![forbid(unsafe_code)]

pub mod cas;
pub mod disk;
pub mod payload;

pub use cas::{
    BlobDigest, BlobStore, ContentAddressedStore, compute_sha256, digest_to_hex, hex_to_digest,
};
pub use disk::DiskCasStore;
pub use payload::{BlobError, BlobReference, PayloadManager};
