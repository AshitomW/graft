//! Data and consensus separation via out-of-band content-addressed chunk store.
#![forbid(unsafe_code)]

pub mod cas;
pub mod disk;
pub mod payload;

pub use cas::{
    compute_sha256, digest_to_hex, hex_to_digest, BlobDigest, BlobStore, ContentAddressedStore,
};
pub use disk::DiskCasStore;
pub use payload::{BlobError, BlobReference, PayloadManager};
