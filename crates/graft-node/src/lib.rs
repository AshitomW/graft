//! Standalone consensus server, state machine trait, async TCP transport, and fast read handle.
#![forbid(unsafe_code)]

pub mod server;
pub mod state_machine;
pub mod transport;
mod wal_worker;
mod wire_codec;

pub use server::{GraftReadHandle, GraftServer, ServerError};
pub use state_machine::{KvStateMachine, StateMachine};
pub use transport::{NetworkFaultConfig, TcpTransport, TransportError, WireMessage};
