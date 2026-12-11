//! Standalone production-ready consensus server, state machine trait, and async TCP transport.
#![forbid(unsafe_code)]

pub mod server;
pub mod state_machine;
pub mod transport;
mod wire_codec;

pub use server::{GraftServer, ServerError};
pub use state_machine::{KvStateMachine, StateMachine};
pub use transport::{NetworkFaultConfig, TcpTransport, TransportError, WireMessage};
