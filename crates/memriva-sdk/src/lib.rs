//! Local-process Memriva client and operation-plugin transport. No engine, MemLang or storage backend is linked.
mod client;
mod process_state;
pub use process_state::{
    MemrivaProcessExit, MemrivaProcessKind, MemrivaProcessPhase, MemrivaProcessState,
};
mod server;
pub use server::{serve_process, serve_process_with_admission};
mod inbox;
pub mod protocol;
pub mod wire;
pub use client::{
    MemoryOperationProcessConfig, MemrivaCall, MemrivaClient, MemrivaProcessConfig,
    MemrivaProcessReceipt,
};
pub use protocol::*;

mod calls;
mod endpoint;
mod operation;
pub use calls::{MemoryCall, MemoryStreamCall};
pub use endpoint::Memory;
pub use operation::{
    MemoryCallContext, MemoryConnectionLimits, MemoryOperation, MemoryOperationBus,
};

pub mod heads;

/// Complete host-neutral request, result and domain-value contracts.
pub mod api;

pub mod command;
pub mod generated;
