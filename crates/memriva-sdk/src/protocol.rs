//! Shared value protocol. This module contains no engine or storage implementation.
pub use ciborium::Value as MemoryValue;
use serde::{Serialize, de::DeserializeOwned};
use std::fmt;
use uuid::Uuid;

pub const MEMORY_PROTOCOL_VERSION: u16 = 3;
pub const MEMORY_PROCESS_PROTOCOL_VERSION: u16 = 1;
pub const DEFAULT_MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "stage", rename_all = "snake_case")]
pub enum CommitStage {
    BeforeCommit,
    Uncertain,
    Committed { durable_generation: u64 },
}

/// Issued by the selected carrier, independently of Memriva's generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MemoryStateDriverRevision(pub u64);
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MemoryStateStorageReceipt {
    pub cluster: MemoryClusterId,
    pub revision: MemoryStateDriverRevision,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct MemoryClusterId(pub Uuid);
impl fmt::Display for MemoryClusterId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A protocol message is data, including when the two endpoints share a process.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct MemoryMessage {
    pub head: String,
    pub args: Vec<MemoryValue>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MemoryFaultOrigin {
    Protocol,
    Execution,
    Communication,
}

/// A remote failure preserves its original code and message without exporting an I/O object.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MemoryFault {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_receipt: Option<Box<MemoryStateStorageReceipt>>,
    pub origin: MemoryFaultOrigin,
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_stage: Option<CommitStage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause_code: Option<String>,
}

impl MemoryFault {
    pub fn protocol(code: &str, message: impl Into<String>) -> Self {
        Self {
            storage_receipt: None,
            origin: MemoryFaultOrigin::Protocol,
            code: code.into(),
            message: message.into(),
            commit_stage: None,
            cause_code: None,
        }
    }

    pub fn arguments(error: impl fmt::Display) -> Self {
        Self::protocol("error/memory.arguments", error.to_string())
    }

    pub fn communication(code: &str, message: impl Into<String>) -> Self {
        Self {
            storage_receipt: None,
            origin: MemoryFaultOrigin::Communication,
            code: code.into(),
            message: message.into(),
            commit_stage: None,
            cause_code: None,
        }
    }

    /// Attach the boundary known by the producer. The original protocol or
    /// communication cause remains independent of the durable outcome.
    pub fn with_commit_stage(mut self, stage: CommitStage) -> Self {
        if self.commit_stage != Some(stage) {
            self.storage_receipt = None;
        }
        self.commit_stage = Some(stage);
        self.cause_code.get_or_insert_with(|| self.code.clone());
        self
    }

    pub fn category_code(&self) -> &'static str {
        match self.origin {
            MemoryFaultOrigin::Protocol => "error/memory.protocol",
            MemoryFaultOrigin::Execution => "error/memory.execution",
            MemoryFaultOrigin::Communication => "error/memory.communication",
        }
    }
}

impl fmt::Display for MemoryFault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Execution messages preserve MemrivaError's original display, including its code.
        if self.origin == MemoryFaultOrigin::Execution {
            return formatter.write_str(&self.message);
        }
        write!(formatter, "[{}] {}", self.code, self.message)
    }
}

impl std::error::Error for MemoryFault {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MemoryRequestId(pub u64);

/// Terminal execution/delivery outcome. Success still requires checking `result`;
/// a transmitted call is not proof of admission or durability.
#[must_use]
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct MemoryCompletion {
    pub version: u16,
    pub request_id: MemoryRequestId,
    pub notices: Vec<MemoryMessage>,
    pub result: Result<MemoryMessage, MemoryFault>,
}

/// A notice is an intermediate observation; only Completed reports the operation's outcome.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub enum MemoryStreamEvent {
    Notice(MemoryMessage),
    Completed(MemoryCompletion),
}

#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MemoryCloseReceipt {
    pub completed_requests: u64,
    pub undelivered_results: u64,
}

pub fn encode<T: Serialize + ?Sized>(value: &T) -> Result<Vec<MemoryValue>, MemoryFault> {
    Ok(vec![MemoryValue::serialized(value).map_err(MemoryFault::arguments)?])
}

/// Encode an execution result. Unlike request encoding, failure here cannot
/// prove that an accepted operation had no effects; its caller must recover.
pub fn encode_response<T: Serialize + ?Sized>(value: &T) -> Result<Vec<MemoryValue>, MemoryFault> {
    encode(value).map_err(|error| {
        MemoryFault::protocol("error/memory.result_encoding", error.message)
            .with_commit_stage(CommitStage::Uncertain)
    })
}

pub fn decode<T: DeserializeOwned>(args: &[MemoryValue]) -> Result<T, MemoryFault> {
    let [value] = args else {
        return Err(MemoryFault::arguments("expected one structured value"));
    };
    value.deserialized().map_err(MemoryFault::arguments)
}

impl MemoryMessage {
    pub fn decode<T: DeserializeOwned>(self, expected: &str) -> Result<T, MemoryFault> {
        if self.head != expected {
            return Err(MemoryFault::protocol(
                "error/memory.reply",
                "unexpected response operation",
            ));
        }
        decode(&self.args)
            .map_err(|error| MemoryFault::protocol("error/memory.reply", error.message))
    }
}

/// Advertised by the running binary, never inferred from a local engine dependency.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MemoryOperationDescriptor {
    pub head: String,
    pub supports_streaming: bool,
    pub requires_streaming: bool,
    pub requires_retained_call: bool,
    pub nonblocking: bool,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientFrame {
    Hello {
        protocol_version: u16,
        memory_version: u16,
    },
    Invoke {
        request_id: MemoryRequestId,
        message: MemoryMessage,
        stream: bool,
    },
    Release {
        request_id: MemoryRequestId,
    },
    Shutdown,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerFrame {
    Accepted {
        request_id: MemoryRequestId,
    },
    Ready {
        protocol_version: u16,
        memory_version: u16,
        operations: Vec<MemoryOperationDescriptor>,
    },
    Event {
        request_id: MemoryRequestId,
        event: MemoryStreamEvent,
    },
    Rejected {
        request_id: MemoryRequestId,
        fault: MemoryFault,
    },
    Closed {
        receipt: MemoryCloseReceipt,
    },
    Fault {
        fault: MemoryFault,
    },
}

/// Sending bytes is not proof of server admission and never proof of durability.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MemoryCallAcceptance {
    #[default]
    Queued,
    Sent,
    Accepted,
    Rejected,
}
