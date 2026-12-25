use super::{MemoryFault, MemoryMessage, MemoryRecallRequest, MemoryValue};

pub use crate::api::{RecallStreamDelivery, RecallStreamLimits};

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryRecallStreamRequest {
    pub query: MemoryRecallRequest,
    pub limits: RecallStreamLimits,
    pub delivery: RecallStreamDelivery,
}

impl MemoryRecallStreamRequest {
    pub fn into_args(self) -> Result<Vec<MemoryValue>, MemoryFault> {
        Ok(vec![MemoryValue::serialized(&self).map_err(MemoryFault::arguments)?])
    }
}

/// Candidate evidence has passed read checks, but does not promise a final rank or selection.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub enum MemoryRecallProgress {
    Progress {
        posting_visits: usize,
    },
    Candidates {
        posting_visits: usize,
        evidence: Vec<crate::api::RecallEvidence<String>>,
    },
}

impl MemoryRecallProgress {
    pub fn from_message(message: MemoryMessage) -> Result<Self, MemoryFault> {
        if message.head != RECALL_PROGRESS
            && message.head != crate::api::hypergraph::RECALL_PROGRESS
        {
            return Err(MemoryFault::protocol(
                "error/memory.reply",
                "recall progress returned a different operation",
            ));
        }
        let [value] = message.args.as_slice() else {
            return Err(MemoryFault::arguments("recall progress expects one object"));
        };
        value.deserialized().map_err(MemoryFault::arguments)
    }
}

pub use crate::heads::{RECALL_PROGRESS, RECALL_STREAM};
