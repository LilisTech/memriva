//! Instance-owned memory communication. Operation schemas belong to Memriva; transport values
//! never carry repositories, locks, callbacks or candidate implementation objects.

use std::collections::BTreeMap;

use super::mutation::NoticeError;
use super::{
    EmotionState, MemrivaError, RecallEmotionProbe, RecallMoment, RecallQuery, RecallTopic,
};
pub use crate::MemoryValue;

#[path = "communication/operations.rs"]
mod operations;
pub use operations::*;

#[path = "communication/recall_stream.rs"]
mod recall_stream;
pub use recall_stream::*;

pub use crate::{
    MEMORY_PROTOCOL_VERSION, MemoryCallAcceptance, MemoryCloseReceipt, MemoryCompletion,
    MemoryFault, MemoryFaultOrigin, MemoryMessage, MemoryOperationDescriptor, MemoryRequestId,
    MemoryStreamEvent,
};

impl From<MemrivaError> for MemoryFault {
    fn from(error: MemrivaError) -> Self {
        let error = NoticeError::from(&error);
        Self {
            storage_receipt: error.storage_receipt.map(Box::new),
            origin: MemoryFaultOrigin::Execution,
            code: error.code,
            message: error.message,
            commit_stage: error.commit_stage,
            cause_code: error.cause_code,
        }
    }
}

pub use crate::{
    Memory, MemoryCall, MemoryCallContext, MemoryConnectionLimits, MemoryOperation,
    MemoryOperationBus, MemoryStreamCall, serve_process,
};

/// Version 1 recall input owns exactly the data that the borrowed algorithm query reads.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryRecallRequest {
    pub scope: String,
    pub memory_spaces: Vec<String>,
    pub topics: Vec<RecallTopic>,
    pub moment: RecallMoment,
    pub emotion_trace: BTreeMap<String, f64>,
    pub emotion_state: Option<EmotionState>,
    pub limit: u32,
    pub related_limit: u8,
    pub allow_sensitive: bool,
}

impl From<&RecallQuery<'_>> for MemoryRecallRequest {
    fn from(query: &RecallQuery<'_>) -> Self {
        Self {
            scope: query.scope().into(),
            memory_spaces: query.memory_spaces().to_vec(),
            topics: query.topic_weights().map_or_else(
                || query.keywords().iter().map(RecallTopic::unit).collect(),
                <[RecallTopic]>::to_vec,
            ),
            moment: query.moment(),
            emotion_trace: query.emotion_probe().trace().clone(),
            emotion_state: query.emotion_probe().state().copied(),
            limit: query.limit(),
            related_limit: query.related_limit(),
            allow_sensitive: query.allow_sensitive(),
        }
    }
}

impl MemoryRecallRequest {
    pub fn into_args(self) -> Result<Vec<MemoryValue>, MemoryFault> {
        Ok(vec![MemoryValue::serialized(&self).map_err(MemoryFault::arguments)?])
    }

    pub fn query(&self) -> RecallQuery<'_> {
        RecallQuery::with_weighted_topics_at(
            &self.scope,
            &self.memory_spaces,
            &self.topics,
            self.moment,
            RecallEmotionProbe::new(&self.emotion_trace, self.emotion_state.as_ref()),
            self.limit,
        )
        .with_related_limit(self.related_limit)
        .with_sensitive(self.allow_sensitive)
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct MemoryRecallResult {
    pub evidence: Vec<super::RecallEvidence<String>>,
}

impl MemoryRecallResult {
    pub fn from_message(message: MemoryMessage) -> Result<Self, MemoryFault> {
        if message.head != RECALL
            && message.head != RECALL_STREAM
            && message.head != super::hypergraph::RECALL
            && message.head != super::hypergraph::RECALL_STREAM
        {
            return Err(MemoryFault::protocol(
                "error/memory.reply",
                "recall returned a different operation",
            ));
        }
        let [value] = message.args.as_slice() else {
            return Err(MemoryFault::arguments("recall result expects one object"));
        };
        value.deserialized().map_err(MemoryFault::arguments)
    }
}

/// Local binary carrier for the SDK; engine operations keep their existing ownership.
pub use crate::heads::RECALL;
