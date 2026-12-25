//! Explicit retention mutations for existing authenticated facts.
//!
//! Retention belongs to Memriva runtime state, separate from MemLang factual text.
//! The observed MEMORY revision is a precondition, not a new factual revision.
use super::communication::MemoryReadRequest;
use super::relation::FactRevision;
use super::{MemrivaError, NoticeError};
pub use crate::api::retention_decision::{
    MemoryRetentionEvidence, PermanentRetentionDecision, PermanentRetentionReason,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MemoryRetentionIntent {
    Permanent {
        decision: PermanentRetentionDecision,
    },
    Ordinary,
}

pub fn validate_target(target: &MemoryReadRequest) -> Result<(), MemrivaError> {
    if target.eid.trim().is_empty()
        || target.boundary.memory_spaces.is_empty()
        || target
            .boundary
            .memory_spaces
            .iter()
            .any(|space| space.trim().is_empty())
    {
        return Err(MemrivaError::Invalid(
            "retention requires an authenticated target boundary".into(),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryRetentionRequest {
    pub request_id: String,
    pub target: MemoryReadRequest,
    pub expected_revision: FactRevision,
    pub intent: MemoryRetentionIntent,
}

impl MemoryRetentionRequest {
    pub fn validate(&self) -> Result<(), MemrivaError> {
        validate_target(&self.target)?;
        if self.request_id.trim().is_empty()
            || !matches!(self.expected_revision, FactRevision::Committed(revision) if revision > 0)
        {
            return Err(MemrivaError::Invalid(
                "retention requires a request and observed committed revision".into(),
            ));
        }
        if let MemoryRetentionIntent::Permanent { decision } = &self.intent {
            decision.validate()?;
            // This scoped entry attests the selected conversation fact itself.
            // Cross-source policy proofs need their own snapshot contract.
            if decision.evidence.len() != 1
                || decision.evidence[0].eid != self.target.eid
                || decision.evidence[0].revision != self.expected_revision
            {
                return Err(MemrivaError::Invalid(
                    "retention evidence must identify the observed target fact".into(),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MemoryRetentionState {
    Ordinary,
    /// A pre-v5 permanent tier without an auditable decision. Never invent one.
    LegacyPermanent,
    Permanent {
        decision: PermanentRetentionDecision,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryRetentionInspection {
    pub eid: String,
    pub fact_revision: FactRevision,
    pub retention: MemoryRetentionState,
    pub durable_generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryRetentionRejection {
    NotFound,
    OutsideBoundary,
    RevisionChanged,
    RelationTarget,
    DeletedTarget,
    NonConversationTarget,
}
impl MemoryRetentionRejection {
    pub const fn code(self) -> &'static str {
        match self {
            Self::NotFound => "error/memory.retention_not_found",
            Self::OutsideBoundary => "error/memory.retention_boundary",
            Self::RevisionChanged => "error/memory.retention_revision_changed",
            Self::RelationTarget => "error/memory.retention_relation_target",
            Self::DeletedTarget => "error/memory.retention_deleted_target",
            Self::NonConversationTarget => "error/memory.retention_non_conversation_target",
        }
    }
}

#[must_use]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "stage", rename_all = "snake_case", deny_unknown_fields)]
pub enum MemoryRetentionReceipt {
    Rejected {
        eid: String,
        reason: MemoryRetentionRejection,
    },
    Unchanged {
        eid: String,
        retention: MemoryRetentionState,
    },
    Indexed {
        eid: String,
        retention: MemoryRetentionState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        durable_generation: u64,
        index_generation: u64,
    },
    CommittedNeedsIndexRepair {
        eid: String,
        retention: MemoryRetentionState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        durable_generation: u64,
        error: NoticeError,
    },
}
