//! Scoped deletion checks and tombstoning share one conditional mutation.
//!
//! The host supplies authenticated memory spaces and resolves the target.
//! Memriva checks the committed target and hides it without erasing audit facts.
//! Durable container generations and published index generations are separate
//! completion evidence; a committed repair receipt must not be retried as a
//! failed write. This entry does not delete relation groups or resolve language.
use super::communication::MemoryReadRequest;
use super::relation::FactRevision;
use super::{DeletionReceipt, MemrivaError, NoticeError};
use serde::{Deserialize, Serialize};

/// Current is for an explicit EID command; Observed pins an already selected fact.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MemoryDeletionExpectation {
    Current,
    Observed { revision: FactRevision },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryDeletionRequest {
    pub request_id: String,
    pub target: MemoryReadRequest,
    pub expectation: MemoryDeletionExpectation,
}
impl MemoryDeletionRequest {
    pub fn validate(&self) -> Result<(), MemrivaError> {
        if self.request_id.trim().is_empty()
            || self.target.eid.trim().is_empty()
            || self.target.boundary.memory_spaces.is_empty()
            || self
                .target
                .boundary
                .memory_spaces
                .iter()
                .any(|space| space.trim().is_empty())
        {
            return Err(MemrivaError::Invalid(
                "scoped deletion requires request, target and authenticated memory spaces".into(),
            ));
        }
        if matches!(
            self.expectation,
            MemoryDeletionExpectation::Observed {
                revision: FactRevision::ThisBatch | FactRevision::Committed(0)
            }
        ) {
            return Err(MemrivaError::Invalid(
                "deletion must refer to a committed fact revision".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryDeletionRejection {
    NotFound,
    OutsideBoundary,
    RevisionChanged,
    RelationTarget,
}
impl MemoryDeletionRejection {
    pub const fn code(self) -> &'static str {
        match self {
            Self::NotFound => "error/memory.deletion_not_found",
            Self::OutsideBoundary => "error/memory.deletion_boundary",
            Self::RevisionChanged => "error/memory.deletion_revision_changed",
            Self::RelationTarget => "error/memory.deletion_relation_target",
        }
    }
}

#[must_use]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "stage", rename_all = "snake_case", deny_unknown_fields)]
pub enum MemoryDeletionReceipt {
    Rejected {
        eid: String,
        reason: MemoryDeletionRejection,
    },
    /// The same authenticated target is already tombstoned. No new generation.
    Unchanged { eid: String },
    Indexed {
        deletion: DeletionReceipt,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        durable_generation: u64,
        index_generation: u64,
    },
    CommittedNeedsIndexRepair {
        deletion: DeletionReceipt,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        durable_generation: u64,
        error: NoticeError,
    },
}
