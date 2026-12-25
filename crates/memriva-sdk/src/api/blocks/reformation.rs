use super::{BlockFormationManifest, BlockFormationRequest};
use crate::api::MemrivaError;
use crate::api::relation::{FactRevision, MemoryFact};
use serde::{Deserialize, Serialize};

/// Replace exactly the currently observed interpretation of an unchanged source.
/// A repeated request with an obsolete expected manifest is rejected; inspect
/// the committed replacement request ID and predecessor before submitting again.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockReformationRequest {
    pub expected: BlockFormationManifest,
    pub formation: BlockFormationRequest,
}

impl BlockReformationRequest {
    pub const MAX_REQUEST_ID_CHARS: usize = 256;
}

/// An immutable predecessor reference. It does not make old semantic members
/// dependencies of the new interpretation or return them as current evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockFormationReplacement {
    pub previous_marker_eid: String,
    pub previous_marker_revision: FactRevision,
    pub request_id: String,
}

impl BlockFormationReplacement {
    pub fn new(previous: &MemoryFact, request_id: String) -> Result<Self, MemrivaError> {
        let replacement = Self {
            previous_marker_eid: previous.memory.eid.clone(),
            previous_marker_revision: previous.revision,
            request_id,
        };
        replacement.validate()?;
        Ok(replacement)
    }
    pub fn validate(&self) -> Result<(), MemrivaError> {
        if self.previous_marker_eid.trim().is_empty()
            || self.previous_marker_eid.trim() != self.previous_marker_eid
            || self.previous_marker_eid.chars().any(char::is_control)
            || !matches!(self.previous_marker_revision, FactRevision::Committed(revision) if revision > 0)
            || self.request_id.trim().is_empty()
            || self.request_id.trim() != self.request_id
            || self.request_id.chars().count() > BlockReformationRequest::MAX_REQUEST_ID_CHARS
            || self.request_id.chars().any(char::is_control)
        {
            return Err(MemrivaError::Invalid(
                "invalid block formation replacement identity".into(),
            ));
        }
        Ok(())
    }
}
