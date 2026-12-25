use super::{BlockFormationProposal, BlockSpan};
use crate::api::MemrivaError;
use crate::api::relation::{FactRevision, MemoryFact};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Core supplies only authorized, committed sources actually used by this
/// interpretation. Each span belongs to this source, not the primary Episode.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockFormationSupport {
    pub source: MemoryFact,
    pub spans: Vec<BlockSpan>,
}

/// Read-back anchors and exact references for the whole interpretation. Native
/// relation participants remain the revision authority; the codec must agree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockFormationDependency {
    pub source_eid: String,
    pub source_revision: FactRevision,
    pub spans: Vec<BlockSpan>,
}

impl BlockFormationDependency {
    pub fn validate(&self) -> Result<(), MemrivaError> {
        let mut spans = BTreeSet::new();
        if self.source_eid.trim().is_empty()
            || self.source_eid.trim() != self.source_eid
            || self.source_eid.chars().any(char::is_control)
            || !matches!(self.source_revision, FactRevision::Committed(revision) if revision > 0)
            || self.spans.is_empty()
            || self.spans.len() > BlockFormationProposal::MAX_ITEMS
            || self.spans.iter().any(|span| {
                span.quote.is_empty()
                    || span.quote.chars().count() > BlockFormationProposal::MAX_QUOTE_CHARS
                    || span.occurrence == 0
                    || span.occurrence > BlockFormationProposal::MAX_QUOTE_CHARS
                    || !spans.insert((&span.quote, span.occurrence))
            })
        {
            return Err(MemrivaError::Invalid(
                "invalid block support identity or literal anchors".into(),
            ));
        }
        Ok(())
    }
}
