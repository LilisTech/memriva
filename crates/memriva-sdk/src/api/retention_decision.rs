//! Auditable retention intent; heat and factual confidence never issue it.
use crate::api::FactRevision;
use crate::api::MemrivaError;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PermanentRetentionReason {
    ExplicitUserRequest,
    IntenseLongTermEmotion,
    ExceptionalLongTermImportance,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryRetentionEvidence {
    pub eid: String,
    pub revision: FactRevision,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PermanentRetentionDecision {
    pub reason: PermanentRetentionReason,
    /// Confidence in the host's retention decision, not the truth of the fact.
    pub confidence: f64,
    pub policy_version: String,
    pub evidence: Vec<MemoryRetentionEvidence>,
}

impl PermanentRetentionDecision {
    pub fn validate(&self) -> Result<(), MemrivaError> {
        if !self.confidence.is_finite()
            || !(0.0..=1.0).contains(&self.confidence)
            || self.policy_version.trim().is_empty()
            || self.evidence.is_empty()
        {
            return Err(MemrivaError::Invalid("permanent retention requires finite decision confidence, a policy version and conversation evidence".into()));
        }
        let mut seen = std::collections::BTreeSet::new();
        for source in &self.evidence {
            if source.eid.trim().is_empty()
                || !matches!(source.revision, FactRevision::Committed(revision) if revision > 0)
                || !seen.insert(source.eid.as_str())
            {
                return Err(MemrivaError::Invalid(
                    "retention evidence requires unique EIDs and committed fact revisions".into(),
                ));
            }
        }
        Ok(())
    }
}
