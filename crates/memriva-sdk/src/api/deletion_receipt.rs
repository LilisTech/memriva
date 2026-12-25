//! Stable tombstone receipts, not deletion policy.
/// The source of a deletion request. Source deletion is the default policy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DeletionSource {
    #[default]
    Source,
}

/// A binary Tie affected by tombstoning a target.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct AffectedReference {
    pub source_eid: String,
    pub relation: String,
}

/// Auditable result of deletion governance. Derived references are invalid for recall;
/// other incoming references remain visible to audit consumers but never propagate.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DeletionReceipt {
    pub target_eid: String,
    pub source: DeletionSource,
    pub affected_references: Vec<AffectedReference>,
    /// Complete groups in the reverse reference closure, kept separate from
    /// binary relation names so open vocabulary cannot trigger derived-claim rules.
    #[serde(default)]
    pub affected_relation_groups: Vec<String>,
    pub invalidated_derived_eids: Vec<String>,
}
