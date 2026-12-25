use super::{LogicalMemory, RecallMoment};

/// The last committed MEMORY block for one EID. STATE-only writes do not change
/// this revision. ThisBatch is an explicit proposal and never a resolved read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum FactRevision {
    Committed(u64),
    ThisBatch,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RelationParticipant {
    pub eid: String,
    pub role: String,
    pub revision: FactRevision,
    pub weight: f32,
}

/// An indivisible relation carried by its owning memory, with open vocabulary.
/// Roles and weights are recorded evidence, not implicit execution policies.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Relation {
    pub name: String,
    pub participants: Vec<RelationParticipant>,
}

/// A fact and the exact MEMORY revision observed with it.
#[must_use]
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct MemoryFact {
    pub memory: LogicalMemory,
    pub revision: FactRevision,
}

/// One-hop groups, with complete transitive validity/visibility checks. Limits
/// bound actual query index visits and decoded result bytes; exhaustion is an error,
/// never a successful group with missing participants.
/// Initial recovery rebuilds the committed index separately and is not a latency
/// or I/O guarantee made by these query limits.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RelationQuery {
    pub member_eids: Vec<String>,
    pub memory_spaces: Vec<String>,
    pub scope: Option<String>,
    pub allow_sensitive: bool,
    pub moment: RecallMoment,
    pub max_visits: usize,
    pub max_bytes: usize,
}

#[must_use]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RelationQueryResult {
    pub groups: Vec<MemoryFact>,
    pub index_generation: u64,
}

pub use super::relation_names::*;
