//! Complete operation schemas. Host identities are explicit predicates;
//! repositories, callbacks and candidate implementation objects never cross the connection.
use super::MemoryFault;
use crate::api::{LogicalMemory, MemoryQuery, MemoryRequest, MemoryResult, TemplateGeneration};
use serde::{Deserialize, Serialize};

pub use crate::{decode, encode, encode_response};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryReadRequest {
    pub eid: String,
    pub boundary: MemoryQuery,
    pub memory_type: Option<String>,
}

/// Reference checks and writing form one operation, never a client read/write script.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryMutationRequest {
    pub request: MemoryRequest,
    pub references: Vec<MemoryReadRequest>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryPredecessorRequest {
    pub eids: Vec<String>,
    pub topics: Vec<String>,
    pub purpose: Option<String>,
    pub boundary: MemoryQuery,
}

/// Persisted protocol payload, versioned independently from the Memriva storage layout.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryFactBatch {
    pub version: u16,
    pub facts: Vec<LogicalMemory>,
}

impl MemoryFactBatch {
    pub const VERSION: u16 = 1;
    pub fn new(facts: Vec<LogicalMemory>) -> Self {
        Self {
            version: Self::VERSION,
            facts,
        }
    }
    pub fn validate(&self) -> Result<(), MemoryFault> {
        if self.version != Self::VERSION {
            return Err(MemoryFault::protocol(
                "error/memory.fact_version",
                "unsupported frozen fact version",
            ));
        }
        Ok(())
    }
}

/// A semantic revision conditional on the complete facts observed by the host.
/// Both batches address the same EIDs in one authenticated space. Memriva compares
/// the old facts and commits the replacements under its mutation gate.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryRevisionRequest {
    pub request_id: String,
    pub memory_space: String,
    pub expected: MemoryFactBatch,
    pub replacement: MemoryFactBatch,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryRecoveryRequest {
    pub request_id: String,
    pub frozen: MemoryFactBatch,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemorySourceRepairRequest {
    pub memory_space: String,
    pub eids: Vec<String>,
    pub strip_topics_for_role: Option<String>,
}

/// Host semantic migration policy; enumeration and atomic publication belong to Memriva.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryTemplatePolicy {
    pub generation: TemplateGeneration,
    pub event_role: String,
    pub obsolete_coordinates: Vec<String>,
    pub obsolete_tags: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TemplateMigrationPath {
    FreshContainer,
    Current,
    NeedsHostMigration,
    AheadOfSupported,
}
impl TemplateMigrationPath {
    pub const fn allows_write(self) -> bool {
        !matches!(self, Self::AheadOfSupported)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryTemplateExcerpt {
    pub eid: String,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryTemplateInspection {
    pub published: Option<TemplateGeneration>,
    pub path: TemplateMigrationPath,
    pub unclassified: Vec<MemoryTemplateExcerpt>,
    pub stamped_only_eids: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryTemplateCompletion {
    pub policy: MemoryTemplatePolicy,
    pub classified_topics: Vec<(String, Vec<(String, f64)>)>,
}

#[must_use]
#[derive(Debug, Serialize, Deserialize)]
pub struct MemoryTemplateReceipt {
    pub rewritten: usize,
    pub generation_published: bool,
    pub commit: Option<MemoryResult>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryLightFieldRequest {
    pub scope: String,
    pub memory_space: String,
}

/// Memriva-issued reference to one poll's candidates, scoped to its connection and call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MemoryLightFieldId(pub [u8; 16]);

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryLightFieldTakeRequest {
    pub delivery: MemoryLightFieldId,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MemoryLightFieldReceipt {
    pub delivery: MemoryLightFieldId,
    pub pending: usize,
}

pub use crate::heads::{
    CATALOG, CONSOLIDATE, DELETE_SCOPED, EMOTION_LABELS, EVOLVE, GHOSTS, INSPECT_FACT,
    INSPECT_RETENTION, LATEST, LIFECYCLE_NOTICE, LIGHT_FIELD_POLL, LIGHT_FIELD_TAKE, MUTATE,
    NOTICE, PREDECESSOR, READ, RECOVER, RELATION_GROUPS, REPAIR_SOURCES, REVISE, SET_RETENTION,
    TEMPLATE_COMPLETE, TEMPLATE_INSPECT, VALIDATE_EMOTIONS,
};
