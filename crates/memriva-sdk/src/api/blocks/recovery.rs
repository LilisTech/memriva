use super::{BlockFormationManifest, BlockFormationRequest};
use crate::api::{FieldPluginBinding, relation::MemoryFact};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockFormationRecoveryRequest {
    pub formation: BlockFormationRequest,
    /// Known post-commit failures remain obligations even if the plugin was disabled.
    pub required_plugins: Vec<String>,
}

/// Full frozen formation and its routed plugins were verified at this published
/// index generation. This receipt reports recovery, never a new durable write.
#[must_use]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockFormationRecoveryReceipt {
    pub request_id: String,
    pub source: MemoryFact,
    pub manifest: BlockFormationManifest,
    pub durable_generation: u64,
    pub index_generation: u64,
    pub plugins: Vec<FieldPluginBinding>,
}
