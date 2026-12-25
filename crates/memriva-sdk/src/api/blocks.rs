//! Public source-grounded proposal and result contracts; no grounding algorithm.
pub mod formation;
pub use formation::*;
pub mod recall;
pub use recall::*;
pub mod recovery;
pub use recovery::*;
pub mod reformation;
pub use reformation::*;
pub mod report;
pub use report::*;
pub mod support;
pub use support::*;

use serde::{Deserialize, Serialize};

/// Selects a memory method on the same Memriva instance, without changing its space.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryMode {
    #[default]
    Hypergraph,
    Blocks,
}

pub const FRAGMENT_TYPE: &str = "blocks_fragment";

pub const PROVENANCE_TYPE: &str = "blocks_provenance";

pub const RELATION_TYPE: &str = "blocks_relation";

pub const FORMATION_TYPE: &str = "blocks_formation";

pub const FORMATION_RELATION: &str = "blocks_formation";

pub const FRAGMENT_RELATION: &str = "grounded_fragment";

pub const SOURCE_ROLE: &str = "source_episode";

pub const MEMBER_ROLE: &str = "formed_member";

pub const SUPPORT_ROLE: &str = "support_episode";

pub const COORDINATE_PREFIX: &str = "episode_";

pub const FORMATION_VERSION: &str = "1";

pub const REFORMATION_VERSION: &str = "2";

pub const SUPPORTED_FORMATION_VERSION: &str = "3";

pub const FORMATION_VERSION_KEY: &str = "halt_blocks_version";

pub const FORMATION_DISPOSITION_KEY: &str = "halt_blocks_disposition";

pub use crate::heads::{
    BLOCKS_CATALOG, BLOCKS_FORM, BLOCKS_INSPECT, BLOCKS_INVENTORY, BLOCKS_RECALL, BLOCKS_RECOVER,
    BLOCKS_REFORM, BLOCKS_VALIDATE,
};

/// Classification of protocol-reserved record kinds, not a recall predicate.
pub fn is_internal_memory_type(memory_type: Option<&str>) -> bool {
    matches!(memory_type, Some(FRAGMENT_TYPE | PROVENANCE_TYPE | RELATION_TYPE | FORMATION_TYPE))
}
