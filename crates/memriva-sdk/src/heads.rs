//! Command names are generated from the engine's explicit public API declarations.
pub use crate::generated::heads::*;

// Notices describe observations, not independently callable commands.
pub const NOTICE: &str = "memory.notice";
pub const LIFECYCLE_NOTICE: &str = "memory.lifecycle";
pub const RECALL_PROGRESS: &str = "memory.recall.progress";

pub mod hypergraph {
    pub use crate::generated::heads::{
        HYPERGRAPH_RECALL as RECALL, HYPERGRAPH_RECALL_STREAM as RECALL_STREAM,
    };
    pub const RECALL_PROGRESS: &str = "memory.hypergraph.recall.progress";
}
