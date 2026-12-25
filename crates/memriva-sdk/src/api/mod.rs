//! Host-neutral Memriva API contracts. No Lilis/DSH identities, engine or storage implementation.
pub mod blocks;
pub mod carrier;
pub mod communication;
pub mod coordinate;
pub mod deletion;
pub mod entity;
pub mod enums;
pub mod error;
pub mod field_plugin;
pub mod mutation;
pub mod query;
pub mod recall;
pub mod recall_stream;
pub mod relation;
pub mod relation_names;
pub mod retention;
pub mod retention_decision;
pub mod source_route;
pub mod source_subject;
pub mod state;
pub mod template_generation;
pub mod vocabulary;
pub mod memory {
    pub use super::deletion_receipt::*;
    pub use super::entity::*;
    pub use super::{SourceRoute, TemplateDisposition, TemplateGeneration};
}
pub mod deletion_receipt;
pub mod hypergraph {
    pub use super::communication::{
        MemoryRecallRequest, MemoryRecallResult, MemoryRecallStreamRequest,
    };
    pub use crate::heads::hypergraph::*;
}
pub use blocks::MemoryMode;
pub use coordinate::*;
pub use deletion_receipt::*;
pub use entity::*;
pub use enums::{ConsolidationAction, LatencyClass, Tier};
pub use error::MemrivaError;
pub use field_plugin::FieldPluginBinding;
pub use mutation::*;
pub use query::MemoryQuery;
pub use recall::*;
pub use recall_stream::*;
pub use relation::{
    FactRevision, MemoryFact, Relation, RelationParticipant, RelationQuery, RelationQueryResult,
};
pub use source_route::SourceRoute;
pub use template_generation::{TemplateDisposition, TemplateGeneration};
pub use vocabulary::{MemoryVocabulary, MemoryVocabularyProvider, MemoryVocabularySnapshot};
