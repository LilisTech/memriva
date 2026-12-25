//! Stable relation vocabulary; no relation registry or propagation policy.
pub const SUPPORTS: &str = "supports";
pub const RELATED_TO: &str = "related_to";
pub const EXPLAINS: &str = "explains";
pub const RESPONDS_TO: &str = "responds_to";
pub const DERIVED_FROM: &str = "derived_from";
pub const REQUIRES: &str = "requires";
pub const BLOCKS: &str = "blocks";
pub const CONTRADICTS: &str = "contradicts";
pub const CONFLICTS_WITH: &str = "conflicts_with";
pub const SUPERSEDES: &str = "supersedes";
pub const APPROVES: &str = "approves";
pub const REJECTS: &str = "rejects";
pub const CORRECTS: &str = "corrects";

/// Canonical names only; capability coefficients are owned by the engine.
pub const STANDARD_RELATIONS: [&str; 13] = [
    SUPPORTS,
    RELATED_TO,
    EXPLAINS,
    RESPONDS_TO,
    DERIVED_FROM,
    REQUIRES,
    BLOCKS,
    CONTRADICTS,
    CONFLICTS_WITH,
    SUPERSEDES,
    APPROVES,
    REJECTS,
    CORRECTS,
];
