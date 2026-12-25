use super::{
    BlockFormationAssessment, BlockFormationDependency, BlockFormationReplacement,
    BlockFormationReport, BlockFormationReportCoverage, BlockFormationSupport,
};
use crate::api::communication::MemoryReadRequest;
use crate::api::relation::{FactRevision, MemoryFact};
use crate::api::{MemoryQuery, MemoryResult, MemrivaError, RecallMoment};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockSpan {
    pub quote: String,
    /// One-based literal occurrence, including overlapping UTF-8 matches.
    pub occurrence: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockFeature {
    pub dimension: String,
    pub key: String,
    pub quote: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockProposal {
    pub id: String,
    pub span: BlockSpan,
    pub features: Vec<BlockFeature>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockMentionScope {
    Assertion,
    Source,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockParticipantProposal {
    pub block: String,
    pub role: String,
    pub mention: BlockSpan,
    pub scope: BlockMentionScope,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockRelationProposal {
    pub id: String,
    pub name: String,
    pub assertion: BlockSpan,
    pub participants: Vec<BlockParticipantProposal>,
}

/// The model selects referents and roles; Memriva owns literal positions, source
/// coverage, stable references and conditional publication. Structural acceptance
/// does not certify that the model's interpretation is semantically true.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockFormationProposal {
    /// None records an explicitly supported legacy producer with no assessment.
    #[serde(default)]
    pub assessment: Option<BlockFormationAssessment>,
    pub blocks: Vec<BlockProposal>,
    pub relations: Vec<BlockRelationProposal>,
}

impl BlockFormationProposal {
    pub const MAX_ITEMS: usize = 32;
    pub const MAX_QUOTE_CHARS: usize = 8192;
    /// The same limits and shape are consumed by the host's structured driver
    /// and Memriva's validator; the host does not maintain another formation schema.
    pub fn schema() -> Value {
        fn text(max: usize) -> Value {
            json!({"type":"string","minLength":1,"maxLength":max})
        }
        fn label(max: usize, description: &str) -> Value {
            let mut value = text(max);
            value["description"] = json!(format!(
                "Nonempty label without surrounding whitespace or control characters. {description}"
            ));
            value
        }
        fn list(items: Value, min: usize) -> Value {
            json!({"type":"array","minItems":min,"maxItems":BlockFormationProposal::MAX_ITEMS,"items":items})
        }
        fn object(properties: Value) -> Value {
            let required = properties
                .as_object()
                .expect("schema properties")
                .keys()
                .cloned()
                .collect::<Vec<_>>();
            json!({"type":"object","properties":properties,"required":required,"additionalProperties":false})
        }
        fn span() -> Value {
            let mut value = object(
                json!({"quote":text(BlockFormationProposal::MAX_QUOTE_CHARS),"occurrence":{"type":"integer","minimum":1,"maximum":BlockFormationProposal::MAX_QUOTE_CHARS}}),
            );
            value["description"] = json!(
                "Exact contiguous literal quote and one-based occurrence in the specified text; overlapping matches count. Never use a byte offset or paraphrase."
            );
            value
        }
        let id = label(80, "Local ID unique across BOTH blocks and relations.");
        let mut dimension = label(80, "Only ASCII letters, digits, underscores and hyphens.");
        dimension["pattern"] = json!("^[A-Za-z0-9_-]+$");
        let mut block_span = span();
        block_span["description"] = json!(
            "Exact complete source mention of one independently referenced component, with one-based literal occurrence (overlaps count). Whole assertions belong to relation.assertion, not this span."
        );
        let target = label(
            80,
            "Existing local block ID of the whole referent. Its resolved source interval must not strictly contain this participant's mention interval. Do not enlarge mentions to conceal this shape.",
        );
        let role = label(
            160,
            &format!(
                "Must not be {:?}, {:?} or {:?}. Each (block, role) pair occurs at most once within a relation.",
                super::SOURCE_ROLE,
                super::MEMBER_ROLE,
                super::SUPPORT_ROLE
            ),
        );
        let name = label(
            160,
            &format!(
                "Must not be {:?} or {:?}.",
                super::FRAGMENT_RELATION,
                super::FORMATION_RELATION
            ),
        );
        let mut feature_quote = text(Self::MAX_QUOTE_CHARS);
        feature_quote["description"] =
            json!("Exact nonempty literal substring of this block's span.quote.");
        let key = label(160, "Each (dimension, key) pair is unique within this block.");
        let scope = json!({"type":"string","enum":["assertion","source"],"description":"assertion resolves mention.occurrence inside this relation's assertion.quote; source resolves it in the complete source text. Block spans and assertions always resolve in the complete source text."});
        object(json!({
            "assessment":BlockFormationAssessment::schema(),
            "blocks":list(object(json!({"id":id,"span":block_span,"features":list(object(json!({"dimension":dimension,"key":key,"quote":feature_quote})),1)})),0),
            "relations":list(object(json!({"id":id,"name":name,"assertion":span(),"participants":list(object(json!({"block":target,"role":role,"mention":span(),"scope":scope})),1)})),0)
        }))
    }
    /// A strict producer subset using one source coordinate system for every
    /// span. General proposals and persisted facts still support assertion scope;
    /// this schema never converts an existing proposal's selected occurrence.
    pub fn source_scoped_schema() -> Value {
        let mut schema = Self::schema();
        schema["properties"]["relations"]["items"]["properties"]["participants"]["items"]["properties"]
            ["scope"] = json!({
            "type":"string", "enum":["source"],
            "description":"All spans use one coordinate system: the complete source text. Count mention.occurrence from its start, including overlaps. Select the actual mention of this assertion, or explicitly grounded context; never reuse an assertion-local ordinal."
        });
        schema
    }
    /// Check the producer subset even when a provider does not enforce its
    /// structured schema. This neither converts scopes nor validates grounding;
    /// the general Memriva API continues to accept both explicit coordinate systems.
    pub fn validate_source_scoped_output(&self) -> Result<(), MemrivaError> {
        self.assessment
            .as_ref()
            .ok_or_else(|| {
                MemrivaError::Invalid(
                    "source-scoped block producer must report its assessment".into(),
                )
            })?
            .validate(self.blocks.len(), self.relations.len())?;
        for (relation_index, relation) in self.relations.iter().enumerate() {
            for (participant_index, participant) in relation.participants.iter().enumerate() {
                if participant.scope != BlockMentionScope::Source {
                    return Err(MemrivaError::Invalid(format!(
                        "relations[{relation_index}].participants[{participant_index}].scope must be source for this producer profile"
                    )));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockFormationRequest {
    pub request_id: String,
    /// Exactly the committed source observed before model inference.
    pub source: MemoryFact,
    /// Additional sources actually used by this interpretation; never a fallback history.
    #[serde(default)]
    pub supports: Vec<BlockFormationSupport>,
    pub boundary: MemoryQuery,
    pub formed_at: u64,
    pub max_visits: usize,
    pub max_bytes: usize,
    pub proposal: BlockFormationProposal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlockFormationDisposition {
    Represented,
    NoRepresentation,
}

impl BlockFormationDisposition {
    pub const fn key(self) -> &'static str {
        match self {
            Self::Represented => "represented",
            Self::NoRepresentation => "no_representation",
        }
    }
    pub fn from_key(key: &str) -> Result<Self, MemrivaError> {
        match key {
            "represented" => Ok(Self::Represented),
            "no_representation" => Ok(Self::NoRepresentation),
            _ => Err(MemrivaError::Invalid("unknown block formation disposition".into())),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockFormationMember {
    pub eid: String,
    pub revision: FactRevision,
}

/// Read-back manifest. Member and source references are taken from the native
/// committed relation, never reconstructed from a host's remembered proposal.
#[must_use]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BlockFormationManifest {
    pub marker: MemoryFact,
    pub source_eid: String,
    pub source_revision: FactRevision,
    pub disposition: BlockFormationDisposition,
    pub members: Vec<BlockFormationMember>,
    /// Missing in legacy records means unreported, not fully interpreted.
    #[serde(default)]
    pub report: Option<BlockFormationReport>,
    /// None for an original v1 formation; v2 records an immutable replacement.
    #[serde(default)]
    pub replacement: Option<BlockFormationReplacement>,
    /// Empty for v1/v2. Every v3 interpretation depends on all these sources.
    #[serde(default)]
    pub dependencies: Vec<BlockFormationDependency>,
}

#[must_use]
#[expect(
    clippy::large_enum_variant,
    reason = "public value contract avoids a new allocation and API break"
)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum BlockFormationState {
    Unformed,
    Formed {
        manifest: BlockFormationManifest,
    },
    /// A recorded formation exists, but its exact source/member versions are no
    /// longer the current complete facts. It must not authorize recall.
    Stale {
        marker_eids: Vec<String>,
    },
}

impl BlockFormationState {
    pub fn needs_formation(&self) -> bool {
        !matches!(self, Self::Formed { .. })
    }
}

#[must_use]
#[expect(
    clippy::large_enum_variant,
    reason = "public receipt retains owned source and manifest without an API break"
)]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum BlockFormationReceipt {
    AlreadyFormed {
        source: MemoryFact,
        manifest: BlockFormationManifest,
    },
    /// No post-commit read is required to report durable completion. In
    /// particular an index/plugin repair outcome cannot erase this receipt.
    Committed {
        source_eid: String,
        source_revision: FactRevision,
        marker_eid: String,
        disposition: BlockFormationDisposition,
        derived_eids: Vec<String>,
        #[serde(default)]
        report: Option<BlockFormationReport>,
        commit: MemoryResult,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockInspectionRequest {
    pub source: MemoryReadRequest,
    pub moment: RecallMoment,
    pub allow_sensitive: bool,
    pub max_visits: usize,
    pub max_bytes: usize,
}

#[must_use]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockSourceState {
    pub source: MemoryFact,
    pub state: BlockFormationState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockInventoryRequest {
    pub boundary: MemoryQuery,
    pub moment: RecallMoment,
    pub allow_sensitive: bool,
    pub after_eid: Option<String>,
    /// 每页最多完成状态检查的边界内原始来源数；仅返回待形成者，允许空页携带续页游标。
    pub limit: usize,
    pub max_visits: usize,
    pub max_bytes: usize,
}

/// 一页已检查的边界内来源；游标可以越过已形成来源，空 items 不表示枚举结束。
/// 满页保守返回续页游标，末尾可能需要一次空页确认；不以预读下一正文消耗本页预算。
/// 每页核验当前快照，跨页不冻结来源集合；全库完成必须另行检查 coverage。
#[must_use]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockInventory {
    pub items: Vec<BlockSourceState>,
    pub next_after_eid: Option<String>,
    pub index_generation: u64,
    pub work_units: usize,
    pub bytes: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockCoverage {
    pub source_count: usize,
    pub represented: usize,
    pub unformed: usize,
    pub stale: usize,
    pub no_representation: usize,
    /// None only when an older serialized coverage did not report this dimension.
    #[serde(default)]
    pub reports: Option<BlockFormationReportCoverage>,
}

impl BlockCoverage {
    pub fn pending(&self) -> usize {
        self.unformed + self.stale
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockRelationShape {
    pub name: String,
    /// Each inner coordinate slice belongs to one actual participant. Repeated
    /// roles remain separate; their coordinates must never be flattened into a
    /// fictitious participant satisfying an AND constraint.
    pub roles: BTreeMap<String, Vec<Vec<String>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockCatalogRequest {
    pub boundary: MemoryQuery,
    pub moment: RecallMoment,
    pub allow_sensitive: bool,
    pub max_visits: usize,
    pub max_bytes: usize,
}

#[must_use]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockCatalog {
    pub coordinates: BTreeSet<String>,
    pub relations: BTreeSet<String>,
    pub roles: BTreeSet<String>,
    pub relation_shapes: Vec<BlockRelationShape>,
    pub coverage: BlockCoverage,
    pub index_generation: u64,
    pub work_units: usize,
    pub bytes: usize,
}

/// Preflight for the supplied snapshots only. This checks literal grounding,
/// not authorization, current repository revisions or successful publication.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockValidationRequest {
    pub proposal: BlockFormationProposal,
    pub source: MemoryFact,
    pub supports: Vec<BlockFormationSupport>,
}

/// Proof that this input's literal bindings passed Memriva's validator.
/// Formation must still recheck the live snapshots in its atomic commit.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockValidationReceipt {
    pub source_eid: String,
    pub source_revision: FactRevision,
    pub blocks: usize,
    pub relations: usize,
    pub supports: usize,
}
