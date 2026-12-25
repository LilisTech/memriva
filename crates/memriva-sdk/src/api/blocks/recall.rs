use super::BlockCoverage;
use super::BlockFormationProposal;
use crate::api::recall::{DirectRecallRank, EventTimeDisposition, RecallEvidence, RecallMoment};
use crate::api::relation::{FactRevision, MemoryFact};
use crate::api::source_subject::SourceSubjectRef;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockRoleConstraint {
    pub role: String,
    pub coordinates: Vec<String>,
}

/// A possible source feature inferred from the request. A witness proves only
/// that the source contains this feature; the proposed relevance stays unverified.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockCandidateHint {
    pub role: String,
    pub coordinate: String,
    pub weight: f64,
}

/// Possible relevance of an explicitly identified document-local source author.
/// This cannot prove that the author is the person described in the episode.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockSourceSubjectHint {
    pub subject: SourceSubjectRef,
    pub weight: f64,
}

/// 多个完整的单帧检索目标按 OR 汇集来源，不证明整场问询已经具备完整证据。
/// 同一目标的必要条件不能拆成 OR；一个角色的全部坐标必须属于同一关系中的同一参与者。
/// 同角色跨 constraint 的坐标也必须共同命中同一参与者；空 constraints 以关系名独立检索。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockRelationPattern {
    pub name: String,
    pub constraints: Vec<BlockRoleConstraint>,
    /// No speculative hints is an ordinary exact-query input.
    #[serde(default)]
    pub candidate_hints: Vec<BlockCandidateHint>,
    /// Supplied by an authorized caller after subject resolution, not generated
    /// from the query model's free text or interpreted as a confirmed person.
    #[serde(default)]
    pub source_subject_hints: Vec<BlockSourceSubjectHint>,
    pub unmapped_constraints: Vec<String>,
}

/// Model proposal only. Authorization predicates, time and budgets are supplied
/// separately by the Core and never selected by the model.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockCueProposal {
    pub patterns: Vec<BlockRelationPattern>,
    pub unmapped_constraints: Vec<String>,
}

impl BlockCueProposal {
    pub const MAX_ITEMS: usize = 32;
    pub const MAX_LABEL_CHARS: usize = 160;
    pub const MAX_COORDINATE_CHARS: usize = 512;
    /// Compile a model proposal into disjoint conditions and ranking hints.
    /// A coordinate assigned both levels of certainty can only support a
    /// hypothesis. Preserve its hint, and leave malformed shapes for validation.
    pub fn keep_overlapping_coordinates_as_hints(&mut self) {
        for pattern in &mut self.patterns {
            if pattern.candidate_hints.is_empty()
                || pattern.candidate_hints.len() > Self::MAX_ITEMS
                || pattern.constraints.len() > Self::MAX_ITEMS
            {
                continue;
            }
            let hints = pattern
                .candidate_hints
                .iter()
                .map(|hint| (hint.role.as_str(), hint.coordinate.as_str()))
                .collect::<std::collections::BTreeSet<_>>();
            pattern.constraints.retain_mut(|constraint| {
                if constraint.coordinates.is_empty()
                    || constraint.coordinates.len() > Self::MAX_ITEMS
                {
                    return true;
                }
                constraint.coordinates.retain(|coordinate| {
                    !hints.contains(&(constraint.role.as_str(), coordinate.as_str()))
                });
                !constraint.coordinates.is_empty()
            });
        }
    }
    pub fn schema() -> Value {
        fn text(max: usize) -> Value {
            json!({"type":"string","minLength":1,"maxLength":max})
        }
        fn list(items: Value, min: usize) -> Value {
            json!({"type":"array","minItems":min,"maxItems":BlockCueProposal::MAX_ITEMS,"items":items})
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
        let unknown = list(text(BlockFormationProposal::MAX_QUOTE_CHARS), 0);
        object(json!({
            "patterns":list(object(json!({"name":text(Self::MAX_LABEL_CHARS),
                "constraints":list(object(json!({"role":text(Self::MAX_LABEL_CHARS),"coordinates":list(text(Self::MAX_COORDINATE_CHARS),1)})),0),
                "candidate_hints":list(object(json!({"role":text(Self::MAX_LABEL_CHARS),"coordinate":text(Self::MAX_COORDINATE_CHARS),"weight":{"type":"number","exclusiveMinimum":0,"maximum":1}})),0),
                "unmapped_constraints":unknown})),0),
            "unmapped_constraints":unknown
        }))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockRecallRequest {
    pub memory_spaces: Vec<String>,
    pub scope: Option<String>,
    pub allow_sensitive: bool,
    pub moment: RecallMoment,
    pub patterns: Vec<BlockRelationPattern>,
    pub unmapped_constraints: Vec<String>,
    /// One shared limit across alternatives, discovery, validation, state lookups,
    /// ranking comparisons/shifts and materialization. Units are logical operations,
    /// not every internal cache or filesystem instruction.
    pub max_visits: usize,
    /// Decoded MEMORY entry bytes, including rejected candidates and complete closures.
    pub max_bytes: usize,
    /// Exact top-k distinct sources per layer under the shared source rank policy;
    /// equal priorities use source EID order. Requires complete discovery.
    pub limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockWitness {
    pub constraint_index: usize,
    pub participant_eid: String,
    pub participant_revision: FactRevision,
}

/// A coordinate with or without a same-role, same-frame participant witness.
/// Missing witness means unverified, not a proof that the coordinate is false.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockCandidateCondition {
    pub constraint_index: usize,
    pub coordinate_index: usize,
    pub role: String,
    pub coordinate: String,
    pub witness: Option<BlockWitness>,
}

/// Structural path for a source that does not satisfy the whole query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockCandidatePath {
    /// Original model pattern that found the candidate or seeded its pre-search expansion.
    pub pattern_index: usize,
    pub relation_eid: String,
    pub conditions: Vec<BlockCandidateCondition>,
    pub hints: Vec<BlockCandidateHintEvidence>,
    /// Explicit request hints or committed same-document subject evidence from pre-search expansion.
    #[serde(default)]
    pub source_subject_hints: Vec<BlockSourceSubjectHintEvidence>,
    pub rank: BlockCandidateRank,
    pub unmapped_constraints: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockSourceSubjectHintEvidence {
    pub subject: SourceSubjectRef,
    pub weight: f64,
    pub source_revision: Option<FactRevision>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockCandidateHintEvidence {
    pub hint_index: usize,
    pub role: String,
    pub coordinate: String,
    pub weight: f64,
    pub witness: Option<BlockHintWitness>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockHintWitness {
    pub participant_eid: String,
    pub participant_revision: FactRevision,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockCandidateRank {
    pub verified_relevance: f64,
    pub hypothesis_relevance: f64,
    pub request_relevance: f64,
    pub source: DirectRecallRank<String>,
    pub total: f64,
}

/// A complete structural match with the whole original Episode at its exact revision.
/// This proves recorded bindings, not that model-selected roles are semantically true.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockRecallMatch {
    pub pattern_index: usize,
    pub relation_eid: String,
    pub source: MemoryFact,
    /// 仅按关系名检索时为空；relation_eid、精确来源及完整形成闭包仍共同证明命中。
    pub witnesses: Vec<BlockWitness>,
    /// Memriva's conflict policy is evaluated against the same committed snapshot,
    /// including active counterparts outside the matching cue's candidates.
    pub is_conflict: bool,
    pub event_time: Option<EventTimeDisposition>,
}

/// An authorized source with a verified formation closure, but an incomplete cue.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockRecallCandidate {
    pub source: MemoryFact,
    pub path: BlockCandidatePath,
    pub is_conflict: bool,
    pub event_time: Option<EventTimeDisposition>,
}

impl BlockRecallCandidate {
    pub fn into_evidence(self) -> (RecallEvidence<String>, BlockCandidatePath) {
        let evidence = BlockRecallMatch {
            pattern_index: self.path.pattern_index,
            relation_eid: self.path.relation_eid.clone(),
            source: self.source,
            witnesses: Vec::new(),
            is_conflict: self.is_conflict,
            event_time: self.event_time,
        }
        .into_evidence();
        (evidence, self.path)
    }
}

impl BlockRecallMatch {
    /// Consume a qualified match without copying its original Episode. Complete
    /// block closure checks already excluded expired, superseded, out-of-scope
    /// and orphaned sources; conflict and event time remain independent signals.
    pub fn into_evidence(self) -> RecallEvidence<String> {
        RecallEvidence {
            authority: self.source.memory.effective_authority() as f32,
            memory: self.source.memory,
            is_stale: false,
            is_superseded: false,
            is_scoped_out: false,
            is_conflict: self.is_conflict,
            is_invalid: false,
            direct_rank: None,
            related: None,
            event_time: self.event_time,
        }
    }
}

#[must_use]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockRecallResult {
    pub matches: Vec<BlockRecallMatch>,
    /// Separate from complete matches; each layer has at most the request limit.
    pub candidates: Vec<BlockRecallCandidate>,
    /// Complete formation closures for the returned matches, including provenance.
    pub facts: Vec<MemoryFact>,
    /// Preserved caller limitations; no fallback turns these into complete matches.
    pub unmapped_constraints: Vec<String>,
    pub coverage: BlockCoverage,
    pub index_generation: u64,
    pub work_units: usize,
    pub bytes: usize,
}
