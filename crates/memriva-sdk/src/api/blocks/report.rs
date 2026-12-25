use super::{BlockFormationProposal, BlockSpan};
use crate::api::MemrivaError;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockUnresolvedSpan {
    pub span: BlockSpan,
    pub reason: String,
}

/// What the producer reports about this source. Even an empty unresolved list
/// does not certify that every meaningful assertion has been extracted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BlockFormationAssessment {
    Structured {
        unresolved: Vec<BlockUnresolvedSpan>,
    },
    Unresolved {
        spans: Vec<BlockUnresolvedSpan>,
    },
    NoIndependentAssertion {
        evidence: BlockUnresolvedSpan,
    },
}

impl BlockFormationAssessment {
    pub fn unresolved_spans(&self) -> &[BlockUnresolvedSpan] {
        match self {
            Self::Structured { unresolved } => unresolved,
            Self::Unresolved { spans } => spans,
            Self::NoIndependentAssertion { .. } => &[],
        }
    }
    pub fn evidence_spans(&self) -> &[BlockUnresolvedSpan] {
        match self {
            Self::NoIndependentAssertion { evidence } => std::slice::from_ref(evidence),
            _ => self.unresolved_spans(),
        }
    }
    pub fn validate(&self, blocks: usize, relations: usize) -> Result<(), MemrivaError> {
        let structured = blocks != 0 || relations != 0;
        let consistent = match self {
            Self::Structured { .. } => structured,
            Self::Unresolved { spans } => !structured && !spans.is_empty(),
            Self::NoIndependentAssertion { .. } => !structured,
        };
        let spans = self.evidence_spans();
        if !consistent
            || blocks > BlockFormationProposal::MAX_ITEMS
            || relations > BlockFormationProposal::MAX_ITEMS
            || spans.len() > BlockFormationProposal::MAX_ITEMS
        {
            return Err(MemrivaError::Invalid(
                "block formation assessment differs from its structure".into(),
            ));
        }
        if spans.iter().any(|entry| {
            entry.reason.trim().is_empty()
                || entry.reason.chars().count() > BlockFormationProposal::MAX_QUOTE_CHARS
                || entry.span.quote.is_empty()
                || entry.span.quote.chars().count() > BlockFormationProposal::MAX_QUOTE_CHARS
                || entry.span.occurrence == 0
                || entry.span.occurrence > BlockFormationProposal::MAX_QUOTE_CHARS
        }) {
            return Err(MemrivaError::Invalid(
                "block formation assessment evidence has invalid spans or reasons".into(),
            ));
        }
        Ok(())
    }
    pub fn schema() -> Value {
        fn object(properties: Value) -> Value {
            let required = properties
                .as_object()
                .expect("schema properties")
                .keys()
                .cloned()
                .collect::<Vec<_>>();
            json!({"type":"object","properties":properties,"required":required,"additionalProperties":false})
        }
        let text = json!({"type":"string","minLength":1,"maxLength":BlockFormationProposal::MAX_QUOTE_CHARS});
        let evidence = object(
            json!({"span":object(json!({"quote":text,"occurrence":{"type":"integer","minimum":1,"maximum":BlockFormationProposal::MAX_QUOTE_CHARS}})),"reason":text}),
        );
        let list = |min| json!({"type":"array","minItems":min,"maxItems":BlockFormationProposal::MAX_ITEMS,"items":evidence});
        json!({"anyOf":[
            object(json!({"kind":{"type":"string","enum":["structured"]},"unresolved":list(0)})),
            object(json!({"kind":{"type":"string","enum":["unresolved"]},"spans":list(1)})),
            object(json!({"kind":{"type":"string","enum":["no_independent_assertion"]},"evidence":evidence}))
        ]})
    }
}

/// Counts are computed by Memriva from the committed proposal, not chosen by a model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlockFormationReport {
    pub assessment: BlockFormationAssessment,
    pub block_count: usize,
    pub relation_count: usize,
}

/// Observed reporting coverage; legacy coverage without this field stays unknown.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockFormationReportCoverage {
    pub reported_sources: usize,
    pub unreported_sources: usize,
    pub sources_with_unresolved_spans: usize,
    pub fully_unresolved_sources: usize,
    pub no_independent_assertion_sources: usize,
    pub unresolved_spans: usize,
    pub reported_blocks: usize,
    pub reported_relations: usize,
}

impl BlockFormationReportCoverage {
    pub fn observe(&mut self, report: Option<&BlockFormationReport>) {
        let Some(report) = report else {
            self.unreported_sources += 1;
            return;
        };
        self.reported_sources += 1;
        self.reported_blocks += report.block_count;
        self.reported_relations += report.relation_count;
        let unresolved = report.assessment.unresolved_spans().len();
        self.unresolved_spans += unresolved;
        self.sources_with_unresolved_spans += usize::from(unresolved != 0);
        self.fully_unresolved_sources +=
            usize::from(matches!(&report.assessment, BlockFormationAssessment::Unresolved { .. }));
        self.no_independent_assertion_sources += usize::from(matches!(
            &report.assessment,
            BlockFormationAssessment::NoIndependentAssertion { .. }
        ));
    }
}
