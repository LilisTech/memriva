//! Typed source-local participant provenance. Core allocates and authorizes it;
//! Memriva only checks the recorded values and never merges identities by name.
use crate::api::{LogicalMemory, MemrivaError};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const SOURCE_DOCUMENT_ID_FIELD: &str = "source_document_id";
pub const TEMPORARY_SOURCE_SUBJECT_ID_FIELD: &str = "source_temporary_subject_id";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SourceDocumentId(pub Uuid);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TemporarySourceSubjectId(pub Uuid);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceSubjectRef {
    pub document_id: SourceDocumentId,
    pub subject_id: TemporarySourceSubjectId,
}

/// Decode provenance from the committed source, never from a model proposal or
/// an import receipt. A document with no bound subject remains unbound.
pub fn source_subject(memory: &LogicalMemory) -> Result<Option<SourceSubjectRef>, MemrivaError> {
    let document = memory.where_custom.get(SOURCE_DOCUMENT_ID_FIELD);
    let subject = memory.where_custom.get(TEMPORARY_SOURCE_SUBJECT_ID_FIELD);
    let parse = |value: &str| {
        Uuid::parse_str(value)
            .ok()
            .filter(|id| !id.is_nil())
            .ok_or_else(|| MemrivaError::Invalid("invalid source subject provenance".into()))
    };
    let document = document.map(|value| parse(value)).transpose()?;
    let subject = subject.map(|value| parse(value)).transpose()?;
    match (document, subject) {
        (None, None) | (Some(_), None) => Ok(None),
        (Some(document_id), Some(subject_id)) if document_id != subject_id => {
            Ok(Some(SourceSubjectRef {
                document_id: SourceDocumentId(document_id),
                subject_id: TemporarySourceSubjectId(subject_id),
            }))
        }
        _ => Err(MemrivaError::Invalid("source subject lacks a distinct document binding".into())),
    }
}
