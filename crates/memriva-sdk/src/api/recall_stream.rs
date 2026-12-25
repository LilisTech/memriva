use super::MemrivaError;
/// Consumers choose observations explicitly. Progress-only consumers need not
/// materialize intermediate heap members which cannot become their evidence.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RecallStreamDelivery {
    ProgressOnly,
    Candidates,
}

/// Resource limits for incremental recall, independent of final result count.
/// Entry bytes count decoded MEMORY payloads, including subsequently rejected
/// candidates. They do not bound index recovery, transport bytes, or total RSS.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecallStreamLimits {
    pub step_visits: usize,
    pub batch_memories: usize,
    pub batch_bytes: usize,
    pub max_body_bytes: usize,
    pub max_posting_visits: usize,
    pub max_candidates: usize,
}

impl Default for RecallStreamLimits {
    fn default() -> Self {
        Self {
            step_visits: 256,
            batch_memories: 8,
            batch_bytes: 1_048_576,
            max_body_bytes: 16 * 1_048_576,
            max_posting_visits: 100_000,
            max_candidates: 512,
        }
    }
}

impl RecallStreamLimits {
    pub fn validate(&self) -> Result<(), MemrivaError> {
        if self.step_visits == 0
            || self.batch_memories == 0
            || self.batch_bytes == 0
            || self.max_body_bytes == 0
            || self.max_posting_visits == 0
            || self.max_candidates == 0
        {
            return Err(MemrivaError::Invalid("recall stream limits must be nonzero".into()));
        }
        Ok(())
    }
}
