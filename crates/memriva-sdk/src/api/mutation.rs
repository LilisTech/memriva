//! 宿主记忆 mutation 的稳定输入、结果与通知契约。

pub use crate::CommitStage;
use crate::api::DeletionReceipt;
pub use crate::api::enums::ConsolidationAction;
use crate::api::{LogicalMemory, MemrivaError};

/// A controlled request to govern one new Claim against its current predecessor.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ClaimEvolutionRequest {
    pub request_id: String,
    pub predecessor_eid: String,
    pub candidate: LogicalMemory,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ClaimEvolutionDisposition {
    Superseded,
    Conflict,
    Coexists,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ClaimEvolutionRejection {
    EmptyRequestId,
    SameEid,
    CandidateNotClaim,
    PredecessorNotClaim,
    CandidateNotNew,
    MemorySpaceMismatch,
    ScopeMismatch,
    InactivePredecessor,
    NoTopicOverlap,
    InvalidAuthority,
}

/// Staged result. `durable_generation` retains its existing MemRCL meaning;
/// it is not a Persistence Driver `DurableRevision`.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ClaimEvolutionReceipt {
    Rejected {
        candidate_eid: String,
        predecessor_eid: String,
        reason: ClaimEvolutionRejection,
    },
    Indexed {
        candidate_eid: String,
        predecessor_eid: String,
        disposition: ClaimEvolutionDisposition,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        durable_generation: u64,
        index_generation: u64,
    },
    CommittedNeedsIndexRepair {
        candidate_eid: String,
        predecessor_eid: String,
        disposition: ClaimEvolutionDisposition,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        durable_generation: u64,
        error: NoticeError,
    },
    IndexedNeedsPluginRepair {
        candidate_eid: String,
        predecessor_eid: String,
        disposition: ClaimEvolutionDisposition,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        durable_generation: u64,
        index_generation: u64,
        plugin: String,
        error: NoticeError,
    },
}

/// 保存操作的领域意图。
///
/// 意图只说明宿主为何请求写入；Memriva 仍独占事实校验、持久化和生命周期提交。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MemoryWriteIntent {
    NewFact,
    SemanticRevision,
    StorageRepair,
}

impl MemoryWriteIntent {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NewFact => "new_fact",
            Self::SemanticRevision => "semantic_revision",
            Self::StorageRepair => "storage_repair",
        }
    }
}

/// 本次写入实际使用过的、已提交记忆 EID。
///
/// 此类型使强生命周期命中不能与普通字符串列表混用。Memriva 会在 mutation
/// 期间核验这些 EID 仍然存在。
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct UsedEvidenceEids(Vec<String>);

impl UsedEvidenceEids {
    pub fn new(eids: Vec<String>) -> Self {
        Self(eids)
    }

    pub fn as_slice(&self) -> &[String] {
        &self.0
    }

    pub fn validate(&self) -> Result<(), MemrivaError> {
        if self.0.iter().any(String::is_empty) {
            return Err(MemrivaError::Invalid("used evidence eid must not be empty".into()));
        }
        let mut seen = std::collections::HashSet::with_capacity(self.0.len());
        if self.0.iter().any(|eid| !seen.insert(eid)) {
            return Err(MemrivaError::Invalid("used evidence eids must be unique".into()));
        }
        Ok(())
    }
}

impl From<Vec<String>> for UsedEvidenceEids {
    fn from(eids: Vec<String>) -> Self {
        Self::new(eids)
    }
}

/// 宿主发给 Memriva 的一次记忆操作。
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum MemoryRequest {
    /// Model-selected authority reset. Memriva changes only authority; it does not
    /// infer rejection from feedback text or exclude the memory from recall.
    /// The observed content/authority prevent applying a decision to a changed fact.
    ResetAuthority {
        request_id: String,
        eid: String,
        memory_space: String,
        expected_content: String,
        expected_authority: f64,
    },
    /// 第一阶段的兼容保存入口；不声明强 used-evidence。
    Save {
        request_id: String,
        memories: Vec<LogicalMemory>,
    },
    /// 带写入意图和强 used-evidence 的稳定保存入口。
    SaveWithIntent {
        request_id: String,
        intent: MemoryWriteIntent,
        memories: Vec<LogicalMemory>,
        used_evidence_eids: UsedEvidenceEids,
    },
    Remove {
        request_id: String,
        eid: String,
    },
    /// Rebuild derived indexes from committed runtime facts; never re-import source exports.
    RepairGhostEids {
        request_id: String,
        eids: Vec<String>,
    },
}

/// 一次后台巩固请求：一批已定好的动作，整批构成一个原子 durable change set（ADR-030 D3）。
///
/// 判定不在这里——宿主注入的巩固实现产出动作，Memriva 只负责校验、执行与回执。
/// 巩固有独立入口与独立回执，不挤进 [`MemoryRequest`] / [`MemoryResult`] 这对
/// 通用枚举：往那里加能力会连锁所有消费方的穷尽匹配。
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ConsolidationRequest {
    pub request_id: String,
    pub actions: Vec<ConsolidationAction>,
}

impl MemoryRequest {
    pub fn request_id(&self) -> &str {
        match self {
            Self::ResetAuthority { request_id, .. }
            | Self::Save { request_id, .. }
            | Self::SaveWithIntent { request_id, .. }
            | Self::Remove { request_id, .. }
            | Self::RepairGhostEids { request_id, .. } => request_id,
        }
    }
}

/// 可跨语言、跨宿主转换的稳定错误信息。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct NoticeError {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
    pub code: String,
    pub message: String,
    /// Absent for errors without a durable boundary (for example validation).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_stage: Option<CommitStage>,
    /// Stable cause code, independent of the durable outcome code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause_code: Option<String>,
}

impl From<&MemrivaError> for NoticeError {
    fn from(error: &MemrivaError) -> Self {
        Self {
            storage_receipt: error.storage_receipt(),
            code: error.code().to_owned(),
            message: error.to_string(),
            commit_stage: error.commit_stage(),
            cause_code: error
                .commit_stage()
                .map(|_| error.root_cause().code().to_owned()),
        }
    }
}

/// 已和一次保存 durable commit 一并落盘的生命周期统计回执。
///
/// 只有命中 state 与保存目标位于同一 runtime cluster 时，Memriva 才会调用
/// [`NoticeWriter::write_lifecycle_receipt`]. 回执不承诺跨 cluster 原子性。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LifecycleFlushReceipt {
    pub intent: MemoryWriteIntent,
    pub durable_generation: u64,
    pub eids: Vec<String>,
    pub weak_hits: u64,
    pub strong_hits: u64,
}

/// Memriva 传给宿主的领域事实通知。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MemoryNotice {
    SaveStarted {
        request_id: String,
    },
    Saved {
        request_id: String,
        eids: Vec<String>,
        durable_generation: u64,
        index_generation: u64,
    },
    SavedNeedsIndexRepair {
        request_id: String,
        eids: Vec<String>,
        durable_generation: u64,
        error: NoticeError,
    },
    SavedNeedsPluginRepair {
        request_id: String,
        eids: Vec<String>,
        durable_generation: u64,
        index_generation: u64,
        plugin: String,
        error: NoticeError,
    },
    /// No durable commit is known or possible for this failure.
    SaveFailed {
        request_id: String,
        error: NoticeError,
    },
    /// The command cannot finish normally, but cannot be reported as rolled back.
    /// `error.commit_stage` distinguishes unknown publication from a confirmed
    /// commit. `eid` retains the removal target when this is a delete command.
    MutationInterrupted {
        request_id: String,
        eid: Option<String>,
        error: NoticeError,
    },
    Removed {
        request_id: String,
        eid: String,
        receipt: DeletionReceipt,
    },
    RemovedNeedsIndexRepair {
        request_id: String,
        eid: String,
        receipt: DeletionReceipt,
        durable_generation: u64,
        error: NoticeError,
    },
    RemoveFailed {
        request_id: String,
        eid: String,
        error: NoticeError,
    },
    GhostRepairCompleted {
        request_id: String,
        recovered_eids: Vec<String>,
        removed_eids: Vec<String>,
        source_files: usize,
        index_generation: u64,
    },
    GhostRepairFailed {
        request_id: String,
        eids: Vec<String>,
        error: NoticeError,
    },
}

/// 宿主提供的调用期通知接收端。
///
/// Memriva 不为宿主事件流保存它、不负责把通知转成日志、UI 或网络事件；内部同步设施不属于此端口。
pub trait NoticeWriter {
    fn write(&mut self, notice: MemoryNotice);

    /// 接收同一 durable commit 已持久化的生命周期统计。
    ///
    /// 默认空实现保持既有 `MemoryNotice` 适配器兼容；需要该回执的宿主实现此
    /// 方法，而不是把它伪装成普通保存通知。
    fn write_lifecycle_receipt(&mut self, _receipt: LifecycleFlushReceipt) {}
}

impl<F> NoticeWriter for F
where
    F: FnMut(MemoryNotice),
{
    fn write(&mut self, notice: MemoryNotice) {
        self(notice);
    }
}

/// 不需要通知的宿主可使用的空接收端。
#[derive(Debug, Default, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct NoNotice;

impl NoticeWriter for NoNotice {
    fn write(&mut self, _notice: MemoryNotice) {}
}

/// Ghost EID repair receipt returned after Memriva republishes its runtime index.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct GhostRepairResult {
    pub recovered_eids: Vec<String>,
    /// Requested IDs absent/deleted in the committed runtime, excluded from rebuilt indexes.
    pub removed_eids: Vec<String>,
    /// Retained receipt field; runtime-only repair never changes source files.
    pub source_files: usize,
    pub index_generation: u64,
}

/// 一次后台巩固的结果；按 ADR-030 D4 分阶段回执，不把「已提交、待修复」伪装成失败。
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ConsolidationReceipt {
    /// 提交成功并已发布索引派生。
    Indexed {
        actions: usize,
        affected_eids: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        durable_generation: u64,
        index_generation: u64,
    },
    /// durable 已成立但索引未发布；调用方据此安排修复。
    CommittedNeedsIndexRepair {
        actions: usize,
        affected_eids: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        durable_generation: u64,
        error: NoticeError,
    },
    /// 事实与索引均成立，字段插件派生待修复。
    IndexedNeedsPluginRepair {
        actions: usize,
        affected_eids: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        durable_generation: u64,
        index_generation: u64,
        plugin: String,
        error: NoticeError,
    },
    /// 动作未命中任何记忆：没有 durable 变更，也没有可报告的 generation。
    NoMembers,
}

/// 一次记忆请求的可验证结果。
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MemoryResult {
    Saved {
        eids: Vec<String>,
        durable_generation: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        index_generation: u64,
    },
    SavedNeedsIndexRepair {
        eids: Vec<String>,
        durable_generation: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        error: NoticeError,
    },
    SavedNeedsPluginRepair {
        eids: Vec<String>,
        durable_generation: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_receipt: Option<super::state::MemoryStateStorageReceipt>,
        index_generation: u64,
        plugin: String,
        error: NoticeError,
    },
    Removed {
        eid: String,
        removed: bool,
        receipt: Option<DeletionReceipt>,
    },
    GhostRepairCompleted {
        recovered_eids: Vec<String>,
        removed_eids: Vec<String>,
        source_files: usize,
        index_generation: u64,
    },
}
