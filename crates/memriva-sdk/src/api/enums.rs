//! 枚举统一管理。
//!
//! 跨模块共享且具有稳定外部含义的枚举集中在此，模块私有协议状态仍由所属模块维护。
//! 生命周期与巩固枚举已冻结为内部领域 boundary，待生命周期引擎恢复后再接入。
#![allow(dead_code)]

// 人与机器共享同一张错误码表；路径层级只用于检索，不复制成类型层级。
#[must_use]
#[derive(Clone, Copy, Hash, Eq, PartialEq, Debug)]
pub enum ErrorReason {
    JsonParse,
    FileNotFound,
    FileAccessDenied,
    FileAlreadyExists,
    FileInvalidData,
    FileUnsupported,
    FileFailed,
    EntryNotFound,
    InvalidInput,
    RecallBudgetExceeded,
    CompressionFailed,
    PluginFailed,
    TemplateGenerationUnsupported,
    CommitOutcomeUncertain,
    PostCommitFailed,
}

impl ErrorReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::JsonParse => "error/json.parse",
            Self::FileNotFound => "error/file.not_found",
            Self::FileAccessDenied => "error/file.access_denied",
            Self::FileAlreadyExists => "error/file.already_exists",
            Self::FileInvalidData => "error/file.invalid_data",
            Self::FileUnsupported => "error/file.unsupported",
            Self::FileFailed => "error/file.failed",
            Self::EntryNotFound => "error/entry.not_found",
            Self::InvalidInput => "error/invalid.input",
            Self::RecallBudgetExceeded => "error/recall.budget_exceeded",
            Self::CompressionFailed => "error/compression.failed",
            Self::PluginFailed => "error/plugin.failed",
            Self::TemplateGenerationUnsupported => "error/template.generation_unsupported",
            Self::CommitOutcomeUncertain => "error/commit.outcome_uncertain",
            Self::PostCommitFailed => "error/commit.post_commit_failed",
        }
    }
}

impl std::fmt::Display for ErrorReason {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Tier {
    Hot,
    Warm,
    Cold,
    Permanent,
}

/// 后台巩固插件产生的稳定动作协议。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ConsolidationAction {
    /// 坐标标识归并：把 `from` 这些标识并进 `into`，不删除任何记忆。
    ///
    /// 房间（`room:`）是第一种用法：命中的记忆改挂目标房间，原先的标识不再保留。
    /// 与 [`ConsolidationAction::Dedup`] 的区别是它不动记忆条目的存亡。
    Merge {
        from: Vec<String>,
        into: String,
    },
    Dedup {
        removed: Vec<String>,
        kept: String,
    },
    Rerank {
        eid: String,
        new_importance: f64,
    },
    Promote {
        eid: String,
        to: String,
    },
    Demote {
        eid: String,
        to: String,
    },
    Delete {
        eid: String,
    },
}

/// 持久化提交成功后发布的运行时事实。
#[derive(Debug, Clone)]
#[allow(dead_code)] // 冻结边界：ADR-026 Phase 1（分层装载与 hit 排空接口面，挂起至 IO 预算工作重启）
pub enum LifecycleEvent {
    Created {
        eid: String,
        at: u64,
    },
    Hit {
        eid: String,
        at: u64,
    },
    Decayed {
        eid: String,
        at: u64,
        new_heat: f64,
    },
    Promoted {
        eid: String,
        from: String,
        to: String,
        at: u64,
    },
    Demoted {
        eid: String,
        from: String,
        to: String,
        at: u64,
    },
    Archived {
        eid: String,
        at: u64,
    },
    Deleted {
        eid: String,
        at: u64,
    },
    Consolidated(ConsolidationAction),
}

/// 召回候选的预期访问延迟等级。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LatencyClass {
    Fast,
    Medium,
    Slow,
}

impl LatencyClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fast => "fast",
            Self::Medium => "medium",
            Self::Slow => "slow",
        }
    }
}
