// Memriva 统一错误类型与分层原因码。

use crate::api::TemplateGeneration;
use crate::api::enums::ErrorReason;
use std::fmt;

/// The durable boundary reached by a failed mutation. Generations are MemRCL
/// commit receipts, not index generations or Persistence Driver revisions.
pub use crate::CommitStage;

/// Memriva 统一错误类型，替代全项目的 `Result<T, String>`。
///
/// 通过 `From` trait 实现，`?` 操作符自然传播：
/// - `std::io::Error` 自动转换为 `MemrivaError::Io`
/// - `serde_json::Error` 自动转换为 `MemrivaError::Json`
/// - 手动构造 `NotFound` 表示查询未命中
#[derive(Debug)]
pub enum MemrivaError {
    /// Publication failure keeps its durable outcome separate from its cause.
    /// An uncertain outcome must be recovered, never treated as a failed write.
    Commit {
        stage: CommitStage,
        storage_receipt: Option<crate::api::state::MemoryStateStorageReceipt>,
        source: Box<MemrivaError>,
    },
    /// 文件系统错误（无权限、磁盘满等）
    Io(std::io::Error),
    /// JSON 序列化/反序列化错误
    Json(serde_json::Error),
    /// 条目不存在（查询未命中）
    NotFound(String),
    /// 输入或状态校验失败（非法 emotion 类型、越界置信度等）
    Invalid(String),
    /// 召回在完整结果形成前耗尽 posting 访问预算。
    RecallBudgetExceeded { posting_visits: usize },
    /// 关联切片未能完整选出邻居，独立的关系边预算已耗尽。
    RecallExpansionBudgetExceeded { edge_visits: usize },
    /// 压缩/解压失败
    Compression(String),
    /// 已发布 generation 的字段插件派生失败，需要按 generation 重建。
    Plugin { plugin: String, message: String },
    /// 模板世代高于当前二进制认识的世代（容器已发布、或宿主声明）：
    /// 拒绝写入。按旧语义改写新模板事实是静默数据破坏，必须由认识该世代的
    /// 二进制完成；读取可以降级为只读。
    TemplateGenerationUnsupported {
        generation: TemplateGeneration,
        supported: TemplateGeneration,
    },
}

impl fmt::Display for MemrivaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Commit { stage, source, .. } => match stage {
                CommitStage::BeforeCommit => fmt::Display::fmt(self.root_cause(), f),
                CommitStage::Uncertain => {
                    write!(f, "[{}] commit outcome uncertain: {source}", self.reason())
                }
                CommitStage::Committed { durable_generation } => write!(
                    f,
                    "[{}] committed generation {durable_generation}; subsequent processing failed: {source}",
                    self.reason()
                ),
            },
            Self::Io(error) => write!(f, "[{}] {error}", self.reason()),
            Self::Json(error) => write!(f, "[{}] {error}", self.reason()),
            Self::NotFound(message) | Self::Invalid(message) | Self::Compression(message) => {
                write!(f, "[{}] {message}", self.reason())
            }
            Self::Plugin { plugin, message } => {
                write!(f, "[{}] plugin '{plugin}': {message}", self.reason())
            }
            Self::TemplateGenerationUnsupported {
                generation,
                supported,
            } => {
                write!(
                    f,
                    "[{}] template generation {generation} is ahead of supported generation \
                     {supported}; refusing to write",
                    self.reason()
                )
            }
            Self::RecallBudgetExceeded { posting_visits } => {
                write!(
                    f,
                    "[{}] recall posting budget exhausted after {posting_visits} visits",
                    self.reason()
                )
            }
            Self::RecallExpansionBudgetExceeded { edge_visits } => {
                write!(
                    f,
                    "[{}] recall expansion budget exhausted after {edge_visits} edge visits",
                    self.reason()
                )
            }
        }
    }
}

impl MemrivaError {
    /// 底层错误保存诊断细节；稳定原因码只承担跨语言检索，避免日志文本成为协议。
    pub fn reason(&self) -> ErrorReason {
        match self {
            Self::Commit { stage, .. } => match stage {
                CommitStage::BeforeCommit => self.root_cause().reason(),
                CommitStage::Uncertain => ErrorReason::CommitOutcomeUncertain,
                CommitStage::Committed { .. } => ErrorReason::PostCommitFailed,
            },
            Self::Io(error) => match error.kind() {
                std::io::ErrorKind::NotFound => ErrorReason::FileNotFound,
                std::io::ErrorKind::PermissionDenied => ErrorReason::FileAccessDenied,
                std::io::ErrorKind::AlreadyExists => ErrorReason::FileAlreadyExists,
                std::io::ErrorKind::InvalidData => ErrorReason::FileInvalidData,
                std::io::ErrorKind::Unsupported => ErrorReason::FileUnsupported,
                _ => ErrorReason::FileFailed,
            },
            Self::Json(_) => ErrorReason::JsonParse,
            Self::NotFound(_) => ErrorReason::EntryNotFound,
            Self::Invalid(_) => ErrorReason::InvalidInput,
            Self::RecallBudgetExceeded { .. } => ErrorReason::RecallBudgetExceeded,
            Self::RecallExpansionBudgetExceeded { .. } => ErrorReason::RecallBudgetExceeded,
            Self::Compression(_) => ErrorReason::CompressionFailed,
            Self::Plugin { .. } => ErrorReason::PluginFailed,
            Self::TemplateGenerationUnsupported { .. } => {
                ErrorReason::TemplateGenerationUnsupported
            }
        }
    }

    pub fn code(&self) -> &'static str {
        self.reason().as_str()
    }

    pub fn commit_stage(&self) -> Option<CommitStage> {
        match self {
            Self::Commit { stage, .. } => Some(*stage),
            _ => None,
        }
    }

    /// Attach the outcome at the caller's durable boundary, preserving the cause.
    /// A temporary rewrite can fail after its own commit but before replacing the
    /// live container; the outer stage describes the live operation in that case.
    pub fn with_commit_stage(self, stage: CommitStage) -> Self {
        let storage_receipt = if self.commit_stage() == Some(stage) {
            self.storage_receipt()
        } else {
            None
        };
        Self::Commit {
            storage_receipt,
            stage,
            source: Box::new(self),
        }
    }

    pub fn storage_receipt(&self) -> Option<crate::api::state::MemoryStateStorageReceipt> {
        match self {
            Self::Commit {
                stage: CommitStage::Committed { .. },
                storage_receipt,
                ..
            } => *storage_receipt,
            _ => None,
        }
    }

    pub fn root_cause(&self) -> &Self {
        match self {
            Self::Commit { source, .. } => source.root_cause(),
            _ => self,
        }
    }

    /// 统一的"世代超前"拒绝：容器已发布世代或宿主声明世代高于当前
    /// 二进制支持的世代时使用同一个错误，避免各调用点自拼文本。
    pub fn template_generation_unsupported(generation: TemplateGeneration) -> Self {
        Self::TemplateGenerationUnsupported {
            generation,
            supported: TemplateGeneration::SUPPORTED,
        }
    }
}

impl std::error::Error for MemrivaError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Commit { source, .. } => Some(source.as_ref()),
            Self::Io(error) => Some(error),
            Self::Json(error) => Some(error),
            Self::NotFound(_)
            | Self::Invalid(_)
            | Self::RecallBudgetExceeded { .. }
            | Self::RecallExpansionBudgetExceeded { .. }
            | Self::Compression(_)
            | Self::Plugin { .. }
            | Self::TemplateGenerationUnsupported { .. } => None,
        }
    }
}

impl From<std::io::Error> for MemrivaError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<serde_json::Error> for MemrivaError {
    fn from(e: serde_json::Error) -> Self {
        Self::Json(e)
    }
}
