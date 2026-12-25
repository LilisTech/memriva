// 模板世代号：宿主为整包记忆事实声明的写入模板版本。
//
// - 由宿主在写入时声明，提供方不推断、不代造。
// - 提供方只比对当前支持的世代范围，无法兼容时拒绝写入并返回 [`TemplateDisposition::NeedsHostMigration`]，
//   迁移内容由宿主自行处理。

use std::fmt;

/// 事实模板世代号：单调递增，只由宿主声明抬升。
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct TemplateGeneration(u32);

impl TemplateGeneration {
    /// 首个世代：含宿主逐条标记的历史模板所在世代，也是未声明时的默认值。
    /// 未声明的容器因此被标成待宿主迁移，而不是被 Memriva 冒充成新模板。
    pub const INITIAL: Self = Self(1);

    /// 当前二进制认识的最高世代。高于它的容器只读：旧二进制按旧语义改写新模板数据
    /// 是静默数据破坏，必须由认识该世代的二进制完成。
    pub const SUPPORTED: Self = Self(2);

    pub const fn from_raw(raw: u32) -> Self {
        Self(raw)
    }

    pub const fn raw(self) -> u32 {
        self.0
    }

    /// 相对当前二进制支持世代的位置，唯一比较权威。
    pub const fn disposition(self) -> TemplateDisposition {
        if self.0 > Self::SUPPORTED.0 {
            TemplateDisposition::AheadOfSupported
        } else if self.0 < Self::SUPPORTED.0 {
            TemplateDisposition::NeedsHostMigration
        } else {
            TemplateDisposition::Current
        }
    }
}

impl fmt::Display for TemplateGeneration {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// 容器（或宿主声明）世代相对当前二进制的位置。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemplateDisposition {
    /// 与当前二进制世代一致：正常读写。
    Current,
    /// 低于当前二进制世代：待宿主迁移。Memriva 只标记，不改语义。
    NeedsHostMigration,
    /// 高于当前二进制世代：只读；任何写入必须被拒绝。
    AheadOfSupported,
}

impl TemplateDisposition {
    /// 该位置是否允许写入。AheadOfSupported 一律拒绝——宁可失败，不可按旧语义解释。
    pub const fn allows_write(self) -> bool {
        matches!(self, Self::Current | Self::NeedsHostMigration)
    }
}
