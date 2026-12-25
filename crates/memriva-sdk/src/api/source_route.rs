use crate::api::MemrivaError;
use uuid::Uuid;

/// 路由记忆的默认空间键前缀。
const GROUP_PREFIX: &str = "grp-";

/// `evidence_producer` 里实体名与实体编号的分隔符。
const PRODUCER_SEPARATOR: char = '@';

/// 记忆来源的实体归属路由标识。
///
/// 由调用方提供的分组与实体信息确定标准归属字段，供提供方做来源区分与隔离。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceRoute {
    group_id: Uuid,
    entity_name: String,
    entity_id: Uuid,
}

impl SourceRoute {
    pub fn new(
        group_id: Uuid,
        entity_name: impl Into<String>,
        entity_id: Uuid,
    ) -> Result<Self, MemrivaError> {
        let entity_name = entity_name.into();
        if !is_safe_segment(&entity_name) {
            return Err(MemrivaError::Invalid(
                "source route entity name is not a safe filesystem segment".into(),
            ));
        }
        Ok(Self {
            group_id,
            entity_name,
            entity_id,
        })
    }

    pub fn group_id(&self) -> Uuid {
        self.group_id
    }

    pub fn entity_name(&self) -> &str {
        &self.entity_name
    }

    pub fn entity_id(&self) -> Uuid {
        self.entity_id
    }

    pub fn source_prefix(&self) -> String {
        format!("{GROUP_PREFIX}{}/{}@{}", self.group_id, self.entity_name, self.entity_id)
    }

    /// 从通用字段推路由。
    ///
    /// 两个条件同时成立才算有路由：`memory_space` 是 `grp-{group_id}`，
    /// 且 `evidence_producer` 是 `{entity_name}@{entity_id}`。
    ///
    /// 派生事实没有 `evidence_producer`——它本来就没有实体归属——返回 `None`，
    /// 调用方退回按 `memory_space` 平铺。实体名不是安全文件名段时同样返回 `None`：
    /// fail closed，绝不拿一段不安全的字符串去拼路径。
    pub fn from_identity(
        memory_space: Option<&str>,
        evidence_producer: Option<&str>,
    ) -> Option<Self> {
        let group_id = Uuid::parse_str(memory_space?.strip_prefix(GROUP_PREFIX)?).ok()?;
        let (entity_name, entity_id) = evidence_producer?.rsplit_once(PRODUCER_SEPARATOR)?;
        let entity_id = Uuid::parse_str(entity_id).ok()?;
        Self::new(group_id, entity_name, entity_id).ok()
    }
}

fn is_safe_segment(value: &str) -> bool {
    !value.is_empty()
        && !matches!(value, "." | "..")
        && value
            .chars()
            .all(|character| !character.is_control() && !"\\/:*?\"<>|".contains(character))
}
