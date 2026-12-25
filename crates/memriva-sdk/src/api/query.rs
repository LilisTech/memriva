//! Authorized query predicates, with no client-side filtering.
/// 条件查询：按稳定字段过滤记忆，按发生时间取最近一条。
///
/// 全部字段可选；`extra_eq` 精确匹配持久化 `@where` 自定义键值（临时 `extra`
/// 仅作为同进程兼容回退）；`memory_spaces` 非空时
/// 记忆空间必须命中其一。结果按 `occurred_at`（缺省回退 `created_at`）
/// 降序，返回最近一条的 EID。
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct MemoryQuery {
    pub scope: Option<String>,
    pub event_role: Option<String>,
    pub memory_spaces: Vec<String>,
    pub extra_eq: Vec<(String, String)>,
}
