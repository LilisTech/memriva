//! 格式无关的统一记忆模型。

use crate::api::MemrivaError;
use crate::api::{coordinate::ROOM_PREFIX, room_key};
use std::collections::{BTreeMap, HashMap};

/// Memriva 策略特殊对待的 memory_type 词表；类型名由 MemLang source 带入，
/// 这里只冻结 Memriva 侧判定的拼法，调用点不得再写字面量。
pub const MEMORY_TYPE_CLAIM: &str = "claim";
pub const MEMORY_TYPE_TEMPORARY: &str = "temporary";
pub const MEMORY_TYPE_EPISODIC: &str = "episodic";
pub const DEFAULT_AUTHORITY: f64 = 0.2;

/// Validated valence-arousal-dominance coordinates for one emotional state.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "RawVadVector", into = "RawVadVector")]
pub struct VadVector {
    valence: f64,
    arousal: f64,
    dominance: f64,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct RawVadVector {
    valence: f64,
    arousal: f64,
    dominance: f64,
}

impl VadVector {
    pub fn new(valence: f64, arousal: f64, dominance: f64) -> Result<Self, MemrivaError> {
        validate_vad_component("valence", valence)?;
        validate_vad_component("arousal", arousal)?;
        validate_vad_component("dominance", dominance)?;
        Ok(Self {
            valence,
            arousal,
            dominance,
        })
    }

    pub const fn valence(self) -> f64 {
        self.valence
    }

    pub const fn arousal(self) -> f64 {
        self.arousal
    }

    pub const fn dominance(self) -> f64 {
        self.dominance
    }
}

impl TryFrom<RawVadVector> for VadVector {
    type Error = MemrivaError;

    fn try_from(value: RawVadVector) -> Result<Self, Self::Error> {
        Self::new(value.valence, value.arousal, value.dominance)
    }
}

impl From<VadVector> for RawVadVector {
    fn from(value: VadVector) -> Self {
        Self {
            valence: value.valence,
            arousal: value.arousal,
            dominance: value.dominance,
        }
    }
}

/// A validated VAD vector plus its independent salience.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "RawEmotionState", into = "RawEmotionState")]
pub struct EmotionState {
    vector: VadVector,
    salience: f64,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct RawEmotionState {
    vector: VadVector,
    salience: f64,
}

impl EmotionState {
    pub fn new(vector: VadVector, salience: f64) -> Result<Self, MemrivaError> {
        if !salience.is_finite() || !(0.0..=1.0).contains(&salience) {
            return Err(MemrivaError::Invalid(
                "emotion salience must be finite and between 0 and 1".into(),
            ));
        }
        Ok(Self { vector, salience })
    }

    pub fn from_components(
        valence: f64,
        arousal: f64,
        dominance: f64,
        salience: f64,
    ) -> Result<Self, MemrivaError> {
        Self::new(VadVector::new(valence, arousal, dominance)?, salience)
    }

    pub const fn vector(self) -> VadVector {
        self.vector
    }

    pub const fn salience(self) -> f64 {
        self.salience
    }
}

impl TryFrom<RawEmotionState> for EmotionState {
    type Error = MemrivaError;

    fn try_from(value: RawEmotionState) -> Result<Self, Self::Error> {
        Self::new(value.vector, value.salience)
    }
}

impl From<EmotionState> for RawEmotionState {
    fn from(value: EmotionState) -> Self {
        Self {
            vector: value.vector,
            salience: value.salience,
        }
    }
}

fn validate_vad_component(name: &str, value: f64) -> Result<(), MemrivaError> {
    if !value.is_finite() || !(-1.0..=1.0).contains(&value) {
        return Err(MemrivaError::Invalid(format!(
            "emotion {name} must be finite and between -1 and 1"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Tie {
    pub relation: String,
    pub target_eid: String,
    #[serde(default = "default_tie_weight")]
    pub weight: f32,
}

fn default_tie_weight() -> f32 {
    1.0
}

impl Tie {
    /// MemLang 标准关系全集。Memriva 的通用输入白名单与 policy 对齐（ADR-024 D1），
    /// 不再小于 MemLang 标准集；custom 关系经实例的 vocabulary declaration 声明后同样放行。
    pub const RELATION_KINDS: [&str; 13] = crate::api::relation::STANDARD_RELATIONS;
}

/// Raw evidence injected by a field plugin. Memriva preserves its structure but
/// assigns no validation, index, ranking, or lifecycle semantics to its fields.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExtensionBlock {
    pub section: String,
    pub name: Option<String>,
    pub fields: Vec<ExtensionField>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExtensionField {
    pub key: String,
    pub value: ExtensionValue,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ExtensionValue {
    Atom(String),
    Block(Vec<ExtensionField>),
}

/// 摘要的表示类型。提供方原样透传类型与内容，消费端据此决定如何使用摘要。
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub enum SummaryType {
    Text,
}

impl SummaryType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Text => "text",
        }
    }

    pub fn from_key(key: &str) -> Option<Self> {
        match key {
            "text" => Some(Self::Text),
            _ => None,
        }
    }
}

/// 同一 EID 的一条摘要投影：`summary_type` 决定 `content` 如何解释。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Summary {
    pub summary_type: SummaryType,
    pub content: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct LogicalMemory {
    pub eid: String,
    pub content: String,
    /// 同一事实的可演化摘要列表；`content` 始终是正文权威。
    /// 空集合表示尚未生成或暂不可用；摘要不能替代正文参与裁决。
    pub summaries: Vec<Summary>,
    pub memory_type: Option<String>,
    pub importance: Option<f64>,
    pub confidence: Option<f64>,
    pub source_label: Option<String>,
    /// 来源归属标记 `owner`（与 `memory_space` 分开保留）。
    pub owner: Option<String>,
    /// 来源发言者标记（与 `evidence_producer` 分开保留）。
    pub speaker: Option<String>,
    pub memory_space: Option<String>,
    pub evidence_producer: Option<String>,
    pub event_role: Option<String>,
    #[serde(default)]
    pub emotions: BTreeMap<String, f64>,
    #[serde(default)]
    pub emotion_state: Option<EmotionState>,
    pub scope: Option<String>,
    /// 来源提供的状态标记；提供方不为其附加生命周期语义。
    pub state: Option<String>,
    /// 来源提供的用途标记；提供方不为其附加生命周期语义。
    pub purpose: Option<String>,
    /// 来源字符串形式的权威度标记（与数值权威度字段区分）。
    pub where_authority: Option<String>,
    /// 来源附带的所有自定义字段集合。
    #[serde(default)]
    pub where_custom: BTreeMap<String, String>,
    /// Plugin-owned raw source fields, preserved independent of Memriva algorithms.
    #[serde(default)]
    pub extensions: Vec<ExtensionBlock>,
    pub tags: Vec<String>,
    pub coords: Vec<(String, f64)>,
    pub ties: Vec<Tie>,
    #[serde(default)]
    pub relation: Option<crate::api::Relation>,
    /// 记录创建时间戳；与事实发生时间 `occurred_at` 相互独立，
    /// 读侧需要时间轴时按 `occurred_at.or(created_at)` 取值。
    pub created_at: Option<u64>,
    pub occurred_at: Option<u64>,
    pub observed_at: Option<u64>,
    /// 事实内容的最近语义修订时间戳。
    pub updated_at: Option<u64>,
    pub valid_from: Option<u64>,
    pub valid_until: Option<u64>,
    pub supersedes: Vec<String>,
    pub conflicts_with: Vec<String>,
    pub authority: Option<f64>,
    pub sensitive: bool,
    pub deleted: bool,
    pub extra: HashMap<String, String>,
}

impl LogicalMemory {
    pub fn minimal(eid: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            eid: eid.into(),
            content: content.into(),
            summaries: Vec::new(),
            memory_type: None,
            importance: None,
            confidence: None,
            source_label: None,
            owner: None,
            speaker: None,
            memory_space: None,
            evidence_producer: None,
            event_role: None,
            emotions: BTreeMap::new(),
            emotion_state: None,
            scope: None,
            state: None,
            purpose: None,
            where_authority: None,
            where_custom: BTreeMap::new(),
            extensions: Vec::new(),
            tags: Vec::new(),
            coords: Vec::new(),
            ties: Vec::new(),
            relation: None,
            created_at: None,
            occurred_at: None,
            observed_at: None,
            updated_at: None,
            valid_from: None,
            valid_until: None,
            supersedes: Vec::new(),
            conflicts_with: Vec::new(),
            authority: None,
            sensitive: false,
            deleted: false,
            extra: HashMap::new(),
        }
    }

    /// Assign the source room through the core-owned coordinate namespace.
    pub fn set_room(&mut self, room: &str) {
        self.coords
            .retain(|(coordinate, _)| !coordinate.starts_with(ROOM_PREFIX));
        self.coords.push((room_key(room), 1.0));
    }

    pub fn from_input(mut input: serde_json::Value) -> Result<Self, MemrivaError> {
        let object = input
            .as_object_mut()
            .ok_or_else(|| MemrivaError::Invalid("memory input must be an object".into()))?;
        let content = object
            .get("content")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| MemrivaError::Invalid("memory.content must be a string".into()))?
            .to_owned();
        let eid = match object.get("eid") {
            Some(serde_json::Value::String(eid)) => eid.clone(),
            Some(_) => return Err(MemrivaError::Invalid("memory.eid must be a string".into())),
            None => uuid::Uuid::new_v4().to_string(),
        };
        object.insert("eid".into(), eid.clone().into());

        // 输入默认值属于统一记忆模型；FFI 只转换容器，不能为不同语言维护第二套 schema。
        let mut complete = serde_json::to_value(Self::minimal(eid, content))?;
        complete
            .as_object_mut()
            .expect("LogicalMemory serializes as an object")
            .append(object);
        serde_json::from_value(complete).map_err(MemrivaError::from)
    }

    pub fn effective_authority(&self) -> f64 {
        self.authority.unwrap_or(DEFAULT_AUTHORITY)
    }

    /// ADR-031 forbids automatic permanence. Kept for existing callers; only an
    /// explicit audited retention mutation can request the Permanent tier.
    pub fn should_auto_permanent(&self) -> bool {
        false
    }
}
