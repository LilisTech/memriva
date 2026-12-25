//! Recall inputs and result evidence. No selection, ranking or filtering implementation.
use super::{EmotionState, LogicalMemory};
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};
/// 消费方默认关联上限；Memriva 拒绝大于该值的 `related_limit`。
pub const CONSUMER_RELATED_LIMIT: u8 = 2;

/// Memriva recall 输入中的一个具名 topic 与查询权重。
///
/// 权重范围在 Memriva recall 前校验；调用方不能再以裸 `(String, f64)` 跨 API 边界
/// 表示该领域判定。
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RecallTopic {
    pub name: String,
    pub weight: f64,
}

impl RecallTopic {
    pub fn new(name: impl Into<String>, weight: f64) -> Self {
        Self {
            name: name.into(),
            weight,
        }
    }

    pub fn unit(name: impl Into<String>) -> Self {
        Self::new(name, 1.0)
    }
}

/// Deterministic wall-clock moment used for one complete recall operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RecallMoment(u64);

impl RecallMoment {
    pub const fn from_unix_seconds(unix_seconds: u64) -> Self {
        Self(unix_seconds)
    }

    pub const fn unix_seconds(self) -> u64 {
        self.0
    }

    pub fn now() -> Self {
        Self(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        )
    }
}

/// Current-turn emotion evidence. Trace labels remain available to explicit legacy APIs;
/// only the validated VAD state participates in the unified direct rank.
#[derive(Debug, Clone, Copy)]
pub struct RecallEmotionProbe<'a> {
    trace: &'a BTreeMap<String, f64>,
    state: Option<&'a EmotionState>,
}

impl<'a> RecallEmotionProbe<'a> {
    pub const fn new(trace: &'a BTreeMap<String, f64>, state: Option<&'a EmotionState>) -> Self {
        Self { trace, state }
    }

    pub const fn trace_only(trace: &'a BTreeMap<String, f64>) -> Self {
        Self { trace, state: None }
    }

    pub const fn trace(self) -> &'a BTreeMap<String, f64> {
        self.trace
    }

    pub const fn state(self) -> Option<&'a EmotionState> {
        self.state
    }
}

/// 一体式召回查询：输入全部借用，由 Memriva 独占命中判定与关联选择。
#[derive(Debug)]
pub struct RecallQuery<'a> {
    scope: &'a str,
    memory_spaces: &'a [String],
    keywords: &'a [String],
    topic_weights: Option<&'a [RecallTopic]>,
    emotion_probe: RecallEmotionProbe<'a>,
    moment: RecallMoment,
    limit: u32,
    related_limit: u8,
    allow_sensitive: bool,
}

impl<'a> RecallQuery<'a> {
    /// 兼容入口：unit-weight topics、trace-only probe 与调用时系统时刻。
    pub fn new(
        scope: &'a str,
        memory_spaces: &'a [String],
        keywords: &'a [String],
        emotions: &'a BTreeMap<String, f64>,
        limit: u32,
    ) -> Self {
        Self {
            scope,
            memory_spaces,
            keywords,
            topic_weights: None,
            emotion_probe: RecallEmotionProbe::trace_only(emotions),
            moment: RecallMoment::now(),
            limit,
            related_limit: CONSUMER_RELATED_LIMIT,
            allow_sensitive: false,
        }
    }

    /// 兼容入口：weighted topics、trace-only probe 与调用时系统时刻。
    pub fn with_weighted_topics(
        scope: &'a str,
        memory_spaces: &'a [String],
        topic_weights: &'a [RecallTopic],
        emotions: &'a BTreeMap<String, f64>,
        limit: u32,
    ) -> Self {
        Self::with_weighted_topics_at(
            scope,
            memory_spaces,
            topic_weights,
            RecallMoment::now(),
            RecallEmotionProbe::trace_only(emotions),
            limit,
        )
    }

    /// Production weighted path with one turn-wide moment and complete emotion probe.
    pub fn with_weighted_topics_at(
        scope: &'a str,
        memory_spaces: &'a [String],
        topic_weights: &'a [RecallTopic],
        moment: RecallMoment,
        emotion_probe: RecallEmotionProbe<'a>,
        limit: u32,
    ) -> Self {
        Self {
            scope,
            memory_spaces,
            keywords: &[],
            topic_weights: Some(topic_weights),
            emotion_probe,
            moment,
            limit,
            related_limit: CONSUMER_RELATED_LIMIT,
            allow_sensitive: false,
        }
    }

    pub const fn with_related_limit(mut self, related_limit: u8) -> Self {
        self.related_limit = related_limit;
        self
    }

    pub const fn with_sensitive(mut self, allow_sensitive: bool) -> Self {
        self.allow_sensitive = allow_sensitive;
        self
    }

    pub const fn with_moment(mut self, moment: RecallMoment) -> Self {
        self.moment = moment;
        self
    }

    pub const fn with_emotion_probe(mut self, emotion_probe: RecallEmotionProbe<'a>) -> Self {
        self.emotion_probe = emotion_probe;
        self
    }

    pub const fn scope(&self) -> &'a str {
        self.scope
    }

    pub const fn memory_spaces(&self) -> &'a [String] {
        self.memory_spaces
    }

    pub const fn keywords(&self) -> &'a [String] {
        self.keywords
    }

    pub const fn topic_weights(&self) -> Option<&'a [RecallTopic]> {
        self.topic_weights
    }

    pub const fn emotion_probe(&self) -> RecallEmotionProbe<'a> {
        self.emotion_probe
    }

    pub const fn moment(&self) -> RecallMoment {
        self.moment
    }

    pub const fn limit(&self) -> u32 {
        self.limit
    }

    pub const fn related_limit(&self) -> u8 {
        self.related_limit
    }

    pub const fn allow_sensitive(&self) -> bool {
        self.allow_sensitive
    }
}

#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TemporalRecallRank {
    pub start: u64,
    pub end: u64,
    pub width_precision: f64,
    pub center_precision: f64,
    pub precision: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EmotionDirection {
    Resonant,
    Counter,
}

#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct EmotionRecallRank {
    pub relevance: f64,
    pub signed_cosine: f64,
    pub direction: EmotionDirection,
    pub turn_salience: f64,
    pub memory_salience: f64,
}

/// Memriva 计算的 direct 证据排序审计值。相关记忆没有 direct rank。
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct DirectRecallRank<P = &'static str> {
    pub policy_version: P,
    pub total: f64,
    pub topic_relevance: f64,
    pub heat: f64,
    pub importance: f64,
    pub authority: f64,
    pub confidence: f64,
    pub freshness: f64,
    pub temporal: Option<TemporalRecallRank>,
    pub emotion: Option<EmotionRecallRank>,
}

impl<P: Into<String>> DirectRecallRank<P> {
    /// Only text ownership changes at the communication boundary; rank fields have one schema.
    pub fn into_owned(self) -> DirectRecallRank<String> {
        DirectRecallRank {
            policy_version: self.policy_version.into(),
            total: self.total,
            topic_relevance: self.topic_relevance,
            heat: self.heat,
            importance: self.importance,
            authority: self.authority,
            confidence: self.confidence,
            freshness: self.freshness,
            temporal: self.temporal,
            emotion: self.emotion,
        }
    }
}

/// 关联原因。目标 EID 只从 `evidence.memory.eid` 读取，这里不重复保存。
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum RelatedReason {
    ResidentClaim,
    Relation {
        source_eid: String,
        relation: String,
    },
    Reverse {
        source_eid: String,
        relation: String,
    },
    Coordinate {
        source_eid: String,
        key: String,
    },
}

/// 记忆上计划/事件时间窗相对本轮召回 `now` 的判定（不属于 `is_stale`）。
///
/// 由 `todo_time:` 坐标与 query now 碰撞得出；无解析得了的计划窗时为 `None`。
/// 不改变召回资格：窗已过仍可返回 Evidence，供消费方核对「是否已发生」。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EventTimeDisposition {
    /// `now >=` 时间窗终点。
    Past,
    /// `now` 落在 `[start, end)` 内。
    Ongoing,
    /// `now <` 时间窗起点。
    Future,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RecallEvidence<P = &'static str> {
    pub memory: LogicalMemory,
    pub is_stale: bool,
    pub is_superseded: bool,
    pub is_scoped_out: bool,
    /// 冲突双方都保留且显式标记（ADR-024 D3）。
    pub is_conflict: bool,
    /// 派生节点失去来源：derived_from 目标已删除/消失（ADR-024 D5 删除契约，召回层判定）。
    pub is_invalid: bool,
    pub authority: f32,
    /// Direct evidence receives the Memriva-owned global rank; related evidence remains `None`.
    pub direct_rank: Option<DirectRecallRank<P>>,
    /// 直接命中为 `None`；`RecallResult::into_evidence` 会把 related 原因写到这里。
    pub related: Option<RelatedReason>,
    /// 计划/事件时间窗相对 query now；无 `todo_time:` 坐标或不合法时为 `None`。
    pub event_time: Option<EventTimeDisposition>,
}

impl<P: Into<String>> RecallEvidence<P> {
    pub fn into_owned(self) -> RecallEvidence<String> {
        RecallEvidence {
            memory: self.memory,
            is_stale: self.is_stale,
            is_superseded: self.is_superseded,
            is_scoped_out: self.is_scoped_out,
            is_conflict: self.is_conflict,
            is_invalid: self.is_invalid,
            authority: self.authority,
            direct_rank: self.direct_rank.map(DirectRecallRank::into_owned),
            related: self.related,
            event_time: self.event_time,
        }
    }
}

/// 把 unix 秒范围编成 overlap 键（本地墙钟）。两端非法或 `end <= start` 时为 `None`。
pub fn format_todo_time_range(start_unix_secs: u64, end_unix_secs: u64) -> Option<String> {
    if end_unix_secs <= start_unix_secs {
        return None;
    }
    Some(format!("{}-{}", format_local_wall(start_unix_secs)?, format_local_wall(end_unix_secs)?))
}

fn format_local_wall(unix_secs: u64) -> Option<String> {
    use chrono::{Datelike, TimeZone, Timelike};
    let dt = chrono::Local
        .timestamp_opt(i64::try_from(unix_secs).ok()?, 0)
        .single()?;
    Some(format!(
        "{:04}/{:02}/{:02}/{:02}/{:02}/{:02}",
        dt.year(),
        dt.month(),
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second()
    ))
}

pub use super::recall_stream::{RecallStreamDelivery, RecallStreamLimits};
