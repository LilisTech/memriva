//! 公开坐标键命名空间约定。
//!
//! 坐标键统一采用 `{dim}:{key}` 形态；调用方应使用本模块常量拼键与剥前缀，不要手写裸前缀字符串。

pub const SCOPE_PREFIX: &str = "scope:";
pub const MEMORY_SPACE_PREFIX: &str = "memory_space:";
pub const TOPIC_PREFIX: &str = "topic:";
pub const ROOM_PREFIX: &str = "room:";
pub const OWNER_PREFIX: &str = "owner:";
pub const STATE_PREFIX: &str = "state:";
pub const PERSON_PREFIX: &str = "person:";
pub const PLACE_PREFIX: &str = "place:";
pub const TIME_PREFIX: &str = "time:";
/// 计划时间窗维度键（与事实发生时间 `time:` 分开）。
pub const TODO_TIME_PREFIX: &str = "todo_time:";
/// 宿主自定义标记维。宿主用它携带自身的不透明标记，
/// 视图层应把它与 `topic:` 等语义维度分开。
pub const HOST_PREFIX: &str = "lilis:";
/// 宿主标记的历史别名前缀。读取侧同时识别本前缀与 `HOST_PREFIX`，避免旧标记混入话题维度。
pub const HOST_TAG_PREFIX: &str = "lilis_";

/// source 未声明 room 时的默认段；进入目录布局，不得改写。
pub const DEFAULT_ROOM: &str = "default";

pub fn scope_key(scope: &str) -> String {
    let mut key = String::with_capacity(SCOPE_PREFIX.len() + scope.len());
    key.push_str(SCOPE_PREFIX);
    key.push_str(scope);
    key
}

pub fn memory_space_key(memory_space: &str) -> String {
    let mut key = String::with_capacity(MEMORY_SPACE_PREFIX.len() + memory_space.len());
    key.push_str(MEMORY_SPACE_PREFIX);
    key.push_str(memory_space);
    key
}

pub fn topic_key(keyword: &str) -> String {
    let mut key = String::with_capacity(TOPIC_PREFIX.len() + keyword.len());
    key.push_str(TOPIC_PREFIX);
    key.push_str(keyword);
    key
}

pub fn is_topic_key(key: &str) -> bool {
    key.starts_with(TOPIC_PREFIX)
}

pub fn topic_name(key: &str) -> Option<&str> {
    key.strip_prefix(TOPIC_PREFIX)
}

pub fn room_key(room: &str) -> String {
    let mut key = String::with_capacity(ROOM_PREFIX.len() + room.len());
    key.push_str(ROOM_PREFIX);
    key.push_str(room);
    key
}

pub fn todo_time_key(range: &str) -> String {
    let mut key = String::with_capacity(TODO_TIME_PREFIX.len() + range.len());
    key.push_str(TODO_TIME_PREFIX);
    key.push_str(range);
    key
}

pub fn is_todo_time_key(key: &str) -> bool {
    key.starts_with(TODO_TIME_PREFIX)
}

/// 坐标键是否落在宿主私有标记维；视图层不得把它当作语义坐标展示。
pub fn is_host_key(key: &str) -> bool {
    key.starts_with(HOST_PREFIX)
}

/// MemLang `@topics` 标签是否是宿主私有标记（旧形态）。
pub fn is_host_tag(tag: &str) -> bool {
    tag.starts_with(HOST_TAG_PREFIX)
}

/// 剥去宿主命名空间得到标记名。两种形态（`lilis:x` / `lilis_x`）归一到同一个名字，
/// 让视图不依赖宿主当时写的是哪一种；不属于宿主命名空间时返回 `None`。
pub fn host_marker_name(marker: &str) -> Option<&str> {
    marker
        .strip_prefix(HOST_PREFIX)
        .or_else(|| marker.strip_prefix(HOST_TAG_PREFIX))
}

/// 分区/身份键描述布局，不是语义邻域；小空间 posting 会把整库照亮，
/// 因此光场散射与查询切片都必须排除它们。
pub fn is_layout_key(key: &str) -> bool {
    key.starts_with(SCOPE_PREFIX)
        || key.starts_with(MEMORY_SPACE_PREFIX)
        || key.starts_with(OWNER_PREFIX)
        || key.starts_with(STATE_PREFIX)
}

/// 从坐标里取 room 段；多个 room 坐标时取首个（与 source 编译写入顺序一致）。
pub fn room_of(coords: &[(String, f64)]) -> Option<&str> {
    coords
        .iter()
        .find_map(|(coordinate, _)| coordinate.strip_prefix(ROOM_PREFIX))
}
