//! Routing identity only. Field-plugin algorithms remain in the engine.
/// Stable routing identity of one field plugin at a committed evidence boundary.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldPluginBinding {
    pub name: String,
    pub sections: Vec<String>,
}
