//! Instance vocabulary declarations. These configure admission, not stored facts or algorithms.
use crate::{Memory, MemoryCall, MemoryFault, MemoryOperationBus, MemoryValue, encode};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::{sync::Arc, time::Duration};

pub use crate::heads::{
    VOCABULARY_DECLARE, VOCABULARY_INSPECT, VOCABULARY_PROVIDE, VOCABULARY_REGISTER_PROVIDERS,
};

/// Additive declarations for one engine instance. Standard names cannot be replaced.
/// Reapply these after starting a new instance; this is not a durable fact mutation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MemoryVocabulary {
    pub emotion_labels: Vec<String>,
    /// Custom binary Tie name -> description. The engine retains mark/audit-only semantics.
    /// Native multi-party relation names and roles already accept open vocabulary.
    pub tie_relations: BTreeMap<String, String>,
}

impl MemoryVocabulary {
    pub fn is_empty(&self) -> bool {
        self.emotion_labels.is_empty() && self.tie_relations.is_empty()
    }
}

/// One plugin's complete declaration. The engine owns name/conflict validation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryVocabularyProvider {
    pub name: String,
    pub vocabulary: MemoryVocabulary,
}

/// One writable field advertised by the language or a runtime extension.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemTemplateField {
    pub path: String,
    pub value_type: String,
    pub description: String,
}

/// The active instance vocabulary after an inspection or a complete declaration.
/// This receipt proves configuration only, never persistence of memory facts.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryVocabularySnapshot {
    /// [Required language fields, optional fields], supplied by MemLang and the engine.
    pub mem_template: [Vec<MemTemplateField>; 2],
    pub emotion_labels: Vec<String>,
    pub standard_ties: Vec<String>,
    pub custom_ties: BTreeMap<String, String>,
    /// Plugin provenance is configuration, not durable memory evidence.
    pub providers: BTreeMap<String, MemoryVocabulary>,
}

pub fn inspect(memory: &Memory) -> Result<MemoryVocabularySnapshot, MemoryFault> {
    memory
        .sync_emit(VOCABULARY_INSPECT, encode(&())?)?
        .result?
        .decode(VOCABULARY_INSPECT)
}

/// Atomically add a declaration. Repeating an identical declaration is idempotent;
/// an invalid name or a changed Tie description rejects the entire input.
pub fn declare(
    memory: &Memory,
    vocabulary: &MemoryVocabulary,
) -> Result<MemoryVocabularySnapshot, MemoryFault> {
    memory
        .sync_emit(VOCABULARY_DECLARE, encode(vocabulary)?)?
        .result?
        .decode(VOCABULARY_DECLARE)
}

/// Register a complete batch atomically, preserving each plugin's identity.
/// An identical declaration is idempotent; changing a registered plugin is rejected.
pub fn register_providers(
    memory: &Memory,
    providers: &[MemoryVocabularyProvider],
) -> Result<MemoryVocabularySnapshot, MemoryFault> {
    memory
        .sync_emit(VOCABULARY_REGISTER_PROVIDERS, encode(providers)?)?
        .result?
        .decode(VOCABULARY_REGISTER_PROVIDERS)
}

/// Convenience for a static provider. Computed providers implement MemoryOperation
/// at VOCABULARY_PROVIDE directly, using the same request and result schema.
pub fn provide_on(
    bus: &mut MemoryOperationBus,
    provider: MemoryVocabularyProvider,
) -> Result<(), MemoryFault> {
    struct Provide(MemoryVocabularyProvider);
    impl crate::MemoryOperation for Provide {
        fn execute(
            &self,
            _: &crate::MemoryCallContext,
            args: &[MemoryValue],
            _: &mut dyn FnMut(crate::MemoryMessage),
        ) -> Result<Vec<MemoryValue>, MemoryFault> {
            let _: () = crate::decode(args)?;
            encode(&self.0)
        }
    }
    bus.register(VOCABULARY_PROVIDE, Arc::new(Provide(provider)))
}

fn finish<T: serde::de::DeserializeOwned>(
    mut call: MemoryCall,
    timeout: Duration,
    head: &str,
) -> Result<T, MemoryFault> {
    call.receive_timeout(timeout)?
        .ok_or_else(|| {
            MemoryFault::protocol("error/memory.vocabulary_startup", format!("{head} timed out"))
        })?
        .result?
        .decode(head)
}

pub(crate) fn configure_startup(
    config: &crate::MemrivaProcessConfig,
    supports: impl Fn(&str) -> bool,
    emit: impl Fn(&str, Vec<MemoryValue>) -> Result<MemoryCall, MemoryFault>,
) -> Result<(), MemoryFault> {
    // Check the engine before executing external provider code. Carrier callers
    // also check their own capabilities first. No connection escapes partially configured.
    for (required, head) in [
        (!config.vocabulary.is_empty(), VOCABULARY_DECLARE),
        (!config.vocabulary_plugins.is_empty(), VOCABULARY_REGISTER_PROVIDERS),
    ] {
        if required && !supports(head) {
            return Err(MemoryFault::protocol(
                "error/memory.operation_unknown",
                format!("operation `{head}` is not advertised"),
            ));
        }
    }
    let mut providers = Vec::with_capacity(config.vocabulary_plugins.len());
    for plugin in &config.vocabulary_plugins {
        let mut plugin = plugin.clone();
        if plugin.process_events.is_none() {
            plugin.process_events = config.process_events.clone();
        }
        let client = crate::MemrivaClient::spawn_operations(&plugin)?;
        let provided = (|| {
            let call = MemoryCall::process(client.emit(VOCABULARY_PROVIDE, encode(&())?)?);
            finish::<MemoryVocabularyProvider>(call, plugin.startup_timeout, VOCABULARY_PROVIDE)
        })();
        // Providers are startup computations. Reap each one before registering
        // anything; provider/transport/close failure leaves the engine untouched.
        let closed = client.shutdown();
        let provider = match (provided, closed) {
            (Ok(provider), Ok(_)) => provider,
            (Err(mut fault), close) => {
                if let Err(close) = close {
                    fault
                        .message
                        .push_str(&format!("; provider shutdown: {close}"));
                }
                fault.message =
                    format!("vocabulary plugin {}: {}", plugin.executable.display(), fault.message);
                return Err(fault);
            }
            (Ok(_), Err(fault)) => return Err(fault),
        };
        providers.push(provider);
    }
    if !providers.is_empty() {
        let _snapshot: MemoryVocabularySnapshot = finish(
            emit(VOCABULARY_REGISTER_PROVIDERS, encode(&providers)?)?,
            config.startup_timeout,
            VOCABULARY_REGISTER_PROVIDERS,
        )?;
    }
    if !config.vocabulary.is_empty() {
        let _snapshot: MemoryVocabularySnapshot = finish(
            emit(VOCABULARY_DECLARE, encode(&config.vocabulary)?)?,
            config.startup_timeout,
            VOCABULARY_DECLARE,
        )?;
    }
    Ok(())
}
