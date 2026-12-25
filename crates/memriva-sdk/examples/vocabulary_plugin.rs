//! An independent vocabulary provider: depends only on memriva-sdk.
use memriva_sdk::{
    api::{MemoryVocabulary, MemoryVocabularyProvider, vocabulary},
    *,
};
fn main() -> Result<(), MemoryFault> {
    let mut bus = MemoryOperationBus::new();
    vocabulary::provide_on(
        &mut bus,
        MemoryVocabularyProvider {
            name: "example.calendar".into(),
            vocabulary: MemoryVocabulary {
                emotion_labels: vec!["anticipation".into()],
                tie_relations: [("calendar_order".into(), "Chronological audit link".into())]
                    .into(),
            },
        },
    )?;
    let limits = MemoryConnectionLimits::default();
    let _receipt = serve_process(
        Memory::new(bus, limits),
        std::io::stdin().lock(),
        std::io::stdout(),
        DEFAULT_MAX_FRAME_BYTES,
        limits.pending_requests.get(),
    )?;
    Ok(())
}
