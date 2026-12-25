//! Selected-carrier control values. Clients never interpret MemLang/container bytes.
use super::communication::encode;
use super::state::MemoryStateStorageReceipt;
use crate::{Memory, MemoryFault, MemoryRequestId, MemoryStreamEvent};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

pub use crate::generated::heads::{
    CARRIER_NAMESPACE_CAPTURE as NAMESPACE_CAPTURE, CARRIER_NAMESPACE_RESTORE as NAMESPACE_RESTORE,
    CARRIER_RECORDS_COMMIT as RECORDS_COMMIT, CARRIER_RECORDS_INSPECT as RECORDS_INSPECT,
    CARRIER_UPLOAD_APPEND as UPLOAD_APPEND, CARRIER_UPLOAD_BEGIN as UPLOAD_BEGIN,
};
pub const TRANSFER_CHUNK: &str = "carrier.transfer.chunk";
pub const TRANSFER_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarrierRecord {
    pub kind: u8,
    pub key: String,
    #[serde(with = "byte_payload")]
    pub payload: Vec<u8>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarrierRecordQuery {
    pub key: Option<String>,
    pub kinds: Option<Vec<u8>>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarrierRecordSnapshot {
    pub generation: u64,
    pub storage_receipt: Option<MemoryStateStorageReceipt>,
    pub records: Vec<CarrierRecord>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarrierRecordCommit {
    pub expected_generation: u64,
    pub records: Vec<CarrierRecord>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarrierRecordReceipt {
    pub generation: u64,
    pub storage_receipt: MemoryStateStorageReceipt,
    pub committed_at_unix_ms: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CarrierUploadKind {
    Records,
    Namespace,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarrierUploadStart {
    pub kind: CarrierUploadKind,
    pub bytes: usize,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarrierChunk {
    pub offset: usize,
    #[serde(with = "byte_payload")]
    pub bytes: Vec<u8>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CarrierUploadChunk {
    pub owner: MemoryRequestId,
    pub chunk: CarrierChunk,
}

/// Bind a carrier only after its advertised operations can satisfy this protocol.
/// A missing capability fails before any record/memory request; the rejected
/// candidate is explicitly closed and reaped, retaining any shutdown failure.
pub fn connect(config: &crate::MemrivaProcessConfig) -> Result<Memory, MemoryFault> {
    // Carrier capabilities must be checked before even an instance configuration
    // request is emitted. Direct process clients still configure within spawn.
    let memory = Memory::spawn_for_carrier(config)?;
    let operations = memory.operation_descriptors();
    let invalid = [
        RECORDS_INSPECT,
        RECORDS_COMMIT,
        NAMESPACE_CAPTURE,
        NAMESPACE_RESTORE,
        UPLOAD_BEGIN,
        UPLOAD_APPEND,
    ]
    .into_iter()
    .find(|head| {
        let streaming = matches!(*head, RECORDS_INSPECT | NAMESPACE_CAPTURE);
        !operations.iter().any(|op| {
            op.head == *head
                && (!streaming || op.supports_streaming)
                && (streaming || !op.requires_streaming)
                && op.requires_retained_call == (*head == UPLOAD_BEGIN)
        })
    });
    let configured = if let Some(head) = invalid {
        Err(MemoryFault::protocol(
            "error/memory.carrier_capability",
            format!("selected process does not provide the required carrier operation: {head}"),
        )
        .with_commit_stage(crate::CommitStage::BeforeCommit))
    } else {
        memory.configure_vocabulary(config)
    };
    if let Err(mut fault) = configured {
        if fault.commit_stage.is_none() {
            fault = fault.with_commit_stage(crate::CommitStage::BeforeCommit);
        }
        memory.configuration_failed(fault.clone());
        if let Err(close) = memory.close() {
            fault
                .message
                .push_str(&format!("; candidate shutdown: {close}"));
        }
        return Err(fault);
    }
    Ok(memory)
}

pub fn inspect_records(
    memory: &Memory,
    query: &CarrierRecordQuery,
) -> Result<CarrierRecordSnapshot, MemoryFault> {
    decode_image(&read_image(memory, RECORDS_INSPECT, encode(query)?)?)
}
pub fn commit_records(
    memory: &Memory,
    request: &CarrierRecordCommit,
) -> Result<CarrierRecordReceipt, MemoryFault> {
    upload_image(memory, CarrierUploadKind::Records, RECORDS_COMMIT, &encode_image(request)?)
}
/// Snapshot bytes remain opaque. Chunk offsets and terminal length bind the entire
/// image; a single-frame budget must not silently truncate large records or backups.
pub fn capture_namespace(memory: &Memory) -> Result<Vec<u8>, MemoryFault> {
    read_image(memory, NAMESPACE_CAPTURE, encode(&())?)
}
pub fn restore_namespace(
    memory: &Memory,
    bytes: &[u8],
) -> Result<Vec<MemoryStateStorageReceipt>, MemoryFault> {
    upload_image(memory, CarrierUploadKind::Namespace, NAMESPACE_RESTORE, bytes)
}

fn read_image(
    memory: &Memory,
    head: &str,
    args: Vec<crate::MemoryValue>,
) -> Result<Vec<u8>, MemoryFault> {
    let mut call = memory.stream_emit(head, args)?;
    let mut bytes = Vec::new();
    loop {
        match call.receive()? {
            MemoryStreamEvent::Notice(message) => {
                let chunk: CarrierChunk = message.decode(TRANSFER_CHUNK)?;
                if chunk.offset != bytes.len()
                    || chunk.bytes.is_empty()
                    || chunk.bytes.len() > TRANSFER_CHUNK_BYTES
                {
                    return Err(image_fault("invalid packet offset or size"));
                }
                bytes.extend(chunk.bytes);
            }
            MemoryStreamEvent::Completed(completion) => {
                let expected: usize = completion.result?.decode(head)?;
                if expected != bytes.len() {
                    return Err(image_fault("incomplete carrier image"));
                }
                return Ok(bytes);
            }
        }
    }
}
fn upload_image<R: DeserializeOwned>(
    memory: &Memory,
    kind: CarrierUploadKind,
    head: &str,
    bytes: &[u8],
) -> Result<R, MemoryFault> {
    let mut owner = memory.emit(
        UPLOAD_BEGIN,
        encode(&CarrierUploadStart {
            kind,
            bytes: bytes.len(),
        })?,
    )?;
    loop {
        if let Some(completion) = owner.receive_timeout(std::time::Duration::from_secs(60))? {
            let id: MemoryRequestId = completion.result?.decode(UPLOAD_BEGIN)?;
            if id != owner.request_id() {
                return Err(image_fault("upload owner mismatch"));
            }
            break;
        }
    }
    for (index, chunk) in bytes.chunks(TRANSFER_CHUNK_BYTES).enumerate() {
        let upload = CarrierUploadChunk {
            owner: owner.request_id(),
            chunk: CarrierChunk {
                offset: index * TRANSFER_CHUNK_BYTES,
                bytes: chunk.to_vec(),
            },
        };
        memory
            .sync_emit(UPLOAD_APPEND, encode(&upload)?)?
            .result?
            .decode::<()>(UPLOAD_APPEND)?;
    }
    // Staging acknowledgements do not prove durability. No automatic replay after
    // an uncertain final commit. The retained begin owner stays alive until here.
    memory
        .sync_emit(head, encode(&owner.request_id())?)?
        .result?
        .decode(head)
}
/// Value encoding for the carrier transfer schema, unrelated to MemLang/state codecs.
pub fn encode_image<T: Serialize>(value: &T) -> Result<Vec<u8>, MemoryFault> {
    let mut bytes = Vec::new();
    ciborium::ser::into_writer(value, &mut bytes).map_err(MemoryFault::arguments)?;
    Ok(bytes)
}
pub fn decode_image<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, MemoryFault> {
    let mut input = std::io::Cursor::new(bytes);
    let value = ciborium::de::from_reader(&mut input).map_err(MemoryFault::arguments)?;
    if input.position() != bytes.len() as u64 {
        return Err(image_fault("trailing carrier image bytes"));
    }
    Ok(value)
}
fn image_fault(message: &str) -> MemoryFault {
    MemoryFault::protocol("error/memory.carrier_image", message)
}

// CBOR byte strings avoid expanding every byte into a generic integer value.
// JSON still accepts its ordinary byte array form; neither path interprets payloads.
mod byte_payload {
    use serde::{
        Deserializer, Serializer,
        de::{SeqAccess, Visitor},
    };
    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(bytes)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        struct Bytes;
        impl<'de> Visitor<'de> for Bytes {
            type Value = Vec<u8>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a byte string or byte array")
            }
            fn visit_bytes<E: serde::de::Error>(self, bytes: &[u8]) -> Result<Vec<u8>, E> {
                Ok(bytes.to_vec())
            }
            fn visit_byte_buf<E: serde::de::Error>(self, bytes: Vec<u8>) -> Result<Vec<u8>, E> {
                Ok(bytes)
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<u8>, A::Error> {
                let mut bytes = Vec::new();
                while let Some(byte) = seq.next_element()? {
                    bytes.push(byte);
                }
                Ok(bytes)
            }
        }
        deserializer.deserialize_byte_buf(Bytes)
    }
}
