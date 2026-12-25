//! Length-delimited CBOR. stdout is exclusively this protocol; diagnostics use stderr.
use crate::MemoryFault;
use serde::{Serialize, de::DeserializeOwned};
use std::io::{Cursor, Read, Write};

pub fn write_frame<W: Write, T: Serialize>(
    writer: &mut W,
    value: &T,
    max_bytes: usize,
) -> Result<(), MemoryFault> {
    let mut bytes = Vec::new();
    ciborium::ser::into_writer(value, &mut bytes).map_err(|error| {
        MemoryFault::protocol("error/memory.process_encoding", error.to_string())
    })?;
    let size = u32::try_from(bytes.len())
        .ok()
        .filter(|_| bytes.len() <= max_bytes)
        .ok_or_else(|| {
            MemoryFault::protocol("error/memory.frame_limit", "outgoing frame exceeds limit")
        })?;
    writer
        .write_all(&size.to_be_bytes())
        .and_then(|()| writer.write_all(&bytes))
        .and_then(|()| writer.flush())
        .map_err(io_fault)
}

pub fn read_frame<R: Read, T: DeserializeOwned>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<T>, MemoryFault> {
    let mut header = [0; 4];
    // EOF is normal only between complete frames, never within a header or payload.
    if reader.read(&mut header[..1]).map_err(io_fault)? == 0 {
        return Ok(None);
    }
    reader.read_exact(&mut header[1..]).map_err(io_fault)?;
    let size = u32::from_be_bytes(header) as usize;
    if size == 0 || size > max_bytes {
        return Err(MemoryFault::protocol(
            "error/memory.frame_limit",
            "incoming frame size is invalid",
        ));
    }
    let mut bytes = vec![0; size];
    reader.read_exact(&mut bytes).map_err(io_fault)?;
    let mut cursor = Cursor::new(bytes);
    let value = ciborium::de::from_reader(&mut cursor).map_err(|error| {
        MemoryFault::protocol("error/memory.process_decoding", error.to_string())
    })?;
    if cursor.position() != size as u64 {
        return Err(MemoryFault::protocol("error/memory.process_decoding", "trailing CBOR data"));
    }
    Ok(Some(value))
}

fn io_fault(error: std::io::Error) -> MemoryFault {
    MemoryFault::communication("error/memory.process_io", error.to_string())
}
