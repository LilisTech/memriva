use memriva_sdk::{
    MemoryMessage, MemoryValue,
    wire::{read_frame, write_frame},
};
use std::io::Cursor;

#[test]
fn framed_values_round_trip_without_engine_types() {
    let message = MemoryMessage {
        head: "fixture.echo".into(),
        args: vec![MemoryValue::Text("你好".into())],
    };
    let mut bytes = Vec::new();
    write_frame(&mut bytes, &message, 1024).unwrap();
    let mut input = Cursor::new(bytes);
    assert_eq!(read_frame::<_, MemoryMessage>(&mut input, 1024).unwrap(), Some(message));
    assert_eq!(read_frame::<_, MemoryMessage>(&mut input, 1024).unwrap(), None);
}
#[test]
fn oversized_and_truncated_frames_fail_before_allocation_or_success() {
    let error =
        read_frame::<_, MemoryMessage>(&mut Cursor::new(u32::MAX.to_be_bytes()), 1024).unwrap_err();
    assert_eq!(error.code, "error/memory.frame_limit");
    for bytes in [vec![0], vec![0, 0, 0, 4, 1]] {
        assert_eq!(
            read_frame::<_, MemoryMessage>(&mut Cursor::new(bytes), 1024)
                .unwrap_err()
                .code,
            "error/memory.process_io"
        );
    }
    let mut output = Vec::new();
    let message = MemoryMessage {
        head: "fixture.echo".into(),
        args: vec![MemoryValue::Text("x".repeat(64))],
    };
    assert_eq!(
        write_frame(&mut output, &message, 16).unwrap_err().code,
        "error/memory.frame_limit"
    );
    assert!(output.is_empty(), "encoding rejection must not publish a partial header");
}
#[test]
fn trailing_values_do_not_masquerade_as_one_frame() {
    let message = MemoryMessage {
        head: "fixture.echo".into(),
        args: vec![],
    };
    let mut bytes = Vec::new();
    write_frame(&mut bytes, &message, 1024).unwrap();
    bytes.push(0);
    let size = (bytes.len() - 4) as u32;
    bytes[..4].copy_from_slice(&size.to_be_bytes());
    assert_eq!(
        read_frame::<_, MemoryMessage>(&mut Cursor::new(bytes), 1024)
            .unwrap_err()
            .code,
        "error/memory.process_decoding"
    );
}
