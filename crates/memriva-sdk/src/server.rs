//! Serve an operation bus over the existing local process protocol, including SDK-only plugins.
use crate::wire::{read_frame, write_frame};
use crate::*;
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

enum Call {
    Ordinary(MemoryCall),
    Stream(MemoryStreamCall),
}
type Retained = Arc<Mutex<Option<Call>>>;
type Worker = JoinHandle<Result<(), MemoryFault>>;

/// The owner must drain and join this function before terminating the binary.
/// EOF closes admission too: losing the parent never rolls back an accepted write.
pub fn serve_process<R: Read, W: Write + Send + 'static>(
    memory: Memory,
    input: R,
    output: W,
    max_frame_bytes: usize,
    pending_limit: usize,
) -> Result<MemoryCloseReceipt, MemoryFault> {
    serve_process_with_admission(memory, input, output, max_frame_bytes, pending_limit, || Ok(()))
}

/// Check the carrier's admission policy before dispatch. Shutdown and release
/// stay available so already accepted writes can drain after policy expiry.
pub fn serve_process_with_admission<R: Read, W: Write + Send + 'static>(
    memory: Memory,
    mut input: R,
    output: W,
    max_frame_bytes: usize,
    pending_limit: usize,
    mut admit: impl FnMut() -> Result<(), MemoryFault>,
) -> Result<MemoryCloseReceipt, MemoryFault> {
    let output = Arc::new(Mutex::new(output));
    let mut retained: BTreeMap<u64, Retained> = BTreeMap::new();
    let mut workers: Vec<Worker> = Vec::new();
    let result = (|| {
        match read_frame::<_, ClientFrame>(&mut input, max_frame_bytes)? {
            Some(ClientFrame::Hello {
                protocol_version,
                memory_version,
            }) if protocol_version == MEMORY_PROCESS_PROTOCOL_VERSION
                && memory_version == MEMORY_PROTOCOL_VERSION => {}
            _ => {
                return Err(MemoryFault::protocol(
                    "error/memory.process_version",
                    "process handshake version mismatch",
                ));
            }
        }
        send(
            &output,
            &ServerFrame::Ready {
                protocol_version: MEMORY_PROCESS_PROTOCOL_VERSION,
                memory_version: MEMORY_PROTOCOL_VERSION,
                operations: memory.operation_descriptors(),
            },
            max_frame_bytes,
        )?;
        let mut last_request = 0;
        loop {
            reap_finished(&mut workers)?;
            match read_frame::<_, ClientFrame>(&mut input, max_frame_bytes)? {
                None | Some(ClientFrame::Shutdown) => return Ok(()),
                Some(ClientFrame::Hello { .. }) => {
                    return Err(MemoryFault::protocol(
                        "error/memory.process_reply",
                        "duplicate Hello",
                    ));
                }
                Some(ClientFrame::Release { request_id }) => {
                    if let Some(call) = retained.remove(&request_id.0) {
                        drop(call.lock().map_err(|_| poisoned())?.take());
                    }
                }
                Some(ClientFrame::Invoke {
                    request_id,
                    message,
                    stream,
                }) => {
                    if request_id.0 <= last_request {
                        return Err(MemoryFault::protocol(
                            "error/memory.request_id",
                            "request IDs must increase within an instance",
                        ));
                    }
                    last_request = request_id.0;
                    if retained.len() >= pending_limit || workers.len() >= pending_limit {
                        send(
                            &output,
                            &ServerFrame::Rejected {
                                request_id,
                                fault: MemoryFault::protocol(
                                    "error/memory.queue_full",
                                    "process request limit reached",
                                )
                                .with_commit_stage(CommitStage::BeforeCommit),
                            },
                            max_frame_bytes,
                        )?;
                        continue;
                    }
                    let admitted = admit().and_then(|()| {
                        if stream {
                            memory
                                .stream_emit(&message.head, message.args)
                                .map(Call::Stream)
                        } else {
                            memory.emit(&message.head, message.args).map(Call::Ordinary)
                        }
                    });
                    let call = match admitted {
                        Ok(call) => Arc::new(Mutex::new(Some(call))),
                        Err(fault) => {
                            send(
                                &output,
                                &ServerFrame::Rejected {
                                    request_id,
                                    fault: if fault.commit_stage.is_none() {
                                        fault.with_commit_stage(CommitStage::BeforeCommit)
                                    } else {
                                        fault
                                    },
                                },
                                max_frame_bytes,
                            )?;
                            continue;
                        }
                    };
                    retained.insert(request_id.0, call.clone());
                    send(&output, &ServerFrame::Accepted { request_id }, max_frame_bytes)?;
                    let output = output.clone();
                    workers.push(thread::spawn(move || {
                        forward(call, request_id, &output, max_frame_bytes)
                    }));
                }
            }
        }
    })();
    // Only read-only streams are revoked on close. Ordinary receivers stay alive
    // until their accepted mutations finish, so terminal receipts remain deliverable.
    for call in retained.values() {
        let mut call = call.lock().map_err(|_| poisoned())?;
        if matches!(call.as_ref(), Some(Call::Stream(_))) {
            drop(call.take());
        }
    }
    let memory_result = memory.close();
    let mut delivery_result = Ok(());
    for worker in workers {
        if let Err(error) = join(worker) {
            delivery_result = Err(error);
        }
    }
    drop(retained);
    result?;
    let receipt = memory_result?;
    delivery_result?;
    send(
        &output,
        &ServerFrame::Closed {
            receipt: MemoryCloseReceipt {
                completed_requests: receipt.completed_requests,
                undelivered_results: receipt.undelivered_results,
            },
        },
        max_frame_bytes,
    )?;
    Ok(receipt)
}

fn forward<W: Write>(
    call: Retained,
    id: MemoryRequestId,
    output: &Mutex<W>,
    max: usize,
) -> Result<(), MemoryFault> {
    loop {
        let event = {
            let mut guard = call.lock().map_err(|_| poisoned())?;
            let Some(call) = guard.as_mut() else {
                return Ok(());
            };
            let received = match call {
                Call::Ordinary(call) => call
                    .receive_timeout(Duration::from_millis(16))
                    .map(|value| value.map(MemoryStreamEvent::Completed)),
                Call::Stream(call) => call.receive_timeout(Duration::from_millis(16)),
            };
            match received {
                Ok(value) => value,
                Err(error) => Some(MemoryStreamEvent::Completed(MemoryCompletion {
                    version: MEMORY_PROTOCOL_VERSION,
                    request_id: id,
                    notices: vec![],
                    result: Err(error.with_commit_stage(CommitStage::Uncertain)),
                })),
            }
        };
        let Some(mut event) = event else {
            continue;
        };
        let finished = if let MemoryStreamEvent::Completed(completion) = &mut event {
            completion.request_id = id;
            true
        } else {
            false
        };
        if let Err(error) = send(
            output,
            &ServerFrame::Event {
                request_id: id,
                event,
            },
            max,
        ) {
            if error.origin != MemoryFaultOrigin::Protocol {
                return Err(error);
            }
            // Encoding/size rejection publishes no header. Return an explicit
            // terminal transport failure; execution may already be durable.
            drop(call.lock().map_err(|_| poisoned())?.take());
            send(
                output,
                &ServerFrame::Event {
                    request_id: id,
                    event: MemoryStreamEvent::Completed(MemoryCompletion {
                        version: MEMORY_PROTOCOL_VERSION,
                        request_id: id,
                        notices: vec![],
                        result: Err(error.with_commit_stage(CommitStage::Uncertain)),
                    }),
                },
                max,
            )?;
            return Ok(());
        }
        if finished {
            return Ok(());
        }
    }
}
fn reap_finished(workers: &mut Vec<Worker>) -> Result<(), MemoryFault> {
    let mut index = 0;
    while index < workers.len() {
        if workers[index].is_finished() {
            join(workers.swap_remove(index))?;
        } else {
            index += 1;
        }
    }
    Ok(())
}
fn join(worker: Worker) -> Result<(), MemoryFault> {
    worker.join().map_err(|_| {
        MemoryFault::communication(
            "error/memory.process_worker",
            "process delivery worker panicked",
        )
    })?
}
fn send<W: Write>(output: &Mutex<W>, frame: &ServerFrame, max: usize) -> Result<(), MemoryFault> {
    write_frame(&mut *output.lock().map_err(|_| poisoned())?, frame, max)
}
fn poisoned() -> MemoryFault {
    MemoryFault::communication("error/memory.process_poisoned", "process carrier lock poisoned")
}
