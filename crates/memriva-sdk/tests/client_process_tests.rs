//! One standalone test target doubles as a controlled peer. It links only the SDK.
use memriva_sdk::wire::{read_frame, write_frame};
use memriva_sdk::*;
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

fn main() {
    if std::env::args().any(|arg| arg == "--stdio") {
        peer();
        return;
    }
    let (done, wait) = std::sync::mpsc::channel();
    let watchdog = std::thread::spawn(move || {
        if matches!(
            wait.recv_timeout(Duration::from_secs(30)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ) {
            eprintln!("SDK process regression target exceeded its 30-second deadline");
            std::process::abort();
        }
    });
    let cases: &[(&str, fn())] = &[
        ("isolated_instances", isolated_instances),
        (
            "startup_plugins_require_registration_capability",
            startup_plugins_require_registration_capability,
        ),
        (
            "startup_vocabulary_requires_an_advertised_operation",
            startup_vocabulary_requires_an_advertised_operation,
        ),
        (
            "carrier_capabilities_precede_startup_vocabulary",
            carrier_capabilities_precede_startup_vocabulary,
        ),
        (
            "carrier_binding_rejects_missing_operations_before_writes",
            carrier_binding_rejects_missing_operations_before_writes,
        ),
        ("emission_does_not_wait_for_pipe_reader", emission_does_not_wait_for_pipe_reader),
        (
            "queued_write_is_known_uncommitted_after_pipe_failure",
            queued_write_is_known_uncommitted_after_pipe_failure,
        ),
        ("shutdown_drains_and_closes_admission", shutdown_drains_and_closes_admission),
        ("shutdown_withdraws_queued_invocations", shutdown_withdraws_queued_invocations),
        ("closed_receipt_waits_for_process_exit", closed_receipt_waits_for_process_exit),
        ("drop_waits_for_accepted_write", drop_waits_for_accepted_write),
        ("crash_retains_uncertain_outcome", crash_retains_uncertain_outcome),
        ("version_mismatch_is_explicit", version_mismatch_is_explicit),
        ("oversized_input_is_not_admitted", oversized_input_is_not_admitted),
        ("unread_stream_does_not_block_shutdown", unread_stream_does_not_block_shutdown),
        ("retained_calls_release_remote_lifetime", retained_calls_release_remote_lifetime),
        ("rejection_is_not_a_completed_mutation", rejection_is_not_a_completed_mutation),
    ];
    for (name, run) in cases {
        run();
        println!("test {name} ... ok");
    }
    done.send(()).unwrap();
    watchdog.join().unwrap();
    println!("{} SDK process cases passed", cases.len());
}
fn config(root: &std::path::Path, profile: &str) -> MemrivaProcessConfig {
    let mut config = MemrivaProcessConfig::new(std::env::current_exe().unwrap(), root, profile);
    config.startup_timeout = Duration::from_secs(2);
    config
}
fn completed(call: &mut MemrivaCall) -> MemoryCompletion {
    match call
        .receive_timeout(Duration::from_secs(3))
        .unwrap()
        .expect("terminal within deadline")
    {
        MemoryStreamEvent::Completed(completion) => completion,
        MemoryStreamEvent::Notice(_) => panic!("ordinary peer call emitted a stream notice"),
    }
}
fn wait_accepted(call: &MemrivaCall) {
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while call.acceptance().unwrap() != MemoryCallAcceptance::Accepted {
        assert!(std::time::Instant::now() < deadline, "peer never accepted request");
        std::thread::sleep(Duration::from_millis(1));
    }
}
fn wait_file(path: &std::path::Path) {
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !path.exists() {
        assert!(std::time::Instant::now() < deadline, "fixture marker missing: {}", path.display());
        std::thread::sleep(Duration::from_millis(1));
    }
}
fn shutdown_withdraws_queued_invocations() {
    let root = tempfile::tempdir().unwrap();
    let client =
        Arc::new(MemrivaClient::spawn(&config(root.path(), "shutdown_while_writing")).unwrap());
    let mut transmitting = client
        .emit("fixture.echo", encode(&"x".repeat(1024 * 1024)).unwrap())
        .unwrap();
    wait_file(&root.path().join("write-started"));
    let mut queued = client
        .emit("fixture.write", encode(&"never transmitted").unwrap())
        .unwrap();
    assert_eq!(queued.acceptance().unwrap(), MemoryCallAcceptance::Queued);
    let (sent, received) = std::sync::mpsc::channel();
    let stopping = client.clone();
    let worker = std::thread::spawn(move || sent.send(stopping.request_shutdown()).unwrap());
    received
        .recv_timeout(Duration::from_secs(1))
        .expect("stop admission must not wait for pipe writes")
        .unwrap();
    worker.join().unwrap();
    assert_eq!(client.process_state().phase, MemrivaProcessPhase::StoppingAdmission);
    assert_eq!(queued.acceptance().unwrap(), MemoryCallAcceptance::Rejected);
    let fault = queued.receive_timeout(Duration::from_secs(1)).unwrap_err();
    assert_eq!(fault.code, "error/memory.closing");
    assert_eq!(fault.commit_stage, Some(CommitStage::BeforeCommit));
    assert!(client.emit("fixture.echo", vec![]).is_err());
    std::fs::write(root.path().join("read-now"), b"go").unwrap();
    let receipt = client.shutdown().unwrap();
    assert_eq!(receipt.memory.completed_requests, 1, "queued mutation must never reach peer");
    assert!(completed(&mut transmitting).result.is_ok(), "in-flight frame must remain intact");
    assert!(!root.path().join("written").exists());
}
fn closed_receipt_waits_for_process_exit() {
    let root = tempfile::tempdir().unwrap();
    let (events, observed) = std::sync::mpsc::channel();
    let mut options = config(root.path(), "wait_exit");
    options.process_events = Some(events);
    let client = Arc::new(MemrivaClient::spawn(&options).unwrap());
    let (sent, received) = std::sync::mpsc::channel();
    let stopping = client.clone();
    let worker = std::thread::spawn(move || sent.send(stopping.shutdown()).unwrap());
    wait_file(&root.path().join("closed"));
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while client.process_state().close_receipt.is_none() {
        assert!(std::time::Instant::now() < deadline, "Closed was not observed");
        std::thread::sleep(Duration::from_millis(1));
    }
    let state = client.process_state();
    assert_eq!(state.phase, MemrivaProcessPhase::WaitingForExit);
    assert_eq!(state.exit, None, "protocol Closed is not process exit evidence");
    assert!(matches!(received.try_recv(), Err(std::sync::mpsc::TryRecvError::Empty)));
    std::fs::write(root.path().join("exit-now"), b"go").unwrap();
    let receipt = received
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap();
    worker.join().unwrap();
    let state = client.process_state();
    assert_eq!(state.phase, MemrivaProcessPhase::Closed);
    assert_eq!(
        state.exit,
        Some(MemrivaProcessExit {
            success: true,
            code: Some(0)
        })
    );
    assert_eq!(state.close_receipt, Some(receipt.memory));
    assert_eq!(
        client.shutdown().unwrap().memory,
        receipt.memory,
        "completed shutdown is idempotent"
    );
    let phases: Vec<_> = observed.try_iter().map(|state| state.phase).collect();
    let waiting = phases
        .iter()
        .position(|phase| *phase == MemrivaProcessPhase::WaitingForExit)
        .unwrap();
    assert_eq!(
        &phases[waiting..],
        &[
            MemrivaProcessPhase::WaitingForExit,
            MemrivaProcessPhase::Closed
        ]
    );
    assert!(phases.contains(&MemrivaProcessPhase::StoppingAdmission));
}
fn queued_write_is_known_uncommitted_after_pipe_failure() {
    let root = tempfile::tempdir().unwrap();
    let client = MemrivaClient::spawn(&config(root.path(), "crash_while_writing")).unwrap();
    let mut transmitting = client
        .emit("fixture.write", encode(&"x".repeat(1024 * 1024)).unwrap())
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while !root.path().join("write-started").exists() {
        assert!(std::time::Instant::now() < deadline, "writer never reached peer pipe");
        std::thread::sleep(Duration::from_millis(1));
    }
    let mut queued = client
        .emit("fixture.write", encode(&"never transmitted").unwrap())
        .unwrap();
    assert_eq!(queued.acceptance().unwrap(), MemoryCallAcceptance::Queued);
    std::fs::write(root.path().join("crash-now"), b"go").unwrap();
    assert_eq!(
        transmitting
            .receive_timeout(Duration::from_secs(3))
            .unwrap_err()
            .commit_stage,
        Some(CommitStage::Uncertain)
    );
    assert_eq!(
        queued
            .receive_timeout(Duration::from_secs(3))
            .unwrap_err()
            .commit_stage,
        Some(CommitStage::BeforeCommit)
    );
    assert_eq!(queued.acceptance().unwrap(), MemoryCallAcceptance::Rejected);
    assert!(!root.path().join("written").exists());
    assert!(client.shutdown().is_err());
}
fn emission_does_not_wait_for_pipe_reader() {
    let root = tempfile::tempdir().unwrap();
    let client = Arc::new(MemrivaClient::spawn(&config(root.path(), "stalled_reader")).unwrap());
    let args = encode(&"x".repeat(1024 * 1024)).unwrap();
    let (sender, receiver) = std::sync::mpsc::channel();
    let sending = client.clone();
    let worker =
        std::thread::spawn(move || sender.send(sending.emit("fixture.echo", args)).unwrap());
    let mut call = receiver
        .recv_timeout(Duration::from_secs(2))
        .expect("emit must return while the peer refuses to read")
        .unwrap();
    assert!(matches!(
        call.acceptance().unwrap(),
        MemoryCallAcceptance::Queued | MemoryCallAcceptance::Sent
    ));
    std::fs::write(root.path().join("read-now"), b"go").unwrap();
    worker.join().unwrap();
    let echoed: String = completed(&mut call)
        .result
        .unwrap()
        .decode("fixture.echo")
        .unwrap();
    assert_eq!(echoed.len(), 1024 * 1024);
    assert_eq!(client.shutdown().unwrap().exit_code, Some(0));
}
fn carrier_binding_rejects_missing_operations_before_writes() {
    let root = tempfile::tempdir().unwrap();
    let (events, observed) = std::sync::mpsc::channel();
    let mut options = config(root.path(), "carrier_missing");
    options.process_events = Some(events);
    let error = match memriva_sdk::api::carrier::connect(&options) {
        Ok(_) => panic!("a peer without carrier operations must not become a persistence binding"),
        Err(error) => error,
    };
    assert_eq!(error.code, "error/memory.carrier_capability");
    let states: Vec<_> = observed.try_iter().collect();
    assert!(
        !states
            .iter()
            .any(|state| state.phase == MemrivaProcessPhase::Ready),
        "handshake alone must not publish a Ready carrier"
    );
    let final_state = states.last().unwrap();
    assert_eq!(final_state.phase, MemrivaProcessPhase::Failed);
    assert_eq!(final_state.exit.unwrap().code, Some(0));
    assert_eq!(final_state.failure.as_ref().unwrap().code, error.code);
    assert!(final_state.close_receipt.is_some(), "candidate failure can still close safely");
    assert!(
        !error.message.contains("candidate shutdown"),
        "successful teardown must not be reported as a second fault"
    );
    assert_eq!(error.commit_stage, Some(CommitStage::BeforeCommit));
    assert!(!root.path().join("written").exists());
    assert_eq!(
        std::fs::read_to_string(root.path().join("closed-after-capability-check")).unwrap(),
        "0"
    );
}
fn isolated_instances() {
    let root = tempfile::tempdir().unwrap();
    let one = MemrivaClient::spawn(&config(root.path(), "normal")).unwrap();
    let two = MemrivaClient::spawn(&config(root.path(), "normal")).unwrap();
    assert_ne!(one.process_id().unwrap(), two.process_id().unwrap());
    let mut a = one.emit("fixture.echo", encode(&"first").unwrap()).unwrap();
    let mut b = two
        .emit("fixture.echo", encode(&"second").unwrap())
        .unwrap();
    assert_eq!(a.request_id(), b.request_id());
    assert_eq!(
        completed(&mut a)
            .result
            .unwrap()
            .decode::<String>("fixture.echo")
            .unwrap(),
        "first"
    );
    assert_eq!(
        completed(&mut b)
            .result
            .unwrap()
            .decode::<String>("fixture.echo")
            .unwrap(),
        "second"
    );
    assert_eq!(a.acceptance().unwrap(), MemoryCallAcceptance::Accepted);
    assert_eq!(one.shutdown().unwrap().exit_code, Some(0));
    assert_eq!(two.shutdown().unwrap().exit_code, Some(0));
}
fn shutdown_drains_and_closes_admission() {
    let root = tempfile::tempdir().unwrap();
    let client = MemrivaClient::spawn(&config(root.path(), "normal")).unwrap();
    let mut call = client
        .emit("fixture.write", encode(&"durable").unwrap())
        .unwrap();
    wait_accepted(&call);
    let receipt = client.shutdown().unwrap();
    assert_eq!(receipt.memory.completed_requests, 1);
    assert_eq!(std::fs::read_to_string(root.path().join("written")).unwrap(), "durable");
    assert!(completed(&mut call).result.is_ok(), "shutdown must retain terminal write evidence");
    assert!(client.emit("fixture.echo", vec![]).is_err());
}
fn drop_waits_for_accepted_write() {
    let root = tempfile::tempdir().unwrap();
    let client = MemrivaClient::spawn(&config(root.path(), "normal")).unwrap();
    let mut call = client
        .emit("fixture.write", encode(&"drop").unwrap())
        .unwrap();
    wait_accepted(&call);
    drop(client);
    assert_eq!(std::fs::read_to_string(root.path().join("written")).unwrap(), "drop");
    assert!(completed(&mut call).result.is_ok());
}
fn crash_retains_uncertain_outcome() {
    let root = tempfile::tempdir().unwrap();
    let client = MemrivaClient::spawn(&config(root.path(), "crash")).unwrap();
    let mut call = client.emit("fixture.write", vec![]).unwrap();
    let error = call.receive_timeout(Duration::from_secs(3)).unwrap_err();
    assert_eq!(error.commit_stage, Some(CommitStage::Uncertain));
    assert!(client.emit("fixture.echo", vec![]).is_err(), "no local-engine fallback or reconnect");
    let failure = client
        .process_state()
        .failure
        .expect("crash must be observable");
    assert_eq!(client.shutdown().unwrap_err(), failure);
    let state = client.process_state();
    assert_eq!(state.phase, MemrivaProcessPhase::Failed);
    assert_eq!(state.failure, Some(failure));
    assert_eq!(
        state.exit,
        Some(MemrivaProcessExit {
            success: false,
            code: Some(17)
        })
    );
    assert_eq!(state.close_receipt, None);
    assert_eq!(std::fs::read_to_string(root.path().join("attempts")).unwrap(), "1");
}
fn version_mismatch_is_explicit() {
    let root = tempfile::tempdir().unwrap();
    let error = match MemrivaClient::spawn(&config(root.path(), "wrong_version")) {
        Ok(_) => panic!("incompatible process was accepted"),
        Err(error) => error,
    };
    assert_eq!(error.code, "error/memory.process_version");
    assert!(!root.path().join("attempts").exists());
}
fn oversized_input_is_not_admitted() {
    let root = tempfile::tempdir().unwrap();
    let mut options = config(root.path(), "normal");
    options.max_frame_bytes = 2048;
    let client = MemrivaClient::spawn(&options).unwrap();
    let mut call = client
        .emit("fixture.echo", encode(&"x".repeat(8192)).unwrap())
        .unwrap();
    let error = call.receive_timeout(Duration::from_secs(3)).unwrap_err();
    assert_eq!(call.acceptance().unwrap(), MemoryCallAcceptance::Rejected);
    assert_eq!(error.code, "error/memory.frame_limit");
    assert_eq!(error.commit_stage, Some(CommitStage::BeforeCommit));
    let response = client
        .sync_emit("fixture.echo", encode(&"still usable").unwrap())
        .unwrap();
    assert_eq!(
        response
            .result
            .unwrap()
            .decode::<String>("fixture.echo")
            .unwrap(),
        "still usable"
    );
    assert_eq!(client.shutdown().unwrap().memory.completed_requests, 1);
}
fn unread_stream_does_not_block_shutdown() {
    let root = tempfile::tempdir().unwrap();
    let client = MemrivaClient::spawn(&config(root.path(), "normal")).unwrap();
    let _stream = client.stream_emit("fixture.stream", vec![]).unwrap();
    wait_accepted(&_stream);
    let mut write = client
        .emit("fixture.write", encode(&"after stream").unwrap())
        .unwrap();
    wait_accepted(&write);
    assert_eq!(client.shutdown().unwrap().memory.completed_requests, 2);
    assert!(completed(&mut write).result.is_ok());
    assert_eq!(std::fs::read_to_string(root.path().join("written")).unwrap(), "after stream");
}
fn retained_calls_release_remote_lifetime() {
    let root = tempfile::tempdir().unwrap();
    let client = MemrivaClient::spawn(&config(root.path(), "normal")).unwrap();
    assert!(client.sync_emit("fixture.lease", vec![]).is_err());
    let mut lease = client.emit("fixture.lease", vec![]).unwrap();
    let id = completed(&mut lease)
        .result
        .unwrap()
        .decode::<u64>("fixture.lease")
        .unwrap();
    let active = |client: &MemrivaClient| {
        client
            .sync_emit("fixture.validate", encode(&id).unwrap())
            .unwrap()
            .result
            .unwrap()
            .decode::<bool>("fixture.validate")
            .unwrap()
    };
    assert!(active(&client));
    drop(lease);
    assert!(!active(&client), "Release must precede the next operation on the pipe");
    assert_eq!(client.shutdown().unwrap().exit_code, Some(0));
}

fn rejection_is_not_a_completed_mutation() {
    let root = tempfile::tempdir().unwrap();
    let client = MemrivaClient::spawn(&config(root.path(), "reject")).unwrap();
    let mut call = client.emit("fixture.write", vec![]).unwrap();
    let error = call.receive_timeout(Duration::from_secs(3)).unwrap_err();
    assert_eq!(error.commit_stage, Some(CommitStage::BeforeCommit));
    assert_eq!(call.acceptance().unwrap(), MemoryCallAcceptance::Rejected);
    assert!(!root.path().join("written").exists());
    assert!(
        client
            .sync_emit("fixture.echo", encode(&"after rejection").unwrap())
            .unwrap()
            .result
            .is_ok()
    );
    assert_eq!(client.shutdown().unwrap().memory.completed_requests, 1);
}

fn startup_vocabulary_requires_an_advertised_operation() {
    let root = tempfile::tempdir().unwrap();
    let mut options = config(root.path(), "carrier_missing");
    options.vocabulary.emotion_labels.push("curiosity".into());
    let fault = MemrivaClient::spawn(&options)
        .err()
        .expect("peer has no vocabulary operation");
    assert_eq!(fault.code, "error/memory.operation_unknown");
    assert_eq!(fault.commit_stage, Some(CommitStage::BeforeCommit));
    assert_eq!(
        std::fs::read_to_string(root.path().join("closed-after-capability-check")).unwrap(),
        "0"
    );
    assert!(!root.path().join("written").exists());
}

fn carrier_capabilities_precede_startup_vocabulary() {
    let root = tempfile::tempdir().unwrap();
    let mut options = config(root.path(), "carrier_before_vocabulary");
    options
        .vocabulary_plugins
        .push(MemoryOperationProcessConfig::new(root.path().join("must-not-launch.exe")));
    options.vocabulary.emotion_labels.push("curiosity".into());
    let fault = memriva_sdk::api::carrier::connect(&options)
        .err()
        .expect("peer lacks carrier operations");
    assert_eq!(fault.code, "error/memory.carrier_capability");
    assert_eq!(fault.commit_stage, Some(CommitStage::BeforeCommit));
    assert_eq!(
        std::fs::read_to_string(root.path().join("closed-after-capability-check")).unwrap(),
        "0"
    );
    assert!(!root.path().join("written").exists());
}

fn peer() {
    let args: Vec<_> = std::env::args_os().collect();
    let option = |name: &str| args.windows(2).find(|pair| pair[0] == name).unwrap()[1].clone();
    let root = std::path::PathBuf::from(option("--data-root"));
    let profile = option("--profile");
    let max: usize = option("--max-frame-bytes")
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let mut input: Box<dyn std::io::Read> = Box::new(std::io::stdin().lock());
    let output = Arc::new(Mutex::new(std::io::stdout()));
    assert!(matches!(
        read_frame::<_, ClientFrame>(&mut input, max).unwrap(),
        Some(ClientFrame::Hello { .. })
    ));
    let operations = [
        "fixture.echo",
        "fixture.write",
        "fixture.stream",
        "fixture.lease",
        "fixture.validate",
    ]
    .into_iter()
    .chain(
        (profile == "carrier_before_vocabulary").then_some(memriva_sdk::heads::VOCABULARY_DECLARE),
    )
    .map(|head| MemoryOperationDescriptor {
        head: head.into(),
        supports_streaming: head == "fixture.stream",
        requires_streaming: head == "fixture.stream",
        requires_retained_call: head == "fixture.lease",
        nonblocking: false,
    })
    .collect();
    write_frame(
        &mut *output.lock().unwrap(),
        &ServerFrame::Ready {
            protocol_version: if profile == "wrong_version" {
                999
            } else {
                MEMORY_PROCESS_PROTOCOL_VERSION
            },
            memory_version: MEMORY_PROTOCOL_VERSION,
            operations,
        },
        max,
    )
    .unwrap();
    if profile == "crash_while_writing" {
        let mut prefix = [0; 8];
        std::io::Read::read_exact(&mut input, &mut prefix).unwrap();
        std::fs::write(root.join("write-started"), b"started").unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !root.join("crash-now").exists() {
            assert!(std::time::Instant::now() < deadline, "parent never requested fixture crash");
            std::thread::sleep(Duration::from_millis(1));
        }
        std::process::exit(23);
    }
    if profile == "shutdown_while_writing" {
        let mut prefix = [0; 8];
        input.read_exact(&mut prefix).unwrap();
        std::fs::write(root.join("write-started"), b"started").unwrap();
        wait_file(&root.join("read-now"));
        input = Box::new(std::io::Read::chain(std::io::Cursor::new(prefix), input));
    }
    if profile == "stalled_reader" {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !root.join("read-now").exists() {
            assert!(std::time::Instant::now() < deadline, "parent never released pipe reader");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    let cancelled = Arc::new(AtomicBool::new(false));
    let leases = Arc::new(Mutex::new(BTreeSet::new()));
    let mut workers = Vec::new();
    let mut count = 0;
    loop {
        match read_frame::<_, ClientFrame>(&mut input, max).unwrap() {
            None | Some(ClientFrame::Shutdown) => break,
            Some(ClientFrame::Release { request_id }) => {
                leases.lock().unwrap().remove(&request_id.0);
            }
            Some(ClientFrame::Hello { .. }) => panic!("duplicate Hello"),
            Some(ClientFrame::Invoke {
                request_id,
                message,
                stream,
            }) => {
                if profile == "crash" {
                    std::fs::write(root.join("attempts"), "1").unwrap();
                    std::process::exit(17);
                }
                if profile == "reject" && message.head == "fixture.write" {
                    write_frame(
                        &mut *output.lock().unwrap(),
                        &ServerFrame::Rejected {
                            request_id,
                            fault: MemoryFault::protocol(
                                "error/fixture.rejected",
                                "request not admitted",
                            )
                            .with_commit_stage(CommitStage::BeforeCommit),
                        },
                        max,
                    )
                    .unwrap();
                    continue;
                }
                write_frame(
                    &mut *output.lock().unwrap(),
                    &ServerFrame::Accepted { request_id },
                    max,
                )
                .unwrap();
                count += 1;
                let root = root.clone();
                let output = output.clone();
                let cancelled = cancelled.clone();
                let lease_result = match message.head.as_str() {
                    "fixture.lease" => {
                        leases.lock().unwrap().insert(request_id.0);
                        Some(encode(&request_id.0).unwrap())
                    }
                    "fixture.validate" => Some(
                        encode(
                            &leases
                                .lock()
                                .unwrap()
                                .contains(&decode::<u64>(&message.args).unwrap()),
                        )
                        .unwrap(),
                    ),
                    _ => None,
                };
                workers.push(std::thread::spawn(move || {
                    if stream {
                        for index in 0..100 {
                            if cancelled.load(Ordering::Acquire) {
                                break;
                            }
                            write_frame(
                                &mut *output.lock().unwrap(),
                                &ServerFrame::Event {
                                    request_id,
                                    event: MemoryStreamEvent::Notice(MemoryMessage {
                                        head: "fixture.progress".into(),
                                        args: encode(&index).unwrap(),
                                    }),
                                },
                                max,
                            )
                            .unwrap();
                            std::thread::sleep(Duration::from_millis(2));
                        }
                    }
                    if message.head == "fixture.write" {
                        std::thread::sleep(Duration::from_millis(50));
                        std::fs::write(
                            root.join("written"),
                            decode::<String>(&message.args).unwrap(),
                        )
                        .unwrap();
                    }
                    write_frame(
                        &mut *output.lock().unwrap(),
                        &ServerFrame::Event {
                            request_id,
                            event: MemoryStreamEvent::Completed(MemoryCompletion {
                                version: MEMORY_PROTOCOL_VERSION,
                                request_id,
                                notices: vec![],
                                result: Ok(MemoryMessage {
                                    head: message.head,
                                    args: lease_result.unwrap_or(message.args),
                                }),
                            }),
                        },
                        max,
                    )
                    .unwrap();
                }));
            }
        }
    }
    cancelled.store(true, Ordering::Release);
    for worker in workers {
        worker.join().unwrap();
    }
    if profile == "carrier_missing" || profile == "carrier_before_vocabulary" {
        std::fs::write(root.join("closed-after-capability-check"), count.to_string()).unwrap();
    }
    write_frame(
        &mut *output.lock().unwrap(),
        &ServerFrame::Closed {
            receipt: MemoryCloseReceipt {
                completed_requests: count,
                undelivered_results: 0,
            },
        },
        max,
    )
    .unwrap();
    if profile == "wait_exit" {
        std::fs::write(root.join("closed"), b"sent").unwrap();
        wait_file(&root.join("exit-now"));
    }
}

fn startup_plugins_require_registration_capability() {
    let root = tempfile::tempdir().unwrap();
    let mut options = config(root.path(), "carrier_missing");
    options
        .vocabulary_plugins
        .push(MemoryOperationProcessConfig::new(root.path().join("must-not-launch.exe")));
    let fault = MemrivaClient::spawn(&options)
        .err()
        .expect("engine cannot register providers");
    assert_eq!(fault.code, "error/memory.operation_unknown");
    assert_eq!(fault.commit_stage, Some(CommitStage::BeforeCommit));
    assert_eq!(
        std::fs::read_to_string(root.path().join("closed-after-capability-check")).unwrap(),
        "0"
    );
}
