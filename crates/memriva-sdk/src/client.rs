use crate::inbox::Inbox;
use crate::process_state::ProcessLifecycle;
use crate::wire::{read_frame, write_frame};
use crate::*;
use std::collections::{BTreeMap, VecDeque};
use std::ffi::OsString;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// The carrier supplies the executable and data namespace explicitly. There is
/// no PATH search, downloaded code, or fallback to an in-process engine.
#[derive(Debug, Clone)]
pub struct MemrivaProcessConfig {
    pub executable: PathBuf,
    pub data_root: PathBuf,
    /// Source profile selector, not a tenant or storage-isolation boundary.
    pub profile: String,
    pub max_frame_bytes: usize,
    pub pending_requests: NonZeroUsize,
    pub startup_timeout: Duration,
    /// Physical lifecycle observations, including initialization and safe shutdown.
    /// Dropping the receiver detaches observation; it never cancels accepted work.
    pub process_events: Option<mpsc::Sender<MemrivaProcessState>>,
    /// Applied before this client is published. Empty preserves the engine defaults.
    pub vocabulary: crate::api::MemoryVocabulary,
    /// SDK-only operation processes queried before this connection is published.
    /// Their declarations are registered with the engine as one atomic batch.
    pub vocabulary_plugins: Vec<MemoryOperationProcessConfig>,
}
impl MemrivaProcessConfig {
    pub fn new(
        executable: impl Into<PathBuf>,
        data_root: impl Into<PathBuf>,
        profile: impl Into<String>,
    ) -> Self {
        Self {
            executable: executable.into(),
            data_root: data_root.into(),
            profile: profile.into(),
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            pending_requests: NonZeroUsize::new(16).expect("nonzero default"),
            startup_timeout: Duration::from_secs(30),
            process_events: None,
            vocabulary: crate::api::MemoryVocabulary::default(),
            vocabulary_plugins: Vec::new(),
        }
    }
}

/// A process serving a MemoryOperationBus, without any engine or data-root contract.
/// Arguments are passed literally; the caller chooses the executable explicitly.
#[derive(Debug, Clone)]
pub struct MemoryOperationProcessConfig {
    pub executable: PathBuf,
    pub args: Vec<OsString>,
    pub max_frame_bytes: usize,
    pub pending_requests: NonZeroUsize,
    pub startup_timeout: Duration,
    pub process_events: Option<mpsc::Sender<MemrivaProcessState>>,
}
impl MemoryOperationProcessConfig {
    pub fn new(executable: impl Into<PathBuf>) -> Self {
        Self {
            executable: executable.into(),
            args: Vec::new(),
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            pending_requests: NonZeroUsize::new(16).expect("nonzero default"),
            startup_timeout: Duration::from_secs(30),
            process_events: None,
        }
    }
}

#[must_use]
#[derive(Debug, Clone, Copy)]
pub struct MemrivaProcessReceipt {
    pub memory: MemoryCloseReceipt,
    pub exit_code: Option<i32>,
}

struct State {
    closing: bool,
    next_request: u64,
    failure: Option<MemoryFault>,
    pending: BTreeMap<u64, Arc<Inbox>>,
    outgoing: VecDeque<ClientFrame>,
}
struct Shared {
    changed: Condvar,
    state: Mutex<State>,
    max_frame_bytes: usize,
    pending_limit: usize,
    lifecycle: ProcessLifecycle,
}
struct Process {
    child: Child,
    reader: JoinHandle<Result<MemoryCloseReceipt, MemoryFault>>,
    writer: JoinHandle<Result<(), MemoryFault>>,
}

struct ProcessOwner {
    running: Option<Process>,
    closed: Option<Result<MemrivaProcessReceipt, MemoryFault>>,
}

/// Owns one local binary. Explicit shutdown returns a receipt after draining
/// accepted work AND reaping the child. Drop performs the same safe shutdown.
/// Shutdown has no forced-kill timeout: accepted writes must retain their outcome.
pub struct MemrivaClient {
    shared: Arc<Shared>,
    operations: BTreeMap<String, MemoryOperationDescriptor>,
    synchronous: Mutex<()>,
    process: Mutex<ProcessOwner>,
}

impl MemrivaClient {
    pub(crate) fn spawn_unconfigured(config: &MemrivaProcessConfig) -> Result<Self, MemoryFault> {
        if !config.executable.is_absolute()
            || !config.data_root.is_absolute()
            || config.profile.is_empty()
            || config.max_frame_bytes == 0
            || config.max_frame_bytes > u32::MAX as usize
        {
            return Err(MemoryFault::arguments(
                "absolute executable/data paths, a profile and a valid frame limit are required",
            ));
        }
        let mut command = Command::new(&config.executable);
        command
            .arg("--stdio")
            .arg("--data-root")
            .arg(&config.data_root)
            .arg("--profile")
            .arg(&config.profile)
            .arg("--max-frame-bytes")
            .arg(config.max_frame_bytes.to_string())
            .arg("--pending-requests")
            .arg(config.pending_requests.get().to_string());
        Self::spawn_command(
            command,
            config.max_frame_bytes,
            config.pending_requests,
            config.startup_timeout,
            config.process_events.clone(),
            MemrivaProcessKind::Memory,
        )
    }

    pub fn spawn(config: &MemrivaProcessConfig) -> Result<Self, MemoryFault> {
        let client = Self::spawn_unconfigured(config)?;
        client
            .shared
            .lifecycle
            .phase(MemrivaProcessPhase::ConfiguringVocabulary);
        let configured = crate::api::vocabulary::configure_startup(
            config,
            |head| client.operations.contains_key(head),
            |head, args| client.emit(head, args).map(MemoryCall::process),
        );
        if let Err(mut fault) = configured {
            if fault.commit_stage.is_none() {
                fault = fault.with_commit_stage(CommitStage::BeforeCommit);
            }
            client.configuration_failed(fault.clone());
            if let Err(close) = client.shutdown() {
                fault
                    .message
                    .push_str(&format!("; candidate shutdown: {close}"));
            }
            return Err(fault);
        }
        client.shared.lifecycle.phase(MemrivaProcessPhase::Ready);
        Ok(client)
    }

    /// Connect an independent plugin through the same transport and shutdown rules.
    pub fn spawn_operations(config: &MemoryOperationProcessConfig) -> Result<Self, MemoryFault> {
        if !config.executable.is_absolute()
            || config.max_frame_bytes == 0
            || config.max_frame_bytes > u32::MAX as usize
        {
            return Err(MemoryFault::arguments(
                "absolute operation executable and valid frame limit required",
            ));
        }
        let mut command = Command::new(&config.executable);
        command.args(&config.args);
        Self::spawn_command(
            command,
            config.max_frame_bytes,
            config.pending_requests,
            config.startup_timeout,
            config.process_events.clone(),
            MemrivaProcessKind::OperationPlugin,
        )
        .inspect(|client| client.shared.lifecycle.phase(MemrivaProcessPhase::Ready))
    }

    fn spawn_command(
        mut command: Command,
        max_frame_bytes: usize,
        pending_requests: NonZeroUsize,
        startup_timeout: Duration,
        process_events: Option<mpsc::Sender<MemrivaProcessState>>,
        kind: MemrivaProcessKind,
    ) -> Result<Self, MemoryFault> {
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            command.creation_flags(0x0800_0000); // CREATE_NO_WINDOW: the carrier owns presentation.
        }
        let lifecycle = ProcessLifecycle::new(process_events, kind);
        let mut child = command.spawn().map_err(|error| {
            let fault = process_fault(error.to_string());
            lifecycle.failed(fault.clone());
            fault
        })?;
        lifecycle.attached(child.id());
        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let shared = Arc::new(Shared {
            changed: Condvar::new(),
            state: Mutex::new(State {
                closing: false,
                next_request: 1,
                failure: None,
                pending: BTreeMap::new(),
                outgoing: VecDeque::new(),
            }),
            max_frame_bytes,
            pending_limit: pending_requests.get(),
            lifecycle,
        });
        let sending = shared.clone();
        let writer = thread::spawn(move || {
            let result = write_input(stdin, &sending);
            if let Err(error) = &result {
                sending.fail(error.clone());
            }
            result
        });
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let receiving = shared.clone();
        let reader = thread::spawn(move || {
            let result = read_output(stdout, &receiving, ready_tx);
            if let Err(error) = &result {
                receiving.fail(error.clone());
            }
            result
        });
        let hello = shared.send(ClientFrame::Hello {
            protocol_version: MEMORY_PROCESS_PROTOCOL_VERSION,
            memory_version: MEMORY_PROTOCOL_VERSION,
        });
        let ready = hello.and_then(|()| {
            ready_rx
                .recv_timeout(startup_timeout)
                .map_err(|error| process_fault(format!("startup handshake failed: {error}")))?
        });
        let operations = match ready {
            Ok(operations) => operations,
            Err(error) => {
                // No operation was admitted before Ready. Terminating a failed
                // startup cannot turn an accepted fact mutation into a rollback.
                shared.fail(error.clone());
                if child
                    .try_wait()
                    .map_err(|e| process_fault(e.to_string()))?
                    .is_none()
                {
                    child.kill().map_err(|e| process_fault(e.to_string()))?;
                }
                let status = child.wait().map_err(|e| process_fault(e.to_string()))?;
                shared.lifecycle.exited(status, None, Some(error.clone()));
                shared.changed.notify_all();
                let writer_result = writer
                    .join()
                    .map_err(|_| process_fault("startup writer panicked"))
                    .and_then(|result| result);
                let error = match writer_result {
                    Err(writer_error) if writer_error != error => MemoryFault {
                        message: format!("{}; writer: {}", error.message, writer_error),
                        ..error
                    },
                    _ => error,
                };
                let reader_result = reader
                    .join()
                    .map_err(|_| process_fault("startup reader panicked"))?;
                return Err(match reader_result {
                    Ok(_) => error,
                    Err(reader_error) => MemoryFault {
                        message: format!("{}; reader: {}", error.message, reader_error),
                        ..error
                    },
                });
            }
        };
        Ok(Self {
            shared,
            operations,
            synchronous: Mutex::new(()),
            process: Mutex::new(ProcessOwner {
                running: Some(Process {
                    child,
                    reader,
                    writer,
                }),
                closed: None,
            }),
        })
    }
    /// State inspection does not acquire the process owner lock or wait for exit.
    pub fn process_state(&self) -> MemrivaProcessState {
        self.shared.lifecycle.snapshot()
    }
    pub(crate) fn configuring_vocabulary(&self) {
        self.shared
            .lifecycle
            .phase(MemrivaProcessPhase::ConfiguringVocabulary);
    }
    pub(crate) fn configuration_failed(&self, fault: MemoryFault) {
        self.shared.lifecycle.failed(fault);
    }
    pub(crate) fn configured(&self) {
        self.shared.lifecycle.phase(MemrivaProcessPhase::Ready);
    }
    pub fn capabilities(&self) -> impl Iterator<Item = &MemoryOperationDescriptor> {
        self.operations.values()
    }
    pub fn process_id(&self) -> Result<u32, MemoryFault> {
        self.process
            .lock()
            .map_err(|_| poisoned())?
            .running
            .as_ref()
            .map(|p| p.child.id())
            .ok_or_else(|| process_fault("process already closed"))
    }
    /// Success reserves a bounded outgoing slot only. Pipe I/O runs on the writer;
    /// Queued, Sent and Accepted remain separately observable on the call.
    pub fn emit(&self, head: &str, args: Vec<MemoryValue>) -> Result<MemrivaCall, MemoryFault> {
        self.start(head, args, false)
    }
    pub fn stream_emit(
        &self,
        head: &str,
        args: Vec<MemoryValue>,
    ) -> Result<MemrivaCall, MemoryFault> {
        self.start(head, args, true)
    }
    pub fn sync_emit(
        &self,
        head: &str,
        args: Vec<MemoryValue>,
    ) -> Result<MemoryCompletion, MemoryFault> {
        let _serial = self.synchronous.lock().map_err(|_| poisoned())?;
        if self.operation(head)?.requires_retained_call {
            return Err(crate::endpoint::retained_call_required());
        }
        self.emit(head, args)?.receive()
    }
    fn operation(&self, head: &str) -> Result<&MemoryOperationDescriptor, MemoryFault> {
        self.operations.get(head).ok_or_else(|| {
            MemoryFault::protocol(
                "error/memory.operation_unknown",
                format!("operation `{head}` is not advertised"),
            )
        })
    }
    fn start(
        &self,
        head: &str,
        args: Vec<MemoryValue>,
        stream: bool,
    ) -> Result<MemrivaCall, MemoryFault> {
        let operation = self.operation(head)?;
        if stream && !operation.supports_streaming {
            return Err(MemoryFault::protocol(
                "error/memory.stream_unsupported",
                "operation does not declare read-only streaming support",
            ));
        }
        if !stream && operation.requires_streaming {
            return Err(MemoryFault::protocol(
                "error/memory.stream_required",
                "operation requires streaming delivery",
            ));
        }
        let mut state = if operation.nonblocking {
            self.shared.state.try_lock().map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => {
                    MemoryFault::protocol("error/memory.busy", "process admission is busy")
                        .with_commit_stage(CommitStage::BeforeCommit)
                }
                std::sync::TryLockError::Poisoned(_) => poisoned(),
            })?
        } else {
            self.shared.state.lock().map_err(|_| poisoned())?
        };
        if let Some(error) = &state.failure {
            return Err(error.clone().with_commit_stage(CommitStage::BeforeCommit));
        }
        if state.closing {
            return Err(process_fault("memory process is closing")
                .with_commit_stage(CommitStage::BeforeCommit));
        }
        if state.pending.len() >= self.shared.pending_limit {
            return Err(MemoryFault::protocol(
                "error/memory.queue_full",
                "retained request limit reached",
            ));
        }
        let id = MemoryRequestId(state.next_request);
        state.next_request = state
            .next_request
            .checked_add(1)
            .ok_or_else(|| process_fault("request ID exhausted"))?;
        let inbox = Arc::new(Inbox::default());
        state.pending.insert(id.0, inbox.clone());
        let frame = ClientFrame::Invoke {
            request_id: id,
            message: MemoryMessage {
                head: head.into(),
                args,
            },
            stream,
        };
        state.outgoing.push_back(frame);
        drop(state);
        self.shared.changed.notify_one();
        Ok(MemrivaCall {
            id,
            inbox,
            shared: self.shared.clone(),
            finished: false,
            streaming: stream,
            requires_retention: operation.requires_retained_call,
        })
    }
    /// Stop SDK admission immediately. Unsent calls are rejected before commit;
    /// an in-flight frame finishes intact before the writer sends Shutdown.
    pub fn request_shutdown(&self) -> Result<(), MemoryFault> {
        self.shared.begin_shutdown()
    }
    pub fn shutdown(&self) -> Result<MemrivaProcessReceipt, MemoryFault> {
        let mut process = self.process.lock().map_err(|_| poisoned())?;
        if let Some(result) = &process.closed {
            return result.clone();
        }
        let mut owner = process
            .running
            .take()
            .expect("process has one shutdown owner");
        let close = self.request_shutdown();
        let written = owner
            .writer
            .join()
            .map_err(|_| process_fault("memory process writer panicked"))
            .and_then(|result| result);
        let terminal = owner
            .reader
            .join()
            .map_err(|_| process_fault("memory process reader panicked"))
            .and_then(|result| result);
        self.shared
            .lifecycle
            .phase(MemrivaProcessPhase::WaitingForExit);
        let status = match owner.child.wait() {
            Ok(status) => status,
            Err(error) => {
                let fault = process_fault(error.to_string());
                self.shared.lifecycle.failed(fault.clone());
                process.closed = Some(Err(fault.clone()));
                return Err(fault);
            }
        };
        let received = terminal.as_ref().ok().copied();
        let mut result = close.and(written).and(terminal).and_then(|memory| {
            if !status.success() {
                return Err(process_fault(format!("memory process exited with {status}")));
            }
            Ok(MemrivaProcessReceipt {
                memory,
                exit_code: status.code(),
            })
        });
        // Only Child::wait publishes exit evidence. Closed on the pipe is an
        // earlier phase and never permits a replacement process on its own.
        if result.is_err()
            && let Some(fault) = &self.shared.state.lock().map_err(|_| poisoned())?.failure
        {
            result = Err(fault.clone());
        }
        self.shared
            .lifecycle
            .exited(status, received, result.as_ref().err().cloned());
        // Configuration failure and safe teardown are different facts. Cache the
        // teardown result itself; observing a failed candidate must not invent a
        // second shutdown failure after Closed + successful Child::wait.
        process.closed = Some(result.clone());
        result
    }
}
impl Drop for MemrivaClient {
    fn drop(&mut self) {
        let running = match self.process.get_mut() {
            Ok(value) => value.running.is_some(),
            Err(_) => true,
        };
        if running && let Err(error) = self.shutdown() {
            eprintln!("Memriva safe shutdown failed: {error}");
        }
    }
}

#[must_use]
pub struct MemrivaCall {
    id: MemoryRequestId,
    inbox: Arc<Inbox>,
    shared: Arc<Shared>,
    finished: bool,
    streaming: bool,
    requires_retention: bool,
}
impl MemrivaCall {
    pub fn request_id(&self) -> MemoryRequestId {
        self.id
    }
    pub fn acceptance(&self) -> Result<MemoryCallAcceptance, MemoryFault> {
        self.inbox.acceptance()
    }
    pub fn receive_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<MemoryStreamEvent>, MemoryFault> {
        if self.finished {
            return Err(MemoryFault::protocol(
                "error/memory.consumed",
                "terminal already consumed",
            ));
        }
        let event = self.inbox.receive(timeout)?;
        if matches!(event, Some(MemoryStreamEvent::Completed(_))) {
            self.finished = true;
        }
        Ok(event)
    }
    pub fn receive(mut self) -> Result<MemoryCompletion, MemoryFault> {
        if self.requires_retention || self.streaming {
            return Err(crate::endpoint::retained_call_required());
        }
        loop {
            match self.receive_timeout(Duration::from_secs(60))? {
                Some(MemoryStreamEvent::Completed(completion)) => return Ok(completion),
                Some(MemoryStreamEvent::Notice(_)) => {
                    return Err(MemoryFault::protocol(
                        "error/memory.process_reply",
                        "ordinary call returned a streamed notice",
                    ));
                }
                None => {}
            }
        }
    }
}
impl Drop for MemrivaCall {
    fn drop(&mut self) {
        self.inbox.stop_observing();
        if let Err(error) = self.shared.release(&self.inbox) {
            self.shared.fail(error);
        }
    }
}
impl Shared {
    fn send(&self, frame: ClientFrame) -> Result<(), MemoryFault> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        if state.closing || state.failure.is_some() {
            return Err(process_fault("process input closed"));
        }
        state.outgoing.push_back(frame);
        self.changed.notify_one();
        Ok(())
    }
    fn release(&self, inbox: &Inbox) -> Result<(), MemoryFault> {
        // Drop never writes to a pipe or needs an outgoing slot. The writer reclaims
        // this retained slot after sending Release; admission therefore stays bounded.
        let _state = self.state.lock().map_err(|_| poisoned())?;
        inbox.release();
        self.changed.notify_one();
        Ok(())
    }
    fn begin_shutdown(&self) -> Result<(), MemoryFault> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        if state.closing {
            return Ok(());
        }
        state.closing = true;
        self.lifecycle.phase(MemrivaProcessPhase::StoppingAdmission);
        let mut unsent = Vec::new();
        // Popped frames are already in flight and retain uncertain/accepted
        // semantics. Only queued Invoke frames can be proven never transmitted.
        while let Some(frame) = state.outgoing.pop_front() {
            if let ClientFrame::Invoke { request_id, .. } = frame
                && let Some(inbox) = state.pending.remove(&request_id.0)
            {
                unsent.push(inbox);
            }
        }
        let inboxes: Vec<_> = state.pending.values().cloned().collect();
        drop(state);
        for inbox in inboxes {
            inbox.stop_observing();
        }
        for inbox in unsent {
            inbox.reject(
                MemoryFault::communication(
                    "error/memory.closing",
                    "request withdrawn before transmission at shutdown",
                )
                .with_commit_stage(CommitStage::BeforeCommit),
            )?;
        }
        self.changed.notify_all();
        Ok(())
    }
    fn fail(&self, failure: MemoryFault) {
        let failure = failure.with_commit_stage(CommitStage::Uncertain);
        match self.state.lock() {
            Ok(mut state) => {
                let failure = state.failure.get_or_insert(failure).clone();
                self.lifecycle.failed(failure.clone());
                // Frames still in the bounded queue provably never reached the pipe.
                // Only the popped/in-flight frame and earlier calls are uncertain.
                let unsent: std::collections::BTreeSet<_> = state
                    .outgoing
                    .drain(..)
                    .filter_map(|frame| match frame {
                        ClientFrame::Invoke { request_id, .. } => Some(request_id.0),
                        _ => None,
                    })
                    .collect();
                for (id, inbox) in &state.pending {
                    if unsent.contains(id) {
                        if let Err(error) = inbox
                            .reject(failure.clone().with_commit_stage(CommitStage::BeforeCommit))
                        {
                            eprintln!("Memriva queued request verdict failed: {error}");
                        }
                    } else {
                        inbox.fail(failure.clone());
                    }
                }
                self.changed.notify_all();
            }
            Err(_) => eprintln!("{}", poisoned()),
        }
    }
}
/// All pipe writes (including Release and Shutdown) have one owner. Queue length
/// is bounded by retained slots; releases reclaim slots only after transmission.
fn write_input(mut input: ChildStdin, shared: &Shared) -> Result<(), MemoryFault> {
    loop {
        let frame = {
            let mut state = shared.state.lock().map_err(|_| poisoned())?;
            loop {
                if let Some(fault) = &state.failure {
                    return Err(fault.clone());
                }
                if state.closing {
                    break ClientFrame::Shutdown;
                }
                if let Some((&id, _)) = state
                    .pending
                    .iter()
                    .find(|(_, inbox)| inbox.is_released() && inbox.is_transmitted())
                {
                    break ClientFrame::Release {
                        request_id: MemoryRequestId(id),
                    };
                }
                if let Some(frame) = state.outgoing.pop_front() {
                    break frame;
                }
                state = shared.changed.wait(state).map_err(|_| poisoned())?;
            }
        };
        let result = write_frame(&mut input, &frame, shared.max_frame_bytes);
        if let Err(error) = result {
            if error.origin == MemoryFaultOrigin::Protocol
                && let ClientFrame::Invoke { request_id, .. } = &frame
            {
                let inbox = shared
                    .state
                    .lock()
                    .map_err(|_| poisoned())?
                    .pending
                    .remove(&request_id.0);
                if let Some(inbox) = inbox {
                    inbox.reject(error.with_commit_stage(CommitStage::BeforeCommit))?;
                }
                continue;
            }
            return Err(error);
        }
        match frame {
            ClientFrame::Invoke { request_id, .. } => {
                if let Some(inbox) = process_inbox(shared, request_id)? {
                    inbox.sent()?;
                }
            }
            ClientFrame::Release { request_id } => {
                shared
                    .state
                    .lock()
                    .map_err(|_| poisoned())?
                    .pending
                    .remove(&request_id.0);
            }
            ClientFrame::Shutdown => {
                shared.lifecycle.phase(MemrivaProcessPhase::Draining);
                return Ok(());
            }
            ClientFrame::Hello { .. } => {}
        }
    }
}

fn read_output(
    mut output: std::process::ChildStdout,
    shared: &Shared,
    ready: mpsc::SyncSender<Result<BTreeMap<String, MemoryOperationDescriptor>, MemoryFault>>,
) -> Result<MemoryCloseReceipt, MemoryFault> {
    let handshake = (|| {
        let initial = read_frame::<_, ServerFrame>(&mut output, shared.max_frame_bytes)?
            .ok_or_else(|| process_fault("process exited before Ready"))?;
        let operations = match initial {
            ServerFrame::Ready {
                protocol_version,
                memory_version,
                operations,
            } if protocol_version == MEMORY_PROCESS_PROTOCOL_VERSION
                && memory_version == MEMORY_PROTOCOL_VERSION =>
            {
                let mut unique = BTreeMap::new();
                for operation in operations {
                    if unique.insert(operation.head.clone(), operation).is_some() {
                        return Err(MemoryFault::protocol(
                            "error/memory.process_reply",
                            "duplicate advertised operation",
                        ));
                    }
                }
                unique
            }
            ServerFrame::Fault { fault } => return Err(fault),
            _ => {
                return Err(MemoryFault::protocol(
                    "error/memory.process_version",
                    "invalid process handshake",
                ));
            }
        };
        Ok(operations)
    })();
    match handshake {
        Ok(operations) => ready
            .send(Ok(operations))
            .map_err(|_| process_fault("startup owner disappeared"))?,
        Err(error) => {
            ready
                .send(Err(error.clone()))
                .map_err(|_| process_fault("startup owner disappeared"))?;
            return Err(error);
        }
    }
    loop {
        let frame = read_frame::<_, ServerFrame>(&mut output, shared.max_frame_bytes)?
            .ok_or_else(|| process_fault("process output ended without a close receipt"))?;
        let (id, event) = match frame {
            ServerFrame::Event { request_id, event } => {
                if let MemoryStreamEvent::Completed(completion) = &event
                    && (completion.request_id != request_id
                        || completion.version != MEMORY_PROTOCOL_VERSION)
                {
                    return Err(MemoryFault::protocol(
                        "error/memory.process_reply",
                        "mismatched completion identity or version",
                    ));
                }
                (request_id, event)
            }
            ServerFrame::Accepted { request_id } => {
                if let Some(inbox) = process_inbox(shared, request_id)? {
                    inbox.accepted()?;
                }
                continue;
            }
            ServerFrame::Rejected { request_id, fault } => {
                if let Some(inbox) = process_inbox(shared, request_id)? {
                    inbox.reject(fault)?;
                }
                continue;
            }
            ServerFrame::Closed { receipt } => {
                let state = shared.state.lock().map_err(|_| poisoned())?;
                if !state.closing {
                    return Err(process_fault("unsolicited process close"));
                }
                for inbox in state.pending.values() {
                    inbox.fail(
                        process_fault("observation ended at process shutdown")
                            .with_commit_stage(CommitStage::Uncertain),
                    );
                }
                shared.lifecycle.closed(receipt);
                return Ok(receipt);
            }
            ServerFrame::Fault { fault } => return Err(fault),
            ServerFrame::Ready { .. } => {
                return Err(MemoryFault::protocol("error/memory.process_reply", "duplicate Ready"));
            }
        };
        let inbox = process_inbox(shared, id)?;
        if let Some(inbox) = inbox {
            inbox.push(event)?;
        }
    }
}
fn process_fault(message: impl Into<String>) -> MemoryFault {
    MemoryFault::communication("error/memory.process", message)
}
fn poisoned() -> MemoryFault {
    process_fault("process client lock poisoned")
}

fn process_inbox(shared: &Shared, id: MemoryRequestId) -> Result<Option<Arc<Inbox>>, MemoryFault> {
    let state = shared.state.lock().map_err(|_| poisoned())?;
    if id.0 == 0 || id.0 >= state.next_request {
        return Err(MemoryFault::protocol(
            "error/memory.process_reply",
            "unknown process request ID",
        ));
    }
    Ok(state.pending.get(&id.0).cloned())
}
