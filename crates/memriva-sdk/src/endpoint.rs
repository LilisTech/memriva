use crate::CommitStage;
use crate::{
    MEMORY_PROTOCOL_VERSION, MemoryCall, MemoryCallContext, MemoryCloseReceipt, MemoryCompletion,
    MemoryConnectionLimits, MemoryFault, MemoryMessage, MemoryOperationBus, MemoryRequestId,
    MemoryStreamCall, MemoryStreamEvent, MemoryValue,
};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::Duration;

struct Invocation {
    context: MemoryCallContext,
    message: MemoryMessage,
    reply: Reply,
}

enum Reply {
    Complete(mpsc::Sender<MemoryCompletion>),
    Stream(mpsc::SyncSender<MemoryStreamEvent>),
}

struct Worker {
    sender: mpsc::SyncSender<Invocation>,
    join: JoinHandle<MemoryCloseReceipt>,
    next_id: u64,
}

/// One explicit endpoint. Arc sharing shares this instance; constructing another does not.
/// Dropping the endpoint stops admission and drains accepted work. Explicit close also joins it.
pub struct Memory {
    operations: Arc<MemoryOperationBus>,
    limits: MemoryConnectionLimits,
    worker: Mutex<Option<Worker>>,
    synchronous: Mutex<()>,
    inline_completed: AtomicU64,
    remote: Option<crate::MemrivaClient>,
}

impl Memory {
    pub fn new(operations: MemoryOperationBus, limits: MemoryConnectionLimits) -> Self {
        Self {
            operations: Arc::new(operations),
            limits,
            worker: Mutex::new(None),
            synchronous: Mutex::new(()),
            remote: None,
            inline_completed: AtomicU64::new(0),
        }
    }

    /// Launch an explicitly selected binary; never falls back to a local engine.
    pub fn spawn(config: &crate::MemrivaProcessConfig) -> Result<Self, MemoryFault> {
        let mut memory = Self::new(MemoryOperationBus::new(), MemoryConnectionLimits::default());
        memory.remote = Some(crate::MemrivaClient::spawn(config)?);
        Ok(memory)
    }

    pub(crate) fn spawn_for_carrier(
        config: &crate::MemrivaProcessConfig,
    ) -> Result<Self, MemoryFault> {
        let mut memory = Self::new(MemoryOperationBus::new(), MemoryConnectionLimits::default());
        memory.remote = Some(crate::MemrivaClient::spawn_unconfigured(config)?);
        Ok(memory)
    }

    /// Process ownership evidence for carrier supervision; local endpoints have no PID.
    /// Observe physical process state without blocking on a shutdown join.
    pub fn process_state(&self) -> Option<crate::MemrivaProcessState> {
        self.remote
            .as_ref()
            .map(crate::MemrivaClient::process_state)
    }
    /// Stop a remote endpoint before joining it; accepted writes still settle.
    pub fn request_process_shutdown(&self) -> Result<(), MemoryFault> {
        self.remote
            .as_ref()
            .ok_or_else(|| MemoryFault::arguments("endpoint is not a process"))?
            .request_shutdown()
    }
    /// Explicitly reap a shared process endpoint. Local endpoints keep ownership-based close.
    pub fn shutdown_process(&self) -> Result<crate::MemrivaProcessReceipt, MemoryFault> {
        self.remote
            .as_ref()
            .ok_or_else(|| MemoryFault::arguments("endpoint is not a process"))?
            .shutdown()
    }
    pub(crate) fn configuration_failed(&self, fault: MemoryFault) {
        if let Some(remote) = &self.remote {
            remote.configuration_failed(fault);
        }
    }
    pub(crate) fn configure_vocabulary(
        &self,
        config: &crate::MemrivaProcessConfig,
    ) -> Result<(), MemoryFault> {
        let remote = self
            .remote
            .as_ref()
            .ok_or_else(|| MemoryFault::arguments("endpoint is not a process"))?;
        remote.configuring_vocabulary();
        crate::api::vocabulary::configure_startup(
            config,
            |head| remote.capabilities().any(|op| op.head == head),
            |head, args| self.emit(head, args),
        )?;
        remote.configured();
        Ok(())
    }
    pub fn process_id(&self) -> Result<Option<u32>, MemoryFault> {
        self.remote
            .as_ref()
            .map(crate::MemrivaClient::process_id)
            .transpose()
    }

    pub fn operation_descriptors(&self) -> Vec<crate::MemoryOperationDescriptor> {
        if let Some(remote) = &self.remote {
            return remote.capabilities().cloned().collect();
        }
        self.operations
            .operations
            .iter()
            .map(|(head, operation)| crate::MemoryOperationDescriptor {
                head: head.clone(),
                supports_streaming: operation.supports_streaming(),
                requires_streaming: operation.requires_streaming(),
                requires_retained_call: operation.requires_retained_call(),
                nonblocking: operation.nonblocking(),
            })
            .collect()
    }

    pub fn capabilities(&self) -> impl Iterator<Item = &str> {
        self.remote
            .iter()
            .flat_map(|remote| {
                remote
                    .capabilities()
                    .map(|operation| operation.head.as_str())
            })
            .chain(self.operations.capabilities())
    }

    /// Synchronous callers exclude one another through terminal consumption. Ordinary emit
    /// still admits queued work; the worker executes ordinary calls in FIFO order. Registered
    /// nonblocking delivery operations inspect in-memory state immediately, including while
    /// the worker is busy; they may not perform fact mutations or I/O.
    /// The lock belongs to this connection, not to another instance or the storage backend.
    pub fn sync_emit(
        &self,
        head: &str,
        args: Vec<MemoryValue>,
    ) -> Result<MemoryCompletion, MemoryFault> {
        if let Some(remote) = &self.remote {
            return remote.sync_emit(head, args);
        }
        if self
            .operations
            .operations
            .get(head)
            .is_some_and(|operation| operation.requires_retained_call())
        {
            return Err(retained_call_required());
        }
        {
            let worker = self.worker.lock().map_err(|error| {
                MemoryFault::communication("error/memory.admission", error.to_string())
            })?;
            if worker
                .as_ref()
                .is_some_and(|worker| worker.join.thread().id() == thread::current().id())
            {
                return Err(reentrant());
            }
        }
        let _synchronous = self
            .synchronous
            .lock()
            .map_err(|error| MemoryFault::communication("error/memory.sync", error.to_string()))?;
        self.emit(head, args)?.receive()
    }

    /// Local admission never waits for work or queue space. Its short lock also serializes
    /// first-use worker creation; no operation runs while it is held. A process endpoint
    /// instead writes to its pipe (which can apply backpressure): success proves sending
    /// only. Inspect `MemoryCall::acceptance` or await the terminal result for admission.
    pub fn emit(&self, head: &str, args: Vec<MemoryValue>) -> Result<MemoryCall, MemoryFault> {
        if let Some(remote) = &self.remote {
            return remote.emit(head, args).map(MemoryCall::process);
        }
        if self
            .operations
            .operations
            .get(head)
            .is_some_and(|operation| operation.requires_streaming())
        {
            return Err(MemoryFault::protocol(
                "error/memory.stream_required",
                "operation requires stream_emit; request was not accepted",
            ));
        }
        let mut slot = if self
            .operations
            .operations
            .get(head)
            .is_some_and(|operation| operation.nonblocking())
        {
            self.worker.try_lock().map_err(|error| match error {
                std::sync::TryLockError::WouldBlock => MemoryFault::communication(
                    "error/memory.busy",
                    "nonblocking admission is busy; request was not accepted",
                ),
                std::sync::TryLockError::Poisoned(error) => {
                    MemoryFault::communication("error/memory.admission", error.to_string())
                }
            })?
        } else {
            self.worker.lock().map_err(|error| {
                MemoryFault::communication("error/memory.admission", error.to_string())
            })?
        };
        if slot.is_none() {
            let (sender, receiver) = mpsc::sync_channel(self.limits.pending_requests.get());
            let operations = Arc::clone(&self.operations);
            let join = thread::Builder::new()
                .name("memory-instance".into())
                .spawn(move || serve(operations, receiver))
                .map_err(|error| {
                    MemoryFault::communication("error/memory.start", error.to_string())
                })?;
            *slot = Some(Worker {
                sender,
                join,
                next_id: 1,
            });
        }
        let worker = slot.as_mut().expect("worker initialized above");
        let request_id = MemoryRequestId(worker.next_id);
        let next_id = worker.next_id.checked_add(1).ok_or_else(|| {
            MemoryFault::communication("error/memory.request_id", "request identifiers exhausted")
        })?;
        let (reply, receiver) = mpsc::channel();
        let lifetime = Arc::new(());
        let requires_retention = self
            .operations
            .operations
            .get(head)
            .is_some_and(|operation| operation.requires_retained_call());
        let context = MemoryCallContext {
            request_id,
            lifetime: Arc::downgrade(&lifetime),
        };
        if let Some(operation) = self
            .operations
            .operations
            .get(head)
            .filter(|op| op.nonblocking())
        {
            worker.next_id = next_id;
            let worker_id = worker.join.thread().id();
            drop(slot);
            let mut notices = Vec::new();
            let result = operation
                .execute(&context, &args, &mut |notice| notices.push(notice))
                .map(|args| MemoryMessage {
                    head: head.into(),
                    args,
                });
            reply
                .send(MemoryCompletion {
                    version: MEMORY_PROTOCOL_VERSION,
                    request_id,
                    notices,
                    result,
                })
                .expect("new inline receiver is owned by this call");
            self.inline_completed.fetch_add(1, Ordering::Relaxed);
            return Ok(MemoryCall::local(LocalMemoryCall {
                request_id,
                receiver: Some(receiver),
                worker_id,
                _lifetime: lifetime,
                requires_retention,
            }));
        }
        let invocation = Invocation {
            context,
            message: MemoryMessage {
                head: head.into(),
                args,
            },
            reply: Reply::Complete(reply),
        };
        worker
            .sender
            .try_send(invocation)
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => MemoryFault::communication(
                    "error/memory.backpressure",
                    "request queue is full; request was not accepted",
                ),
                mpsc::TrySendError::Disconnected(_) => MemoryFault::communication(
                    "error/memory.disconnected",
                    "instance worker is disconnected; request was not accepted",
                ),
            })?;
        worker.next_id = next_id;
        Ok(MemoryCall::local(LocalMemoryCall {
            request_id,
            receiver: Some(receiver),
            worker_id: worker.join.thread().id(),
            _lifetime: lifetime,
            requires_retention,
        }))
    }

    /// Admit a declared read-only operation on the same FIFO worker as ordinary calls.
    /// One queued event applies backpressure instead of accumulating unconsumed batches.
    /// A streaming receiver must be drained or dropped before closing this endpoint.
    pub fn stream_emit(
        &self,
        head: &str,
        args: Vec<MemoryValue>,
    ) -> Result<MemoryStreamCall, MemoryFault> {
        if let Some(remote) = &self.remote {
            return remote
                .stream_emit(head, args)
                .map(MemoryStreamCall::process);
        }
        if !self
            .operations
            .operations
            .get(head)
            .is_some_and(|operation| operation.supports_streaming())
        {
            return Err(MemoryFault::protocol(
                "error/memory.stream_unsupported",
                "operation does not declare read-only streaming support; request was not accepted",
            ));
        }
        let mut slot = self.worker.lock().map_err(|error| {
            MemoryFault::communication("error/memory.admission", error.to_string())
        })?;
        if slot.is_none() {
            let (sender, receiver) = mpsc::sync_channel(self.limits.pending_requests.get());
            let operations = Arc::clone(&self.operations);
            let join = thread::Builder::new()
                .name("memory-instance".into())
                .spawn(move || serve(operations, receiver))
                .map_err(|error| {
                    MemoryFault::communication("error/memory.start", error.to_string())
                })?;
            *slot = Some(Worker {
                sender,
                join,
                next_id: 1,
            });
        }
        let worker = slot.as_mut().expect("worker initialized above");
        let request_id = MemoryRequestId(worker.next_id);
        let next_id = worker.next_id.checked_add(1).ok_or_else(|| {
            MemoryFault::communication("error/memory.request_id", "request identifiers exhausted")
        })?;
        let (reply, receiver) = mpsc::sync_channel(1);
        let lifetime = Arc::new(());
        let invocation = Invocation {
            context: MemoryCallContext {
                request_id,
                lifetime: Arc::downgrade(&lifetime),
            },
            message: MemoryMessage {
                head: head.into(),
                args,
            },
            reply: Reply::Stream(reply),
        };
        worker
            .sender
            .try_send(invocation)
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => MemoryFault::communication(
                    "error/memory.backpressure",
                    "request queue is full; request was not accepted",
                ),
                mpsc::TrySendError::Disconnected(_) => MemoryFault::communication(
                    "error/memory.disconnected",
                    "instance worker is disconnected; request was not accepted",
                ),
            })?;
        worker.next_id = next_id;
        Ok(MemoryStreamCall::local(LocalMemoryStreamCall {
            _lifetime: lifetime,
            request_id,
            receiver: Some(receiver),
            worker_id: worker.join.thread().id(),
        }))
    }

    /// Closing requires ownership of this endpoint and waits for all accepted operations.
    /// For local endpoints, drain or drop streams first to release FIFO backpressure.
    /// A process endpoint revokes its unread observations as part of shutdown.
    /// An in-flight mutation is never cancelled by dropping its result receiver.
    pub fn close(mut self) -> Result<MemoryCloseReceipt, MemoryFault> {
        if let Some(remote) = self.remote.take() {
            return remote.shutdown().map(|receipt| receipt.memory);
        }
        let worker = self
            .worker
            .into_inner()
            .map_err(|error| MemoryFault::communication("error/memory.close", error.to_string()))?;
        let Some(Worker { sender, join, .. }) = worker else {
            return Ok(MemoryCloseReceipt {
                completed_requests: 0,
                undelivered_results: 0,
            });
        };
        drop(sender);
        let mut receipt = join.join().map_err(|panic| {
            let message = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("memory worker panicked with a non-string payload");
            MemoryFault::communication("error/memory.worker_panic", message)
        })?;
        receipt.completed_requests += self.inline_completed.load(Ordering::Relaxed);
        Ok(receipt)
    }
}

/// Per-call return channel: equal request numbers in different instances cannot share replies.
#[must_use]
pub(crate) struct LocalMemoryCall {
    request_id: MemoryRequestId,
    receiver: Option<mpsc::Receiver<MemoryCompletion>>,
    worker_id: thread::ThreadId,
    _lifetime: Arc<()>,
    requires_retention: bool,
}

impl LocalMemoryCall {
    pub fn request_id(&self) -> MemoryRequestId {
        self.request_id
    }

    pub fn try_receive(&mut self) -> Result<Option<MemoryCompletion>, MemoryFault> {
        let receiver = self.receiver.as_ref().ok_or_else(|| {
            MemoryFault::protocol("error/memory.consumed", "terminal result already consumed")
        })?;
        match receiver.try_recv() {
            Ok(completion) => {
                self.receiver = None;
                Ok(Some(completion))
            }
            Err(mpsc::TryRecvError::Empty) => Ok(None),
            Err(mpsc::TryRecvError::Disconnected) => Err(disconnected()),
        }
    }

    /// Timeout does not cancel execution; callers retain this handle and may receive again.
    pub fn receive_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<MemoryCompletion>, MemoryFault> {
        if self.worker_id == thread::current().id() {
            return Err(reentrant());
        }
        let receiver = self.receiver.as_ref().ok_or_else(|| {
            MemoryFault::protocol("error/memory.consumed", "terminal result already consumed")
        })?;
        match receiver.recv_timeout(timeout) {
            Ok(completion) => {
                self.receiver = None;
                Ok(Some(completion))
            }
            Err(mpsc::RecvTimeoutError::Timeout) => Ok(None),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(disconnected()),
        }
    }

    /// Blocking consumption is for a Core worker, never the expression polling path.
    pub fn receive(self) -> Result<MemoryCompletion, MemoryFault> {
        if self.requires_retention {
            return Err(retained_call_required());
        }
        if self.worker_id == thread::current().id() {
            return Err(reentrant());
        }
        let Self {
            receiver,
            _lifetime,
            ..
        } = self;
        let result = receiver
            .ok_or_else(|| {
                MemoryFault::protocol("error/memory.consumed", "terminal result already consumed")
            })?
            .recv()
            .map_err(|_| disconnected());
        drop(_lifetime);
        result
    }
}

/// A read-only call's bounded event channel. The owner survives each intermediate receive.
/// Dropping or canceling it releases backpressure and revokes observation at checkpoints.
#[must_use]
pub(crate) struct LocalMemoryStreamCall {
    // Drop the owner before its receiver: a blocked producer must observe cancellation
    // as soon as disconnection releases its send, rather than briefly continuing to read.
    _lifetime: Arc<()>,
    request_id: MemoryRequestId,
    receiver: Option<mpsc::Receiver<MemoryStreamEvent>>,
    worker_id: thread::ThreadId,
}

impl LocalMemoryStreamCall {
    pub fn request_id(&self) -> MemoryRequestId {
        self.request_id
    }

    pub fn try_receive(&mut self) -> Result<Option<MemoryStreamEvent>, MemoryFault> {
        let receiver = self.receiver.as_ref().ok_or_else(consumed_stream)?;
        match receiver.try_recv() {
            Ok(event) => Ok(Some(self.observe(event))),
            Err(mpsc::TryRecvError::Empty) => Ok(None),
            Err(mpsc::TryRecvError::Disconnected) => Err(disconnected()),
        }
    }

    /// A timeout leaves the stream active. Call cancel or drop the handle to stop observing.
    pub fn receive_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<MemoryStreamEvent>, MemoryFault> {
        if self.worker_id == thread::current().id() {
            return Err(reentrant());
        }
        let receiver = self.receiver.as_ref().ok_or_else(consumed_stream)?;
        match receiver.recv_timeout(timeout) {
            Ok(event) => Ok(Some(self.observe(event))),
            Err(mpsc::RecvTimeoutError::Timeout) => Ok(None),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(disconnected()),
        }
    }

    /// Consume one event; the handle must remain alive until Completed or cancellation.
    pub fn receive(&mut self) -> Result<MemoryStreamEvent, MemoryFault> {
        if self.worker_id == thread::current().id() {
            return Err(reentrant());
        }
        let event = self
            .receiver
            .as_ref()
            .ok_or_else(consumed_stream)?
            .recv()
            .map_err(|_| disconnected())?;
        Ok(self.observe(event))
    }

    /// Cancel only this read-only stream. Accepted mutation calls have a separate lifetime.
    pub fn cancel(self) {
        drop(self);
    }

    fn observe(&mut self, event: MemoryStreamEvent) -> MemoryStreamEvent {
        if matches!(&event, MemoryStreamEvent::Completed(_)) {
            self.receiver = None;
        }
        event
    }
}

fn consumed_stream() -> MemoryFault {
    MemoryFault::protocol("error/memory.consumed", "terminal stream result already consumed")
}

pub(crate) fn retained_call_required() -> MemoryFault {
    MemoryFault::protocol(
        "error/memory.call_owner",
        "operation requires a retained MemoryCall; use emit with try_receive or receive_timeout",
    )
}

fn disconnected() -> MemoryFault {
    MemoryFault::communication(
        "error/memory.outcome_unknown",
        "return channel disconnected before a terminal result; execution outcome is unknown",
    )
    .with_commit_stage(CommitStage::Uncertain)
}

fn reentrant() -> MemoryFault {
    MemoryFault::protocol(
        "error/memory.reentrant_sync",
        "an operation cannot wait for its own instance worker; emit without waiting or call its domain implementation directly",
    )
}

fn serve(
    operations: Arc<MemoryOperationBus>,
    receiver: mpsc::Receiver<Invocation>,
) -> MemoryCloseReceipt {
    let mut receipt = MemoryCloseReceipt {
        completed_requests: 0,
        undelivered_results: 0,
    };
    for Invocation {
        context,
        message,
        reply,
    } in receiver
    {
        match reply {
            Reply::Complete(reply) => {
                let mut notices = Vec::new();
                let result = match operations.operations.get(&message.head) {
                    Some(operation) => operation
                        .execute(&context, &message.args, &mut |notice| notices.push(notice)),
                    None => Err(MemoryFault::protocol(
                        "error/memory.operation_unknown",
                        format!("unknown operation `{}`", message.head),
                    )),
                }
                .map(|args| MemoryMessage {
                    head: message.head,
                    args,
                });
                let completion = MemoryCompletion {
                    version: MEMORY_PROTOCOL_VERSION,
                    request_id: context.request_id(),
                    notices,
                    result,
                };
                // Ordinary accepted work still completes after its observer is dropped.
                if reply.send(completion).is_err() {
                    receipt.undelivered_results += 1;
                }
            }
            Reply::Stream(reply) => {
                let mut delivery_failed = false;
                let result = match operations.operations.get(&message.head) {
                    Some(operation) => operation.execute(&context, &message.args, &mut |notice| {
                        if !delivery_failed
                            && reply.send(MemoryStreamEvent::Notice(notice)).is_err()
                        {
                            delivery_failed = true;
                        }
                    }),
                    None => Err(MemoryFault::protocol(
                        "error/memory.operation_unknown",
                        format!("unknown operation `{}`", message.head),
                    )),
                }
                .map(|args| MemoryMessage {
                    head: message.head,
                    args,
                });
                let completion = MemoryCompletion {
                    version: MEMORY_PROTOCOL_VERSION,
                    request_id: context.request_id(),
                    notices: Vec::new(),
                    result,
                };
                // A lost receiver revokes read observation. Count one undelivered outcome
                // for the call, even if cancellation also prevented later notices.
                if delivery_failed
                    || reply
                        .send(MemoryStreamEvent::Completed(completion))
                        .is_err()
                {
                    receipt.undelivered_results += 1;
                }
            }
        }
        receipt.completed_requests += 1;
    }
    receipt
}
