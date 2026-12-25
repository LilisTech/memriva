//! In-process plugin injection over the same value protocol. No engine is included.
use crate::*;
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::{Arc, Weak},
};

/// A call's observation lifetime. Dropping its handle ends ownership of ephemeral
/// delivery state, but never cancels accepted fact mutations. Plugins may retain this
/// weak context without extending the caller's lifetime.
#[derive(Clone)]
pub struct MemoryCallContext {
    pub(crate) request_id: MemoryRequestId,
    pub(crate) lifetime: Weak<()>,
}

impl MemoryCallContext {
    pub fn request_id(&self) -> MemoryRequestId {
        self.request_id
    }

    pub fn is_active(&self) -> bool {
        self.lifetime.strong_count() != 0
    }
}

/// The independent memory plugin boundary. Each registered operation owns its schema.
pub trait MemoryOperation: Send + Sync {
    /// Opt in only for read-only work that checks context.is_active() at observation
    /// checkpoints. A slow receiver applies backpressure; dropping it cancels observation
    /// and lets the operation stop reading, never canceling an accepted fact mutation.
    fn supports_streaming(&self) -> bool {
        false
    }

    /// Require the bounded streaming return channel instead of ordinary notice buffering.
    /// Streaming-only operations must also opt into supports_streaming().
    fn requires_streaming(&self) -> bool {
        false
    }

    /// Operations returning call-owned references require a retained MemoryCall.
    /// Blocking/consuming convenience calls cannot return a live reference owner.
    fn requires_retained_call(&self) -> bool {
        false
    }

    /// An inline operation must only inspect in-memory state with try-locks.
    /// It must never perform I/O or wait for another operation. This allows delivery
    /// validation at consumption time instead of returning an already stale queued verdict.
    fn nonblocking(&self) -> bool {
        false
    }

    fn execute(
        &self,
        context: &MemoryCallContext,
        args: &[MemoryValue],
        notice: &mut dyn FnMut(MemoryMessage),
    ) -> Result<Vec<MemoryValue>, MemoryFault>;
}

#[derive(Default)]
pub struct MemoryOperationBus {
    pub(crate) operations: BTreeMap<String, Arc<dyn MemoryOperation>>,
}

impl MemoryOperationBus {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &mut self,
        head: impl Into<String>,
        operation: Arc<dyn MemoryOperation>,
    ) -> Result<(), MemoryFault> {
        use std::collections::btree_map::Entry;
        let head = head.into();
        if head.trim().is_empty() {
            return Err(MemoryFault::protocol(
                "error/memory.operation",
                "operation head cannot be empty",
            ));
        }
        match self.operations.entry(head) {
            Entry::Vacant(entry) => {
                entry.insert(operation);
                Ok(())
            }
            Entry::Occupied(entry) => Err(MemoryFault::protocol(
                "error/memory.operation_duplicate",
                format!("operation `{}` is already registered", entry.key()),
            )),
        }
    }

    /// Composition checks the declared public signatures against the actual
    /// plugin bus before serving requests. An omitted or stale declaration is
    /// an invalid built-in registry, never an implicitly supported command.
    pub fn validate_commands<'a>(
        &self,
        commands: impl IntoIterator<Item = &'a crate::command::MemoryCommandDescriptor>,
    ) -> Result<(), MemoryFault> {
        let invalid = |message| MemoryFault::protocol("error/memory.command_registry", message);
        let mut declared = std::collections::BTreeSet::new();
        for command in commands {
            if !declared.insert(command.head) {
                return Err(invalid(format!("duplicate command contract `{}`", command.head)));
            }
            let operation = self.operations.get(command.head).ok_or_else(|| {
                invalid(format!("declared command `{}` is not registered", command.head))
            })?;
            if operation.supports_streaming() != command.supports_streaming
                || operation.requires_streaming() != command.requires_streaming
                || operation.requires_retained_call() != command.requires_retained_call
                || operation.nonblocking() != command.nonblocking
            {
                return Err(invalid(format!(
                    "registered command `{}` differs from its call contract",
                    command.head
                )));
            }
        }
        if let Some(head) = self
            .operations
            .keys()
            .find(|head| !declared.contains(head.as_str()))
        {
            return Err(invalid(format!("registered command `{head}` has no public contract")));
        }
        Ok(())
    }
    pub fn capabilities(&self) -> impl Iterator<Item = &str> {
        self.operations.keys().map(String::as_str)
    }
}

/// Local adapter resource limit, not a query/retrieval budget.
#[derive(Debug, Clone, Copy)]
pub struct MemoryConnectionLimits {
    pub pending_requests: NonZeroUsize,
}

impl Default for MemoryConnectionLimits {
    fn default() -> Self {
        Self {
            pending_requests: NonZeroUsize::new(16).expect("default queue capacity is nonzero"),
        }
    }
}
