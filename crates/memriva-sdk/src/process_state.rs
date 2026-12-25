//! Physical process observations. These never stand in for mutation receipts.
use crate::MemoryFault;
use serde::{Deserialize, Serialize};
use std::sync::{Mutex, mpsc::Sender};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MemrivaProcessPhase {
    Spawning,
    Handshaking,
    ConfiguringVocabulary,
    Ready,
    StoppingAdmission,
    Draining,
    WaitingForExit,
    Closed,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MemrivaProcessKind {
    Memory,
    OperationPlugin,
}

/// Evidence from Child::wait, distinct from a protocol Closed response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemrivaProcessExit {
    pub success: bool,
    pub code: Option<i32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemrivaProcessState {
    pub kind: MemrivaProcessKind,
    pub phase: MemrivaProcessPhase,
    pub process_id: Option<u32>,
    pub exit: Option<MemrivaProcessExit>,
    pub close_receipt: Option<crate::MemoryCloseReceipt>,
    pub failure: Option<MemoryFault>,
}

pub(crate) struct ProcessLifecycle {
    state: Mutex<MemrivaProcessState>,
    events: Option<Sender<MemrivaProcessState>>,
}
impl ProcessLifecycle {
    pub(crate) fn new(
        events: Option<Sender<MemrivaProcessState>>,
        kind: MemrivaProcessKind,
    ) -> Self {
        let lifecycle = Self {
            state: Mutex::new(MemrivaProcessState {
                kind,
                phase: MemrivaProcessPhase::Spawning,
                process_id: None,
                exit: None,
                close_receipt: None,
                failure: None,
            }),
            events,
        };
        lifecycle.publish(lifecycle.snapshot());
        lifecycle
    }
    pub(crate) fn snapshot(&self) -> MemrivaProcessState {
        self.state
            .lock()
            .expect("process observation mutex poisoned")
            .clone()
    }
    pub(crate) fn attached(&self, id: u32) {
        self.update(|state| {
            state.process_id = Some(id);
            state.phase = MemrivaProcessPhase::Handshaking;
        });
    }
    pub(crate) fn phase(&self, phase: MemrivaProcessPhase) {
        self.update(|state| {
            use MemrivaProcessPhase::*;
            // Reader and writer advance independently. A late writer observation
            // must never move WaitingForExit back to Draining, or erase a fault.
            if state.failure.is_some() || state.exit.is_some() {
                return;
            }
            let stopping = matches!(state.phase, StoppingAdmission | Draining | WaitingForExit);
            if stopping && !matches!(phase, StoppingAdmission | Draining | WaitingForExit) {
                return;
            }
            if matches!(
                (state.phase, phase),
                (WaitingForExit, StoppingAdmission | Draining) | (Draining, StoppingAdmission)
            ) {
                return;
            }
            state.phase = phase;
        });
    }
    pub(crate) fn closed(&self, receipt: crate::MemoryCloseReceipt) {
        self.update(|state| {
            state.close_receipt = Some(receipt);
            if state.failure.is_none() && state.exit.is_none() {
                state.phase = MemrivaProcessPhase::WaitingForExit;
            }
        });
    }
    pub(crate) fn failed(&self, fault: MemoryFault) {
        self.update(|state| {
            state.phase = MemrivaProcessPhase::Failed;
            state.failure.get_or_insert(fault);
        });
    }
    pub(crate) fn exited(
        &self,
        status: std::process::ExitStatus,
        receipt: Option<crate::MemoryCloseReceipt>,
        failure: Option<MemoryFault>,
    ) {
        self.update(|state| {
            state.exit = Some(MemrivaProcessExit {
                success: status.success(),
                code: status.code(),
            });
            state.close_receipt = receipt;
            if let Some(fault) = failure {
                state.failure.get_or_insert(fault);
            }
            state.phase = if state.failure.is_some() {
                MemrivaProcessPhase::Failed
            } else {
                MemrivaProcessPhase::Closed
            };
        });
    }
    fn update(&self, change: impl FnOnce(&mut MemrivaProcessState)) {
        let mut state = self
            .state
            .lock()
            .expect("process observation mutex poisoned");
        let previous = state.clone();
        change(&mut state);
        if *state == previous {
            return;
        }
        // Observations are ordered under this private lock; the unbounded sender
        // never waits for a UI. Dropping its receiver detaches observation only.
        self.publish(state.clone());
    }
    fn publish(&self, state: MemrivaProcessState) {
        if let Some(events) = &self.events {
            let _ = events.send(state);
        }
    }
}
