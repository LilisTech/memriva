use crate::{MemoryCompletion, MemoryFault, MemoryStreamEvent};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

#[derive(Default)]
struct State {
    notice: Option<crate::MemoryMessage>,
    terminal: Option<MemoryCompletion>,
    terminal_seen: bool,
    failure: Option<MemoryFault>,
    stop_observing: bool,
    acceptance: crate::MemoryCallAcceptance,
}

/// One queued observation plus an independent terminal slot. Closing observation
/// releases backpressure without throwing away a mutation's terminal evidence.
#[derive(Default)]
pub(crate) struct Inbox {
    state: Mutex<State>,
    changed: Condvar,
    released: std::sync::atomic::AtomicBool,
    transmitted: std::sync::atomic::AtomicBool,
}
impl Inbox {
    pub(crate) fn release(&self) {
        self.released
            .store(true, std::sync::atomic::Ordering::Release);
    }
    pub(crate) fn is_released(&self) -> bool {
        self.released.load(std::sync::atomic::Ordering::Acquire)
    }
    pub(crate) fn is_transmitted(&self) -> bool {
        self.transmitted.load(std::sync::atomic::Ordering::Acquire)
    }
    pub(crate) fn sent(&self) -> Result<(), MemoryFault> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        self.transmitted
            .store(true, std::sync::atomic::Ordering::Release);
        if state.acceptance == crate::MemoryCallAcceptance::Queued {
            state.acceptance = crate::MemoryCallAcceptance::Sent;
        }
        Ok(())
    }

    pub(crate) fn acceptance(&self) -> Result<crate::MemoryCallAcceptance, MemoryFault> {
        Ok(self.state.lock().map_err(|_| poisoned())?.acceptance)
    }
    pub(crate) fn accepted(&self) -> Result<(), MemoryFault> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        if !matches!(
            state.acceptance,
            crate::MemoryCallAcceptance::Queued | crate::MemoryCallAcceptance::Sent
        ) {
            return Err(MemoryFault::protocol(
                "error/memory.process_reply",
                "duplicate admission verdict",
            ));
        }
        state.acceptance = crate::MemoryCallAcceptance::Accepted;
        Ok(())
    }
    pub(crate) fn reject(&self, fault: MemoryFault) -> Result<(), MemoryFault> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        if !matches!(
            state.acceptance,
            crate::MemoryCallAcceptance::Queued | crate::MemoryCallAcceptance::Sent
        ) || state.terminal_seen
        {
            return Err(MemoryFault::protocol(
                "error/memory.process_reply",
                "rejection followed admission",
            ));
        }
        state.acceptance = crate::MemoryCallAcceptance::Rejected;
        state.failure = Some(fault);
        self.changed.notify_all();
        Ok(())
    }
    pub(crate) fn push(&self, event: MemoryStreamEvent) -> Result<(), MemoryFault> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        if state.acceptance != crate::MemoryCallAcceptance::Accepted {
            return Err(MemoryFault::protocol(
                "error/memory.process_reply",
                "result arrived without admission",
            ));
        }
        if state.terminal_seen || state.failure.is_some() {
            return Err(MemoryFault::protocol(
                "error/memory.duplicate_terminal",
                "event arrived after a terminal outcome",
            ));
        }
        match event {
            MemoryStreamEvent::Notice(message) => {
                while state.notice.is_some() && !state.stop_observing && state.failure.is_none() {
                    state = self.changed.wait(state).map_err(|_| poisoned())?;
                }
                if !state.stop_observing && state.failure.is_none() {
                    state.notice = Some(message);
                }
            }
            MemoryStreamEvent::Completed(completion) => {
                state.terminal_seen = true;
                state.terminal = Some(completion);
            }
        }
        self.changed.notify_all();
        Ok(())
    }
    pub(crate) fn receive(
        &self,
        timeout: Duration,
    ) -> Result<Option<MemoryStreamEvent>, MemoryFault> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| MemoryFault::arguments("receive timeout is too large"))?;
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        loop {
            if let Some(notice) = state.notice.take() {
                self.changed.notify_all();
                return Ok(Some(MemoryStreamEvent::Notice(notice)));
            }
            if let Some(terminal) = state.terminal.take() {
                return Ok(Some(MemoryStreamEvent::Completed(terminal)));
            }
            if let Some(failure) = &state.failure {
                return Err(failure.clone());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            state = self
                .changed
                .wait_timeout(state, remaining)
                .map_err(|_| poisoned())?
                .0;
        }
    }
    pub(crate) fn stop_observing(&self) {
        match self.state.lock() {
            Ok(mut state) => {
                state.stop_observing = true;
                state.notice = None;
                self.changed.notify_all();
            }
            Err(_) => eprintln!("{}", poisoned()),
        }
    }
    pub(crate) fn fail(&self, failure: MemoryFault) {
        match self.state.lock() {
            Ok(mut state) => {
                if !state.terminal_seen && state.failure.is_none() {
                    state.failure = Some(failure);
                }
                state.stop_observing = true;
                self.changed.notify_all();
            }
            Err(_) => eprintln!("{}", poisoned()),
        }
    }
}
fn poisoned() -> MemoryFault {
    MemoryFault::communication("error/memory.process_poisoned", "process inbox lock poisoned")
}
