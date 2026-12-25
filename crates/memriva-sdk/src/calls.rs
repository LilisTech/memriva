use crate::endpoint::{LocalMemoryCall, LocalMemoryStreamCall};
use crate::{MemoryCompletion, MemoryFault, MemoryRequestId, MemoryStreamEvent, MemrivaCall};
use std::time::Duration;

enum Ordinary {
    Local(LocalMemoryCall),
    Process(MemrivaCall),
}
#[must_use]
pub struct MemoryCall(Ordinary);
impl MemoryCall {
    pub(crate) fn local(call: LocalMemoryCall) -> Self {
        Self(Ordinary::Local(call))
    }
    pub(crate) fn process(call: MemrivaCall) -> Self {
        Self(Ordinary::Process(call))
    }
    pub fn acceptance(&self) -> Result<crate::MemoryCallAcceptance, MemoryFault> {
        match &self.0 {
            Ordinary::Local(_) => Ok(crate::MemoryCallAcceptance::Accepted),
            Ordinary::Process(call) => call.acceptance(),
        }
    }
    pub fn request_id(&self) -> MemoryRequestId {
        match &self.0 {
            Ordinary::Local(call) => call.request_id(),
            Ordinary::Process(call) => call.request_id(),
        }
    }
    pub fn try_receive(&mut self) -> Result<Option<MemoryCompletion>, MemoryFault> {
        match &mut self.0 {
            Ordinary::Local(call) => call.try_receive(),
            Ordinary::Process(_) => self.receive_timeout(Duration::ZERO),
        }
    }
    pub fn receive_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<MemoryCompletion>, MemoryFault> {
        match &mut self.0 {
            Ordinary::Local(call) => call.receive_timeout(timeout),
            Ordinary::Process(call) => call
                .receive_timeout(timeout)?
                .map(|event| match event {
                    MemoryStreamEvent::Completed(completion) => Ok(completion),
                    MemoryStreamEvent::Notice(_) => Err(MemoryFault::protocol(
                        "error/memory.process_reply",
                        "ordinary call returned a stream notice",
                    )),
                })
                .transpose(),
        }
    }
    pub fn receive(self) -> Result<MemoryCompletion, MemoryFault> {
        match self.0 {
            Ordinary::Local(call) => call.receive(),
            Ordinary::Process(call) => call.receive(),
        }
    }
}
enum Stream {
    Local(LocalMemoryStreamCall),
    Process(MemrivaCall),
}
#[must_use]
pub struct MemoryStreamCall(Stream);
impl MemoryStreamCall {
    pub(crate) fn local(call: LocalMemoryStreamCall) -> Self {
        Self(Stream::Local(call))
    }
    pub(crate) fn process(call: MemrivaCall) -> Self {
        Self(Stream::Process(call))
    }
    pub fn acceptance(&self) -> Result<crate::MemoryCallAcceptance, MemoryFault> {
        match &self.0 {
            Stream::Local(_) => Ok(crate::MemoryCallAcceptance::Accepted),
            Stream::Process(call) => call.acceptance(),
        }
    }
    pub fn request_id(&self) -> MemoryRequestId {
        match &self.0 {
            Stream::Local(call) => call.request_id(),
            Stream::Process(call) => call.request_id(),
        }
    }
    pub fn try_receive(&mut self) -> Result<Option<MemoryStreamEvent>, MemoryFault> {
        match &mut self.0 {
            Stream::Local(call) => call.try_receive(),
            Stream::Process(call) => call.receive_timeout(Duration::ZERO),
        }
    }
    pub fn receive_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<MemoryStreamEvent>, MemoryFault> {
        match &mut self.0 {
            Stream::Local(call) => call.receive_timeout(timeout),
            Stream::Process(call) => call.receive_timeout(timeout),
        }
    }
    pub fn receive(&mut self) -> Result<MemoryStreamEvent, MemoryFault> {
        match &mut self.0 {
            Stream::Local(call) => call.receive(),
            Stream::Process(call) => loop {
                if let Some(event) = call.receive_timeout(Duration::from_secs(60))? {
                    return Ok(event);
                }
            },
        }
    }
    pub fn cancel(self) {
        match self.0 {
            Stream::Local(call) => call.cancel(),
            Stream::Process(call) => drop(call),
        }
    }
}
