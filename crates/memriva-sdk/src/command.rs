//! Generated command signatures and typed delivery. Algorithm policy never belongs here.
use crate::{
    CommitStage, MemoryCall, MemoryCallAcceptance, MemoryCompletion, MemoryFault, MemoryMessage,
    MemoryRequestId, MemoryStreamCall, MemoryStreamEvent,
};
use serde::de::DeserializeOwned;
use std::marker::PhantomData;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct MemoryCommandParameter {
    pub name: &'static str,
    pub rust_type: &'static str,
}

/// A public wire contract, independent of the handler or its implementation types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct MemoryCommandDescriptor {
    pub head: &'static str,
    pub method: &'static str,
    pub path: &'static [&'static str],
    pub template: &'static str,
    /// Selects the streaming variant of a shared logical operation.
    pub stream: bool,
    pub description: &'static str,
    pub use_when: &'static str,
    pub avoid_when: &'static str,
    pub arguments: &'static str,
    pub returns: &'static str,
    pub parameters: &'static [MemoryCommandParameter],
    pub result: &'static str,
    pub supports_streaming: bool,
    pub requires_streaming: bool,
    pub requires_retained_call: bool,
    pub nonblocking: bool,
}

/// The complete static catalog. Use generated help to expose one level at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct MemoryCommandNode {
    pub name: &'static str,
    pub description: &'static str,
    pub children: &'static [MemoryCommandNode],
    pub variants: &'static [&'static MemoryCommandDescriptor],
}

/// One choice in a help response, without its descendants or payload schemas.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct MemoryCommandChoice {
    pub name: &'static str,
    pub description: &'static str,
    pub has_subcommands: bool,
}

/// A bounded help view: immediate choices for a group, full signatures for a leaf.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct MemoryCommandHelp {
    pub name: &'static str,
    pub description: &'static str,
    pub children: Vec<MemoryCommandChoice>,
    pub variants: &'static [&'static MemoryCommandDescriptor],
}
impl MemoryCommandNode {
    pub(crate) fn help(&'static self) -> MemoryCommandHelp {
        MemoryCommandHelp {
            name: self.name,
            description: self.description,
            children: self
                .children
                .iter()
                .map(|child| MemoryCommandChoice {
                    name: child.name,
                    description: child.description,
                    has_subcommands: !child.children.is_empty(),
                })
                .collect(),
            variants: self.variants,
        }
    }
}

/// A model-facing invocation contains one executable command string.
/// The string itself is parsed before any transport call is submitted.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryCommandInvocation {
    pub command: String,
}

impl AsRef<str> for MemoryCommandInvocation {
    fn as_ref(&self) -> &str {
        &self.command
    }
}

impl From<&str> for MemoryCommandInvocation {
    fn from(command: &str) -> Self {
        Self {
            command: command.to_owned(),
        }
    }
}

#[derive(Debug)]
pub(crate) enum ParsedMemoryCommand<'a> {
    Help(MemoryCommandHelp),
    Operation {
        descriptor: &'static MemoryCommandDescriptor,
        stream: bool,
        payload: &'a str,
    },
}

/// Route command syntax first, then leave the entire request suffix to its DTO.
/// The static tree determines where the path ends, so whitespace inside JSON is
/// never a command delimiter and malformed or trailing JSON cannot become a path.
/// A standalone `?` ends routing at the current node and returns a shallow local
/// help view; question marks inside the request suffix remain ordinary JSON.
/// No transport work is submitted until the generated dispatcher decodes the DTO.
pub(crate) fn parse_command<'a>(
    root: &'static MemoryCommandNode,
    command: &'a str,
) -> Result<ParsedMemoryCommand<'a>, MemoryFault> {
    let mut payload = command.trim();
    let mut node = root;
    loop {
        let (name, rest) = payload
            .split_once(char::is_whitespace)
            .unwrap_or((payload, ""));
        if name == "?" {
            if !rest.trim().is_empty() {
                return Err(MemoryFault::arguments("a help query ends at ? and takes no request"));
            }
            return Ok(ParsedMemoryCommand::Help(node.help()));
        }
        if !node.variants.is_empty() {
            break;
        }
        if name.starts_with("--") {
            return Err(MemoryFault::protocol(
                "error/memory.command_option",
                format!("option `{name}` must follow a complete command path"),
            ));
        }
        let children = node.children;
        node = children
            .iter()
            .find(|node| node.name == name)
            .ok_or_else(|| {
                MemoryFault::protocol(
                    "error/memory.command_path",
                    format!(
                        "expected a command; received `{name}`; available: {}",
                        choices(children)
                    ),
                )
            })?;
        payload = rest.trim_start();
    }

    let (option, rest) = payload
        .split_once(char::is_whitespace)
        .unwrap_or((payload, ""));
    let stream = option == "--stream";
    if stream {
        payload = rest.trim_start();
    }
    if let Some(option) = payload
        .split_whitespace()
        .next()
        .filter(|s| s.starts_with("--"))
    {
        return Err(MemoryFault::protocol(
            "error/memory.command_option",
            format!("unexpected command option `{option}`; only one --stream is allowed"),
        ));
    }
    let descriptor = node
        .variants
        .iter()
        .copied()
        .find(|command| command.stream == stream)
        .or_else(|| {
            node.variants
                .iter()
                .copied()
                .find(|command| stream && !command.stream && command.supports_streaming)
        })
        .ok_or_else(|| {
            MemoryFault::protocol(
                "error/memory.command_option",
                format!("command `{}` does not support --stream", node.name),
            )
        })?;
    if payload == "?" {
        return Ok(ParsedMemoryCommand::Help(node.help()));
    }
    if payload.is_empty() {
        return Err(MemoryFault::arguments(
            "command must end with exactly one complete JSON request value",
        ));
    }
    Ok(ParsedMemoryCommand::Operation {
        descriptor,
        stream,
        payload,
    })
}

/// Help is resolved locally. Calls keep their original transport ownership:
/// retained calls must outlive their temporary handles, and intermediate stream
/// notices never imply completion.
#[must_use]
pub enum MemoryCommandDispatch {
    Help(MemoryCommandHelp),
    Call(MemoryCall),
    Stream(MemoryStreamCall),
}

pub(crate) fn find_node(
    root: &'static MemoryCommandNode,
    path: &[&str],
) -> Result<&'static MemoryCommandNode, MemoryFault> {
    let mut node = root;
    for (depth, &name) in path.iter().enumerate() {
        let children = node.children;
        node = children
            .iter()
            .find(|node| node.name == name)
            .ok_or_else(|| {
                MemoryFault::protocol(
                    "error/memory.command_path",
                    format!(
                        "unknown command `{}`; available under `{}`: {}",
                        path[..=depth].join(" "),
                        path[..depth].join(" "),
                        choices(children),
                    ),
                )
            })?;
    }
    Ok(node)
}
fn choices(nodes: &[MemoryCommandNode]) -> String {
    nodes
        .iter()
        .map(|node| node.name)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Delivery is complete; the operation's outcome remains in `result`, including
/// its original commit stage and physical storage receipt on failure.
#[derive(Debug)]
pub struct MemoryCommandCompletion<T> {
    pub version: u16,
    pub request_id: MemoryRequestId,
    pub notices: Vec<MemoryMessage>,
    pub result: Result<T, MemoryFault>,
}

impl<T: DeserializeOwned> MemoryCommandCompletion<T> {
    pub(crate) fn decode(completion: MemoryCompletion, head: &str) -> Result<Self, MemoryFault> {
        let result = completion.result.and_then(|message| {
            // A bad terminal payload says nothing about whether the operation
            // committed. Preserve that uncertainty rather than inviting retries.
            let invalid = |message| {
                MemoryFault::protocol("error/memory.command_result", message)
                    .with_commit_stage(CommitStage::Uncertain)
            };
            if completion.version != crate::MEMORY_PROTOCOL_VERSION {
                return Err(invalid(
                    "terminal payload version differs from the command contract".into(),
                ));
            }
            if message.head != head {
                return Err(invalid(format!(
                    "expected terminal command `{head}`, received `{}`",
                    message.head
                )));
            }
            crate::decode(&message.args).map_err(|error| invalid(error.message))
        });
        Ok(Self {
            version: completion.version,
            request_id: completion.request_id,
            notices: completion.notices,
            result,
        })
    }
}

/// Owns the original call, including any retained resource lease. Receiving a
/// terminal value through `receive_timeout` keeps that ownership until drop.
#[must_use]
pub struct MemoryCommandCall<T> {
    call: MemoryCall,
    head: &'static str,
    result: PhantomData<fn() -> T>,
}

impl<T: DeserializeOwned> MemoryCommandCall<T> {
    pub(crate) fn new(call: MemoryCall, head: &'static str) -> Self {
        Self {
            call,
            head,
            result: PhantomData,
        }
    }

    pub fn acceptance(&self) -> Result<MemoryCallAcceptance, MemoryFault> {
        self.call.acceptance()
    }

    pub fn request_id(&self) -> MemoryRequestId {
        self.call.request_id()
    }

    pub fn try_receive(&mut self) -> Result<Option<MemoryCommandCompletion<T>>, MemoryFault> {
        self.call
            .try_receive()?
            .map(|completion| MemoryCommandCompletion::decode(completion, self.head))
            .transpose()
    }

    pub fn receive_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<MemoryCommandCompletion<T>>, MemoryFault> {
        self.call
            .receive_timeout(timeout)?
            .map(|completion| MemoryCommandCompletion::decode(completion, self.head))
            .transpose()
    }

    pub fn receive(self) -> Result<MemoryCommandCompletion<T>, MemoryFault> {
        MemoryCommandCompletion::decode(self.call.receive()?, self.head)
    }
}

#[derive(Debug)]
pub enum MemoryCommandStreamEvent<T> {
    Notice(MemoryMessage),
    Completed(MemoryCommandCompletion<T>),
}

#[must_use]
pub struct MemoryCommandStream<T> {
    call: MemoryStreamCall,
    head: &'static str,
    result: PhantomData<fn() -> T>,
}

impl<T: DeserializeOwned> MemoryCommandStream<T> {
    pub(crate) fn new(call: MemoryStreamCall, head: &'static str) -> Self {
        Self {
            call,
            head,
            result: PhantomData,
        }
    }

    pub fn acceptance(&self) -> Result<MemoryCallAcceptance, MemoryFault> {
        self.call.acceptance()
    }

    pub fn request_id(&self) -> MemoryRequestId {
        self.call.request_id()
    }

    fn decode(&self, event: MemoryStreamEvent) -> Result<MemoryCommandStreamEvent<T>, MemoryFault> {
        match event {
            MemoryStreamEvent::Notice(notice) => Ok(MemoryCommandStreamEvent::Notice(notice)),
            MemoryStreamEvent::Completed(completion) => Ok(MemoryCommandStreamEvent::Completed(
                MemoryCommandCompletion::decode(completion, self.head)?,
            )),
        }
    }

    pub fn try_receive(&mut self) -> Result<Option<MemoryCommandStreamEvent<T>>, MemoryFault> {
        self.call
            .try_receive()?
            .map(|event| self.decode(event))
            .transpose()
    }

    pub fn receive_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<MemoryCommandStreamEvent<T>>, MemoryFault> {
        self.call
            .receive_timeout(timeout)?
            .map(|event| self.decode(event))
            .transpose()
    }

    pub fn receive(&mut self) -> Result<MemoryCommandStreamEvent<T>, MemoryFault> {
        let event = self.call.receive()?;
        self.decode(event)
    }

    pub fn cancel(self) {
        self.call.cancel();
    }
}

/// Compile-time trait assertions emitted by the private API attribute. These
/// are serialization traits only; the published SDK never depends on codegen.
#[doc(hidden)]
pub mod __private {
    pub use serde::{Serialize, de::DeserializeOwned};
}
