use memriva_sdk::command::{
    MemoryCommandDescriptor, MemoryCommandDispatch, MemoryCommandInvocation, MemoryCommandNode,
    MemoryCommandStreamEvent,
};
use memriva_sdk::{
    CommitStage, Memory, MemoryCallContext, MemoryConnectionLimits, MemoryFault, MemoryFaultOrigin,
    MemoryMessage, MemoryOperation, MemoryOperationBus, MemoryStateDriverRevision,
    MemoryStateStorageReceipt, MemoryStreamEvent, MemoryValue, generated,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

struct Fixture {
    response: Result<Vec<MemoryValue>, MemoryFault>,
    owner: Arc<Mutex<Option<MemoryCallContext>>>,
    retained: bool,
    streaming: bool,
    executions: Arc<Mutex<Vec<Vec<MemoryValue>>>>,
}

impl MemoryOperation for Fixture {
    fn supports_streaming(&self) -> bool {
        self.streaming
    }
    fn requires_streaming(&self) -> bool {
        self.streaming
    }
    fn requires_retained_call(&self) -> bool {
        self.retained
    }
    fn execute(
        &self,
        context: &MemoryCallContext,
        args: &[MemoryValue],
        notice: &mut dyn FnMut(MemoryMessage),
    ) -> Result<Vec<MemoryValue>, MemoryFault> {
        self.executions.lock().unwrap().push(args.to_vec());
        *self.owner.lock().unwrap() = Some(context.clone());
        notice(MemoryMessage {
            head: "fixture.notice".into(),
            args: vec![],
        });
        self.response.clone()
    }
}

fn descriptor(head: &str) -> &'static MemoryCommandDescriptor {
    generated::COMMANDS
        .iter()
        .find(|contract| contract.head == head)
        .unwrap()
}

fn endpoint(
    contract: &MemoryCommandDescriptor,
    response: Result<Vec<MemoryValue>, MemoryFault>,
) -> (Memory, Arc<Mutex<Option<MemoryCallContext>>>) {
    let (memory, owner, _) = endpoint_capture(contract, response);
    (memory, owner)
}

fn endpoint_capture(
    contract: &MemoryCommandDescriptor,
    response: Result<Vec<MemoryValue>, MemoryFault>,
) -> (Memory, Arc<Mutex<Option<MemoryCallContext>>>, Arc<Mutex<Vec<Vec<MemoryValue>>>>) {
    let owner = Arc::new(Mutex::new(None));
    let executions = Arc::new(Mutex::new(Vec::new()));
    let mut bus = MemoryOperationBus::new();
    bus.register(
        contract.head,
        Arc::new(Fixture {
            response,
            owner: owner.clone(),
            retained: contract.requires_retained_call,
            streaming: contract.requires_streaming,
            executions: executions.clone(),
        }),
    )
    .unwrap();
    bus.validate_commands([contract]).unwrap();
    (Memory::new(bus, MemoryConnectionLimits::default()), owner, executions)
}

#[test]
fn generated_calls_encode_parameters_and_decode_business_results() {
    let labels = vec!["calm".to_owned(), "curious".to_owned()];
    let (memory, _) =
        endpoint(descriptor("memory.emotion.labels"), Ok(memriva_sdk::encode(&labels).unwrap()));
    let mut call = generated::emotion_labels(&memory, &()).unwrap();
    let id = call.request_id();
    let completion = call
        .receive_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("command did not complete within five seconds");
    assert_eq!(completion.request_id, id);
    assert_eq!(completion.version, memriva_sdk::MEMORY_PROTOCOL_VERSION);
    assert_eq!(completion.result.unwrap(), labels);
    assert_eq!(completion.notices.len(), 1);
    assert_eq!(completion.notices[0].head, "fixture.notice");
    assert!(completion.notices[0].args.is_empty());
}

#[test]
fn typed_results_preserve_failure_origin_and_durable_receipts() {
    let mut fault = MemoryFault::protocol("fixture.committed", "index publication failed")
        .with_commit_stage(CommitStage::Committed {
            durable_generation: 17,
        });
    fault.origin = MemoryFaultOrigin::Execution;
    fault.storage_receipt = Some(Box::new(MemoryStateStorageReceipt {
        cluster: memriva_sdk::MemoryClusterId(uuid::Uuid::nil()),
        revision: MemoryStateDriverRevision(29),
    }));
    let (memory, _) = endpoint(descriptor("memory.emotion.labels"), Err(fault.clone()));
    let completion = generated::emotion_labels_sync(&memory, &()).unwrap();
    assert_eq!(completion.result.unwrap_err(), fault);
}

#[test]
fn malformed_terminal_data_reports_uncertainty_instead_of_rejection() {
    let (memory, _) =
        endpoint(descriptor("memory.emotion.labels"), Ok(memriva_sdk::encode(&99_u64).unwrap()));
    let completion = generated::emotion_labels_sync(&memory, &()).unwrap();
    let fault = completion.result.unwrap_err();
    assert_eq!(fault.code, "error/memory.command_result");
    assert_eq!(fault.origin, MemoryFaultOrigin::Protocol);
    assert_eq!(fault.commit_stage, Some(CommitStage::Uncertain));
    assert!(fault.storage_receipt.is_none());
}

#[test]
fn typed_terminal_read_keeps_retained_call_ownership_until_drop() {
    use memriva_sdk::api::communication::{
        MemoryLightFieldId, MemoryLightFieldReceipt, MemoryLightFieldRequest,
    };
    let (memory, owner) = endpoint(
        descriptor("memory.light_field.poll"),
        Ok(memriva_sdk::encode(&MemoryLightFieldReceipt {
            delivery: MemoryLightFieldId([3; 16]),
            pending: 0,
        })
        .unwrap()),
    );
    let request = MemoryLightFieldRequest {
        scope: "session".into(),
        memory_space: "guest".into(),
    };
    let mut call = generated::light_field_poll(&memory, &request).unwrap();
    let completion = call
        .receive_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("retained call did not complete within five seconds");
    assert_eq!(completion.result.unwrap().delivery, MemoryLightFieldId([3; 16]));
    assert!(owner.lock().unwrap().as_ref().unwrap().is_active());
    drop(call);
    assert!(!owner.lock().unwrap().as_ref().unwrap().is_active());
}

#[test]
fn registry_checks_reject_omissions_and_changed_execution_flags() {
    let contract = descriptor("memory.emotion.labels");
    let mut bus = MemoryOperationBus::new();
    bus.register(
        contract.head,
        Arc::new(Fixture {
            response: Ok(vec![]),
            owner: Arc::new(Mutex::new(None)),
            retained: false,
            streaming: false,
            executions: Arc::new(Mutex::new(Vec::new())),
        }),
    )
    .unwrap();
    assert_eq!(bus.validate_commands([]).unwrap_err().code, "error/memory.command_registry");
    let mut changed = *contract;
    changed.nonblocking = true;
    assert_eq!(
        bus.validate_commands([&changed]).unwrap_err().code,
        "error/memory.command_registry"
    );
    assert_eq!(
        bus.validate_commands([contract, contract])
            .unwrap_err()
            .code,
        "error/memory.command_registry"
    );
    bus.validate_commands([contract]).unwrap();
}

#[test]
fn generated_stream_preserves_notices_and_typed_terminal_result() {
    let (memory, _) = endpoint(
        descriptor("carrier.namespace.capture"),
        Ok(memriva_sdk::encode(&128_usize).unwrap()),
    );
    let mut call = generated::carrier_namespace_capture(&memory, &()).unwrap();
    let first = call
        .receive_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("stream notice timed out");
    let MemoryCommandStreamEvent::Notice(notice) = first else {
        panic!("stream lost its intermediate notice")
    };
    assert_eq!(notice.head, "fixture.notice");
    let terminal = call
        .receive_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("stream terminal value timed out");
    let MemoryCommandStreamEvent::Completed(completion) = terminal else {
        panic!("stream did not finish after its notice")
    };
    assert_eq!(completion.result.unwrap(), 128);
    assert!(completion.notices.is_empty());
}

fn invocation(command: &str) -> MemoryCommandInvocation {
    MemoryCommandInvocation {
        command: command.into(),
    }
}

#[test]
fn tree_is_complete_and_help_is_a_shallow_model_view() {
    fn collect<'a>(nodes: &'a [MemoryCommandNode], out: &mut Vec<&'a MemoryCommandDescriptor>) {
        for node in nodes {
            assert!(!node.description.trim().is_empty());
            out.extend(node.variants.iter().copied());
            collect(node.children, out);
        }
    }
    assert_eq!(generated::COMMAND_TREE.len(), 2);
    let mut roots: Vec<_> = generated::COMMAND_TREE.iter().map(|n| n.name).collect();
    roots.sort();
    assert_eq!(roots, ["carrier", "memory"]);
    let mut variants = Vec::new();
    collect(generated::COMMAND_TREE, &mut variants);
    assert_eq!(variants.len(), 44);
    assert_eq!(generated::COMMANDS.len(), 44);
    let mut tree_heads: Vec<_> = variants.iter().map(|c| c.head).collect();
    let mut command_heads: Vec<_> = generated::COMMANDS.iter().map(|c| c.head).collect();
    tree_heads.sort();
    command_heads.sort();
    assert_eq!(tree_heads, command_heads);
    for c in variants {
        assert!(!c.path.is_empty());
        for text in [
            c.description,
            c.use_when,
            c.avoid_when,
            c.arguments,
            c.returns,
        ] {
            assert!(!text.trim().is_empty(), "missing help for {}", c.head);
        }
    }
    assert_eq!(descriptor("memory.emotion.labels").template, "memory emotion labels null");
    assert_eq!(descriptor("memory.catalog").template, "memory catalog \"...\"");
    assert_eq!(descriptor("memory.ghosts").template, "memory ghosts []");
    let root = generated::help(&["memory"]).unwrap();
    assert_eq!(root.name, "memory");
    assert!(root.variants.is_empty());
    assert!(
        root.children
            .iter()
            .any(|c| c.name == "recall" && !c.has_subcommands)
    );
    assert!(
        root.children
            .iter()
            .any(|c| c.name == "vocabulary" && c.has_subcommands)
    );
    let json = serde_json::to_value(&root).unwrap();
    for choice in json["children"].as_array().unwrap() {
        let object = choice.as_object().unwrap();
        assert_eq!(object.len(), 3);
        assert!(object.contains_key("name"));
        assert!(object.contains_key("description"));
        assert!(object.contains_key("has_subcommands"));
    }
    assert!(json["variants"].as_array().unwrap().is_empty());
    assert!(
        !serde_json::to_string(&root)
            .unwrap()
            .contains("memory.recall.stream")
    );
    let group = generated::help(&["memory", "vocabulary"]).unwrap();
    assert!(group.variants.is_empty());
    let group_json = serde_json::to_value(&group).unwrap();
    assert!(
        group_json["children"]
            .as_array()
            .unwrap()
            .iter()
            .all(|c| c.as_object().unwrap().len() == 3)
    );
    let recall = generated::help(&["memory", "recall"]).unwrap();
    assert!(recall.children.is_empty());
    assert_eq!(recall.variants.len(), 2);
    assert!(
        recall
            .variants
            .iter()
            .any(|c| c.head == "memory.recall" && !c.stream)
    );
    assert!(
        recall
            .variants
            .iter()
            .any(|c| c.head == "memory.recall.stream" && c.stream)
    );
    assert!(
        recall
            .variants
            .iter()
            .any(|c| c.template == "memory recall {}")
    );
    assert!(
        recall
            .variants
            .iter()
            .any(|c| c.template == "memory recall --stream {}")
    );
    let json = serde_json::to_value(&recall).unwrap();
    assert!(json["variants"][0]["parameters"].is_array());
    let help = serde_json::to_string(&recall).unwrap();
    assert!(help.contains("memory recall {}"));
    assert!(help.contains("memory recall --stream {}"));
    assert!(!help.contains("subcommand"));
    assert!(generated::help(&["memory", "recall", "stream"]).is_err());
    let top = generated::help(&[]).unwrap();
    assert_eq!(top.name, "");
    assert!(!top.description.trim().is_empty());
    let mut top_children: Vec<_> = top.children.iter().map(|child| child.name).collect();
    top_children.sort();
    assert_eq!(top_children, ["carrier", "memory"]);
    assert!(top.variants.is_empty());
}

#[test]
fn dispatch_help_covers_every_tree_level_without_transport() {
    fn check_node(memory: &Memory, node: &MemoryCommandNode, path: &mut Vec<&'static str>) {
        path.push(node.name);
        let command = format!("{} ?", path.join(" "));
        let MemoryCommandDispatch::Help(help) =
            generated::dispatch(memory, command.as_str()).unwrap()
        else {
            panic!("expected help for {command:?}");
        };
        assert_eq!(help, generated::help(path).unwrap(), "{command:?}");
        assert_eq!(help.name, node.name, "{command:?}");
        assert_eq!(help.description, node.description, "{command:?}");
        assert_eq!(help.variants, node.variants, "{command:?}");
        assert_eq!(help.children.len(), node.children.len(), "{command:?}");
        for (choice, child) in help.children.iter().zip(node.children) {
            assert_eq!(choice.name, child.name, "{command:?}");
            assert_eq!(choice.description, child.description, "{command:?}");
            assert_eq!(choice.has_subcommands, !child.children.is_empty(), "{command:?}");
        }
        for child in node.children {
            check_node(memory, child, path);
        }
        path.pop();
    }

    let (memory, owner, executions) =
        endpoint_capture(descriptor("memory.emotion.labels"), Ok(vec![]));
    let MemoryCommandDispatch::Help(top) = generated::dispatch(&memory, "?").unwrap() else {
        panic!("expected top-level help");
    };
    assert_eq!(top, generated::help(&[]).unwrap());
    for (command, name, is_leaf, variant_count) in [
        ("memory ?", "memory", false, 0),
        ("memory vocabulary ?", "vocabulary", false, 0),
        ("memory recall ?", "recall", true, 2),
        ("memory emotion labels ?", "labels", true, 1),
    ] {
        let MemoryCommandDispatch::Help(help) = generated::dispatch(&memory, command).unwrap()
        else {
            panic!("expected help for {command:?}");
        };
        assert_eq!(help.name, name, "{command:?}");
        assert_eq!(help.children.is_empty(), is_leaf, "{command:?}");
        assert_eq!(help.variants.len(), variant_count, "{command:?}");
    }
    for node in generated::COMMAND_TREE {
        check_node(&memory, node, &mut Vec::new());
    }
    assert!(owner.lock().unwrap().is_none());
    assert!(executions.lock().unwrap().is_empty());
}

#[test]
fn dispatch_rejects_help_with_invalid_tail_or_path_before_execution() {
    let (memory, owner, executions) =
        endpoint_capture(descriptor("memory.emotion.labels"), Ok(vec![]));
    for command in [
        "? ?",
        "memory ? ?",
        "memory ? null",
        "memory recall ? --stream",
        "missing ?",
    ] {
        assert!(generated::dispatch(&memory, command).is_err(), "accepted {command:?}");
        assert!(owner.lock().unwrap().is_none(), "{command:?}");
        assert!(executions.lock().unwrap().is_empty(), "{command:?}");
    }
}

#[test]
fn invocation_wire_shape_is_one_strict_command_string() {
    let json = serde_json::json!({"command":"memory emotion labels null"});
    let invocation: MemoryCommandInvocation = serde_json::from_value(json.clone()).unwrap();
    assert_eq!(invocation.command, "memory emotion labels null");
    assert_eq!(serde_json::to_value(invocation).unwrap(), json);
    let mut invalid = json;
    invalid["unexpected"] = true.into();
    assert!(serde_json::from_value::<MemoryCommandInvocation>(invalid).is_err());
}

#[test]
fn dispatch_rejects_invalid_selection_and_arguments_before_execution() {
    let (memory, owner, executions) =
        endpoint_capture(descriptor("memory.emotion.labels"), Ok(vec![]));
    for (command, expected) in [
        ("", "error/memory.command_path"),
        (" \t\n", "error/memory.command_path"),
        ("unknown null", "error/memory.command_path"),
        ("memory", "error/memory.command_path"),
        ("memory emotion unknown null", "error/memory.command_path"),
        ("memory emotion labels", "error/memory.arguments"),
        ("memory emotion labels null extra", "error/memory.arguments"),
        ("memory emotion labels null null", "error/memory.arguments"),
        ("memory emotion labels {} null", "error/memory.arguments"),
        ("memory emotion labels {", "error/memory.arguments"),
        ("memory emotion labels {}", "error/memory.arguments"),
        ("memory emotion labels false", "error/memory.arguments"),
        ("memory recall {}", "error/memory.arguments"),
        ("memory recall --stream", "error/memory.arguments"),
        ("memory emotion labels --stream null", "error/memory.command_option"),
        ("--stream memory emotion labels null", "error/memory.command_option"),
        ("memory --stream emotion labels null", "error/memory.command_option"),
        ("memory emotion --stream labels null", "error/memory.command_option"),
        ("memory emotion labels --verbose null", "error/memory.command_option"),
        ("memory emotion labels --verbose", "error/memory.command_option"),
        ("memory recall --stream --stream {}", "error/memory.command_option"),
        ("memory recall --stream --verbose {}", "error/memory.command_option"),
        (
            r#"memory light_field poll {"scope":"a","scope":"b","memory_space":"guest"}"#,
            "error/memory.arguments",
        ),
    ] {
        let error = match generated::dispatch(&memory, invocation(command)) {
            Ok(_) => panic!("accepted {command:?}"),
            Err(error) => error,
        };
        assert_eq!(error.code, expected, "{command:?}");
        assert!(owner.lock().unwrap().is_none());
        assert!(executions.lock().unwrap().is_empty());
    }
}

#[test]
fn dispatch_preserves_json_values_and_whitespace_without_tokenizing_the_request() {
    use memriva_sdk::api::communication::MemoryLightFieldRequest;
    let object = MemoryLightFieldRequest {
        scope: "session".into(),
        memory_space: "guest space".into(),
    };
    for (head, command, request) in [
        (
            "memory.catalog",
            "memory catalog \"hello world\"",
            memriva_sdk::encode(&"hello world").unwrap(),
        ),
        ("memory.catalog", "memory catalog \"?\"", memriva_sdk::encode(&"?").unwrap()),
        (
            "memory.catalog",
            " \tmemory\u{00a0}catalog\u{3000}\"--stream \\\"记忆\\\" {} null\"\r\n",
            memriva_sdk::encode(&"--stream \"记忆\" {} null").unwrap(),
        ),
        (
            "memory.ghosts",
            r#"memory ghosts ["hello world", "--stream", "{} null"]"#,
            memriva_sdk::encode(&vec!["hello world", "--stream", "{} null"]).unwrap(),
        ),
        (
            "memory.light_field.poll",
            "memory light_field poll {\n  \"scope\": \"session\",\n  \"memory_space\": \"guest space\"\n}",
            memriva_sdk::encode(&object).unwrap(),
        ),
    ] {
        let (memory, _, executions) = endpoint_capture(descriptor(head), Ok(vec![]));
        let MemoryCommandDispatch::Call(mut call) = generated::dispatch(&memory, command).unwrap()
        else {
            panic!("expected ordinary call for {command:?}")
        };
        let completion = call
            .receive_timeout(Duration::from_secs(5))
            .unwrap()
            .expect("call timed out");
        let message = completion.result.unwrap();
        assert_eq!(message.head, head);
        assert!(message.args.is_empty());
        assert_eq!(*executions.lock().unwrap(), vec![request]);
    }
}

#[test]
fn dispatch_preserves_unit_wire_value_and_raw_fault_receipt() {
    let mut fault = MemoryFault::protocol("fixture.committed", "publication failed")
        .with_commit_stage(CommitStage::Committed {
            durable_generation: 17,
        });
    fault.origin = MemoryFaultOrigin::Execution;
    fault.storage_receipt = Some(Box::new(MemoryStateStorageReceipt {
        cluster: memriva_sdk::MemoryClusterId(uuid::Uuid::nil()),
        revision: MemoryStateDriverRevision(29),
    }));
    let (memory, _, executions) =
        endpoint_capture(descriptor("memory.emotion.labels"), Err(fault.clone()));
    let MemoryCommandDispatch::Call(mut call) =
        generated::dispatch(&memory, "memory emotion labels null").unwrap()
    else {
        panic!("expected ordinary call")
    };
    let completion = call
        .receive_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("call timed out");
    assert_eq!(completion.result.unwrap_err(), fault);
    assert_eq!(completion.notices.len(), 1);
    assert_eq!(completion.notices[0].head, "fixture.notice");
    assert_eq!(*executions.lock().unwrap(), vec![vec![MemoryValue::Null]]);
}

#[test]
fn dispatch_retains_original_call_owner_after_terminal() {
    use memriva_sdk::api::communication::{
        MemoryLightFieldId, MemoryLightFieldReceipt, MemoryLightFieldRequest,
    };
    let request = MemoryLightFieldRequest {
        scope: "session".into(),
        memory_space: "guest".into(),
    };
    let (memory, owner, executions) = endpoint_capture(
        descriptor("memory.light_field.poll"),
        Ok(memriva_sdk::encode(&MemoryLightFieldReceipt {
            delivery: MemoryLightFieldId([3; 16]),
            pending: 0,
        })
        .unwrap()),
    );
    let MemoryCommandDispatch::Call(mut call) = generated::dispatch(
        &memory,
        invocation(&format!(
            "memory light_field poll {}",
            serde_json::to_string(&request).unwrap()
        )),
    )
    .unwrap() else {
        panic!("expected retained call")
    };
    let terminal = call
        .receive_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("call timed out");
    assert!(terminal.result.is_ok());
    assert_eq!(executions.lock().unwrap()[0].len(), 1);
    assert!(owner.lock().unwrap().as_ref().unwrap().is_active());
    drop(call);
    assert!(!owner.lock().unwrap().as_ref().unwrap().is_active());
}

#[test]
fn dispatch_recall_stream_uses_stream_request_and_preserves_notice_and_terminal() {
    use memriva_sdk::api::communication::{
        MemoryRecallRequest, MemoryRecallStreamRequest, RecallStreamDelivery, RecallStreamLimits,
    };
    // The streaming leaf takes its own DTO, not the ordinary recall request or a generic argument bag.
    let request = MemoryRecallStreamRequest {
        query: MemoryRecallRequest {
            scope: "session".into(),
            memory_spaces: vec!["guest".into()],
            topics: vec![],
            moment: memriva_sdk::api::RecallMoment::from_unix_seconds(7),
            emotion_trace: Default::default(),
            emotion_state: None,
            limit: 3,
            related_limit: 1,
            allow_sensitive: false,
        },
        limits: RecallStreamLimits::default(),
        delivery: RecallStreamDelivery::ProgressOnly,
    };
    let expected = memriva_sdk::encode(&request).unwrap();
    let response = memriva_sdk::encode(&42_u64).unwrap();
    let (memory, _, executions) =
        endpoint_capture(descriptor("memory.recall.stream"), Ok(response.clone()));
    // A normal recall DTO is not a valid stream DTO, even on the same logical path.
    let invalid = serde_json::to_value(&request.query).unwrap();
    let error = match generated::dispatch(
        &memory,
        invocation(&format!("memory recall --stream {}", serde_json::to_string(&invalid).unwrap())),
    ) {
        Ok(_) => panic!("accepted ordinary recall DTO"),
        Err(error) => error,
    };
    assert_eq!(error.code, "error/memory.arguments");
    assert!(executions.lock().unwrap().is_empty());
    let MemoryCommandDispatch::Stream(mut call) = generated::dispatch(
        &memory,
        invocation(&format!("memory recall --stream {}", serde_json::to_string(&request).unwrap())),
    )
    .unwrap() else {
        panic!("expected stream")
    };
    let notice = call
        .receive_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("notice timed out");
    let MemoryStreamEvent::Notice(notice) = notice else {
        panic!("expected notice")
    };
    assert_eq!(notice.head, "fixture.notice");
    let terminal = call
        .receive_timeout(Duration::from_secs(5))
        .unwrap()
        .expect("terminal timed out");
    let MemoryStreamEvent::Completed(terminal) = terminal else {
        panic!("expected terminal")
    };
    let result = terminal.result.unwrap();
    assert_eq!(result.head, "memory.recall.stream");
    assert_eq!(result.args, response);
    assert!(terminal.notices.is_empty());
    assert_eq!(*executions.lock().unwrap(), vec![expected]);
}
