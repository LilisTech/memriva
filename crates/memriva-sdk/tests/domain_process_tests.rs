//! Real-engine contract test. This target imports only the distributable SDK.
use memriva_sdk::api::{blocks::*, communication::*, deletion::*, relation::*, *};
use memriva_sdk::{MemrivaClient, MemrivaProcessConfig};
use serde::{Serialize, de::DeserializeOwned};
use std::{collections::BTreeMap, time::Duration};

fn call<T: Serialize, R: DeserializeOwned>(
    client: &MemrivaClient,
    head: &str,
    request: &T,
) -> Result<R, MemoryFault> {
    client
        .sync_emit(head, encode(request)?)?
        .result?
        .decode(head)
}

fn query() -> MemoryQuery {
    MemoryQuery {
        scope: Some("conversation".into()),
        memory_spaces: vec!["independent-host".into()],
        ..Default::default()
    }
}

fn span(quote: &str) -> BlockSpan {
    BlockSpan {
        quote: quote.into(),
        occurrence: 1,
    }
}

#[test]
#[ignore = "requires MEMRIVA_TEST_BINARY pointing to the separately built real binary"]
fn complete_domain_requests_work_without_linking_the_engine() {
    // The deadline bounds real pipe/process waits too, not just a polling loop.
    let (done, wait) = std::sync::mpsc::channel();
    let watchdog = std::thread::spawn(move || {
        if matches!(
            wait.recv_timeout(Duration::from_secs(45)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ) {
            eprintln!("SDK real-engine contract test exceeded 45 seconds");
            std::process::abort();
        }
    });
    let root = tempfile::tempdir().unwrap();
    let config = MemrivaProcessConfig::new(
        std::env::var_os("MEMRIVA_TEST_BINARY").expect("explicit real binary required"),
        root.path(),
        "independent-host",
    );
    let client = MemrivaClient::spawn(&config).unwrap();
    assert!(
        client
            .capabilities()
            .any(|operation| operation.head == BLOCKS_VALIDATE)
    );
    let moment = RecallMoment::now();
    let mut episode = LogicalMemory::minimal(uuid::Uuid::now_v7().to_string(), "Alex likes tea.");
    episode.memory_type = Some(MEMORY_TYPE_EPISODIC.into());
    episode.memory_space = Some("independent-host".into());
    episode.scope = Some("conversation".into());
    episode.event_role = Some("user".into());
    episode.created_at = Some(moment.unix_seconds());
    episode.coords = vec![(topic_key("tea"), 1.0)];
    let receipt: MemoryResult = call(
        &client,
        MUTATE,
        &MemoryMutationRequest {
            request: MemoryRequest::Save {
                request_id: uuid::Uuid::now_v7().to_string(),
                memories: vec![episode.clone()],
            },
            references: vec![],
        },
    )
    .unwrap();
    match receipt {
        MemoryResult::Saved {
            eids,
            durable_generation,
            index_generation,
            storage_receipt,
        } => {
            assert_eq!(eids, [episode.eid.clone()]);
            assert!(durable_generation > 0 && index_generation > 0);
            assert!(storage_receipt.is_some(), "physical commit proof must survive IPC");
        }
        other => panic!("expected fully indexed commit, got {other:?}"),
    }
    let read = MemoryReadRequest {
        eid: episode.eid.clone(),
        boundary: query(),
        memory_type: Some(MEMORY_TYPE_EPISODIC.into()),
    };
    let source: MemoryFact = call(&client, INSPECT_FACT, &read).unwrap();
    assert_eq!(source.memory.content, episode.content);
    assert!(matches!(source.revision, FactRevision::Committed(revision) if revision > 0));
    let mut forbidden = read.clone();
    forbidden.boundary.memory_spaces = vec!["another-space".into()];
    let failure = call::<_, LogicalMemory>(&client, READ, &forbidden).unwrap_err();
    assert_eq!(failure.origin, MemoryFaultOrigin::Execution);
    assert_eq!(failure.code, enums::ErrorReason::InvalidInput.as_str());

    let recalled: MemoryRecallResult = call(
        &client,
        RECALL,
        &MemoryRecallRequest {
            scope: "conversation".into(),
            memory_spaces: query().memory_spaces,
            topics: vec![RecallTopic::unit("tea")],
            moment,
            emotion_trace: BTreeMap::new(),
            emotion_state: None,
            limit: 4,
            related_limit: 0,
            allow_sensitive: false,
        },
    )
    .unwrap();
    assert_eq!(recalled.evidence.len(), 1);
    assert_eq!(recalled.evidence[0].memory.eid, episode.eid);
    assert!(recalled.evidence[0].direct_rank.is_some());

    let proposal = BlockFormationProposal {
        assessment: Some(BlockFormationAssessment::Structured { unresolved: vec![] }),
        blocks: vec![BlockProposal {
            id: "alex".into(),
            span: span("Alex"),
            features: vec![BlockFeature {
                dimension: "person".into(),
                key: "Alex".into(),
                quote: "Alex".into(),
            }],
        }],
        relations: vec![BlockRelationProposal {
            id: "preference".into(),
            name: "likes".into(),
            assertion: span(&episode.content),
            participants: vec![BlockParticipantProposal {
                block: "alex".into(),
                role: "subject".into(),
                mention: span("Alex"),
                scope: BlockMentionScope::Assertion,
            }],
        }],
    };
    let validation = BlockValidationRequest {
        source: source.clone(),
        proposal: proposal.clone(),
        supports: vec![],
    };
    let validated: BlockValidationReceipt = call(&client, BLOCKS_VALIDATE, &validation).unwrap();
    assert_eq!(validated.source_eid, source.memory.eid);
    assert_eq!(validated.source_revision, source.revision);
    assert_eq!((validated.blocks, validated.relations, validated.supports), (1, 1, 0));
    let inspection = BlockInspectionRequest {
        source: read.clone(),
        moment,
        allow_sensitive: false,
        max_visits: 100_000,
        max_bytes: 1_048_576,
    };
    let before: BlockSourceState = call(&client, BLOCKS_INSPECT, &inspection).unwrap();
    assert_eq!(before.source, source);
    assert!(matches!(before.state, BlockFormationState::Unformed), "preflight must not publish");
    let mut invalid = validation.clone();
    invalid.proposal.blocks[0].span.quote = "absent literal".into();
    let failure =
        call::<_, BlockValidationReceipt>(&client, BLOCKS_VALIDATE, &invalid).unwrap_err();
    assert_eq!(failure.origin, MemoryFaultOrigin::Execution);
    assert_eq!(failure.code, enums::ErrorReason::InvalidInput.as_str());
    let formation: BlockFormationReceipt = call(
        &client,
        BLOCKS_FORM,
        &BlockFormationRequest {
            request_id: uuid::Uuid::now_v7().to_string(),
            source: source.clone(),
            supports: vec![],
            boundary: query(),
            formed_at: moment.unix_seconds(),
            max_visits: 100_000,
            max_bytes: 1_048_576,
            proposal,
        },
    )
    .unwrap();
    assert!(matches!(
        formation,
        BlockFormationReceipt::Committed {
            commit: MemoryResult::Saved { .. },
            disposition: BlockFormationDisposition::Represented,
            ..
        }
    ));
    let block_query = BlockRecallRequest {
        memory_spaces: query().memory_spaces,
        scope: query().scope,
        moment,
        allow_sensitive: false,
        patterns: vec![BlockRelationPattern {
            name: "likes".into(),
            constraints: vec![],
            candidate_hints: vec![],
            source_subject_hints: vec![],
            unmapped_constraints: vec![],
        }],
        unmapped_constraints: vec![],
        max_visits: 100_000,
        max_bytes: 1_048_576,
        limit: 4,
    };
    let recalled: BlockRecallResult = call(&client, BLOCKS_RECALL, &block_query).unwrap();
    assert_eq!(recalled.matches.len(), 1);
    assert_eq!(recalled.matches[0].source, source);
    assert!(recalled.candidates.is_empty());
    let closed = client.shutdown().unwrap();
    assert_eq!(closed.exit_code, Some(0));
    assert!(closed.memory.completed_requests > 0);
    assert_eq!(closed.memory.undelivered_results, 0);
    let restarted = MemrivaClient::spawn(&config).unwrap();
    let restored: MemoryFact = call(&restarted, INSPECT_FACT, &read).unwrap();
    assert_eq!(restored, source);
    let state: BlockSourceState = call(&restarted, BLOCKS_INSPECT, &inspection).unwrap();
    assert!(matches!(state.state, BlockFormationState::Formed { .. }));
    let deleted: MemoryDeletionReceipt = call(
        &restarted,
        DELETE_SCOPED,
        &MemoryDeletionRequest {
            request_id: uuid::Uuid::now_v7().to_string(),
            target: read,
            expectation: MemoryDeletionExpectation::Observed {
                revision: source.revision,
            },
        },
    )
    .unwrap();
    assert!(matches!(deleted, MemoryDeletionReceipt::Indexed { deletion, .. }
        if deletion.target_eid == source.memory.eid));
    let after: BlockRecallResult = call(&restarted, BLOCKS_RECALL, &block_query).unwrap();
    assert!(
        after.matches.is_empty() && after.candidates.is_empty(),
        "deleted source must not be recalled"
    );
    assert_eq!(restarted.shutdown().unwrap().exit_code, Some(0));
    done.send(()).unwrap();
    watchdog.join().unwrap();
}

#[test]
#[ignore = "requires MEMRIVA_TEST_BINARY pointing to the separately built real binary"]
fn carrier_transfers_large_records_and_preserves_unpublished_restore() {
    use memriva_sdk::api::carrier::*;
    let (done, wait) = std::sync::mpsc::channel();
    let watchdog = std::thread::spawn(move || {
        if matches!(
            wait.recv_timeout(Duration::from_secs(180)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ) {
            eprintln!("large carrier transfer exceeded its 180-second deadline");
            std::process::abort();
        }
    });
    let roots = tempfile::tempdir().unwrap();
    let binary = std::env::var_os("MEMRIVA_TEST_BINARY").expect("explicit real binary required");
    let source = memriva_sdk::Memory::spawn(&MemrivaProcessConfig::new(
        &binary,
        roots.path().join("source"),
        "carrier-test",
    ))
    .unwrap();
    let labels: Vec<String> = source
        .sync_emit(EMOTION_LABELS, encode(&()).unwrap())
        .unwrap()
        .result
        .unwrap()
        .decode(EMOTION_LABELS)
        .unwrap();
    assert!(!labels.is_empty());
    assert!(
        source
            .sync_emit(
                VALIDATE_EMOTIONS,
                encode(&BTreeMap::from([(labels[0].clone(), 0.5)])).unwrap()
            )
            .unwrap()
            .result
            .is_ok()
    );
    assert!(
        source
            .sync_emit(
                VALIDATE_EMOTIONS,
                encode(&BTreeMap::from([("not-a-memlang-emotion".to_owned(), 0.0)])).unwrap()
            )
            .unwrap()
            .result
            .is_err()
    );
    let payload = vec![17; memriva_sdk::DEFAULT_MAX_FRAME_BYTES + 17];
    let receipt = commit_records(
        &source,
        &CarrierRecordCommit {
            expected_generation: 0,
            records: vec![CarrierRecord {
                kind: 2,
                key: "large".into(),
                payload: payload.clone(),
            }],
        },
    )
    .unwrap();
    assert!(receipt.generation > 0 && receipt.storage_receipt.revision.0 > 0);
    let query = CarrierRecordQuery {
        key: Some("large".into()),
        kinds: Some(vec![2]),
    };
    let view = inspect_records(&source, &query).unwrap();
    assert_eq!(view.storage_receipt, Some(receipt.storage_receipt));
    assert_eq!(view.records.len(), 1);
    assert_eq!(view.records[0].payload, payload);
    let stale = commit_records(
        &source,
        &CarrierRecordCommit {
            expected_generation: 0,
            records: vec![],
        },
    )
    .unwrap_err();
    assert_eq!(stale.commit_stage, Some(memriva_sdk::CommitStage::BeforeCommit));
    assert_eq!(inspect_records(&source, &query).unwrap().generation, receipt.generation);
    let image = capture_namespace(&source).unwrap();
    assert!(
        image.len() > memriva_sdk::DEFAULT_MAX_FRAME_BYTES,
        "the snapshot must really span multiple frames"
    );
    let target = memriva_sdk::Memory::spawn(&MemrivaProcessConfig::new(
        &binary,
        roots.path().join("target"),
        "carrier-test",
    ))
    .unwrap();
    let empty = capture_namespace(&target).unwrap();
    let mut owner = target
        .emit(
            UPLOAD_BEGIN,
            encode(&CarrierUploadStart {
                kind: CarrierUploadKind::Namespace,
                bytes: image.len(),
            })
            .unwrap(),
        )
        .unwrap();
    let id: MemoryRequestId = owner
        .receive_timeout(Duration::from_secs(3))
        .unwrap()
        .expect("begin receipt")
        .result
        .unwrap()
        .decode(UPLOAD_BEGIN)
        .unwrap();
    target
        .sync_emit(
            UPLOAD_APPEND,
            encode(&CarrierUploadChunk {
                owner: id,
                chunk: CarrierChunk {
                    offset: 0,
                    bytes: image[..16].to_vec(),
                },
            })
            .unwrap(),
        )
        .unwrap()
        .result
        .unwrap();
    let incomplete = target
        .sync_emit(NAMESPACE_RESTORE, encode(&id).unwrap())
        .unwrap()
        .result
        .unwrap_err();
    assert_eq!(incomplete.origin, MemoryFaultOrigin::Execution);
    assert_eq!(capture_namespace(&target).unwrap(), empty, "a partial upload must publish no file");
    drop(owner);
    let restored = restore_namespace(&target, &image).unwrap();
    assert!(!restored.is_empty());
    assert!(
        restored
            .iter()
            .all(|r| r.revision.0 > receipt.storage_receipt.revision.0)
    );
    assert_eq!(inspect_records(&target, &query).unwrap().records[0].payload, payload);
    assert_eq!(inspect_records(&source, &query).unwrap().generation, receipt.generation);
    let _target_closed = target.close().unwrap();
    let _source_closed = source.close().unwrap();
    done.send(()).unwrap();
    watchdog.join().unwrap();
}
