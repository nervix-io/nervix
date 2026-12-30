//! Which save of each guest a backup cut archives, and when it reads it.

use futures_util::FutureExt as _;
use nervix_execution::MemoryClass;

use super::*;
use crate::runtime::{string_branch_key, test_fixtures::counting_guest::CountingGuest};

/// The lifetime of the branch every save of these tests names.
const LIFETIME: nervix_branches::BranchLifetime = nervix_branches::BranchLifetime::new(Some(1));

/// What the store holds for the guest bytes `guest`: the save sealed with [`LIFETIME`].
fn sealed(guest: &[u8]) -> Vec<u8> {
    crate::runtime::wasm_guest_save::SealedGuestSave::seal(guest.to_vec(), LIFETIME)
        .assured("a test save seals")
}

/// One guest's save as the archive takes it from a cut.
struct ArchivedSave {
    revision: u64,
    /// The guest's bytes of the archived save.
    payload: Vec<u8>,
    /// The length of the save as the archive stages it.
    staged: usize,
    /// Whether the cut took the save from the branch's memory.
    in_memory: bool,
}

/// Takes the save of `tenant` out of `captured` and reads it as its archive section is staged.
async fn archived_save(
    runtime: &Runtime,
    captured: &mut CapturedDomainState,
    tenant: &str,
) -> ArchivedSave {
    let key = string_branch_key("tenant", tenant);
    let fingerprint = key.as_ref().map(BranchKey::fingerprint);
    let position = captured
        .guest_saves
        .iter()
        .position(|save| save.branch_fingerprint == fingerprint)
        .assured("the cut takes the save of the branch");
    let save = captured.guest_saves.swap_remove(position);
    assert_eq!(save.placement.branch_key, BranchKey::to_remote_key(&key));
    let in_memory = save
        .conversion_bytes()
        .assured("a small save's conversion fits")
        .is_none();
    let room = usize::try_from(save.staged_bytes()).assured("a small save fits");
    let archived = in_storage_job(runtime, move |cancellation| {
        let mut stored = Vec::new();
        let revision = save
            .write(&mut stored, cancellation, None)
            .assured("the save streams from the cut");
        let staged = stored.len();
        let opened = crate::runtime::wasm_guest_save::SealedGuestSave::open(&stored)
            .assured("the archive holds the save exactly as it is stored");
        ArchivedSave {
            revision,
            payload: opened.guest.to_vec(),
            staged,
            in_memory,
        }
    })
    .await;
    assert!(
        room >= archived.staged,
        "the staged section has room for the save of '{tenant}'"
    );
    archived
}

/// Writes the newest save of `guest` to `store` and ends its in-memory save, leaving only the
/// stored copy behind.
async fn store_and_end(guest: &ReplicatedWasmProcessorState, store: &RuntimeStateStore) {
    guest.offer_newest();
    guest
        .store_offered(store)
        .await
        .assured("the save persists");
    guest.end_lifetime();
    assert_eq!(guest.held_revision(), None, "the ended save left memory");
}

/// A cut of a domain that goes on running while the cut is taken.
fn live_cut<'a>(
    domain: &'a DomainName,
    primaries: &'a ahash::HashSet<NodeUnitRef>,
) -> BackupCut<'a> {
    BackupCut {
        domain,
        quiesced: false,
        status: &DomainStatus::Running,
        primaries,
    }
}

/// A guest's newest save is in its branch's memory before the store receives it. A cut takes
/// the newest save of each active branch from wherever it is: from memory while the store is
/// behind it, and from the store once it holds the save or a copy of a later owner's.
#[nervix_primitives::test]
async fn a_cut_takes_each_guests_newest_save_from_memory_or_the_store() {
    struct ExpectedSave {
        tenant: &'static str,
        revision: u64,
        payload: &'static [u8],
        in_memory: bool,
    }

    let dir = tempfile::tempdir().assured("state directory opens");
    let runtime = persisted_runtime(dir.path());
    let store = store_of(&runtime);
    let domain = DomainName::parse("orders").assured("domain is valid");
    let processor = ModelName::parse("accumulator").assured("processor is valid");
    let entities = [NodeRef::new(ModelKind::WasmProcessor, processor.clone())];
    schedule_onto_this_node(&runtime, &domain, entities.clone()).await;
    let scheduled = primaries(entities);
    let lifecycle = lifecycle_of(&domain, ModelKind::WasmProcessor, &processor);
    store
        .publish_sealed_snapshot(
            &lifecycle,
            9,
            &encode_branch_lru_snapshot(
                &[branch("ahead", 3), branch("stored", 4), branch("moved", 5)],
                None,
            )
            .assured("lifecycle encodes"),
        )
        .assured("lifecycle persists");
    store
        .publish_sealed_snapshot(
            &guest_of(&lifecycle, "ahead"),
            1,
            &sealed(b"stored earlier"),
        )
        .assured("the earlier save persists");
    let guest = |tenant: &str| {
        runtime
            .replicated_wasm_processor_state(guest_of(&lifecycle, tenant))
            .assured("the guest's stored copy reads")
    };
    guest("ahead").save(b"in memory alone".to_vec(), LIFETIME);
    let stored = guest("stored");
    stored.save(b"in memory and stored".to_vec(), LIFETIME);
    stored.offer_newest();
    stored
        .store_offered(store)
        .await
        .assured("the save persists");
    let moved = guest("moved");
    for stale in [b"first", b"later"] {
        moved.save(stale.to_vec(), LIFETIME);
    }
    store
        .publish_sealed_snapshot(
            &RuntimeStatePlacement {
                checkpoint_lineage: nervix_models::CheckpointLineage::new(1).into(),
                ..guest_of(&lifecycle, "moved")
            },
            1,
            &sealed(b"from a later owner"),
        )
        .assured("the later owner's copy persists");
    let evicted = guest("evicted");
    evicted.save(b"left with its branch".to_vec(), LIFETIME);
    store_and_end(&evicted, store).await;

    let mut captured = capture(&runtime, &domain, scheduled)
        .await
        .assured("the cut takes the guests' saves");
    assert_eq!(captured.guest_saves.len(), 3);
    for expected in [
        ExpectedSave {
            tenant: "ahead",
            revision: 2,
            payload: b"in memory alone",
            in_memory: true,
        },
        ExpectedSave {
            tenant: "stored",
            revision: 1,
            payload: b"in memory and stored",
            in_memory: false,
        },
        ExpectedSave {
            tenant: "moved",
            revision: 1,
            payload: b"from a later owner",
            in_memory: false,
        },
    ] {
        let save = archived_save(&runtime, &mut captured, expected.tenant).await;
        assert_eq!(
            save.in_memory, expected.in_memory,
            "only a stored save of '{}' takes memory to read",
            expected.tenant
        );
        assert_eq!(save.payload, expected.payload);
        assert_eq!(save.revision, expected.revision);
    }
    runtime.shutdown().await;
}

/// The rows of a callback are on their way before its guest saves what the callback changed. A
/// quiesced cut taken in between waits for the guest and archives its new save: beside the rows, the
/// save from before the callback would have the restored guest emit them again.
#[nervix_primitives::test]
async fn a_quiesced_cut_waits_for_a_guest_that_is_saving() {
    let dir = tempfile::tempdir().assured("state directory opens");
    let runtime = persisted_runtime(dir.path());
    let domain = DomainName::parse("orders").assured("domain is valid");
    let processor = ModelName::parse("accumulator").assured("processor is valid");
    let entities = [NodeRef::new(ModelKind::WasmProcessor, processor.clone())];
    schedule_onto_this_node(&runtime, &domain, entities.clone()).await;
    let scheduled = primaries(entities);
    let lifecycle = lifecycle_of(&domain, ModelKind::WasmProcessor, &processor);
    store_of(&runtime)
        .publish_sealed_snapshot(
            &lifecycle,
            9,
            &encode_branch_lru_snapshot(&[branch("saving", 1)], None).assured("lifecycle encodes"),
        )
        .assured("lifecycle persists");
    let state = runtime
        .replicated_wasm_processor_state(guest_of(&lifecycle, "saving"))
        .assured("a new guest state starts empty");
    state.save(b"before the callback".to_vec(), LIFETIME);
    // The guest takes one more page of memory in each save. It waits in there, with its callback
    // over, for as long as the class that holds guests is full.
    let executor = runtime.executor();
    let guest = CountingGuest::compile(
        executor,
        "i32.const 0",
        "i32.const 1 memory.grow drop i32.const 1024 i32.const 7 i32.store8 i32.const 1",
    )
    .await;
    let waits = nervix_execution::CapacityWaits::new();
    let mut live = guest.instance(&executor.reporting_waits_to(&waits)).await;
    let free = executor.memory(MemoryClass::StateRead).available_bytes();
    let full = executor
        .try_reserve(MemoryClass::StateRead, free)
        .assured("nothing else takes the room the guest left");
    let mut saving = std::pin::pin!(crate::runtime::save_wasm_guest_for_handoff(
        &runtime,
        &processor,
        &state,
        &mut live,
        Timestamp::from_unix_nanos(0),
    ));
    nervix_primitives::select! {
        biased;
        _ = &mut saving => panic!("a guest without room to grow must wait"),
        () = waits.began() => {}
    }
    assert_eq!(
        runtime.backup_capture_fence(&domain).publications(),
        1,
        "a cut waits for the guest now"
    );

    let closing = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        let domain = domain.clone();
        async move { capture(&runtime, &domain, scheduled).await }
    });
    drop(full);
    let (saved, captured) = futures_util::future::join(saving, closing).await;
    saved.assured("the guest saves once it has room");
    let mut captured = captured
        .assured("the cut's task runs to its end")
        .assured("the cut takes the guest's save");
    let save = archived_save(&runtime, &mut captured, "saving").await;
    assert_eq!(
        save.revision, 2,
        "the archive holds the save the cut waited for"
    );
    assert_eq!(save.payload, &[7]);
    runtime.shutdown().await;
}

/// A window can hand a result on after a quiesced cut has read the window's rows. The archive would
/// hold those rows beside a guest that counted their result, and the restored domain would count it
/// twice. So a guest that has not begun to save when the cut asks for its instant saves only once
/// the cut has ended, and gives its worker thread up until then.
#[nervix_primitives::test]
async fn a_guest_saves_only_after_a_cut_that_asked_before_it() {
    let dir = tempfile::tempdir().assured("state directory opens");
    let runtime = persisted_runtime(dir.path());
    let domain = DomainName::parse("orders").assured("domain is valid");
    let processor = ModelName::parse("accumulator").assured("processor is valid");
    let entities = [NodeRef::new(ModelKind::WasmProcessor, processor.clone())];
    schedule_onto_this_node(&runtime, &domain, entities).await;
    let lifecycle = lifecycle_of(&domain, ModelKind::WasmProcessor, &processor);
    let state = runtime
        .replicated_wasm_processor_state(guest_of(&lifecycle, "saving"))
        .assured("a new guest state starts empty");
    state.save(b"before the result".to_vec(), LIFETIME);
    let before_the_result = state.held_revision();
    let guest = CountingGuest::compile(
        runtime.executor(),
        "i32.const 0",
        "i32.const 1024 i32.const 7 i32.store8 i32.const 1",
    )
    .await;
    let mut live = guest.instance(runtime.executor()).await;

    let cut = runtime.hold_backup_cut(&domain);
    let mut saving = std::pin::pin!(crate::runtime::save_wasm_guest_for_handoff(
        &runtime,
        &processor,
        &state,
        &mut live,
        Timestamp::from_unix_nanos(0),
    ));
    assert!(
        saving.as_mut().now_or_never().is_none(),
        "the guest waits for the cut"
    );
    assert_eq!(
        state.held_revision(),
        before_the_result,
        "the cut finds the save from before the result"
    );

    drop(cut);

    saving
        .await
        .assured("the guest saves once the cut has ended");
    assert_ne!(state.held_revision(), before_the_result);
    runtime.shutdown().await;
}

/// A live backup lets the graph run on, so guests save and offsets move while the cut is taken.
/// The cut lists the offsets first and reads the saves after them, so the archived saves hold
/// every input an archived offset covers, whatever happens in between: here one guest saves
/// again, one is stored and leaves memory, and one starts in a branch no lifecycle names yet.
#[nervix_primitives::test]
async fn a_live_cut_reads_every_guests_save_after_the_offsets() {
    let dir = tempfile::tempdir().assured("state directory opens");
    let runtime = persisted_runtime(dir.path());
    let store = store_of(&runtime);
    let domain = DomainName::parse("orders").assured("domain is valid");
    let source = ModelName::parse("source").assured("ingestor is valid");
    let processor = ModelName::parse("accumulator").assured("processor is valid");
    let entities = [
        NodeRef::new(ModelKind::Ingestor, source.clone()),
        NodeRef::new(ModelKind::WasmProcessor, processor.clone()),
    ];
    let local = schedule_onto_this_node(&runtime, &domain, entities.clone()).await;
    let scheduled = primaries(entities);
    let lifecycle = lifecycle_of(&domain, ModelKind::WasmProcessor, &processor);
    store
        .publish_sealed_snapshot(
            &lifecycle,
            9,
            &encode_branch_lru_snapshot(&[branch("busy", 1), branch("leaving", 2)], None)
                .assured("lifecycle encodes"),
        )
        .assured("lifecycle persists");
    let offsets = runtime
        .replicated_kafka_offset_state(
            RuntimeStatePlacement {
                kind: ModelKind::Ingestor,
                identifier: source,
                state: RuntimeState::KafkaOffset,
                ..lifecycle.clone()
            },
            Some(local.clone()),
            Vec::new(),
            0,
            Some(&local),
        )
        .assured("a new source starts from no offsets")
        .originator
        .assured("the owner of the source commits its offsets");
    // Each guest saves its input, and then the input's offset moves.
    let handle = |tenant: &str, inputs: &[u8], next_offset: i64| {
        let guest = runtime
            .replicated_wasm_processor_state(guest_of(&lifecycle, tenant))
            .assured("the guest's stored copy reads");
        guest.save(inputs.to_vec(), LIFETIME);
        offsets
            .apply_committed_offset(&nervix_connector::DomainOffsetPosition {
                topic: "orders".to_owned(),
                partition: 0,
                offset: next_offset,
            })
            .assured("the owner of the source commits");
        guest
    };
    handle("busy", b"one input", 1);
    handle("leaving", b"one input", 2);

    let capturing = runtime.clone();
    let cut_domain = domain.clone();
    let cut_primaries = scheduled.clone();
    let stored = in_storage_job(&runtime, move |_cancellation| {
        let cut = live_cut(&cut_domain, &cut_primaries);
        capturing
            .read_stored_cut(store_of(&capturing), cut)
            .assured("the offsets and lifecycles are listed")
    })
    .await;
    handle("busy", b"two inputs", 3);
    let leaving = handle("leaving", b"two inputs", 4);
    store_and_end(&leaving, store).await;
    handle("fresh", b"its first input", 5);
    let capturing = runtime.clone();
    let mut captured = in_storage_job(&runtime, move |cancellation| {
        let cut = live_cut(&domain, &scheduled);
        let read = stored
            .read_guests(&capturing, store_of(&capturing), cut, cancellation)
            .assured("the guests' newest saves read");
        capturing
            .captured_state(capturing.executor(), cut, read, cancellation)
            .assured("the live cut takes the guests' saves")
    })
    .await;

    assert_eq!(captured.guest_saves.len(), 3);
    for (tenant, payload) in [
        ("busy", b"two inputs".as_slice()),
        ("leaving", b"two inputs"),
        ("fresh", b"its first input"),
    ] {
        let save = archived_save(&runtime, &mut captured, tenant).await;
        assert_eq!(
            save.payload, payload,
            "the archive holds the newest save of '{tenant}'"
        );
    }
    let position = captured
        .native_metadata
        .iter()
        .position(|metadata| metadata.placement.state == RuntimeState::KafkaOffset)
        .assured("the cut takes the source's offsets");
    let metadata = captured.native_metadata.swap_remove(position);
    let archived = in_storage_job(&runtime, move |cancellation| {
        metadata
            .read_kafka_offsets(cancellation)
            .assured("the archived offsets read")
            .with_positions(|positions| {
                positions
                    .map(|position| position.next_offset)
                    .collect::<Vec<_>>()
            })
    })
    .await;
    assert_eq!(
        archived,
        [2],
        "the archive holds the offset from before any save it reads"
    );
    runtime.shutdown().await;
}
