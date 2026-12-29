//! The owner operations of WASM processor inspection: one unit's bounded guest-state page, and what
//! a description prints of every unit a node executes.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Typed WASM state page and processor description requests, their replies, the archived
//!   bounds of one branch entry's own facts and of what each assigned replica adds to them, and the
//!   archived measures that keep a reply carrying guest-state descriptions within its request class.
//! - **Depends on.** State and WASM inspection vocabulary, the execution limits and the
//!   interconnect request contract.
//! - **Must not know.** Plexus, session envelopes, rendering, checkpoint storage or owner selection.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the boundary declared above")
)]

use std::time::Duration;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_models::{
    ClusterNodeIdentity, DomainName, StateInspectionBranchSelection, StateInspectionOrigin,
    StateInspectionRejection, Unit, WasmBranchStateInspection, WasmProcessorName,
    WasmStateEntryKey, WasmUnitDescription, WasmUnitStateInspection,
};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{
    DuplexSetupDeadline, InterconnectDuplexRequest, PoolClass, RemoteOperationFailure,
    RequestSubquota,
};

/// The archived size one branch entry's own facts cannot exceed without its replicas: its optional
/// 32-byte fingerprint, checkpoint and recovery with the longest command reference the vocabulary
/// admits, an absent guest-state description, and alignment padding. Every assigned replica adds at
/// most [`MAX_ARCHIVED_REPLICA_BYTES`], and a description the owner rendered takes the room it
/// measures on top.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the archived layout of WasmBranchStateInspection with a 128-byte command \
                  reference, no replica and no description fits 512 bytes; the entry bound test \
                  pins it"
    )
)]
const MAX_ARCHIVED_ENTRY_BYTES: u64 = 512;

/// The archived size one assigned replica's progress adds to a branch entry at most: the longest
/// node name, its reference, the revision the replica reported and alignment padding.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the archived layout of WasmReplicaProgress with a 128-byte node name fits 160 \
                  bytes; the entry bound test pins it"
    )
)]
const MAX_ARCHIVED_REPLICA_BYTES: u64 = 160;

/// Reads one execution unit's WASM guest-state facts at its owner, with at most `max_entries` of
/// the selected branch entries that follow `after`, and the guest's description of each returned
/// entry's newest save.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct ReadWasmStatePage {
    pub domain: DomainName,
    pub processor: WasmProcessorName,
    pub unit: Unit,
    /// The committed control revision the coordinator read the processor's schedule at.
    pub control_revision: u64,
    pub selection: StateInspectionBranchSelection,
    pub after: Option<WasmStateEntryKey>,
    pub max_entries: u64,
    /// The most guest-state sections the returned descriptions may carry together.
    pub max_sections: u64,
    /// The most session-encoded bytes the returned entries may take together, so the coordinator's
    /// reply stays within the session's transfer bound.
    pub max_bytes: u64,
    /// The read's remaining time when the caller opened the stream. The caller stops receiving
    /// at the actual deadline, which also cancels the owner stream. This duration bounds scratch
    /// execution after the request crosses to a different monotonic clock.
    pub read_remaining: Duration,
    /// The exact owner process the coordinator resolved for the unit.
    pub target: ClusterNodeIdentity,
}

impl ReadWasmStatePage {
    /// The archived size an entry of a unit with `replicas` assigned replicas cannot exceed before
    /// its description.
    fn entry_bytes(replicas: usize) -> u64 {
        let replicas = u64::try_from(replicas)
            .assured("a unit's replicas are distinct nodes of one cluster, so they fit u64");
        replicas
            .checked_mul(MAX_ARCHIVED_REPLICA_BYTES)
            .assured("the nodes of one cluster are far fewer than u64 holds of 160 bytes")
            .checked_add(MAX_ARCHIVED_ENTRY_BYTES)
            .assured("the nodes of one cluster are far fewer than u64 holds of 160 bytes")
    }

    /// The most branch entries of a unit with `replicas` assigned replicas that one reply carries
    /// within the request class's payload limit. The unit's own facts take less room than two
    /// entries, which this capacity leaves for them. The subtraction saturates because a limit too
    /// small for even one entry beside those facts leaves no capacity, which a coordinator refuses
    /// rather than paging without progress.
    pub fn entry_capacity(executor: &Executor, replicas: usize) -> u64 {
        let limit = Self::frame_limit(executor);
        let entries = limit / Self::entry_bytes(replicas);
        nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a payload no larger than the unit's own facts has room for zero branch entries",
            entries.saturating_sub(2)
        )
    }

    /// The archived bytes one reply of a unit with `replicas` assigned replicas leaves for its
    /// branch entries, descriptions included: the request's frame limit less the room of two
    /// entries, which the unit's own facts and the reply around them take less than. A limit too
    /// small for them leaves no room.
    pub fn entry_room(executor: &Executor, replicas: usize) -> u64 {
        let limit = Self::frame_limit(executor);
        let facts = Self::entry_bytes(replicas)
            .checked_mul(2)
            .assured("the nodes of one cluster are far fewer than u64 holds of 160 bytes");
        nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a payload no larger than the unit's own facts leaves no room for branch entries",
            limit.saturating_sub(facts)
        )
    }
}

/// Page facts and completed entries in order. The unit header precedes any branch, and a normal
/// ending tells the coordinator whether the page left part of the selection unread.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub enum WasmStatePageFrame {
    Unit {
        origin: StateInspectionOrigin,
        state: WasmUnitStateInspection,
    },
    Branch(WasmBranchStateInspection),
    End {
        more: bool,
    },
    Refused(StateInspectionRejection),
}

impl WasmStatePageFrame {
    /// The archived bytes `entry` takes on its own. An owner sums them to stop rendering before
    /// its reply fills, within [`ReadWasmStatePage::entry_room`]; inside a reply an entry's parts
    /// may pad differently, so this accounts for the frame around the entry.
    pub fn archived_entry_bytes(entry: &WasmBranchStateInspection) -> u64 {
        let archived = rkyv::to_bytes::<rkyv::rancor::Error>(entry).assured(
            "an in-memory branch entry serializes into a growable buffer: none of its parts \
             refuses, and every count fits the u64 it is archived as",
        );
        u64::try_from(archived.len()).assured("an in-memory archive's length fits u64")
    }
}

impl InterconnectDuplexRequest for ReadWasmStatePage {
    type Item = ();
    type Response = WasmStatePageFrame;

    const NAME: &'static str = "stream_wasm_state_page";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Transfer;
    const SETUP_DEADLINE: DuplexSetupDeadline = DuplexSetupDeadline::Liveness;

    fn frame_limit(executor: &Executor) -> u64 {
        executor.limits().command_bytes.as_u64()
    }
}

/// Asks a node for everything `DESCRIBE` prints of a WASM processor's units it executes. The node
/// counts its branches itself and answers one unit at a time, so its answer grows with its units
/// alone, and no frame grows with either.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct DescribeWasmProcessorUnits {
    pub domain: DomainName,
    pub processor: WasmProcessorName,
}

/// One answer to [`DescribeWasmProcessorUnits`]. The normal end of the stream tells the asking node
/// that every unit the answering node executes was reported. A refusal is its stream's only answer.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub enum WasmProcessorDescriptionFrame {
    /// Lines of the metrics the answering node keeps of the processor, which continue the lines of
    /// the frame before.
    Metrics(Vec<String>),
    Unit(WasmUnitDescription),
    Refused(RemoteOperationFailure),
}

impl WasmProcessorDescriptionFrame {
    /// The frames that carry `lines` in their order. A processor has metric lines for each of its
    /// units, so half of the class's payload limit bounds the lines of one frame and the rest go
    /// into further ones. The other half leaves room for the archive and the stream around the
    /// lines, and a line that needs more than a frame's share has a frame to itself.
    pub fn metrics(lines: Vec<String>, executor: &Executor) -> Vec<Self> {
        let share = DescribeWasmProcessorUnits::frame_limit(executor) / 2;
        let mut frames = Vec::new();
        let mut carried = Vec::new();
        let mut carried_bytes = 0;
        for line in lines {
            let line_bytes = Self::archived_line_bytes(&line);
            let with_line = line_bytes
                .checked_add(carried_bytes)
                .assured("the metric lines one node holds in memory fit u64");
            if with_line > share && !carried.is_empty() {
                frames.push(Self::Metrics(std::mem::take(&mut carried)));
                carried_bytes = line_bytes;
            } else {
                carried_bytes = with_line;
            }
            carried.push(line);
        }
        if !carried.is_empty() {
            frames.push(Self::Metrics(carried));
        }
        frames
    }

    /// The archived bytes `line` takes among the lines of a frame at most: its text and the
    /// reference to it.
    fn archived_line_bytes(line: &str) -> u64 {
        let archived = line
            .len()
            .checked_add(std::mem::size_of::<rkyv::string::ArchivedString>())
            .assured("a line in memory leaves room for its reference in the address space");
        u64::try_from(archived).assured("a line in memory is no longer than u64 holds")
    }
}

impl InterconnectDuplexRequest for DescribeWasmProcessorUnits {
    type Item = ();
    type Response = WasmProcessorDescriptionFrame;

    const NAME: &'static str = "stream_wasm_processor_description";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Transfer;
    const SETUP_DEADLINE: DuplexSetupDeadline = DuplexSetupDeadline::Liveness;

    fn frame_limit(executor: &Executor) -> u64 {
        executor.limits().command_bytes.as_u64()
    }
}

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "turmoil", feature = "loom"))
))]
mod tests {
    use std::num::NonZeroU64;

    use nervix_arbitrary::Arbitrary;
    use nervix_models::{
        BranchKeyFingerprint, ClusterNodeIncarnation, ClusterNodeName, CommandExecutionReference,
        FieldName, MAX_NAME_LEN, ModelKind, ParseAsType, StateInspectionStage,
        WasmCheckpointCounts, WasmCheckpointState, WasmGuestStateDescription, WasmGuestStateField,
        WasmGuestStateRender, WasmGuestStateRenderStage, WasmGuestStateSection, WasmRecoveryCounts,
        WasmRecoveryInspection, WasmReplicaProgress, WasmSavedStateRejection, WasmStateGeneration,
        WasmStateProgress, WasmStateRecoveryOutcome, WasmStateReset, WasmStateResetInspection,
        WasmStateResetReadiness, WasmStateResetReason, WasmStateResetScope, WasmUnitGuests,
        WasmUnitStateInspection, WasmUnitStatePage,
    };

    use super::*;
    use crate::{RemoteOperationSubject, RkyvMessage};

    fn generation(arbitrary: &mut Arbitrary<'_>) -> WasmStateGeneration {
        WasmStateGeneration::try_from(arbitrary.positive_u64().get())
            .assured("a positive value is a generation")
    }

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).assured("a fixture node name follows the name rules")
    }

    fn optional_revision(arbitrary: &mut Arbitrary<'_>) -> Option<NonZeroU64> {
        if arbitrary.entropy().flag() {
            Some(arbitrary.positive_u64())
        } else {
            None
        }
    }

    /// Up to three replicas, each with a revision it reported or none.
    fn replicas(arbitrary: &mut Arbitrary<'_>) -> Vec<WasmReplicaProgress> {
        let mut replicas = Vec::new();
        for _ in 0..arbitrary.entropy().byte() % 4 {
            replicas.push(WasmReplicaProgress {
                node: arbitrary.name(),
                replicated_revision: optional_revision(arbitrary),
            });
        }
        replicas
    }

    fn checkpoint(arbitrary: &mut Arbitrary<'_>) -> WasmCheckpointState {
        WasmCheckpointState {
            generation: generation(arbitrary),
            published_revision: optional_revision(arbitrary),
            persisted_revision: optional_revision(arbitrary),
            replicas: replicas(arbitrary),
            latest_save_failed: arbitrary.entropy().flag(),
        }
    }

    fn recovery(arbitrary: &mut Arbitrary<'_>) -> WasmRecoveryInspection {
        WasmRecoveryInspection {
            generation: generation(arbitrary),
            rejection: arbitrary.entropy().pick([
                WasmSavedStateRejection::SnapshotEnvelope,
                WasmSavedStateRejection::ApplicationState,
            ]),
            request: arbitrary.execution_reference(),
            outcome: arbitrary.entropy().pick([
                WasmStateRecoveryOutcome::Attempted,
                WasmStateRecoveryOutcome::Recovered,
                WasmStateRecoveryOutcome::Failed,
            ]),
        }
    }

    /// Every stage at which a render can fail.
    const RENDER_STAGES: [WasmGuestStateRenderStage; 7] = [
        WasmGuestStateRenderStage::ModuleCompilation,
        WasmGuestStateRenderStage::Instantiation,
        WasmGuestStateRenderStage::Initialization,
        WasmGuestStateRenderStage::SnapshotEnvelopeDecoding,
        WasmGuestStateRenderStage::ApplicationStateRestoration,
        WasmGuestStateRenderStage::StateRestore,
        WasmGuestStateRenderStage::StateDescription,
    ];

    /// `count` guest-state sections, each a generated schema's fields under a generated name.
    fn sections(arbitrary: &mut Arbitrary<'_>, count: usize) -> Vec<WasmGuestStateSection> {
        let mut sections = Vec::with_capacity(count);
        for _ in 0..count {
            let schema = arbitrary.create_schema();
            let fields = schema
                .fields
                .into_iter()
                .map(|field| WasmGuestStateField {
                    name: field.name,
                    ty: field.ty,
                    optional: field.optional,
                })
                .collect();
            sections.push(WasmGuestStateSection {
                name: arbitrary.name(),
                fields,
                rows: usize::from(arbitrary.entropy().byte()),
            });
        }
        sections
    }

    fn described(
        arbitrary: &mut Arbitrary<'_>,
        render: WasmGuestStateRender,
    ) -> WasmGuestStateDescription {
        WasmGuestStateDescription {
            generation: generation(arbitrary),
            revision: optional_revision(arbitrary),
            render,
        }
    }

    fn description(arbitrary: &mut Arbitrary<'_>) -> WasmGuestStateDescription {
        let render = if arbitrary.entropy().flag() {
            let count = arbitrary.entropy().count(3);
            WasmGuestStateRender::Described {
                sections: sections(arbitrary, count),
            }
        } else {
            WasmGuestStateRender::Failed {
                stage: arbitrary.entropy().pick(RENDER_STAGES),
                diagnostic: arbitrary.name_text(),
            }
        };
        described(arbitrary, render)
    }

    fn entries(arbitrary: &mut Arbitrary<'_>) -> Vec<WasmBranchStateInspection> {
        let mut keys = std::collections::BTreeSet::new();
        if arbitrary.entropy().flag() {
            keys.insert(None);
        }
        for _ in 0..arbitrary.entropy().byte() % 4 {
            keys.insert(Some(arbitrary.branch_fingerprint()));
        }
        let mut entries = Vec::new();
        for branch in keys {
            let (checkpoint, recovery) = match arbitrary.entropy().byte() % 3 {
                0 => (Some(checkpoint(arbitrary)), None),
                1 => (None, Some(recovery(arbitrary))),
                _ => (Some(checkpoint(arbitrary)), Some(recovery(arbitrary))),
            };
            let description = if checkpoint.is_some() && arbitrary.entropy().flag() {
                Some(description(arbitrary))
            } else {
                None
            };
            entries.push(WasmBranchStateInspection {
                branch,
                checkpoint,
                recovery,
                description,
            });
        }
        // However short the input, every page also carries a description of at least one section
        // beside a recovery, and a failed render at every stage, each on a fingerprint of its own
        // after the drawn entries, so each shape of a description and a recovery cross the codec
        // in every case.
        let mut renders = Vec::with_capacity(RENDER_STAGES.len() + 1);
        let count = arbitrary.entropy().positive_count(
            std::num::NonZeroUsize::new(3).assured("three is a nonzero section bound"),
        );
        renders.push(WasmGuestStateRender::Described {
            sections: sections(arbitrary, count),
        });
        for stage in RENDER_STAGES {
            renders.push(WasmGuestStateRender::Failed {
                stage,
                diagnostic: arbitrary.name_text(),
            });
        }
        for (index, render) in renders.into_iter().enumerate() {
            let mut fingerprint = [0xf0; 32];
            fingerprint[1] = u8::try_from(index).assured("eight renders index below 256");
            let entry_checkpoint = checkpoint(arbitrary);
            // The described entry is the one that also reports a recovery.
            let mut recovered = None;
            if index == 0 {
                recovered = Some(recovery(arbitrary));
            }
            entries.push(WasmBranchStateInspection {
                branch: Some(BranchKeyFingerprint::new(fingerprint)),
                checkpoint: Some(entry_checkpoint),
                recovery: recovered,
                description: Some(described(arbitrary, render)),
            });
        }
        entries
    }

    fn reset(arbitrary: &mut Arbitrary<'_>) -> WasmStateResetInspection {
        let branch = arbitrary.branch_fingerprint();
        let scope = arbitrary.entropy().pick([
            WasmStateResetScope::Unparametrized,
            WasmStateResetScope::Branch(branch),
            WasmStateResetScope::AllBranches,
        ]);
        let reason = arbitrary.entropy().pick([
            WasmStateResetReason::Operator,
            WasmStateResetReason::Transaction,
            WasmStateResetReason::Guest,
            WasmStateResetReason::RejectedSnapshot,
        ]);
        let mut reset = WasmStateReset::publishing(arbitrary.execution_reference(), scope, reason);
        if arbitrary.entropy().flag() {
            reset.mark_ready();
        }
        WasmStateResetInspection {
            reset,
            generation: generation(arbitrary),
            readiness: arbitrary.entropy().pick([
                WasmStateResetReadiness::Resetting,
                WasmStateResetReadiness::AwaitingUsableExecution,
                WasmStateResetReadiness::Ready,
            ]),
        }
    }

    fn count(arbitrary: &mut Arbitrary<'_>) -> usize {
        usize::from(arbitrary.entropy().byte())
    }

    fn page(arbitrary: &mut Arbitrary<'_>) -> WasmUnitStatePage {
        let branches = entries(arbitrary);
        let omitted = count(arbitrary);
        WasmUnitStatePage {
            state: WasmUnitStateInspection {
                default_generation: generation(arbitrary),
                reset: if arbitrary.entropy().flag() {
                    Some(reset(arbitrary))
                } else {
                    None
                },
                entries: branches.len() + omitted,
                checkpoints: WasmCheckpointCounts {
                    total: count(arbitrary),
                    empty: count(arbitrary),
                    awaiting_storage: count(arbitrary),
                    awaiting_replicas: count(arbitrary),
                    failed: count(arbitrary),
                },
                progress: WasmStateProgress {
                    published_revision: optional_revision(arbitrary),
                    persisted_revision: optional_revision(arbitrary),
                    replicas: replicas(arbitrary),
                },
                recoveries: WasmRecoveryCounts {
                    attempted: count(arbitrary),
                    recovered: count(arbitrary),
                    failed: count(arbitrary),
                },
                branches,
            },
            more: omitted != 0,
        }
    }

    /// Whatever the property's seeds draw, one page with every kind of fact crosses the owner's
    /// codec intact: a ready branch-scoped reset, an unparametrized checkpoint entry and a branch's
    /// recovery entry, with entries beyond the page.
    #[test]
    fn a_page_with_its_reset_and_both_entry_kinds_round_trips() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("ordinary fixture runtime");
        let generation = |value: u64| {
            WasmStateGeneration::try_from(value).assured("a positive value is a generation")
        };
        let branch = BranchKeyFingerprint::new([5; 32]);
        let mut reset = WasmStateReset::publishing(
            CommandExecutionReference::parse("reset-0004").assured("a literal reference"),
            WasmStateResetScope::Branch(branch),
            WasmStateResetReason::Guest,
        );
        reset.mark_ready();
        let replicas = vec![
            WasmReplicaProgress {
                node: node("node-b"),
                replicated_revision: NonZeroU64::new(3),
            },
            WasmReplicaProgress {
                node: node("node-c"),
                replicated_revision: None,
            },
        ];
        let checkpoint = WasmCheckpointState {
            generation: generation(2),
            published_revision: NonZeroU64::new(5),
            persisted_revision: NonZeroU64::new(4),
            replicas: replicas.clone(),
            latest_save_failed: true,
        };
        let recovery = WasmRecoveryInspection {
            generation: generation(1),
            rejection: WasmSavedStateRejection::SnapshotEnvelope,
            request: CommandExecutionReference::parse("recovery-0004")
                .assured("a literal reference"),
            outcome: WasmStateRecoveryOutcome::Failed,
        };
        let page = WasmUnitStatePage {
            state: WasmUnitStateInspection {
                default_generation: generation(1),
                reset: Some(WasmStateResetInspection {
                    reset,
                    generation: generation(2),
                    readiness: WasmStateResetReadiness::AwaitingUsableExecution,
                }),
                entries: 3,
                checkpoints: WasmCheckpointCounts {
                    total: 1,
                    empty: 0,
                    awaiting_storage: 1,
                    awaiting_replicas: 1,
                    failed: 1,
                },
                progress: WasmStateProgress {
                    published_revision: NonZeroU64::new(5),
                    persisted_revision: NonZeroU64::new(4),
                    replicas,
                },
                recoveries: WasmRecoveryCounts {
                    attempted: 0,
                    recovered: 0,
                    failed: 1,
                },
                branches: vec![
                    WasmBranchStateInspection {
                        branch: None,
                        checkpoint: Some(checkpoint),
                        recovery: None,
                        description: Some(WasmGuestStateDescription {
                            generation: generation(2),
                            revision: NonZeroU64::new(5),
                            render: WasmGuestStateRender::Described {
                                sections: vec![WasmGuestStateSection {
                                    name: FieldName::parse("counters")
                                        .assured("a literal section name"),
                                    fields: vec![WasmGuestStateField {
                                        name: FieldName::parse("count")
                                            .assured("a literal field name"),
                                        ty: ParseAsType::U32,
                                        optional: false,
                                    }],
                                    rows: 1,
                                }],
                            },
                        }),
                    },
                    WasmBranchStateInspection {
                        branch: Some(branch),
                        checkpoint: None,
                        recovery: Some(recovery),
                        description: None,
                    },
                ],
            },
            more: true,
        };
        let origin = StateInspectionOrigin {
            node: ClusterNodeIdentity::new(node("node-a"), ClusterNodeIncarnation::new(7)),
            fingerprint: [9; 32],
            generation: 2,
            revision: 11,
            stage: StateInspectionStage::Live,
        };
        runtime.block_on(async {
            for frame in page_frames(origin, page) {
                assert_stream_round_trip::<ReadWasmStatePage, _>(frame).await;
            }
        });
    }

    fn page_frames(
        origin: StateInspectionOrigin,
        page: WasmUnitStatePage,
    ) -> Vec<WasmStatePageFrame> {
        let WasmUnitStatePage { mut state, more } = page;
        let branches = std::mem::take(&mut state.branches);
        let mut frames = vec![WasmStatePageFrame::Unit { origin, state }];
        frames.extend(branches.into_iter().map(WasmStatePageFrame::Branch));
        frames.push(WasmStatePageFrame::End { more });
        frames
    }

    /// `message`, a request or an answer of the stream `R` opens, crosses that stream's codec
    /// unchanged.
    async fn assert_stream_round_trip<R, M>(message: M)
    where
        R: InterconnectDuplexRequest,
        M: RkyvMessage + Clone + PartialEq + std::fmt::Debug,
    {
        let executor = Executor::default();
        let codec = crate::DuplexCodec::of::<R>(&executor);
        let encoded = codec
            .encode(message.clone())
            .await
            .assured("a bounded message encodes");
        let decoded = codec
            .decode::<M>(encoded.bytes)
            .await
            .assured("a stream's message decodes");
        assert_eq!(decoded.item, message);
    }

    /// One page request addressed to `target`.
    fn request(arbitrary: &mut Arbitrary<'_>, target: ClusterNodeIdentity) -> ReadWasmStatePage {
        ReadWasmStatePage {
            domain: arbitrary.name(),
            processor: arbitrary.name(),
            unit: arbitrary.unit(),
            control_revision: arbitrary.positive_u64().get(),
            selection: match arbitrary.entropy().byte() % 3 {
                0 => StateInspectionBranchSelection::All,
                1 => StateInspectionBranchSelection::Unparametrized,
                _ => StateInspectionBranchSelection::Branch(arbitrary.branch_fingerprint()),
            },
            after: match arbitrary.entropy().byte() % 3 {
                0 => None,
                1 => Some(WasmStateEntryKey(None)),
                _ => Some(WasmStateEntryKey(Some(arbitrary.branch_fingerprint()))),
            },
            max_entries: arbitrary.positive_u64().get(),
            max_sections: arbitrary.entropy().any_u64(),
            max_bytes: arbitrary.entropy().any_u64(),
            read_remaining: Duration::from_nanos(arbitrary.entropy().any_u64()),
            target,
        }
    }

    /// Every frame `owner` answers one request with: a refusal, or a whole page.
    fn answer(
        arbitrary: &mut Arbitrary<'_>,
        owner: ClusterNodeIdentity,
    ) -> Vec<WasmStatePageFrame> {
        if arbitrary.entropy().flag() {
            return vec![WasmStatePageFrame::Refused(arbitrary.entropy().pick([
                StateInspectionRejection::UnknownEntity,
                StateInspectionRejection::InvalidSelection,
                StateInspectionRejection::StaleContinuation,
                StateInspectionRejection::OwnerUnavailable,
                StateInspectionRejection::NotReady,
                StateInspectionRejection::Deadline,
            ]))];
        }
        let origin = StateInspectionOrigin {
            node: owner,
            fingerprint: arbitrary.digest(),
            generation: arbitrary.positive_u64().get(),
            revision: arbitrary.positive_u64().get(),
            stage: StateInspectionStage::Live,
        };
        page_frames(origin, page(arbitrary))
    }

    /// One request for what a processor's description prints of its units.
    fn description_request(arbitrary: &mut Arbitrary<'_>) -> DescribeWasmProcessorUnits {
        DescribeWasmProcessorUnits {
            domain: arbitrary.name(),
            processor: arbitrary.name(),
        }
    }

    /// Every frame a node answers `request` with: a refusal, or its metric lines and each of its
    /// units.
    fn description_answer(
        arbitrary: &mut Arbitrary<'_>,
        request: &DescribeWasmProcessorUnits,
    ) -> Vec<WasmProcessorDescriptionFrame> {
        if arbitrary.entropy().flag() {
            let subject = RemoteOperationSubject::entity(
                &request.domain,
                ModelKind::WasmProcessor,
                request.processor.clone(),
            );
            let failure = match arbitrary.entropy().byte() % 4 {
                0 => RemoteOperationFailure::rejected(subject),
                1 => RemoteOperationFailure::unavailable(subject),
                2 => RemoteOperationFailure::not_ready(subject),
                _ => RemoteOperationFailure::failed(subject, arbitrary.name_text()),
            };
            return vec![WasmProcessorDescriptionFrame::Refused(failure)];
        }
        let mut lines = Vec::new();
        for _ in 0..arbitrary.entropy().byte() % 4 {
            lines.push(arbitrary.name_text());
        }
        let mut frames = vec![WasmProcessorDescriptionFrame::Metrics(lines)];
        for _ in 0..arbitrary.entropy().byte() % 4 {
            let unit = arbitrary.unit();
            let mut state = page(arbitrary).state;
            state.branches.clear();
            let guests = WasmUnitGuests {
                guests: arbitrary.entropy().any_u64(),
                bytes: arbitrary.entropy().any_u64(),
            };
            frames.push(WasmProcessorDescriptionFrame::Unit(WasmUnitDescription {
                unit,
                state,
                guests,
            }));
        }
        frames
    }

    #[test]
    fn bolero_wasm_state_page_messages_round_trip() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("ordinary fixture runtime");
        bolero::check!()
            .with_iterations(128)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
                let target = arbitrary.node_identity();
                let request = request(&mut arbitrary, target.clone());
                let frames = answer(&mut arbitrary, target);
                let described = description_request(&mut arbitrary);
                let description = description_answer(&mut arbitrary, &described);
                runtime.block_on(async {
                    assert_stream_round_trip::<ReadWasmStatePage, _>(request).await;
                    for frame in frames {
                        assert_stream_round_trip::<ReadWasmStatePage, _>(frame).await;
                    }
                    assert_stream_round_trip::<DescribeWasmProcessorUnits, _>(described).await;
                    for frame in description {
                        assert_stream_round_trip::<DescribeWasmProcessorUnits, _>(frame).await;
                    }
                });
            });
    }

    /// `encoded` cut short, with one bit flipped, with one of its words raised to its largest
    /// value, or replaced by a few arbitrary bytes. A word is a length, a count, a revision or the
    /// offset of another part.
    fn damaged(arbitrary: &mut Arbitrary<'_>, mut encoded: Vec<u8>) -> Vec<u8> {
        let entropy = arbitrary.entropy();
        let last = encoded
            .len()
            .checked_sub(1)
            .assured("every message of the page stream has archived fields");
        match entropy.byte() % 4 {
            0 => {
                encoded.truncate(entropy.count(last));
                encoded
            }
            1 => {
                let offset = entropy.count(last);
                encoded[offset] ^= 1 << (entropy.byte() % 8);
                encoded
            }
            2 => {
                let position = entropy.count(last / 4);
                let (words, _) = encoded.as_chunks_mut::<4>();
                if let Some(word) = words.get_mut(position) {
                    *word = u32::MAX.to_le_bytes();
                }
                encoded
            }
            _ => {
                let length = entropy.count(64);
                (0..length).map(|_| entropy.byte()).collect()
            }
        }
    }

    /// Damages the encoding of `message` once. The damaged bytes are refused as a typed decode
    /// failure, or they are a message that its own encoding decodes to again.
    async fn assert_damage_is_refused_or_canonical<M>(
        executor: &Executor,
        arbitrary: &mut Arbitrary<'_>,
        message: M,
    ) where
        M: RkyvMessage + Clone + PartialEq + std::fmt::Debug,
    {
        let class = ReadWasmStatePage::CLASS;
        let limit = ReadWasmStatePage::frame_limit(executor);
        let (encoded, charge) = message
            .encode_rkyv(executor.clone(), class, limit)
            .await
            .assured("the bounded current message encodes");
        drop(charge);
        let damaged = damaged(arbitrary, encoded);
        let accepted = match M::decode_rkyv(executor.clone(), class, damaged).await {
            Ok((accepted, _charge)) => accepted,
            Err(error) => {
                assert!(
                    matches!(error.current_context(), crate::TransportError::Decode(_)),
                    "a damaged message is refused as a typed decode failure: {error:#}"
                );
                return;
            }
        };
        let (encoded, charge) = accepted
            .clone()
            .encode_rkyv(executor.clone(), class, limit)
            .await
            .assured("an accepted message encodes");
        drop(charge);
        let (again, _charge) = M::decode_rkyv(executor.clone(), class, encoded)
            .await
            .assured("the encoding of an accepted message decodes");
        assert_eq!(again, accepted);
    }

    #[test]
    fn bolero_damaged_wasm_state_page_messages_fail_typed() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("ordinary fixture runtime");
        bolero::check!()
            .with_iterations(128)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
                let target = arbitrary.node_identity();
                let request = request(&mut arbitrary, target.clone());
                let frames = answer(&mut arbitrary, target);
                let described = description_request(&mut arbitrary);
                let description = description_answer(&mut arbitrary, &described);
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_damage_is_refused_or_canonical(&executor, &mut arbitrary, request).await;
                    for frame in frames {
                        nervix_primitives::task::consume_budget().await;
                        assert_damage_is_refused_or_canonical(&executor, &mut arbitrary, frame)
                            .await;
                    }
                    assert_damage_is_refused_or_canonical(&executor, &mut arbitrary, described)
                        .await;
                    for frame in description {
                        nervix_primitives::task::consume_budget().await;
                        assert_damage_is_refused_or_canonical(&executor, &mut arbitrary, frame)
                            .await;
                    }
                    assert_eq!(
                        executor.snapshot().commands_memory.reserved_bytes,
                        0,
                        "neither a refused nor an accepted message stays charged"
                    );
                });
            });
    }

    /// The entry whose own facts take the most room: every fact is present, the command reference
    /// is as long as the vocabulary admits, and so is the name of each of its `replicas`.
    fn largest_entry(replicas: usize) -> WasmBranchStateInspection {
        let mut progress = Vec::with_capacity(replicas);
        for index in 0..replicas {
            let marker = index.to_string();
            let padding = MAX_NAME_LEN
                .checked_sub(marker.len())
                .assured("a fixture's replica index has few digits");
            progress.push(WasmReplicaProgress {
                node: node(&format!("{}{marker}", "n".repeat(padding))),
                replicated_revision: Some(NonZeroU64::MAX),
            });
        }
        let generation =
            WasmStateGeneration::try_from(u64::MAX).assured("a positive value is a generation");
        WasmBranchStateInspection {
            branch: Some(BranchKeyFingerprint::new([0xff; 32])),
            checkpoint: Some(WasmCheckpointState {
                generation,
                published_revision: Some(NonZeroU64::MAX),
                persisted_revision: Some(NonZeroU64::MAX),
                replicas: progress,
                latest_save_failed: true,
            }),
            recovery: Some(WasmRecoveryInspection {
                generation,
                rejection: WasmSavedStateRejection::ApplicationState,
                request: CommandExecutionReference::parse("r".repeat(128))
                    .assured("the longest reference the vocabulary admits"),
                outcome: WasmStateRecoveryOutcome::Failed,
            }),
            description: None,
        }
    }

    /// A processor has metric lines for each of its units, so together they can outgrow a frame.
    #[nervix_primitives::test]
    async fn metric_lines_of_any_number_of_units_cross_in_their_order() {
        let executor = Executor::default();
        let class = DescribeWasmProcessorUnits::CLASS;
        let limit = DescribeWasmProcessorUnits::frame_limit(&executor);
        let share = usize::try_from(limit / 2).assured("half of a payload limit fits usize");
        assert!(WasmProcessorDescriptionFrame::metrics(Vec::new(), &executor).is_empty());

        let mut lines = vec!["metrics:".to_string(), "x".repeat(share)];
        for unit in 0..5_000 {
            lines.push(format!(
                "messages_total partition={unit} {}",
                "y".repeat(400)
            ));
        }
        let frames = WasmProcessorDescriptionFrame::metrics(lines.clone(), &executor);
        assert!(
            frames.len() > 3,
            "the lines fill several frames after the one line that has a frame to itself"
        );
        let mut crossed = Vec::new();
        for frame in frames {
            let (encoded, charge) = frame
                .encode_rkyv(executor.clone(), class, limit)
                .await
                .expect("every frame of metric lines fits its class's payload limit");
            drop(charge);
            let (decoded, _charge) =
                WasmProcessorDescriptionFrame::decode_rkyv(executor.clone(), class, encoded)
                    .await
                    .expect("a frame of metric lines decodes");
            let WasmProcessorDescriptionFrame::Metrics(carried) = decoded else {
                panic!("a frame of metric lines carries nothing else");
            };
            crossed.extend(carried);
        }
        assert_eq!(crossed, lines);
    }

    #[test]
    fn every_largest_entry_fits_the_bound_of_its_replica_count() {
        for replicas in 0..=8 {
            let bytes = WasmStatePageFrame::archived_entry_bytes(&largest_entry(replicas));
            let bound = ReadWasmStatePage::entry_bytes(replicas);
            assert!(
                bytes <= bound,
                "a largest entry with {replicas} replicas took {bytes} of {bound} bytes"
            );
        }
    }

    /// A reply keeps the room of two entries for the unit's own facts, whatever its replicas.
    #[test]
    fn a_unit_and_a_full_page_of_largest_entries_fit_the_request_class() {
        let executor = Executor::default();
        let limit = ReadWasmStatePage::frame_limit(&executor);
        for replicas in [0, 1, 8] {
            let entry = WasmStatePageFrame::archived_entry_bytes(&largest_entry(replicas));
            let capacity = ReadWasmStatePage::entry_capacity(&executor, replicas);
            let entries = capacity
                .checked_mul(entry)
                .assured("a page within a payload limit fits u64");
            let room = ReadWasmStatePage::entry_room(&executor, replicas);
            assert!(
                entries <= room,
                "{replicas} replicas: {entries} of {room} bytes"
            );
            let progress = match largest_entry(replicas).checkpoint {
                Some(checkpoint) => checkpoint.replicas,
                None => Vec::new(),
            };
            let unit = WasmStatePageFrame::Unit {
                origin: StateInspectionOrigin {
                    node: ClusterNodeIdentity::new(
                        node(&"o".repeat(MAX_NAME_LEN)),
                        ClusterNodeIncarnation::new(u64::MAX),
                    ),
                    fingerprint: [0xff; 32],
                    generation: u64::MAX,
                    revision: u64::MAX,
                    stage: StateInspectionStage::Live,
                },
                state: WasmUnitStateInspection {
                    default_generation: WasmStateGeneration::try_from(u64::MAX)
                        .assured("a positive value is a generation"),
                    reset: Some(WasmStateResetInspection {
                        reset: WasmStateReset::publishing(
                            CommandExecutionReference::parse("r".repeat(128))
                                .assured("the longest reference the vocabulary admits"),
                            WasmStateResetScope::Branch(BranchKeyFingerprint::new([0xff; 32])),
                            WasmStateResetReason::RejectedSnapshot,
                        ),
                        generation: WasmStateGeneration::try_from(u64::MAX)
                            .assured("a positive value is a generation"),
                        readiness: WasmStateResetReadiness::AwaitingUsableExecution,
                    }),
                    entries: usize::MAX,
                    checkpoints: WasmCheckpointCounts::default(),
                    progress: WasmStateProgress {
                        published_revision: Some(NonZeroU64::MAX),
                        persisted_revision: Some(NonZeroU64::MAX),
                        replicas: progress,
                    },
                    recoveries: WasmRecoveryCounts::default(),
                    branches: Vec::new(),
                },
            };
            let facts = rkyv::to_bytes::<rkyv::rancor::Error>(&unit)
                .assured("a bounded unit record serializes");
            let facts = u64::try_from(facts.len()).assured("an archive's length fits u64");
            let kept = limit
                .checked_sub(room)
                .assured("the room of a page's entries is part of its limit");
            assert!(
                facts <= kept,
                "{replicas} replicas: {facts} of {kept} bytes"
            );
        }
    }

    #[test]
    fn an_entry_within_the_admitted_room_fits_a_stream_frame() {
        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("ordinary fixture runtime");
        let executor = Executor::default();
        let room = ReadWasmStatePage::entry_room(&executor, 1);
        let generation = WasmStateGeneration::FIRST;
        let mut entry = WasmBranchStateInspection {
            branch: Some(BranchKeyFingerprint::new([7; 32])),
            checkpoint: Some(WasmCheckpointState {
                generation,
                published_revision: NonZeroU64::new(1),
                persisted_revision: NonZeroU64::new(1),
                replicas: vec![WasmReplicaProgress {
                    node: node("node-b"),
                    replicated_revision: NonZeroU64::new(1),
                }],
                latest_save_failed: false,
            }),
            recovery: None,
            description: Some(WasmGuestStateDescription {
                generation,
                revision: NonZeroU64::new(1),
                render: WasmGuestStateRender::Failed {
                    stage: WasmGuestStateRenderStage::StateDescription,
                    diagnostic: String::new(),
                },
            }),
        };
        let overhead = WasmStatePageFrame::archived_entry_bytes(&entry);
        let length = usize::try_from(
            room.checked_sub(overhead)
                .assured("the class can hold one entry"),
        )
        .assured("one admitted archive fits usize");
        entry.description = Some(WasmGuestStateDescription {
            generation,
            revision: NonZeroU64::new(1),
            render: WasmGuestStateRender::Failed {
                stage: WasmGuestStateRenderStage::StateDescription,
                diagnostic: "d".repeat(length),
            },
        });
        assert!(WasmStatePageFrame::archived_entry_bytes(&entry) <= room);
        runtime.block_on(assert_stream_round_trip::<ReadWasmStatePage, _>(
            WasmStatePageFrame::Branch(entry),
        ));
    }
}
