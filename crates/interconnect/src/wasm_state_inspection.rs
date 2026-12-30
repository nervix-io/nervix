//! The owner operation of `DESCRIBE WASM PROCESSOR`: what a description prints of every unit a
//! node executes.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Typed WASM processor description requests and their streamed frames.
//! - **Depends on.** WASM inspection vocabulary, the execution limits and the interconnect request
//!   contract.
//! - **Must not know.** Plexus, session envelopes, rendering, checkpoint storage or owner selection.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::Executor;
use nervix_models::{DomainName, WasmProcessorName, WasmUnitDescription};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{
    DuplexSetupDeadline, InterconnectDuplexRequest, PoolClass, RemoteOperationFailure,
    RequestSubquota,
};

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
        BranchKeyFingerprint, ClusterNodeName, CommandExecutionReference, ModelKind,
        WasmCheckpointCounts, WasmRecoveryCounts, WasmReplicaProgress, WasmStateGeneration,
        WasmStateProgress, WasmStateReset, WasmStateResetInspection, WasmStateResetPhase,
        WasmStateResetReadiness, WasmStateResetReason, WasmStateResetScope, WasmUnitGuests,
        WasmUnitStateInspection,
    };

    use super::*;
    use crate::{RemoteOperationSubject, RkyvMessage};

    fn generation(arbitrary: &mut Arbitrary<'_>) -> WasmStateGeneration {
        WasmStateGeneration::try_from(arbitrary.positive_u64().get())
            .assured("positive_u64 is nonzero")
    }

    fn revision(arbitrary: &mut Arbitrary<'_>) -> Option<NonZeroU64> {
        arbitrary.entropy().flag().then(|| arbitrary.positive_u64())
    }

    fn replicas(arbitrary: &mut Arbitrary<'_>) -> Vec<WasmReplicaProgress> {
        let mut list = Vec::new();
        for _ in 0..arbitrary.entropy().byte() % 4 {
            list.push(WasmReplicaProgress {
                node: arbitrary.name::<ClusterNodeName>(),
                replicated_revision: revision(arbitrary),
            });
        }
        list
    }

    fn reset(arbitrary: &mut Arbitrary<'_>) -> Option<WasmStateResetInspection> {
        if !arbitrary.entropy().flag() {
            return None;
        }
        let scope = match arbitrary.entropy().byte() % 3 {
            0 => WasmStateResetScope::AllBranches,
            1 => WasmStateResetScope::Unparametrized,
            _ => WasmStateResetScope::Branch(BranchKeyFingerprint::new(arbitrary.digest())),
        };
        let reason = match arbitrary.entropy().byte() % 4 {
            0 => WasmStateResetReason::Operator,
            1 => WasmStateResetReason::Transaction,
            2 => WasmStateResetReason::Guest,
            _ => WasmStateResetReason::RejectedSnapshot,
        };
        let phase = if arbitrary.entropy().flag() {
            WasmStateResetPhase::Publishing
        } else {
            WasmStateResetPhase::Ready
        };
        let readiness = match arbitrary.entropy().byte() % 3 {
            0 => WasmStateResetReadiness::Resetting,
            1 => WasmStateResetReadiness::AwaitingUsableExecution,
            _ => WasmStateResetReadiness::Ready,
        };
        let mut reset = WasmStateReset::publishing(
            CommandExecutionReference::parse(arbitrary.name_text())
                .assured("generated name is a valid command reference"),
            scope,
            reason,
        );
        if phase == WasmStateResetPhase::Ready {
            reset.mark_ready();
        }
        Some(WasmStateResetInspection {
            reset,
            generation: generation(arbitrary),
            readiness,
        })
    }

    fn unit_state(arbitrary: &mut Arbitrary<'_>) -> WasmUnitStateInspection {
        WasmUnitStateInspection {
            default_generation: generation(arbitrary),
            reset: reset(arbitrary),
            entries: usize::from(arbitrary.entropy().byte()),
            checkpoints: WasmCheckpointCounts {
                total: usize::from(arbitrary.entropy().byte()),
                empty: usize::from(arbitrary.entropy().byte()),
                awaiting_storage: usize::from(arbitrary.entropy().byte()),
                awaiting_replicas: usize::from(arbitrary.entropy().byte()),
                failed: usize::from(arbitrary.entropy().byte()),
            },
            progress: WasmStateProgress {
                published_revision: revision(arbitrary),
                persisted_revision: revision(arbitrary),
                replicas: replicas(arbitrary),
            },
            recoveries: WasmRecoveryCounts {
                attempted: usize::from(arbitrary.entropy().byte()),
                recovered: usize::from(arbitrary.entropy().byte()),
                failed: usize::from(arbitrary.entropy().byte()),
            },
            branches: Vec::new(),
        }
    }

    async fn assert_stream_round_trip<R, M>(message: M)
    where
        R: InterconnectDuplexRequest,
        M: RkyvMessage + Clone + PartialEq + std::fmt::Debug,
    {
        let executor = Executor::default();
        let limit = R::frame_limit(&executor);
        let (encoded, _charge) = message
            .clone()
            .encode_rkyv(executor.clone(), R::CLASS, limit)
            .await
            .assured("bounded message encodes");
        let (decoded, _charge) = M::decode_rkyv(executor.clone(), R::CLASS, encoded.clone())
            .await
            .assured("encoded message decodes");
        assert_eq!(decoded, message);
        let (again, _charge) = decoded
            .encode_rkyv(executor.clone(), R::CLASS, limit)
            .await
            .assured("decoded message encodes");
        assert_eq!(again, encoded);
    }

    fn description_request(arbitrary: &mut Arbitrary<'_>) -> DescribeWasmProcessorUnits {
        DescribeWasmProcessorUnits {
            domain: arbitrary.name(),
            processor: arbitrary.name(),
        }
    }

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
            let state = unit_state(arbitrary);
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

    async fn assert_damage_is_refused_or_canonical<M>(
        executor: &Executor,
        arbitrary: &mut Arbitrary<'_>,
        message: M,
    ) where
        M: RkyvMessage + Clone + PartialEq + std::fmt::Debug,
    {
        let class = DescribeWasmProcessorUnits::CLASS;
        let limit = DescribeWasmProcessorUnits::frame_limit(executor);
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
                let described = description_request(&mut arbitrary);
                let description = description_answer(&mut arbitrary, &described);
                runtime.block_on(async {
                    assert_stream_round_trip::<DescribeWasmProcessorUnits, _>(described).await;
                    for frame in description {
                        assert_stream_round_trip::<DescribeWasmProcessorUnits, _>(frame).await;
                    }
                });
            });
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
                let described = description_request(&mut arbitrary);
                let description = description_answer(&mut arbitrary, &described);
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_damage_is_refused_or_canonical(&executor, &mut arbitrary, described)
                        .await;
                    for frame in description {
                        nervix_primitives::task::consume_budget().await;
                        assert_damage_is_refused_or_canonical(&executor, &mut arbitrary, frame)
                            .await;
                    }
                    assert_eq!(
                        executor.snapshot().bulk_memory.reserved_bytes,
                        0,
                        "neither a refused nor an accepted message stays charged"
                    );
                });
            });
    }
}
