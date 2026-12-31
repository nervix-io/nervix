//! How the host runs the ingestors of one entity, whatever their statements say.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The policy an ingestor entity declares for the host that runs its ingestors: the
//!   cluster nodes that run one, how the host drives its connector and takes in what it reads, and
//!   whether its connector needs its node's resolver; and what becomes of input an ingestor takes
//!   in while it is paused, which the entity's drive and declared quiesce modes decide.
//! - **Depends on.** The quiesce modes and the buffers an entity declares.
//! - **Must not know.** Any one connector, the crate that implements it, or how a host opens,
//!   polls, pauses or flushes an ingestor.
//!
//! An entity declares one policy for all of its ingestors. The host's one composition path reads it
//! through the kind its connector declares, so no composer decides any of it a second time, and the
//! capability matrix renders the same declaration. What a statement chooses, such as its delivery
//! mode, its quiesce mode or its `EVERY`, stays with the statement. A policy says nothing about an
//! intake the node has no place for, because every entity's intake waits for one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use strum::AsRefStr;

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferCounting, BufferName, BufferOverflow, DeclaredBuffer,
    },
    ingestor::{DeclaredQuiesce, IngestQuiesceKind},
};

/// How the host runs every ingestor of one entity, whatever its statement says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IngestorHostPolicy {
    /// The cluster nodes that run an ingestor of the entity.
    pub execution: IngestorExecution,
    /// How the host drives the entity's connector and takes in what it reads.
    pub drive: IngestorDrive,
    /// Whether the entity's connector dials through its node's resolver.
    pub resolver: NodeResolverUse,
}

/// The cluster nodes that run an ingestor of one entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum IngestorExecution {
    /// The node each of its units is scheduled on.
    ScheduledNode,
    /// Every live node, because each binds a listener of its own.
    EveryNode,
}

impl IngestorExecution {
    /// Whether every live node runs the ingestor, rather than the node a unit is scheduled on.
    pub const fn is_every_node(self) -> bool {
        match self {
            Self::ScheduledNode => false,
            Self::EveryNode => true,
        }
    }
}

/// How the host drives the connector of one entity's ingestors and takes in what it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum IngestorDrive {
    /// The host's broker loop reads one batch after another.
    Reads {
        /// When an intake the graph acknowledges nothing for leaves its ingest group.
        flush: IntakeFlush,
    },
    /// The host polls once for each occurrence of the domain cadence the statement's `EVERY` names.
    Polls(DeclaredPolls),
    /// This node's listeners hand the host each request on the request's own path, so the host's
    /// loop reads nothing. It replays what a quiesce retained, one request per ingest group.
    Requests,
    /// Application sessions submit batches to the node's client endpoint, which admits them itself.
    Sessions,
}

impl IngestorDrive {
    /// How the host drives the entity, as the capability matrix states it.
    pub const fn meaning(self) -> &'static str {
        match self {
            Self::Reads { .. } => "the host reads one batch after another",
            Self::Polls(_) => {
                "the host polls once for each occurrence of the domain cadence `EVERY` names"
            }
            Self::Requests => "this node's listeners hand the host each request as it arrives",
            Self::Sessions => "application sessions submit batches to the node's client endpoint",
        }
    }

    /// Whether the host's loop flushes its ingest group after every intake the graph acknowledges
    /// nothing for, of an ingestor whose delivery mode is `acknowledged`.
    ///
    /// Each intake batch of a poll is dispatched as a group of its own whatever this answers, and a
    /// session's batch never enters a host loop.
    pub const fn flushes_each_intake(self, acknowledged: bool) -> bool {
        match self {
            Self::Reads { flush } => flush.flushes_each_intake(acknowledged),
            Self::Polls(_) | Self::Sessions => false,
            Self::Requests => true,
        }
    }

    /// Whether the host flushes its ingest group after every payload a quiesce retained, once it is
    /// replayed, of an ingestor whose delivery mode is `acknowledged`: as after every intake, and
    /// for polls too, whose every intake batch is a group of its own.
    pub const fn flushes_each_replay(self, acknowledged: bool) -> bool {
        match self {
            Self::Reads { flush } => flush.flushes_each_intake(acknowledged),
            Self::Polls(_) | Self::Requests => true,
            Self::Sessions => false,
        }
    }
}

/// When the host flushes the ingest group of an intake the graph acknowledges nothing for: input an
/// unacknowledged mode reads, and whatever a quiesce retained, once it is replayed.
///
/// An acknowledged batch that is dispatched as it is read is an ingest group of its own, which the
/// host flushes with it under every one of these. What was replayed before it and is still in the
/// open group leaves first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum IntakeFlush {
    /// With the group: once it is full or has been idle.
    WithIngestGroup,
    /// After every intake.
    EachIntake,
    /// After every intake of an ingestor whose delivery mode acknowledges what it reads, and with
    /// the group in a mode that does not.
    EachIntakeOfAcknowledgedMode,
}

impl IntakeFlush {
    /// Whether the host flushes after every intake of an ingestor whose delivery mode is
    /// `acknowledged`.
    pub const fn flushes_each_intake(self, acknowledged: bool) -> bool {
        match self {
            Self::WithIngestGroup => false,
            Self::EachIntake => true,
            Self::EachIntakeOfAcknowledgedMode => acknowledged,
        }
    }

    /// When the host flushes, as the capability matrix states it.
    pub const fn meaning(self) -> &'static str {
        match self {
            Self::WithIngestGroup => "once its ingest group is full or idle",
            Self::EachIntake => "after every intake",
            Self::EachIntakeOfAcknowledgedMode => {
                "after every intake of a mode that acknowledges; otherwise once its ingest group \
                 is full or idle"
            }
        }
    }
}

/// How the host polls the ingestors of one entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeclaredPolls {
    /// When the first poll is due once the cadence binds.
    pub first: FirstPoll,
    /// How many messages of one poll enter the graph together.
    pub batch: PollIntakeBatch,
}

/// When a polled ingestor's first poll is due once its domain cadence binds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum FirstPoll {
    /// At once.
    Immediate,
    /// One period of the cadence later.
    AfterOnePeriod,
}

impl FirstPoll {
    /// When the first poll is due, as the capability matrix states it.
    pub const fn meaning(self) -> &'static str {
        match self {
            Self::Immediate => "the first poll is due as soon as the cadence binds",
            Self::AfterOnePeriod => "the first poll is due one period after the cadence binds",
        }
    }
}

/// How many messages of one poll the host takes in as one intake batch, each batch an ingest group
/// of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollIntakeBatch {
    /// A poll answers at most one message.
    OneMessage,
    /// A poll answers any number of messages, which enter the graph in batches of at most what the
    /// entity declares, or of what one ingest group holds where that is less.
    Declared(DeclaredIntakeBatch),
}

impl PollIntakeBatch {
    /// The most messages one intake batch holds on a node whose ingest groups hold at most `group`
    /// rows, which is at least one message where `group` is.
    pub const fn most_messages(self, group: u64) -> u64 {
        match self {
            Self::OneMessage => 1,
            Self::Declared(batch) => {
                if group < batch.messages {
                    group
                } else {
                    batch.messages
                }
            }
        }
    }
}

/// The messages of one poll an entity lets the host take in together, which its bounds also list
/// among its buffers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeclaredIntakeBatch {
    /// What the batch holds, as the matrix names the buffer.
    pub holds: &'static str,
    /// The most messages it holds.
    pub messages: u64,
    /// What one message is, as the matrix counts them.
    pub unit: crate::BufferLimitUnit,
    pub unit_text: &'static str,
}

impl DeclaredIntakeBatch {
    /// This batch among the buffers its entity declares. A poll whose batch is full waits for the
    /// graph to take it before the next batch of the same poll enters.
    pub const fn buffer(self) -> DeclaredBuffer {
        DeclaredBuffer {
            name: BufferName::new("intake_batch"),
            owner: crate::BufferOwner::Instance,
            counting: BufferCounting::WithHolder,
            holds: self.holds,
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: self.messages,
                    unit: self.unit,
                    detail: self.unit_text,
                },
                overflow: BufferOverflow::Backpressure,
            },
        }
    }
}

/// Whether the connector of one entity dials through its node's resolver.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum NodeResolverUse {
    /// It resolves every host it dials through the node's resolver, so the host refuses to start
    /// its ingestors on a node that runs without one.
    Required,
    /// It dials no host itself: its driver resolves what it connects to, it binds a listener, or
    /// its input arrives through this node.
    Unused,
}

impl NodeResolverUse {
    /// Whether a node without its resolver cannot start the entity's ingestors.
    pub const fn is_required(self) -> bool {
        match self {
            Self::Required => true,
            Self::Unused => false,
        }
    }

    /// Whether the connector uses the resolver, as the capability matrix states it.
    pub const fn meaning(self) -> &'static str {
        match self {
            Self::Required => "required; the connector resolves every host it dials through it",
            Self::Unused => "not used",
        }
    }
}

/// What becomes of input an ingestor of one entity takes in while it is paused.
///
/// The entity's drive and its declared quiesce modes decide it, so an entity that declares a mode
/// in which its transport keeps delivering can never bypass the control that honors the mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum QuiescedIntake {
    /// It passes through the ingestor's quiesce control, which buffers it, drops it, refuses it or
    /// lets it dispatch.
    Decided,
    /// It is dispatched. The ingestor reads nothing further while it is paused, so this is only
    /// what it had already taken from its transport, which a pause never drops.
    Dispatched,
}

impl QuiescedIntake {
    /// What becomes of input taken in while paused by an entity whose host drives it as `drive` and
    /// that declares the quiesce modes `quiesce`.
    ///
    /// A poll's messages, a request and a session's batch always pass through the control. The
    /// broker loop's input does only where the entity declares a mode in which the loop keeps
    /// reading, `BUFFER` or `DROP`: an entity that only suspends reads nothing more, and what it
    /// had already read is dispatched, never dropped.
    pub const fn of(drive: IngestorDrive, quiesce: &[DeclaredQuiesce]) -> Self {
        match drive {
            IngestorDrive::Reads { .. } => {}
            IngestorDrive::Polls(_) | IngestorDrive::Requests | IngestorDrive::Sessions => {
                return Self::Decided;
            }
        }
        let mut index = 0;
        while index < quiesce.len() {
            match quiesce[index].kind {
                IngestQuiesceKind::Buffer | IngestQuiesceKind::Drop => return Self::Decided,
                IngestQuiesceKind::Suspend
                | IngestQuiesceKind::Reject
                | IngestQuiesceKind::EndpointBufferImmediate
                | IngestQuiesceKind::EndpointBufferAfterResume => {}
            }
            index += 1;
        }
        Self::Dispatched
    }

    /// Whether the input passes through the ingestor's quiesce control.
    pub const fn is_decided(self) -> bool {
        match self {
            Self::Decided => true,
            Self::Dispatched => false,
        }
    }

    /// What becomes of the input, as the capability matrix states it.
    pub const fn meaning(self) -> &'static str {
        match self {
            Self::Decided => "passes through the ingestor's quiesce control",
            Self::Dispatched => "is dispatched, because a pause reads nothing further",
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::{IngestorDeclaration as _, IngestorEntityKind, PrometheusQueryIngestor};

    /// The host's broker loop keeps reading while an ingestor is paused only where its entity
    /// declares a mode that buffers or drops what keeps arriving, so only there does what it reads
    /// pass through the quiesce control. An entity that only suspends dispatches what it had read,
    /// and what no broker loop reads always passes through the control.
    #[test]
    fn what_a_paused_broker_loop_reads_bypasses_the_control_exactly_where_it_only_suspends() {
        for kind in IngestorEntityKind::all() {
            let declared = crate::IngestorEntityCapabilities::of(kind);
            let expected = match declared.host.drive {
                IngestorDrive::Reads { .. } => {
                    let keeps_arriving = declared.quiesce.iter().any(|mode| {
                        matches!(
                            mode.kind,
                            IngestQuiesceKind::Buffer | IngestQuiesceKind::Drop
                        )
                    });
                    if keeps_arriving {
                        QuiescedIntake::Decided
                    } else {
                        QuiescedIntake::Dispatched
                    }
                }
                IngestorDrive::Polls(_) | IngestorDrive::Requests | IngestorDrive::Sessions => {
                    QuiescedIntake::Decided
                }
            };
            assert_eq!(declared.quiesced_intake(), expected, "{kind}");
        }
    }

    /// An acknowledged mode flushes each intake only where the entity says so, and a flush each
    /// intake does not depend on the mode.
    #[test]
    fn an_intake_flush_depends_on_the_mode_only_where_the_entity_declares_it() {
        for acknowledged in [false, true] {
            assert!(!IntakeFlush::WithIngestGroup.flushes_each_intake(acknowledged));
            assert!(IntakeFlush::EachIntake.flushes_each_intake(acknowledged));
            assert_eq!(
                IntakeFlush::EachIntakeOfAcknowledgedMode.flushes_each_intake(acknowledged),
                acknowledged
            );
        }
    }

    /// A read flushes as its policy says and a request always alone, while no policy of a poll or a
    /// session flushes the host's ingest group after an intake.
    #[test]
    fn a_drive_flushes_each_intake_only_where_it_reads_or_takes_requests() {
        let polls = IngestorDrive::Polls(DeclaredPolls {
            first: FirstPoll::Immediate,
            batch: PollIntakeBatch::OneMessage,
        });
        for acknowledged in [false, true] {
            let alone = IngestorDrive::Reads {
                flush: IntakeFlush::EachIntake,
            };
            let grouped = IngestorDrive::Reads {
                flush: IntakeFlush::WithIngestGroup,
            };
            assert!(alone.flushes_each_intake(acknowledged));
            assert!(!grouped.flushes_each_intake(acknowledged));
            assert!(IngestorDrive::Requests.flushes_each_intake(acknowledged));
            assert!(!polls.flushes_each_intake(acknowledged));
            assert!(!IngestorDrive::Sessions.flushes_each_intake(acknowledged));
        }
    }

    /// What a quiesce retained is replayed in the groups it would have arrived in: one for every
    /// intake batch of a poll, although the host's loop flushes after a whole poll.
    #[test]
    fn a_replay_flushes_as_an_intake_does_and_each_retained_batch_of_a_poll_alone() {
        let polls = IngestorDrive::Polls(DeclaredPolls {
            first: FirstPoll::Immediate,
            batch: PollIntakeBatch::OneMessage,
        });
        for acknowledged in [false, true] {
            for flush in [
                IntakeFlush::WithIngestGroup,
                IntakeFlush::EachIntake,
                IntakeFlush::EachIntakeOfAcknowledgedMode,
            ] {
                let reads = IngestorDrive::Reads { flush };
                assert_eq!(
                    reads.flushes_each_replay(acknowledged),
                    reads.flushes_each_intake(acknowledged)
                );
            }
            assert!(IngestorDrive::Requests.flushes_each_replay(acknowledged));
            assert!(polls.flushes_each_replay(acknowledged));
            assert!(!IngestorDrive::Sessions.flushes_each_replay(acknowledged));
        }
    }

    /// The capability matrix states each choice of a policy in words no other choice shares, so two
    /// policies that differ never read the same.
    #[test]
    fn the_matrix_states_every_choice_of_a_policy_in_its_own_words() {
        let drives = [
            IngestorDrive::Reads {
                flush: IntakeFlush::WithIngestGroup,
            },
            IngestorDrive::Polls(DeclaredPolls {
                first: FirstPoll::Immediate,
                batch: PollIntakeBatch::OneMessage,
            }),
            IngestorDrive::Requests,
            IngestorDrive::Sessions,
        ];
        let flushes = [
            IntakeFlush::WithIngestGroup,
            IntakeFlush::EachIntake,
            IntakeFlush::EachIntakeOfAcknowledgedMode,
        ];
        let stated = [
            drives.map(IngestorDrive::meaning).to_vec(),
            flushes.map(IntakeFlush::meaning).to_vec(),
            [FirstPoll::Immediate, FirstPoll::AfterOnePeriod]
                .map(FirstPoll::meaning)
                .to_vec(),
            [NodeResolverUse::Required, NodeResolverUse::Unused]
                .map(NodeResolverUse::meaning)
                .to_vec(),
            [QuiescedIntake::Decided, QuiescedIntake::Dispatched]
                .map(QuiescedIntake::meaning)
                .to_vec(),
        ];
        for choices in stated {
            let distinct: BTreeSet<_> = choices.iter().collect();
            assert_eq!(distinct.len(), choices.len(), "{choices:?}");
        }
    }

    /// A poll's intake batch is what the entity declares, or the node's ingest group where that is
    /// smaller, and one of the buffers the entity's bounds list is that same batch.
    #[test]
    fn a_declared_intake_batch_is_lowered_to_the_ingest_group_and_listed_among_the_buffers() {
        let declared = PrometheusQueryIngestor::CAPABILITIES;
        let IngestorDrive::Polls(DeclaredPolls { batch, .. }) = declared.host.drive else {
            panic!("a query ingestor is polled");
        };
        let PollIntakeBatch::Declared(intake) = batch else {
            panic!("a query answers any number of samples");
        };
        assert_eq!(batch.most_messages(3), 3);
        assert_eq!(batch.most_messages(intake.messages), intake.messages);
        assert_eq!(batch.most_messages(intake.messages * 2), intake.messages);
        assert!(
            declared.bounds.buffers.contains(&intake.buffer()),
            "the bounds list the intake batch the policy declares"
        );
        assert_eq!(PollIntakeBatch::OneMessage.most_messages(1024), 1);
    }
}
