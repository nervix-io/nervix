//! Whole Nervix nodes run under one seeded network and clock.
//!
//! Layer: test harness outside the product layer order.
//! - **Owns.** Provisioning a simulated cluster and observing it through client sessions.
//! - **Depends on.** The complete server composition, native client, and the Turmoil scenario driver.
//! - **Must not know.** The internal representation of the stores the restarted node reopens.

// The whole-node simulation spawns whole nodes, so this test target checks the same nested types
// as the server's library.
#![recursion_limit = "512"]

#[path = "whole_nodes_turmoil/blocked_replica.rs"]
mod blocked_replica;
#[path = "whole_nodes_turmoil/branch_counts.rs"]
mod branch_counts;
#[path = "whole_nodes_turmoil/broken_transfer.rs"]
mod broken_transfer;
#[path = "whole_nodes_turmoil/credential_reload.rs"]
mod credential_reload;
#[path = "whole_nodes_turmoil/delayed_answer.rs"]
mod delayed_answer;
#[path = "whole_nodes_turmoil/domain_memory.rs"]
mod domain_memory;
#[path = "whole_nodes_turmoil/domain_sync.rs"]
mod domain_sync;
#[path = "whole_nodes_turmoil/guest_replica.rs"]
mod guest_replica;
#[path = "whole_nodes_turmoil/hostname_handover.rs"]
mod hostname_handover;
#[path = "whole_nodes_turmoil/memory_reading.rs"]
mod memory_reading;
#[path = "whole_nodes_turmoil/moved_read.rs"]
mod moved_read;
#[path = "common/node_detection.rs"]
mod node_detection;
#[path = "common/presented_certificate.rs"]
mod presented_certificate;
#[path = "whole_nodes_turmoil/producer_rows.rs"]
mod producer_rows;
#[path = "whole_nodes_turmoil/ready_replica.rs"]
mod ready_replica;
#[path = "whole_nodes_turmoil/relay_turns.rs"]
mod relay_turns;
#[path = "whole_nodes_turmoil/replanned_commit.rs"]
mod replanned_commit;
#[path = "whole_nodes_turmoil/required_wait.rs"]
mod required_wait;
#[path = "whole_nodes_turmoil/returned_owner.rs"]
mod returned_owner;
#[path = "../crates/interconnect/tests/simulation/runner.rs"]
mod runner;
#[path = "../crates/interconnect/tests/simulation/scenario.rs"]
mod scenario;
#[path = "whole_nodes_turmoil/state_change.rs"]
mod state_change;

use std::{
    cell::Cell,
    collections::BTreeMap,
    fs, io,
    net::{Ipv4Addr, SocketAddr},
    num::{NonZeroU32, NonZeroU64, NonZeroUsize},
    path::{Path, PathBuf},
    time::{Duration, UNIX_EPOCH},
};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use broken_transfer::BrokenTransfer;
use domain_sync::SyncFault;
use hostname_handover::HandoverFault;
use meticulous::{OptionExt as _, ResultExt as _};
use moved_read::MovedReadFault;
use nervix_client_core::{
    Client, ClientError, CommandDisposition, CommandOutcome, ConnectOptions, DomainClockEvent,
    EmitterConsumer, ExecutionHandle, Producer, ProducerOutcome, SubmissionId,
};
use nervix_client_wire::{
    CellView, Leadership, StateInspectionResult, StateTableColumnScope, StateTablePage,
};
use nervix_dns::{DnsResolver, DnsSettings};
use nervix_interconnect::{TransportEntropy, domain_stop::StopDrainStep};
use nervix_model_harness::turmoil;
use nervix_models::{
    AdmissionVerdict, ClientConsumerLimits, ClientProducerLimits, ClientProducerRefusal,
    ClusterNodeName, DomainName, NodeEndpoint, ParseAsType, SchemaField,
};
use nervix_primitives::{
    net::TcpStream,
    sync::{Notify, StdArc, mpsc, oneshot},
    task::{AbortOnDropHandle, consume_budget, spawn},
    time::{Instant, sleep, sleep_until, system_time, timeout},
};
use nervix_recovery::Discarded as _;
use nervix_server::{
    ConfiguredFaultInjection, HeldDomainQuestion, LinkBreakRequest, OwnershipHandoffReleaseEvent,
    SchedulerMode,
    application::{Application, NodeDetection, NodeIdentity, NodeSettings, SimulationSeeds},
    capacity::{CapacitySettings, CpuDetection},
};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, PKCS_RSA_SHA256, SanType,
};
use required_wait::RemoteWaitFault;
use runner::{
    HostSupervisor, NetworkParameters, SemanticTrace, SimulatedEntropy, SimulationBounds,
    SimulationConfig, SimulationError, Topology,
};
use rustls::pki_types::PrivatePkcs8KeyDer;
use scenario::{Scenario, ScenarioRun};
use state_change::StateChangeFault;
use ubyte::ByteUnit;

const WORKSPACE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/..");
const CLUSTER: &str = "whole-nodes";
const NODES: [&str; 3] = ["node-1", "node-2", "node-3"];
const DOMAIN: &str = "replay_domain";
const SESSION_PORT: u16 = 7441;
const INTERCONNECT_PORT: u16 = 7442;
const PASSWORD: &str = "turmoil-test-password";
const EVENT_KEY: i64 = 1;
const TICK: Duration = Duration::from_millis(10);
const POLL: Duration = Duration::from_millis(100);
const READY: Duration = Duration::from_secs(60);

#[test]
fn whole_nodes_run_the_graph_through_client_sessions() {
    Scenario {
        name: "whole nodes start and serve graph commands",
        fault_plan: "none; three Nervix nodes elect a leader, apply a graph and answer local \
                     status",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Start)
    });
}

#[test]
fn whole_nodes_answer_a_returning_node_from_one_committed_revision_after_a_leader_change() {
    Scenario {
        name: "a returning node answers graph reads only from the revision it caught up to",
        fault_plan: "crash a follower, change two domains and move leadership while it is down, \
                     restart it behind a partition, require a read through it to answer no graph \
                     definition before it caught up, and require both domains to answer the \
                     newest committed definitions once the partition heals",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Registry(RegistryFault::LeaderChange))
    });
}

#[test]
fn whole_nodes_answer_a_returning_node_from_one_committed_revision_after_snapshot_catch_up() {
    Scenario {
        name: "a node that installs a snapshot answers graph reads only from that revision",
        fault_plan: "crash a follower, change two domains while it is down until the leader \
                     purges the log it needs, restart it behind a partition, require a read \
                     through it to answer no graph definition before it caught up, and require \
                     both domains to answer the newest committed definitions once it installed a \
                     snapshot past its old log",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Registry(RegistryFault::SnapshotCatchUp))
    });
}

#[test]
fn whole_nodes_end_a_superseded_sign_in_when_the_isolated_node_installs_a_snapshot() {
    Scenario {
        name: "credential changes end a sign-in at the serving node's application",
        fault_plan: "isolate the follower holding an open session, change its password and then \
                     renew the original password on the majority, compact the missed log and heal \
                     the follower",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::PasswordRotation)
    });
}

#[test]
fn whole_nodes_revoke_a_suspended_and_restored_session_after_a_partition_and_snapshot() {
    Scenario {
        name: "user suspension and re-enablement revoke a session across snapshot catch-up",
        fault_plan: "isolate the follower holding an open session, disable and re-enable the user \
                     across a leader transfer on the majority, compact the missed log, heal the \
                     follower so it installs the snapshot skipping the disable, and verify the \
                     earlier session ends while a fresh sign-in succeeds",
        seeds: &[43],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::UserAccess)
    });
}

#[test]
fn whole_nodes_revoke_a_deleted_and_recreated_session_and_reject_deleted_bootstrap_after_snapshot()
{
    Scenario {
        name: "user deletion and recreation revoke a session and never resurrect bootstrap across \
               snapshot catch-up",
        fault_plan: "isolate the follower holding an open session, delete the initial bootstrap \
                     user and the active user across a leader transfer on the majority, recreate \
                     the user with the same password under a fresh account identity, compact the \
                     missed log, heal the follower so it installs the snapshot, and verify the \
                     earlier session ends, the deleted bootstrap login stays rejected, and a \
                     fresh sign-in under the recreated user succeeds",
        seeds: &[43],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::UserDeletion)
    });
}

#[test]
fn whole_nodes_hand_a_hostname_over_whole_on_a_node_that_returns() {
    for (name, fault, fault_plan) in [
        (
            "a returning node hands a hostname over whole behind late progress reports",
            HandoverFault::LateProgress,
            "cut a follower off, move a hostname from one domain to another, hold every progress \
             report and reply of the other follower, heal the partition, and release the reports \
             once the follower waited behind them",
        ),
        (
            "a returning node hands a hostname over whole while leadership moves",
            HandoverFault::LeaderChange,
            "the same, with leadership moved to the other follower before its reports are \
             released, so that the new leader's own progress ends the wait",
        ),
    ] {
        Scenario {
            name,
            fault_plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::Handover(fault))
        });
    }
}

#[test]
fn whole_nodes_admit_a_learner_when_its_replication_link_returns() {
    Scenario {
        name: "admission resumes when a learner can replicate",
        fault_plan: "start a newcomer through an established voter while its replication link to \
                     the leader is cut, then repair the link after the first attempt times out",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Admission(AdmissionFault::LearnerTimeout))
    });
}

#[test]
fn whole_nodes_replace_admission_verdicts_when_leadership_moves() {
    Scenario {
        name: "a joining node receives the new leader's verdict",
        fault_plan: "transfer leadership while the old leader waits for a learner, then cut and \
                     restore the joiner's link to the successor",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Admission(AdmissionFault::LeaderChange))
    });
}

#[test]
fn whole_nodes_trust_a_leader_that_reloaded_renewed_credentials() {
    Scenario {
        name: "the leader reloads renewed interconnect credentials",
        fault_plan: "renew the leader's certificate and reload it, then restart a follower and \
                     cut off the other, so every commit needs the restarted follower and the \
                     renewed leader to trust each other",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::CredentialReload)
    });
}

#[test]
fn whole_nodes_end_a_pending_backup_section_when_its_owner_leaves() {
    Scenario {
        name: "backup section owner leaves during opening",
        fault_plan: "hold a remote section opening after the cut, then crash the section's owner \
                     while the serving leader and a voter stay live",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::BackupOwnerDeparture)
    });
}

#[test]
fn whole_nodes_replay_partition_restart_and_leader_loss_during_relocation() {
    Scenario {
        name: "whole nodes recover during a move",
        fault_plan: "partition a follower, restart it from its own stores, then crash the leader \
                     while it is preparing a relocation",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Disrupt)
    });
}

#[test]
fn whole_nodes_hold_domain_drain_questions_across_partitions_restarts_and_departures() {
    for (fault, plan) in [
        (
            DomainDrainFault::PausePartition,
            "partition a node while it holds a paused domain's drain question, then repair it",
        ),
        (
            DomainDrainFault::PauseAppliedLate,
            "restart a node holding a paused domain's drain question; its new run applies the \
             pause late",
        ),
        (
            DomainDrainFault::CutRestart,
            "restart a node between a backup cut's confirming flush and its last look",
        ),
        (
            DomainDrainFault::DropReportDeparture,
            "crash a node that owes a drop's report",
        ),
    ] {
        Scenario {
            name: plan,
            fault_plan: plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::DomainDrain(fault))
        });
    }
}

#[test]
fn whole_nodes_finish_an_ingestors_move_once_the_node_holding_its_row_is_reachable_again() {
    let plan = "partition the node that holds a moved ingestor's row while it is asked to deliver \
                it, then repair it";
    Scenario {
        name: plan,
        fault_plan: plan,
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::RecordDelivery)
    });
}

#[test]
fn whole_nodes_retry_a_topology_publication_once_a_node_answers_or_returns() {
    let plan = "refuse the commits of a partition topology, partition a node while it is asked to \
                rehearse the publication and repair it, then restart the node";
    Scenario {
        name: plan,
        fault_plan: plan,
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::PublicationRehearsal)
    });
}

#[test]
fn whole_nodes_hold_stop_questions_across_partitions_restarts_and_leader_changes() {
    for (fault, plan) in [
        (
            DomainDrainFault::StopPartition,
            "partition a node while it holds a stop's release step, then repair it",
        ),
        (
            DomainDrainFault::StopReportRestart,
            "restart a node that owes a stop's report",
        ),
        (
            DomainDrainFault::StopLeaderPartition,
            "partition the stop's owner while a node holds the settling step, then repair it",
        ),
        (
            DomainDrainFault::StopReportLeaderPartition,
            "partition the stop's owner while a node owes its report, then repair it",
        ),
    ] {
        Scenario {
            name: plan,
            fault_plan: plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::DomainDrain(fault))
        });
    }
}

#[test]
fn whole_nodes_retire_a_partition_transition_through_lost_answers_restarts_and_leader_changes() {
    for (fault, plan) in [
        (
            RetirementFault::OwnerPartition,
            "partition the owner while it holds the leader's transition question, then repair it",
        ),
        (
            RetirementFault::OwnerRestart,
            "restart the owner while it holds the leader's transition question",
        ),
        (
            RetirementFault::LeaderChange,
            "move leadership while the owner holds the transition question",
        ),
    ] {
        Scenario {
            name: plan,
            fault_plan: plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::Retirement(fault))
        });
    }
}

#[test]
fn whole_nodes_end_drain_questions_through_membership_leadership_or_the_ceiling() {
    for (fault, plan) in [
        (
            DrainFault::Partition,
            "partition the former owner after it accepts the drain question",
        ),
        (
            DrainFault::Restart,
            "restart the former owner with the drain question outstanding",
        ),
        (
            DrainFault::LeaderLoss,
            "crash the coordinator with a drain question outstanding",
        ),
        (
            DrainFault::Ceiling,
            "keep the participant live but delay its answer past the gate ceiling",
        ),
    ] {
        Scenario {
            name: plan,
            fault_plan: plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::Drain(fault))
        });
    }
}

#[test]
fn whole_nodes_send_a_moves_requests_again_when_their_link_returns_and_end_them_with_membership() {
    for (fault, plan) in [
        (
            GateRequestFault::BrokenEngagement,
            "break the link to the former owner under the move's gate engagement",
        ),
        (
            GateRequestFault::PartitionedRelease,
            "partition the former owner while the move releases its hold, then repair it",
        ),
        (
            GateRequestFault::DepartedRelease,
            "crash the former owner while its release is owed, then drop it from the cluster",
        ),
        (
            GateRequestFault::RestartedDiscard,
            "restart a forced recovery's destination while the discard of its refused preparation \
             is owed",
        ),
        (
            GateRequestFault::LapsedBarrier,
            "lose the outcome of a move's commit while every voter is cut off, so the leader's \
             lease lapses while the move stays recorded, then repair every link",
        ),
    ] {
        Scenario {
            name: plan,
            fault_plan: plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::GateRequests(fault))
        });
    }
}

#[test]
fn whole_nodes_reassign_a_clock_when_a_lease_recovers_or_a_new_leader_wins() {
    Scenario {
        name: "clock moves follow recovered write readiness",
        fault_plan: "withhold the followers' elections and isolate all voters to lapse one \
                     leader's lease, repair until the same leader can write, then restore the \
                     followers' elections and isolate that leader while the other two elect",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::ClockWrite)
    });
}

#[test]
fn whole_nodes_attach_a_receiver_registered_while_its_clock_authority_catches_up() {
    for (fault, plan) in [
        (
            AttachmentFault::LinkBreak,
            "hold the clock authority before it installs a started clock while a receiver \
             registers, sever the link between them, let the authority install the clock, then \
             mend the link",
        ),
        (
            AttachmentFault::Reassignment,
            "hold the clock authority before it installs a started clock while a receiver \
             registers, then record a departed owner so the leader moves the clock",
        ),
        (
            AttachmentFault::ReceiverRestart,
            "hold the clock authority before it installs a started clock while a receiver \
             registers, restart the receiver as a new run, then let the authority install the \
             clock",
        ),
    ] {
        Scenario {
            name: plan,
            fault_plan: plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::ClockAttachment(fault))
        });
    }
}

#[test]
fn whole_nodes_end_a_move_whose_leader_is_lost_before_its_switch() {
    Scenario {
        name: "a move whose leader is lost before its switch",
        fault_plan: "crash the leader while it holds the relocation of the deduplicator before \
                     the switch; the next leader ends the move and the resumed command moves it \
                     once",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Move(MoveFault::LeaderLostBeforeSwitch))
    });
}

#[test]
fn whole_nodes_finish_a_move_whose_leader_is_lost_after_its_switch() {
    Scenario {
        name: "a move whose leader is lost after its switch",
        fault_plan: "crash the leader once the relocation of the deduplicator switched and before \
                     the destination activates it; the next leader activates and ends the move",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Move(MoveFault::LeaderLostAfterSwitch))
    });
}

#[test]
fn whole_nodes_require_a_fresh_decision_for_a_returning_source_across_leader_change_before_switch()
{
    Scenario {
        name: "a returning source across leader change before switch",
        fault_plan: "hold the source's run-bound scheduler decision, restart the source and crash \
                     the leader before the relocation switches; the next leader settles the move \
                     once the fresh decision is released",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(
                run,
                Check::Move(MoveFault::ReturningSourceAcrossLeaderChangeBeforeSwitch),
            )
    });
}

#[test]
fn whole_nodes_refuse_a_returning_former_source_across_leader_change_after_switch() {
    Scenario {
        name: "a returning former source across leader change after switch",
        fault_plan: "hold the former source's run-bound scheduler decision, restart it and crash \
                     the leader after the relocation switched; the next leader activates the \
                     destination and never lets the returning former source reclaim the unit",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(
                run,
                Check::Move(MoveFault::ReturningSourceAcrossLeaderChangeAfterSwitch),
            )
    });
}

#[test]
fn whole_nodes_keep_the_copy_of_a_destination_restarted_before_the_switch() {
    Scenario {
        name: "a move whose destination restarts before its switch",
        fault_plan: "crash and restart the destination of the relocation after it confirmed its \
                     copy and before the switch, holding back its new run's record until the \
                     switch",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(
                run,
                Check::Move(MoveFault::DestinationRestartedBeforeSwitch),
            )
    });
}

#[test]
fn whole_nodes_complete_a_move_whose_source_is_cut_off_from_the_leader_while_it_prepares() {
    Scenario {
        name: "a move whose source is cut off from the leader while it prepares",
        fault_plan: "sever the link between the deduplicator's owner and the leader as the \
                     relocation starts, for less than the unavailability timeout, then mend it",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Move(MoveFault::SourceCutOffDuringPreparation))
    });
}

#[test]
fn whole_nodes_replicate_a_resource_after_source_loss_leader_change_and_rejoin() {
    Scenario {
        name: "resource replication follows availability and leadership",
        fault_plan: "cut the archive stream after its first chunk, repair it, then replace the \
                     leader while its fetched copy is being installed; restart the old leader",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Resources)
    });
}

#[test]
fn whole_nodes_deliver_a_checkpoint_offer_across_a_broken_link() {
    Scenario {
        name: "a replica catches up with the checkpoint it missed while its link was down",
        fault_plan: "partition the deduplicator's replica, publish a second key and let a save \
                     offer it, repair the link within the node unavailability timeout, check the \
                     node is still the replica, wait past the ping bound, then crash the owner \
                     and read both keys from the promoted replica",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::ReplicaFreshness)
    });
}

#[test]
fn whole_nodes_confirm_a_copy_again_once_its_owner_is_back() {
    Scenario {
        name: "a replica acknowledges its copy again once the owner it lost is back",
        fault_plan: "hold a replica's acknowledgement of a WASM branch's checkpoint, break its \
                     link to the owner and block gossip about the owner until each drops the \
                     other, let the acknowledgement end undelivered, then mend the link and \
                     require the owner to count the copy without a newer checkpoint",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::ReturnedOwner)
    });
}

#[test]
fn whole_nodes_offer_copies_again_to_a_replica_that_was_ready_while_its_owner_was_away() {
    Scenario {
        name: "an owner offers its newest copy to a replica that became ready while it was away",
        fault_plan: "have a replica refuse the checkpoint of a WASM branch, break its link to the \
                     owner and block gossip about the owner until each drops the other, let the \
                     replica take copies again meanwhile, then mend the link and require the \
                     owner to count the copy without a newer checkpoint",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::ReadyReplica)
    });
}

#[test]
fn whole_nodes_offer_copies_to_a_healthy_replica_while_another_replica_is_cut_off() {
    Scenario {
        name: "an owner keeps offering copies to a healthy replica while another replica is cut \
               off",
        fault_plan: "run a materialized relay on one follower with two replicas, cut only the \
                     link between the owner and the other follower while the leader reaches both \
                     so membership keeps every node live, write newer rows, crash the owner, and \
                     require the healthy replica to take over with every newest row",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::BlockedReplica)
    });
}

#[test]
fn whole_nodes_ask_again_for_a_copy_whose_link_breaks_on_the_way() {
    Scenario {
        name: "a replica whose copy breaks off asks for it again without a new offer",
        fault_plan: "let a second node take units, so that a deduplicator with four large keys \
                     and no more input gets its first replica, cut the link under three copies in \
                     a row while a part of each has arrived, let the next one complete, then \
                     crash the owner and require the promoted replica to hold every key",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::BrokenTransfer(BrokenTransfer::ReplicaCopy))
    });
}

#[test]
fn whole_nodes_ask_again_for_a_moved_keys_state_whose_link_breaks_on_the_way() {
    Scenario {
        name: "a partition whose fetch of a moved key's state breaks off asks for it again",
        fault_plan: "raise a partition count so that some tenants move to partitions on another \
                     node, cut the link while a part of the first tenant's state has arrived, \
                     mend it, then require a record of every tenant to pass and the transition to \
                     end",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::BrokenTransfer(BrokenTransfer::MovedKey))
    });
}

#[test]
fn whole_nodes_keep_restarted_owner_checkpoints_across_a_partition_and_failover() {
    Scenario {
        name: "a replica follows the current history after its owner restarts behind a broken link",
        fault_plan: "save a seed, publish two more keys, partition the replica, restart the owner \
                     from its older disk, repair the link, publish a fourth key, then crash the \
                     current owner and require its replica to keep that owner's state",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::RestartedOwnerHistory)
    });
}

#[test]
fn whole_nodes_ignore_a_partitioned_former_owners_higher_checkpoint() {
    Scenario {
        name: "a returning former owner's high local number cannot displace its successor",
        fault_plan: "cut the replica off while the owner saves two keys, crash the owner and \
                     promote the replica, publish a different key on the successor, restart the \
                     former owner behind a partition, then lose the successor and keep its key",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::FormerOwnerHistory)
    });
}

#[test]
fn whole_nodes_count_on_through_a_partition_of_a_guests_replica() {
    Scenario {
        name: "a WASM processor answers every row while its replica is partitioned",
        fault_plan: "count rows of two branches in turn on a guest with one replica, partition \
                     the replica until the schedule names none, repair it and keep counting until \
                     it is a replica again and holds the newest saves, then crash the owner and \
                     count on from the promoted replica",
        seeds: &[41, 47],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::GuestReplica)
    });
}

#[test]
fn whole_nodes_forward_consumers_both_ways_between_two_full_nodes() {
    Scenario {
        name: "consumers forwarded both ways between two full nodes",
        fault_plan: "hold Data full on node-1 and node-2 after each emitter retains its \
                     deliveries, then read each consumer through the other node",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::ForwardedConsumers)
    });
}

#[test]
fn whole_nodes_join_after_resource_upload_fetches_the_committed_version() {
    Scenario {
        name: "a node joining after an upload fetches the committed version",
        fault_plan: "stop one follower, upload on the two live nodes, then restart that follower",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::ResourceJoin)
    });
}

#[test]
fn whole_nodes_resume_placement_work_after_a_partition_and_election() {
    Scenario {
        name: "committed placement facts wake a joining run and a new leader",
        fault_plan: "hold the joining node's record, partition it as it tries to announce, repair \
                     the link, then transfer leadership with a recorded loss and no new probe",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::Placement)
    });
}

#[test]
fn whole_nodes_commit_statements_while_the_leader_cannot_reach_a_relay_owner() {
    Scenario {
        name: "a quorum that can communicate commits statements during a one-way loss",
        fault_plan: "place the ingestor on the leader and its relay on a follower, keep a \
                     producer sending, drop every packet the leader sends to that follower, and \
                     once the cluster records the follower's run lost commit statements through \
                     the third node for longer than one entity gate deadline",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::OneWayLoss(OneWayLossTarget::RelayOwner))
    });
}

#[test]
fn whole_nodes_commit_statements_when_a_moved_emitter_cannot_answer_its_relay() {
    Scenario {
        name: "a quorum keeps committing statements when a moved emitter cannot answer its relay",
        fault_plan: "put the ingestor and relay on the leader and the emitter on a follower, hold \
                     an arriving batch before admission, then drop the follower's packets to the \
                     leader and let it admit the batch; commit statements through the third node \
                     while the former emitter cannot answer",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::OneWayLoss(OneWayLossTarget::Emitter))
    });
}

#[test]
fn whole_nodes_commit_a_transaction_again_after_a_failover_changed_its_plan() {
    Scenario {
        name: "a client commits a transaction again after a failover changed its plan",
        fault_plan: "cut the deduplicator's owner off, hold the leader's new schedule back until \
                     a transaction's statement is accepted, then let the leader publish it before \
                     the commit",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::ReplannedCommit)
    });
}

#[test]
fn whole_nodes_keep_a_branch_on_another_node_until_its_delayed_removal_arrives() {
    Scenario {
        name: "a materialized relay on another node follows a delayed branch removal",
        fault_plan: "hold the link between a parametrizer partition's node and the node of its \
                     materialized relay for longer than an idle branch's TTL and while the \
                     partition removes that branch by its limit, then release the held messages",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::BranchFollowing)
    });
}

#[test]
fn whole_nodes_keep_the_records_a_correlator_holds_across_a_partition_and_failover() {
    Scenario {
        name: "a correlator's replica takes over with every record the owner held",
        fault_plan: "save a request of two branches, partition the correlator's replica, save a \
                     second request of each, repair the link within the node unavailability \
                     timeout, wait past the ping bound, crash the owner, then answer one request \
                     of each branch on the promoted replica",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::WaitingRecords)
    });
}

#[test]
fn whole_nodes_hand_batches_of_several_branches_across_a_slow_link_within_seconds() {
    Scenario {
        name: "a relay hands batches of several branches to a consumer behind a slow link",
        fault_plan: "put a parametrized relay on one follower and the window processor that reads \
                     it on the other, delay every message between the two followers by 180 ms in \
                     each direction, and submit 16 batches of six branches in turn through the \
                     relay's node without waiting; every batch completes within seconds",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::SlowLink)
    });
}

#[test]
fn whole_nodes_release_a_parked_message_through_its_held_question_across_link_loss_failover_and_moves()
 {
    for (fault, plan) in [
        (
            RemoteWaitFault::LinkBreak,
            "break the link between a parked message's node and the owner of its materialized \
             relay while the owner holds its question, write its row, then mend the link",
        ),
        (
            RemoteWaitFault::OwnerLoss,
            "crash the owner of a parked message's materialized relay while it holds the \
             message's question, then write the row once failover names a new owner",
        ),
        (
            RemoteWaitFault::Relocation,
            "move a parked message's materialized relay to the third node while its owner holds \
             the message's question, then write the row on the new owner",
        ),
    ] {
        Scenario {
            name: plan,
            fault_plan: plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::RemoteWait(fault))
        });
    }
}

#[test]
fn whole_nodes_give_a_relays_place_to_senders_on_two_nodes_in_the_order_they_came() {
    Scenario {
        name: "senders on two nodes get a branch's place in a relay on the third in turn",
        fault_plan: "send four batches of one branch by turns from two nodes while nothing reads \
                     the relay, then read it with every link whole, with the link to one sender \
                     broken, and once the nodes noticed that it is",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::RelayTurns)
    });
}

#[test]
fn whole_nodes_sync_a_domain_across_broken_links_to_its_owner_and_replica() {
    for (name, fault, fault_plan) in [
        (
            "a sync goes on across broken links between the leader and the owner",
            SyncFault::LeaderLink,
            "cut the leader's link to the server that runs every partition before that server is \
             asked, while it holds the question, and once the copies are complete while its \
             answer cannot cross, mending it each time, then cut it until the server is recorded \
             lost; that server cannot campaign",
        ),
        (
            "a sync goes on across broken links between the owner and its replica",
            SyncFault::ReplicaLink,
            "cut the owner's link to its replica before the replica is asked and once its answer \
             cannot cross, restart the replica while it holds the question, cut the link again \
             while the replica's copy is behind, and crash the owner right after the last answer",
        ),
    ] {
        Scenario {
            name,
            fault_plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::Sync(fault))
        });
    }
}

#[test]
fn whole_nodes_never_report_a_sync_level_that_was_not_reached() {
    for (name, fault, fault_plan) in [
        (
            "a sync claims nothing for a server that is lost after it saved",
            SyncFault::LostOwner,
            "cut the deduplicator's owner off from its replica for good, let a statement that \
             asks for the copy run into its limit, then cut the owner off from the leader too \
             once it saved the deduplicator and the statement waits for another server",
        ),
        (
            "a sync claims nothing for a server that starts again with the question",
            SyncFault::RestartedOwner,
            "crash the server that runs every partition while it holds the question, and restart \
             it at once",
        ),
    ] {
        Scenario {
            name,
            fault_plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::Sync(fault))
        });
    }
}

#[test]
fn whole_nodes_name_the_state_no_replica_keeps_when_its_owner_is_lost() {
    Scenario {
        name: "a failover names the messages no replica keeps and continues what replicas keep",
        fault_plan: "crash the node that owns a reorderer and a correlator holding rows of two \
                     branches, and a junction beside them, once a replica holds a copy of what \
                     replicas keep, while the leader and the third node stay live",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::UnreplicatedState)
    });
}

#[test]
fn whole_nodes_complete_waiting_barriers_through_held_progress_exchanges() {
    for (fault, plan) in [
        (
            BarrierFault::LostLinks,
            "break a follower's link to the leader while its view exchange is held, then the \
             released peer completes it; cut that follower off from an unfinished peer; break a \
             peer's link under its owed report",
        ),
        (
            BarrierFault::LeaderChange,
            "move leadership to a follower while barriers wait for a held peer, then release it",
        ),
        (
            BarrierFault::Retirement,
            "partition a peer until the leader's availability view retires it while barriers wait",
        ),
    ] {
        Scenario {
            name: plan,
            fault_plan: plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::Barrier(fault))
        });
    }
}

#[test]
fn whole_nodes_confirm_https_listeners_through_their_progress_records() {
    for (fault, plan) in [
        (
            ListenerFault::LostLink,
            "restart a peer after a VHOST creation's readiness, then break its link to the leader \
             under the report of its listener's installation",
        ),
        (
            ListenerFault::LeaderChange,
            "move leadership to a follower while the leader's VHOST creation waits for a \
             restarted peer's listener, then let the peer record its installation",
        ),
        (
            ListenerFault::Restart,
            "restart a peer again while a VHOST creation waits for its listener, then let its \
             newest run record its installation",
        ),
    ] {
        Scenario {
            name: plan,
            fault_plan: plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::Listener(fault))
        });
    }
}

#[test]
fn whole_nodes_read_filtered_state_table_from_remote_owner() {
    Scenario {
        name: "a filtered state-table read is answered by an owner on another node",
        fault_plan: "place a parametrized deduplicator on one non-leader node and run filtered \
                     state-table reads by state column and by branch key from another node, \
                     including after a held interconnect link recovers",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::FilteredStateTable)
    });
}

#[test]
fn whole_nodes_read_wasm_guest_state_table_from_remote_owner() {
    Scenario {
        name: "a WASM guest-declared state table is read through another node",
        fault_plan: "place a parametrized counting WASM processor on a non-leader node, feed two \
                     branches, and run SHOW WASM PROCESSOR ... STATE header and guest table \
                     queries filtered by branch and state columns from the non-owner leader node",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::WasmGuestStateTable)
    });
}

#[test]
fn whole_nodes_change_wasm_guest_state_while_owner_cut_off() {
    Scenario {
        name: "a WASM guest state change finishes once its cut-off owner can be reached again",
        fault_plan: "place a parametrized counting WASM processor on a non-leader node, feed two \
                     branches, sever the link between the coordinator and the WASM owner while \
                     running DELETE WASM PROCESSOR ... STATE counters for one branch, mend the \
                     link, and verify the deleted branch resets to 1 on its next message while \
                     the sibling continues uninterrupted",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::WasmGuestStateChangeOwnerCutOff)
    });
}

#[test]
fn whole_nodes_keep_a_branch_until_the_answer_it_waits_for_arrives_from_another_node() {
    Scenario {
        name: "a branch's TTL counts from the delayed answer of another node",
        fault_plan: "hold the link between the node of a branch's relay and the node that \
                     finishes the branch's only record for longer than the branch's TTL, while \
                     the parametrizer partition hears both, then release the held answer",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::DelayedAnswer)
    });
}

#[test]
fn whole_nodes_read_a_partitioned_relay_to_its_end_while_a_partition_moves() {
    for (fault, plan) in [
        (
            MovedReadFault::MoveLearnedLate,
            "hold a reply before it asks for a partition, move the partition to the leader while \
             the leader's messages to the reader's node are held, then let them through",
        ),
        (
            MovedReadFault::FormerOwnerUnreachable,
            "hold a reply before it asks for a partition, break the link between the reader's \
             node and the partition's owner, move the partition to the leader, and mend the link \
             once the read has ended",
        ),
    ] {
        Scenario {
            name: plan,
            fault_plan: plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::MovedRead(fault))
        });
    }
}

#[test]
fn whole_nodes_delete_each_state_row_once_while_its_owner_is_cut_off_restarts_or_gives_it_away() {
    for (fault, plan) in [
        (
            StateChangeFault::LostLink,
            "break the link between the node a client asked and the units' owner while both units \
             wait to be changed, let them be changed, and repair the link",
        ),
        (
            StateChangeFault::LostLists,
            "break the link between the units' owner and the node that keeps their branch lists, \
             ask the leader for the statement, look on while nobody can confirm the lists, and \
             repair the link",
        ),
        (
            StateChangeFault::OwnerRestart,
            "crash the units' owner while both units wait to be changed, and start it again with \
             its own files",
        ),
        (
            StateChangeFault::Move,
            "break the link between the node a client asked and the units' owner, change one \
             unit, move both to the third node, and repair the link",
        ),
    ] {
        Scenario {
            name: plan,
            fault_plan: plan,
            seeds: &[41],
        }
        .check(configuration, |run| {
            Fixture::new()
                .assured("the simulation provisions node directories and certificates")
                .run(run, Check::StateChange(fault))
        });
    }
}

#[test]
fn whole_nodes_end_a_called_off_delete_while_the_rows_owner_cannot_be_reached() {
    Scenario {
        name: "a statement that is called off ends although the units' owner cannot answer",
        fault_plan: "break the link between the node a client asked and the units' owner, change \
                     one unit, call the statement off, repair the link once the statement ended, \
                     and send the same statement again",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::CalledOffStateChange)
    });
}

#[test]
fn whole_nodes_never_show_a_memory_reading_for_another_run_of_its_node() {
    Scenario {
        name: "a memory reading is never shown for another run of the node that took it",
        fault_plan: "crash a follower after it answered the leader's question about its memory, \
                     while the leader still waits for the other follower and that follower still \
                     waits for the crashed one, ask the nodes once more while it is away, restart \
                     it, and require each answer to withhold the former run's reading and to say \
                     why the new run has none",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::MemoryReading)
    });
}

#[test]
fn whole_nodes_count_every_live_branch_or_name_the_partitions_nobody_counted() {
    Scenario {
        name: "a count of a domain's branches is whole or names what it lacks",
        fault_plan: "hold the link between a node that describes the domain and the node that \
                     runs both partitions of its parametrizer, release it, hold it again and \
                     crash that node before it can answer, and restart it with its own files",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::BranchCounts)
    });
}

#[test]
fn whole_nodes_add_up_what_a_domain_holds_or_name_the_server_they_miss() {
    Scenario {
        name: "what a domain holds is added up from current answers or names the server it misses",
        fault_plan: "hold the link between the node that describes the domain and a server that \
                     keeps rows for it, release it, crash that server after it answered one \
                     question that still waits for the leader and before it answers another, and \
                     restart it with its own files before the leader answers",
        seeds: &[41],
    }
    .check(configuration, |run| {
        Fixture::new()
            .assured("the simulation provisions node directories and certificates")
            .run(run, Check::DomainMemory)
    });
}

fn configuration(seed: u64) -> SimulationConfig {
    SimulationConfig {
        seed,
        epoch: UNIX_EPOCH + Duration::from_secs(1_800_000_000),
        topology: Topology::Ipv4,
        network: NetworkParameters::LOSSLESS,
        bounds: SimulationBounds {
            simulated_duration: Duration::from_secs(300),
            tick: TICK,
            max_steps: NonZeroUsize::new(30_000).assured("the total step budget is positive"),
            wall_duration: Duration::from_secs(45),
        },
    }
}

struct Fixture {
    root: tempfile::TempDir,
    authority: Certificate,
    key: KeyPair,
    ca: PathBuf,
    fault: ConfiguredFaultInjection,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Check {
    Start,
    Admission(AdmissionFault),
    Disrupt,
    Move(MoveFault),
    Drain(DrainFault),
    DomainDrain(DomainDrainFault),
    RecordDelivery,
    PublicationRehearsal,
    ClockWrite,
    Resources,
    ResourceJoin,
    ForwardedConsumers,
    ForwardedProducerRows(producer_rows::ResultLink),
    ForwardedProducerPausePartition,
    Placement,
    OneWayLoss(OneWayLossTarget),
    BackupOwnerDeparture,
    GateRequests(GateRequestFault),
    Barrier(BarrierFault),
    ReplicaFreshness,
    ReturnedOwner,
    ReadyReplica,
    BlockedReplica,
    BrokenTransfer(BrokenTransfer),
    RestartedOwnerHistory,
    FormerOwnerHistory,
    GuestReplica,
    WasmGuestStateTable,
    WasmGuestStateChangeOwnerCutOff,
    BranchFollowing,
    DelayedAnswer,
    SlowLink,
    CredentialReload,
    PasswordRotation,
    UserAccess,
    UserDeletion,
    FilteredStateTable,
    StateChange(StateChangeFault),
    CalledOffStateChange,
    Retirement(RetirementFault),
    UnreplicatedState,
    WaitingRecords,
    RemoteWait(RemoteWaitFault),
    RelayTurns,
    MovedRead(MovedReadFault),
    Sync(SyncFault),
    Listener(ListenerFault),
    ClockAttachment(AttachmentFault),
    Registry(RegistryFault),
    Handover(HandoverFault),
    ReplannedCommit,
    MemoryReading,
    BranchCounts,
    DomainMemory,
}

impl Check {
    fn bootstrap_replica_count(self) -> Option<usize> {
        match self {
            // Disrupt moves state from its owner, ForwardedConsumers exercises delivery between
            // full nodes, and the state change restart recovers from the owner's own files.
            Self::Disrupt
            | Self::ForwardedConsumers
            | Self::StateChange(StateChangeFault::OwnerRestart) => Some(0),
            Self::BackupOwnerDeparture | Self::OneWayLoss(_) => Some(1),
            _ => None,
        }
    }
}

/// How a follower that crashed catches up again while a read through it waits.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RegistryFault {
    /// Leadership moves while the follower is down, and it catches up by replaying the log.
    LeaderChange,
    /// The leader purges the log the follower needs, so the follower installs a snapshot.
    SnapshotCatchUp,
}

/// A fault the owner of a parametrizer's keyed units meets while it holds the leader's question
/// about the parametrizer's partition transition.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RetirementFault {
    /// The owner is partitioned while it holds the question, so the exchange that carried the
    /// question ends with its link.
    OwnerPartition,
    /// The owner crashes while it holds the question and starts again with its own files.
    OwnerRestart,
    /// Leadership moves to the third node while the owner holds the question.
    LeaderChange,
}

/// What a VHOST creation's HTTPS listener confirmation waits through, on the leader that runs the
/// creation, while a peer that restarted after the creation's readiness has not yet recorded its
/// listener's installation.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ListenerFault {
    /// The peer's link to the leader breaks under the report of its installation, and the
    /// confirmation completes once the link returns and the report owed is sent again.
    LostLink,
    /// Leadership moves to a follower while the confirmation waits on the former leader.
    LeaderChange,
    /// The peer restarts again while the confirmation waits, and counts only once its newest run
    /// recorded its installation.
    Restart,
}

/// What a receiver meets while its clock authority keeps its attachment until it installs the clock.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AttachmentFault {
    /// The link between the receiver and the authority breaks while the attachment is kept, and
    /// returns after the authority installed the clock.
    LinkBreak,
    /// The leader moves the clock to another owner while the authority keeps the attachment.
    Reassignment,
    /// The receiver restarts as a new run while the authority keeps its predecessor's attachment.
    ReceiverRestart,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OneWayLossTarget {
    RelayOwner,
    Emitter,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AdmissionFault {
    LearnerTimeout,
    LeaderChange,
}

/// What a barrier waits through while a relay creation applies on every node.
#[derive(Clone, Copy, PartialEq, Eq)]
enum BarrierFault {
    /// A follower's link to the leader breaks while its view exchange is held, a follower is cut
    /// off from an unfinished peer, and a peer's owed report meets a broken link.
    LostLinks,
    /// Leadership moves to a follower while the barriers wait.
    LeaderChange,
    /// The leader's availability view retires a peer the barriers wait for.
    Retirement,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DrainFault {
    Partition,
    Restart,
    LeaderLoss,
    Ceiling,
}

/// What a planned move's requests to its former owner meet on their way.
#[derive(Clone, Copy, PartialEq, Eq)]
enum GateRequestFault {
    /// The link to the former owner breaks under the gate engagement: the move completes once the
    /// link returns and the engagement goes again.
    BrokenEngagement,
    /// The former owner is partitioned while the move releases its hold: the move completes,
    /// leaving that release to the background, which delivers it once the partition heals.
    PartitionedRelease,
    /// The former owner crashes while its release is owed and never returns: dropping it from the
    /// cluster ends the release.
    DepartedRelease,
    /// A forced recovery of the owner's work is refused once the owner answers again, and its
    /// destination restarts while the discard of its preparation is owed: the discard reaches the
    /// destination's new run, which still holds the preparation's durable record.
    RestartedDiscard,
    /// The leader loses the outcome of the move's commit while its lease lapsed, so it owes the
    /// barrier that settles the move: Raft refuses the barrier, nothing proposes it again while the
    /// leader stays cut off, and after the repair the move settles and its holds end.
    LapsedBarrier,
}

/// A fault a node meets while it holds a question about a whole domain.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DomainDrainFault {
    /// The node is partitioned while it holds a paused domain's drain question.
    PausePartition,
    /// The node restarts holding a paused domain's drain question, and its new run applies the
    /// pause only once the test lets it.
    PauseAppliedLate,
    /// The node restarts holding the last look of a backup cut's drain.
    CutRestart,
    /// The node crashes while it owes a drop's report.
    DropReportDeparture,
    /// The node is partitioned while it holds the release step of a stop's drain.
    StopPartition,
    /// The node crashes while it owes a stop's report, and restarts.
    StopReportRestart,
    /// The leader that owns a stop is partitioned while the node holds the settling step of the
    /// stop's drain.
    StopLeaderPartition,
    /// The leader that owns a stop is partitioned while the node owes the stop's report.
    StopReportLeaderPartition,
}

/// Where a relocation of the deduplicator meets its fault.
#[derive(Clone, Copy, PartialEq, Eq)]
enum MoveFault {
    LeaderLostBeforeSwitch,
    LeaderLostAfterSwitch,
    ReturningSourceAcrossLeaderChangeBeforeSwitch,
    ReturningSourceAcrossLeaderChangeAfterSwitch,
    DestinationRestartedBeforeSwitch,
    SourceCutOffDuringPreparation,
}

enum Fault {
    Partition(&'static str),
    Repair(&'static str),
    Sever(&'static str, &'static str),
    Mend(&'static str, &'static str),
    /// Delay every message between two nodes, in both directions, without losing any.
    Hold(&'static str, &'static str),
    /// Deliver the messages a `Hold` delayed, in the order they were sent.
    Release(&'static str, &'static str),
    Crash(&'static str),
    Restart(&'static str),
    /// Every packet `from` sends to `to` is lost, while `to` still reaches `from`.
    OneWayLoss {
        from: &'static str,
        to: &'static str,
    },
    /// Every message between two nodes, in both directions, arrives `delay` after it was sent.
    /// Turmoil sets a link's latency for both of its directions at once.
    Latency {
        node: &'static str,
        peer: &'static str,
        delay: Duration,
    },
}

struct FaultRequest {
    fault: Fault,
    applied: oneshot::Sender<()>,
}

impl Fault {
    fn apply(self, simulation: &mut turmoil::Sim<'_>, handle: &ConfiguredFaultInjection) {
        match self {
            Self::Partition(node) => {
                for peer in NODES.into_iter().filter(|peer| *peer != node) {
                    simulation.partition(node, peer);
                }
            }
            Self::Repair(node) => {
                for peer in NODES.into_iter().filter(|peer| *peer != node) {
                    simulation.repair(node, peer);
                }
            }
            Self::Sever(node, peer) => simulation.partition(node, peer),
            Self::Mend(node, peer) => simulation.repair(node, peer),
            Self::Hold(node, peer) => simulation.hold(node, peer),
            Self::Release(node, peer) => simulation.release(node, peer),
            Self::Crash(node) => {
                handle.unregister_simulated_host(
                    &node.parse().assured("the fixture node name is valid"),
                );
                simulation.crash(node);
            }
            Self::Restart(node) => simulation.bounce(node),
            Self::OneWayLoss { from, to } => simulation.partition_oneway(from, to),
            Self::Latency { node, peer, delay } => simulation.set_link_latency(node, peer, delay),
        }
    }
}

impl Fixture {
    fn new() -> io::Result<Self> {
        let root = tempfile::tempdir()?;
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
        // Gossip compresses the prerequisites carrying the trust root fingerprint. A fresh
        // root changes their compressed length and can move HTTP/2 flow-control updates between
        // packets. This test key and deterministic signature keep the root certificate identical
        // across replay processes. Each simulated node still generates its own leaf key.
        let key = KeyPair::from_pkcs8_der_and_sign_algo(
            &PrivatePkcs8KeyDer::from(
                include_bytes!("fixtures/turmoil/whole-node-test-ca-key.pk8").as_slice(),
            ),
            &PKCS_RSA_SHA256,
        )
        .map_err(io::Error::other)?;
        let authority = params.self_signed(&key).map_err(io::Error::other)?;
        let ca = root.path().join("ca.pem");
        fs::write(&ca, authority.pem())?;
        let fault = ConfiguredFaultInjection::default();
        fault.set_scheduler_mode(SchedulerMode::Sticky);
        Ok(Self {
            root,
            authority,
            key,
            ca,
            fault,
        })
    }

    fn run(self, run: ScenarioRun, check: Check) -> Result<(), SimulationError> {
        let seed = run.seed();
        let trace = run.trace();
        let mut nodes = NODES.map(|name| {
            self.provision(name)
                .assured("the fixture can provision its declared node")
        });
        if check == Check::CredentialReload {
            for name in NODES {
                credential_reload::stage_renewal(
                    &self.root.path().join(name),
                    |certificate, key| self.issue(name, certificate, key),
                )
                .assured("the fixture can renew its declared node");
            }
        }
        let reloads = credential_reload::ReloadHandles::new();
        let launch_newcomer = StdArc::new(Notify::new());
        if matches!(check, Check::Admission(_)) {
            nodes[2].cluster_bootstrap_host = Some(format!("{}:{INTERCONNECT_PORT}", NODES[1]));
        }
        let resource_dir = self.root.path().join("resource-fixture");
        if matches!(check, Check::Resources | Check::ResourceJoin) {
            fs::create_dir(&resource_dir).assured("the resource fixture directory is created");
            fs::write(resource_dir.join("content.bin"), vec![b'r'; 1024 * 1024])
                .assured("the resource fixture content is written");
        }
        if matches!(
            check,
            Check::GuestReplica
                | Check::WasmGuestStateTable
                | Check::WasmGuestStateChangeOwnerCutOff
        ) {
            guest_replica::stage_guest(&resource_dir)
                .assured("the guest is written into its resource directory");
        }
        if check == Check::Placement {
            self.fault.hold_node_record_announcement(
                NODES[2].parse().assured("the simulated joiner is named"),
            );
        }
        let (faults, mut requested) = mpsc::channel(1);
        let controls = self.fault.clone();
        let pauses = self.fault.clone();
        let host_faults = self.fault;
        let _root = self.root;
        let setup = move |simulation: &mut turmoil::Sim<'_>| {
            for (name, identity) in NODES.into_iter().zip(nodes) {
                let stream = SimulatedEntropy::new(seed, name);
                let started = Cell::new(false);
                let fault = host_faults.clone();
                let host_trace = trace.clone();
                let launch_newcomer = launch_newcomer.clone();
                let host_reloads = reloads.clone();
                simulation.host(name, move || {
                    let identity = identity.clone();
                    let fault = fault.clone();
                    let trace = host_trace.clone();
                    let launch_newcomer = launch_newcomer.clone();
                    let reloads = host_reloads.clone();
                    let first_start = !started.replace(true);
                    let transport_seed = stream.next_u64();
                    let entropy = SimulatedEntropy::new(transport_seed, "interconnect");
                    let seeds = SimulationSeeds {
                        transport: TransportEntropy::from_source(move || entropy.next_u64()),
                        consensus: stream.next_u64(),
                        gossip: stream.next_u64(),
                    };
                    HostSupervisor::run(async move {
                        if matches!(check, Check::Admission(_)) && name == NODES[2] && first_start {
                            launch_newcomer.notified().await;
                        }
                        if first_start {
                            trace.record(name, "starting the node");
                        } else {
                            trace.record(name, "restarting the node with its own files");
                        }
                        let application = Self::application(identity, fault, first_start, check)?;
                        reloads.started(name, application.file_reloads.clone());
                        application
                            .run(seeds)
                            .await
                            .map_err(|report| io::Error::other(format!("{report:#}")))
                    })
                });
            }
            simulation.client("observer", async move {
                HostSupervisor::run(async move {
                    if let Check::Admission(fault) = check {
                        return admission_fault_plan(trace, faults, pauses, launch_newcomer, fault)
                            .await;
                    }
                    exercise(trace, check, faults, pauses, resource_dir, reloads).await
                })
                .await
            });
        };
        match check {
            Check::Start | Check::ForwardedConsumers => run.simulate(setup),
            Check::Admission(_)
            | Check::Disrupt
            | Check::Move(_)
            | Check::Drain(_)
            | Check::DomainDrain(_)
            | Check::GateRequests(_)
            | Check::RecordDelivery
            | Check::PublicationRehearsal
            | Check::ClockWrite
            | Check::Resources
            | Check::ResourceJoin
            | Check::BackupOwnerDeparture
            | Check::ForwardedProducerRows(_)
            | Check::ForwardedProducerPausePartition
            | Check::Placement
            | Check::ReplicaFreshness
            | Check::ReturnedOwner
            | Check::ReadyReplica
            | Check::BlockedReplica
            | Check::BrokenTransfer(_)
            | Check::RestartedOwnerHistory
            | Check::FormerOwnerHistory
            | Check::GuestReplica
            | Check::WasmGuestStateTable
            | Check::WasmGuestStateChangeOwnerCutOff
            | Check::OneWayLoss(_)
            | Check::Barrier(_)
            | Check::BranchFollowing
            | Check::DelayedAnswer
            | Check::SlowLink
            | Check::CredentialReload
            | Check::PasswordRotation
            | Check::UserAccess
            | Check::UserDeletion
            | Check::FilteredStateTable
            | Check::StateChange(_)
            | Check::CalledOffStateChange
            | Check::Retirement(_)
            | Check::UnreplicatedState
            | Check::WaitingRecords
            | Check::RemoteWait(_)
            | Check::RelayTurns
            | Check::MovedRead(_)
            | Check::Sync(_)
            | Check::Listener(_)
            | Check::ClockAttachment(_)
            | Check::Registry(_)
            | Check::Handover(_)
            | Check::ReplannedCommit
            | Check::MemoryReading
            | Check::BranchCounts
            | Check::DomainMemory => run.simulate_with_control(setup, move |simulation| {
                if let Ok(FaultRequest { fault, applied }) = requested.try_recv() {
                    fault.apply(simulation, &controls);
                    applied
                        .send(())
                        .assured("the observer waits for the controller to apply its fault");
                }
            }),
        }
    }

    fn provision(&self, name: &str) -> io::Result<NodeIdentity> {
        let directory = self.root.path().join(name);
        fs::create_dir(&directory)?;
        let (certificate, key) = self.certificate(name, &directory)?;
        let bootstrap = name == NODES[0];
        Ok(NodeIdentity::builder()
            .cluster_id(CLUSTER.to_string())
            .node_id(name.parse().map_err(io::Error::other)?)
            .allow_bootstrap(bootstrap)
            .cluster_bootstrap_host(
                (!bootstrap).then(|| format!("{}:{INTERCONNECT_PORT}", NODES[0])),
            )
            .addr(listen(SESSION_PORT))
            .grpc_advertise_addr(NodeEndpoint::new(name, SESSION_PORT))
            .http_listen_addr(listen(7443))
            .https_listen_addr(listen(7444))
            .observability_listen_addr(listen(7445))
            .web_console_listen_addr(listen(7446))
            .web_console_advertise_addr(Some(NodeEndpoint::new(name, 7446)))
            .interconnect_listen_addr(listen(INTERCONNECT_PORT))
            .interconnect_advertise_addr(NodeEndpoint::new(name, INTERCONNECT_PORT))
            .interconnect_tls_ca(self.ca.clone())
            .interconnect_tls_cert(certificate)
            .interconnect_tls_key(key)
            .init_default_user_password(bootstrap.then(|| {
                nervix_models::UserPassword::try_from(PASSWORD.to_string())
                    .assured("the test password is inside the password profile")
            }))
            .db_path(directory.join("data"))
            .temp_dir(directory.join("tmp"))
            .build())
    }

    fn application(
        identity: NodeIdentity,
        fault: ConfiguredFaultInjection,
        first_start: bool,
        check: Check,
    ) -> io::Result<Application> {
        let mut settings = NodeSettings {
            capacity: CapacitySettings::resolve(Some(ByteUnit::Gibibyte(8)), Some(2), None)
                .map_err(|report| io::Error::other(report.into_error()))?,
            ..NodeSettings::default()
        };
        if identity.allow_bootstrap && first_start {
            settings.parameter_seeds.password_iterations =
                Some(nervix_models::PasswordIterations::MINIMUM);
            if let Some(replica_count) = check.bootstrap_replica_count() {
                settings.scheduling =
                    nervix_server::application::SchedulingSettings::resolve(Some(replica_count))
                        .map_err(|report| io::Error::other(report.into_error()))?;
            }
            if let Check::Retirement(_) = check {
                settings.parameter_seeds.state_snapshot_interval =
                    Some(RETIREMENT_SNAPSHOT_INTERVAL);
            }
        }
        if matches!(
            check,
            Check::Registry(RegistryFault::SnapshotCatchUp)
                | Check::PasswordRotation
                | Check::UserAccess
                | Check::UserDeletion
        ) {
            settings.raft_retention = nervix_consensus::RaftRetentionSettings::resolve(
                nervix_consensus::RaftRetentionBounds {
                    snapshot_entry_threshold: Some(REGISTRY_SNAPSHOT_ENTRIES),
                    covered_entries_retained: Some(REGISTRY_RETAINED_ENTRIES),
                    ..nervix_consensus::RaftRetentionBounds::default()
                },
            )
            .assured("the retention bounds declare no validation");
        }
        if matches!(
            check,
            Check::ReplicaFreshness
                | Check::BrokenTransfer(BrokenTransfer::ReplicaCopy)
                | Check::RestartedOwnerHistory
                | Check::FormerOwnerHistory
                | Check::UnreplicatedState
                | Check::WaitingRecords
        ) {
            // Each unit has one replica. Checkpoints are saved every second until the scenario
            // stops them. A replica never asks its owner on its own, so it holds only what its
            // owner offers.
            settings.scheduling = nervix_server::application::SchedulingSettings::resolve(Some(1))
                .map_err(|report| io::Error::other(report.into_error()))?;
            settings.runtime = nervix_server::runtime::RuntimeSettings::resolve(
                Some(Duration::from_secs(1)),
                None,
            )
            .map_err(|report| io::Error::other(report.into_error()))?;
        }
        if let Check::BrokenTransfer(_) = check {
            settings.peer_receive.bulk_window_bytes = Some(broken_transfer::ACCEPTED_AHEAD);
        }
        if matches!(
            check,
            Check::GuestReplica
                | Check::WasmGuestStateTable
                | Check::WasmGuestStateChangeOwnerCutOff
        ) {
            // The engine's preemption quantum passes in real time. Within the scenario it never
            // does, so a guest call yields at the same points in both runs of a seed.
            settings.runtime.data_plane = nervix_models::DataPlaneSettings::resolve(
                nervix_models::DataPlaneSettingOverrides {
                    wasm_epoch_tick_interval: Some(Duration::from_secs(3600)),
                    ..Default::default()
                },
            )
            .map_err(|report| io::Error::other(report.into_error()))?;
        }
        if matches!(check, Check::ReturnedOwner | Check::ReadyReplica) {
            // The owner waits for exactly one copy, the one whose replica the plan cuts off.
            settings.scheduling = nervix_server::application::SchedulingSettings::resolve(Some(1))
                .map_err(|report| io::Error::other(report.into_error()))?;
            // The engine interrupts a guest's call after a stretch of real time. That never passes
            // within the scenario, so a call yields at the same points in both runs of the seed.
            settings.runtime.data_plane = nervix_models::DataPlaneSettings::resolve(
                nervix_models::DataPlaneSettingOverrides {
                    wasm_epoch_tick_interval: Some(Duration::from_secs(3600)),
                    ..Default::default()
                },
            )
            .map_err(|report| io::Error::other(report.into_error()))?;
        }
        if check == Check::BlockedReplica {
            // Two replicas on three nodes with 1s snapshots: cutting one owner<->replica link must
            // never stall offers to the other healthy replica.
            settings.scheduling = nervix_server::application::SchedulingSettings::resolve(Some(2))
                .map_err(|report| io::Error::other(report.into_error()))?;
            settings.runtime = nervix_server::runtime::RuntimeSettings::resolve(
                Some(Duration::from_secs(1)),
                None,
            )
            .map_err(|report| io::Error::other(report.into_error()))?;
        }
        if let Check::MovedRead(_) = check {
            // Only a partition's owner has its rows, so the node the read goes through has none.
            settings.scheduling = nervix_server::application::SchedulingSettings::resolve(Some(0))
                .map_err(|report| io::Error::other(report.into_error()))?;
        }
        if let Check::Sync(_) = check {
            // One follower keeps the only copy of what the other runs. Within a run only a state's
            // first change and a `SYNC` save anything or hand it to that copy.
            settings.scheduling = nervix_server::application::SchedulingSettings::resolve(Some(1))
                .map_err(|report| io::Error::other(report.into_error()))?;
            settings.runtime = nervix_server::runtime::RuntimeSettings::resolve(
                Some(domain_sync::QUIET_INTERVAL),
                None,
            )
            .map_err(|report| io::Error::other(report.into_error()))?;
            settings.runtime.data_plane = nervix_models::DataPlaneSettings::resolve(
                nervix_models::DataPlaneSettingOverrides {
                    state_publication_interval: Some(domain_sync::QUIET_INTERVAL),
                    ..Default::default()
                },
            )
            .map_err(|report| io::Error::other(format!("{report:#}")))?;
        }
        if matches!(check, Check::BranchFollowing | Check::DelayedAnswer) {
            settings.runtime.data_plane = nervix_models::DataPlaneSettings::resolve(
                nervix_models::DataPlaneSettingOverrides {
                    branch_expiration_scan: Some(FOLLOWING_SCAN),
                    ..Default::default()
                },
            )
            .map_err(|report| io::Error::other(format!("{report:#}")))?;
        }
        if let Check::Barrier(_) | Check::Listener(_) = check {
            // Both are longer than a barrier's whole deadline, so a barrier that waited on either
            // would miss the bounds the plan measures, and a cut link starts no election.
            settings.raft = nervix_consensus::RaftTimings::resolve(Some(BARRIER_PACE))
                .assured("a one-minute Raft heartbeat is a valid timing");
            settings.operational.control_plane = nervix_models::ControlPlaneCapabilities::resolve(
                nervix_models::ControlPlaneCapabilityValues {
                    runtime_state_retry_interval: Some(BARRIER_PACE),
                    ..Default::default()
                },
            )
            .assured("the long retry interval is a valid node capability");
        }
        if matches!(check, Check::Resources | Check::Placement) {
            settings.operational.control_plane = nervix_models::ControlPlaneCapabilities::resolve(
                nervix_models::ControlPlaneCapabilityValues {
                    resource_replication_retry_interval: (check == Check::Resources)
                        .then_some(Duration::from_secs(30)),
                    runtime_state_retry_interval: (check == Check::Placement)
                        .then_some(Duration::from_secs(60)),
                    ..Default::default()
                },
            )
            .assured("the long retry interval is a valid node capability");
        }
        let host_memory = memory_reading::server_memory(&identity.temp_dir, first_start);
        Ok(Application::builder()
            .identity(identity)
            .detection(NodeDetection::Supplied(node_detection::cpu_only_host()?))
            .cpu_detection(CpuDetection::Resolved(NonZeroU64::new(2)))
            .host_memory(host_memory)
            .fault_injection(fault)
            .settings(settings)
            .build())
    }

    fn certificate(&self, name: &str, directory: &Path) -> io::Result<(PathBuf, PathBuf)> {
        let certificate_path = directory.join("certificate.pem");
        let key_path = directory.join("key.pem");
        self.issue(name, &certificate_path, &key_path)?;
        Ok((certificate_path, key_path))
    }

    /// Issues node `name` a certificate and key from the fixture's authority, into the two files.
    fn issue(&self, name: &str, certificate_path: &Path, key_path: &Path) -> io::Result<()> {
        let mut params =
            CertificateParams::new(vec![name.to_string()]).map_err(io::Error::other)?;
        let identity = format!("nervix://cluster/{CLUSTER}/node/{name}");
        params
            .subject_alt_names
            .push(SanType::URI(identity.try_into().map_err(io::Error::other)?));
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let key = KeyPair::generate().map_err(io::Error::other)?;
        let certificate = params
            .signed_by(&key, &self.authority, &self.key)
            .map_err(io::Error::other)?;
        fs::write(certificate_path, certificate.pem())?;
        fs::write(key_path, key.serialize_pem())
    }
}

fn listen(port: u16) -> SocketAddr {
    SocketAddr::from((Ipv4Addr::UNSPECIFIED, port))
}

async fn exercise(
    trace: SemanticTrace,
    check: Check,
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    resource_dir: PathBuf,
    reloads: credential_reload::ReloadHandles,
) -> io::Result<()> {
    let first = ready(NODES[0]).await?;
    let second = ready(NODES[1]).await?;
    let third = ready(NODES[2]).await?;
    wait_for_voters(&first, &NODES).await?;
    let leader = observe_leader(&first, None).await?;
    trace.record("observer", format!("three nodes ready, leader {leader}"));
    match check {
        Check::Resources => {
            return resource_fault_plan(
                trace,
                [&first, &second, &third],
                faults,
                pauses,
                leader,
                resource_dir,
            )
            .await;
        }
        Check::ResourceJoin => {
            return resource_join_plan(trace, &first, faults, leader, resource_dir).await;
        }
        Check::ClockWrite => {
            return clock_write_fault_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                leader,
            )
            .await;
        }
        Check::ForwardedConsumers => {
            return forwarded_consumers_plan(trace, &first, &second, &pauses).await;
        }
        Check::ForwardedProducerRows(link) => {
            return producer_rows::exercise(
                trace,
                [&first, &second, &third],
                &faults,
                &leader,
                link,
            )
            .await;
        }
        Check::ForwardedProducerPausePartition => {
            return producer_rows::exercise_pause_partition(
                trace,
                [&first, &second, &third],
                &faults,
                &leader,
            )
            .await;
        }
        Check::RecordDelivery => {
            return record_delivery_plan(trace, faults, pauses, leader).await;
        }
        Check::PublicationRehearsal => {
            return publication_rehearsal_plan(trace, faults, pauses, leader).await;
        }
        Check::Placement => return placement_fault_plan(trace, faults, pauses, leader).await,
        Check::ReplicaFreshness => {
            return replica_freshness_plan(trace, [&first, &second, &third], faults, leader).await;
        }
        Check::ReturnedOwner => {
            return returned_owner::returned_owner_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                &leader,
            )
            .await;
        }
        Check::ReadyReplica => {
            return ready_replica::ready_replica_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                &leader,
            )
            .await;
        }
        Check::BlockedReplica => {
            return blocked_replica::blocked_replica_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &leader,
            )
            .await;
        }
        Check::BrokenTransfer(BrokenTransfer::ReplicaCopy) => {
            return broken_transfer::broken_copy_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                &leader,
            )
            .await;
        }
        Check::BrokenTransfer(BrokenTransfer::MovedKey) => {
            return broken_transfer::broken_claim_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                &leader,
            )
            .await;
        }
        Check::RestartedOwnerHistory => {
            return restarted_owner_history_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &leader,
            )
            .await;
        }
        Check::FormerOwnerHistory => {
            return former_owner_history_plan(trace, [&first, &second, &third], &faults, &leader)
                .await;
        }
        Check::GuestReplica => {
            return guest_replica::guest_replica_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &leader,
                &resource_dir,
            )
            .await;
        }
        Check::WasmGuestStateTable => {
            return guest_replica::wasm_guest_state_table_plan(
                trace,
                [&first, &second, &third],
                &leader,
                &resource_dir,
            )
            .await;
        }
        Check::WasmGuestStateChangeOwnerCutOff => {
            return guest_replica::wasm_guest_state_change_owner_cut_off_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &leader,
                &resource_dir,
            )
            .await;
        }
        Check::OneWayLoss(target) => {
            return one_way_loss_plan(
                trace,
                [&first, &second, &third],
                faults,
                pauses,
                leader,
                target,
            )
            .await;
        }
        Check::BranchFollowing => {
            return branch_following_plan(trace, [&first, &second, &third], &faults, &leader).await;
        }
        Check::DelayedAnswer => {
            let sessions = [&first, &second, &third];
            return delayed_answer::delayed_answer_plan(trace, sessions, &faults, &leader).await;
        }
        Check::SlowLink => {
            return slow_link_plan(trace, [&first, &second, &third], &faults, &leader).await;
        }
        Check::CredentialReload => {
            let root = resource_dir
                .parent()
                .assured("the resource fixture lies in the fixture's root");
            return credential_reload::credential_reload_plan(
                trace, &first, faults, reloads, root, leader,
            )
            .await;
        }
        Check::FilteredStateTable => {
            return filtered_state_table_plan(trace, [&first, &second, &third], &faults, &leader)
                .await;
        }
        Check::StateChange(fault) => {
            return state_change::state_change_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                &leader,
                fault,
            )
            .await;
        }
        Check::CalledOffStateChange => {
            return state_change::called_off_state_change_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                &leader,
            )
            .await;
        }
        Check::Retirement(fault) => {
            return retirement_fault_plan(trace, faults, pauses, leader, fault).await;
        }
        Check::UnreplicatedState => {
            return unreplicated_state_plan(trace, [&first, &second, &third], &faults, &leader)
                .await;
        }
        Check::WaitingRecords => {
            return waiting_records_plan(trace, [&first, &second, &third], &faults, &leader).await;
        }
        Check::RemoteWait(fault) => {
            return required_wait::remote_wait_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &leader,
                fault,
            )
            .await;
        }
        Check::RelayTurns => {
            return relay_turns::relay_turns_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                &leader,
            )
            .await;
        }
        Check::MovedRead(fault) => {
            return moved_read::moved_read_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                &leader,
                fault,
            )
            .await;
        }
        Check::Sync(fault) => {
            return domain_sync::sync_fault_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                &leader,
                fault,
            )
            .await;
        }
        Check::Admission(_) => unreachable!("admission starts the newcomer after the fault"),
        Check::Barrier(fault) => {
            return barrier_fault_plan(
                trace,
                [&first, &second, &third],
                faults,
                pauses,
                leader,
                fault,
            )
            .await;
        }
        Check::Listener(fault) => {
            return listener_fault_plan(
                trace,
                [&first, &second, &third],
                faults,
                pauses,
                leader,
                fault,
            )
            .await;
        }
        Check::Registry(fault) => {
            return registry_admission_plan(trace, faults, pauses, leader, fault).await;
        }
        Check::PasswordRotation => {
            return password_rotation_plan(trace, faults, pauses, leader).await;
        }
        Check::UserAccess => {
            return user_access_plan(trace, faults, pauses, leader).await;
        }
        Check::UserDeletion => {
            return user_deletion_plan(trace, faults, pauses, leader).await;
        }
        Check::Handover(fault) => {
            return hostname_handover::hostname_handover_plan(trace, faults, pauses, leader, fault)
                .await;
        }
        Check::ReplannedCommit => {
            return replanned_commit::replanned_commit_plan(
                trace,
                [&first, &second, &third],
                faults,
                pauses,
                leader,
            )
            .await;
        }
        Check::MemoryReading => {
            return memory_reading::memory_reading_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                &leader,
            )
            .await;
        }
        Check::BranchCounts => {
            let sessions = [&first, &second, &third];
            return branch_counts::branch_count_plan(trace, sessions, &faults, &leader).await;
        }
        Check::DomainMemory => {
            return domain_memory::domain_memory_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                &leader,
            )
            .await;
        }
        Check::ClockAttachment(fault) => {
            return clock_attachment_plan(
                trace,
                [&first, &second, &third],
                &faults,
                &pauses,
                leader,
                fault,
            )
            .await;
        }
        Check::Start
        | Check::Disrupt
        | Check::Move(_)
        | Check::Drain(_)
        | Check::DomainDrain(_)
        | Check::GateRequests(_)
        | Check::BackupOwnerDeparture => {}
    }
    let initial_leader = host_name(&leader)?;
    command(&first, &format!("CORDON NODE {initial_leader};")).await?;
    command(&first, "CREATE UNPACED DOMAIN replay_domain;").await?;
    first.set_domain(Some(domain())).await;
    command(&first, "BEGIN;").await?;
    command(&first, GRAPH).await?;
    if check == Check::BackupOwnerDeparture {
        // The section-opening hold can pause either the ingestor's lifecycle or the
        // deduplicator's state. Both sections must come from the server the test crashes.
        let capture_owner = NODES
            .into_iter()
            .find(|name| *name != initial_leader)
            .assured("the backup has a remote section owner to choose");
        command(
            &first,
            &format!(
                "CREATE PLACEMENT capture_owner FOR ingest, dedupe PREFER NODES WHERE node.name = \
                 '{capture_owner}';"
            ),
        )
        .await?;
    }
    command(&first, "COMMIT;").await?;
    command(&first, "START;").await?;
    command(&first, &format!("UNCORDON NODE {initial_leader};")).await?;
    publish(&first, EVENT_KEY).await?;
    let owner = wait_for_state(&first, None).await?;
    trace.record(
        "observer",
        format!("record acknowledged, deduplicator owner {owner} has the key"),
    );
    let sessions = [&first, &second, &third];
    for (name, client) in NODES.into_iter().zip(sessions) {
        consume_budget().await;
        command(client, "SHOW CLUSTER STATUS;").await?;
        client.set_domain(Some(domain())).await;
        wait_for_state(client, Some(&owner)).await?;
        trace.record(
            "observer",
            format!("{name} served cluster status and graph state"),
        );
    }
    match check {
        Check::Disrupt => return fault_plan(trace, sessions, faults, pauses, leader, owner).await,
        Check::Move(fault) => {
            let roles = MoveRoles::of(&leader, &owner)?;
            return move_plan(trace, sessions, faults, pauses, roles, fault).await;
        }
        Check::Drain(fault) => {
            return entity_drain_fault_plan(trace, &first, faults, pauses, leader, owner, fault)
                .await;
        }
        Check::DomainDrain(fault) => {
            return domain_drain_fault_plan(trace, faults, pauses, leader, owner, fault).await;
        }
        Check::GateRequests(fault) => {
            return gate_request_fault_plan(trace, faults, pauses, leader, owner, fault).await;
        }
        _ => {}
    }
    if check == Check::BackupOwnerDeparture {
        let ingestor = command(&first, "DESCRIBE INGESTOR ingest;").await?;
        assert_eq!(
            described_owner(&ingestor.message),
            Some(owner.as_str()),
            "the ingestor and deduplicator must stage their sections on the same server"
        );
        assert_ne!(owner, leader, "the section must come from another node");
        return backup_owner_departure(
            first,
            faults,
            pauses,
            owner,
            resource_dir.with_file_name("backup.nvxb"),
            trace,
        )
        .await;
    }
    check_session_response_date(NODES[0]).await?;
    trace.record(
        "observer",
        "the session listener dated its response in simulated time",
    );
    Ok(())
}

async fn backup_owner_departure(
    client: Client,
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    owner: ClusterNodeName,
    destination: PathBuf,
    trace: SemanticTrace,
) -> io::Result<()> {
    use nervix_server::BackupCutBoundary;

    let backup_domain = domain();
    pauses.pause_backup_cut_on(backup_domain.clone(), BackupCutBoundary::SectionOpening);
    let statement = format!(
        "BACKUP DOMAIN {backup_domain} TO '{}' TIMEOUT 1m;",
        destination.display()
    );
    let backup = AbortOnDropHandle::new(spawn(async move { client.execute(statement).await }));
    timeout(
        READY,
        pauses.wait_for_backup_cut_pause(&backup_domain, BackupCutBoundary::SectionOpening),
    )
    .await
    .map_err(|_| io::Error::other("the owner was never asked to serve its staged section"))?;
    trace.record(
        "observer",
        "the remote section owner is holding the backup opening",
    );
    request(&faults, Fault::Crash(host_name(&owner)?)).await?;
    let outcome = timeout(Duration::from_secs(30), backup)
        .await
        .map_err(|_| io::Error::other("the backup kept waiting after its section owner left"))?
        .map_err(io::Error::other)?
        .map_err(|report| io::Error::other(report.into_error()))?;
    assert!(
        !outcome.succeeded(),
        "the backup lost the owner of a required section"
    );
    assert!(
        outcome
            .message
            .contains("captured state section could not be read or staged"),
        "{}",
        outcome.message
    );
    assert!(
        !destination.exists(),
        "a refused backup does not publish a partial archive"
    );
    trace.record(
        "observer",
        "the owner left and the backup answered without an archive",
    );
    Ok(())
}

async fn clock_write_fault_plan(
    trace: SemanticTrace,
    sessions: [&Client; 3],
    faults: &mpsc::Sender<FaultRequest>,
    pauses: &ConfiguredFaultInjection,
    leader: ClusterNodeName,
) -> io::Result<()> {
    // Storage work completes asynchronously. Sample each phase at a fixed simulated instant
    // after checking the actual outcomes and their deadlines.
    let timeline = Instant::now();
    let domain = DomainName::parse("clock_recovery").assured("the fixture domain name is valid");
    let leader_host = host_name(&leader)?;
    let survivor = NODES
        .into_iter()
        .zip(sessions)
        .find_map(|(host, client)| (host != leader_host).then_some(client))
        .assured("two sessions reach other voters");
    let followers = NODES
        .into_iter()
        .filter(|host| *host != leader_host)
        .map(|host| host.parse().assured("the fixture node name is valid"))
        .collect::<Vec<ClusterNodeName>>();
    let client = sessions[0];
    command(
        client,
        "CREATE PACED DOMAIN clock_recovery WITH PERIOD 100ms SKEW 10ms;",
    )
    .await?;
    client.set_domain(Some(domain.clone())).await;
    command(client, "START AT '2026-01-01T00:00:00Z' TIME RATE 1.0;").await?;
    let starting_lease = pauses
        .wait_for_clock_write_lease(&leader)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;

    let proposal = pauses.probe_clock_authority_proposals(&leader);
    pauses
        .assign_clock_to_departed_node(&leader, domain.clone())
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    timeout(READY, proposal.wait_until_first_proposal())
        .await
        .map_err(|_| io::Error::other("the initial leader never proposed the clock move"))?;
    // A follower that hears nothing from its leader runs a pre-vote each time its election timeout
    // passes. After the repair, the cut-off leader, whose lease has lapsed, grants the first such
    // pre-vote that reaches it, and that follower wins the next term, unless the leader's first
    // append reached the follower before. Only the schedule decides that race, so this phase keeps
    // the followers from campaigning and the second phase lets them elect.
    for follower in &followers {
        pauses.withhold_consensus_elections(follower);
    }
    for host in NODES {
        request(faults, Fault::Partition(host)).await?;
    }
    wait_for_clock_lease_to_lapse(pauses, &leader).await?;
    proposal.release_first_proposal();
    timeout(READY, proposal.wait_until_lease_refusal())
        .await
        .map_err(|_| io::Error::other("Raft did not refuse the isolated leader's clock move"))?;
    // Leave no route to a quorum for four intervals of the removed 200ms retry.
    let isolated = Duration::from_millis(800);
    sleep(isolated).await;
    reach_clock_checkpoint(timeline + Duration::from_secs(6), "isolated leader").await?;
    if proposal.attempts() != 1 {
        return Err(io::Error::other(format!(
            "the isolated leader proposed {} times before a voter replied",
            proposal.attempts()
        )));
    }
    trace.record(
        "observer",
        "the isolated leader refused exactly one clock move while its followers could not campaign",
    );

    request(faults, Fault::Repair(leader_host)).await?;
    let renewed = timeout(READY, pauses.wait_for_clock_write_lease(&leader))
        .await
        .map_err(|_| io::Error::other("the repaired leader never confirmed its lease"))?
        .map_err(|report| io::Error::other(report.into_error()))?;
    let confirmed_at = Instant::now();
    if renewed.tenure() != starting_lease.tenure() {
        return Err(io::Error::other("repair changed the leader's term"));
    }
    timeout(
        Duration::from_secs(2),
        pauses.wait_for_live_clock_owner(&leader, &domain),
    )
    .await
    .map_err(|_| {
        io::Error::other("the same leader failed to commit the clock move after repair")
    })?;
    if proposal.attempts() != 2 {
        return Err(io::Error::other(
            "the recovered leader did not propose the move exactly once",
        ));
    }
    eprintln!(
        "same-term clock move observed {:?} after the renewed lease",
        confirmed_at.elapsed()
    );
    reach_clock_checkpoint(timeline + Duration::from_secs(11), "repaired leader").await?;
    trace.record(
        "observer",
        "the same leader committed the clock move after renewing its lease",
    );

    for follower in &followers {
        pauses.allow_consensus_elections(follower);
    }
    trace.record("observer", "the followers' elections are restored");
    check_clock_move_after_leader_changes(survivor, faults, pauses, &leader, &domain).await?;
    reach_clock_checkpoint(timeline + Duration::from_secs(25), "replacement leader").await?;
    trace.record(
        "observer",
        "a different leader committed the second clock move",
    );
    Ok(())
}

/// How soon after the event that lets it through the receiver's first tick must arrive. A kept
/// attachment the event lost would leave the receiver without ticks until a committed change
/// replaced its request, which none of the plans makes.
const FIRST_TICK_BOUND: Duration = Duration::from_secs(10);

/// Starts a paced domain while the node that is to produce its ticks is held before it installs
/// the clock, so the other nodes install the clock first and their attachments find the authority
/// behind. A receiver's session follows the clock; after `fault`, the receiver's first tick must
/// follow the event that lets it through within [`FIRST_TICK_BOUND`].
async fn clock_attachment_plan(
    trace: SemanticTrace,
    sessions: [&Client; 3],
    faults: &mpsc::Sender<FaultRequest>,
    pauses: &ConfiguredFaultInjection,
    leader: ClusterNodeName,
    fault: AttachmentFault,
) -> io::Result<()> {
    const CLOCK: &str = "registered_clock";
    let domain = DomainName::parse(CLOCK).assured("the fixture domain name is valid");
    pauses.hold_domain_clock_authority_installation(CLOCK);
    let client = sessions[0];
    command(
        client,
        "CREATE PACED DOMAIN registered_clock WITH PERIOD 100ms SKEW 10ms;",
    )
    .await?;
    client.set_domain(Some(domain.clone())).await;
    command(client, "START AT '2026-01-01T00:00:00Z' TIME RATE 1.0;").await?;
    let authority = timeout(
        READY,
        pauses.wait_for_domain_clock_authority_installation_hold(CLOCK),
    )
    .await
    .map_err(|_| io::Error::other("the clock authority never reached its installation"))?;
    let authority_host = host_name(&authority)?;
    let (receiver_host, receiver) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(host, _)| *host != authority_host)
        .assured("two of three nodes receive the authority's ticks");
    receiver
        .attach_domain_clock(domain.clone())
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    // The receiver's node asks the held authority once it installed the clock, as its session's
    // attachment waits for; a simulated second lets that request arrive.
    sleep(Duration::from_secs(1)).await;
    trace.record(
        "observer",
        format!("{receiver_host} follows a clock {authority_host} has not installed"),
    );
    // A restarted receiver's node is served by a new session; the others keep this one.
    let mut restarted = None;
    let released = match fault {
        AttachmentFault::LinkBreak => {
            request(faults, Fault::Sever(authority_host, receiver_host)).await?;
            pauses.release_domain_clock_authority_installation(CLOCK);
            sleep(Duration::from_secs(1)).await;
            request(faults, Fault::Mend(authority_host, receiver_host)).await?;
            Instant::now()
        }
        AttachmentFault::Reassignment => {
            pauses
                .assign_clock_to_departed_node(&leader, domain.clone())
                .await
                .map_err(|report| io::Error::other(report.into_error()))?;
            timeout(READY, pauses.wait_for_live_clock_owner(&leader, &domain))
                .await
                .map_err(|_| {
                    io::Error::other("the leader never moved the clock to a live owner")
                })?;
            pauses.release_domain_clock_authority_installation(CLOCK);
            Instant::now()
        }
        AttachmentFault::ReceiverRestart => {
            // The preceding run stops with its files, as the other restart plans stop a node, so
            // the new run opens them.
            request(faults, Fault::Crash(receiver_host)).await?;
            request(faults, Fault::Restart(receiver_host)).await?;
            let session = ready(receiver_host).await?;
            session.set_domain(Some(domain.clone())).await;
            session
                .attach_domain_clock(domain.clone())
                .await
                .map_err(|report| io::Error::other(report.into_error()))?;
            // The new run asks the held authority once it installed the clock again; a simulated
            // second lets that request replace its predecessor's.
            sleep(Duration::from_secs(1)).await;
            restarted = Some(session);
            pauses.release_domain_clock_authority_installation(CLOCK);
            Instant::now()
        }
    };
    let watcher = match &restarted {
        Some(session) => session,
        None => receiver,
    };
    timeout(FIRST_TICK_BOUND, async {
        loop {
            match watcher.next_domain_clock_event().await {
                Ok(DomainClockEvent::Ticked(_)) => return Ok(()),
                Ok(_) => {}
                Err(report) => return Err(io::Error::other(report.into_error())),
            }
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "{receiver_host} received no tick within {FIRST_TICK_BOUND:?} of the release"
        ))
    })??;
    eprintln!(
        "{receiver_host}'s first tick followed the release after {:?}",
        released.elapsed()
    );
    trace.record(
        "observer",
        format!("{receiver_host} received its first tick after the release"),
    );
    Ok(())
}

async fn check_clock_move_after_leader_changes(
    survivor: &Client,
    faults: &mpsc::Sender<FaultRequest>,
    pauses: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
    domain: &DomainName,
) -> io::Result<()> {
    for host in NODES {
        request(faults, Fault::Repair(host)).await?;
    }
    let lost_proposal = pauses.probe_clock_authority_proposals(leader);
    pauses
        .assign_clock_to_departed_node(leader, domain.clone())
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    timeout(READY, lost_proposal.wait_until_first_proposal())
        .await
        .map_err(|_| io::Error::other("the initial leader never proposed the second clock move"))?;
    request(faults, Fault::Partition(host_name(leader)?)).await?;
    wait_for_clock_lease_to_lapse(pauses, leader).await?;
    lost_proposal.release_first_proposal();
    timeout(READY, lost_proposal.wait_until_lease_refusal())
        .await
        .map_err(|_| io::Error::other("Raft did not refuse the former leader's second move"))?;
    let new_leader = observe_leader(survivor, Some(leader)).await?;
    timeout(READY, pauses.wait_for_live_clock_owner(&new_leader, domain))
        .await
        .map_err(|_| io::Error::other("the next leader never committed a live clock owner"))?;
    if lost_proposal.attempts() != 1 {
        return Err(io::Error::other(
            "the isolated former leader attempted the second move again",
        ));
    }
    eprintln!("new leader {new_leader} committed the second clock move");
    Ok(())
}

async fn reach_clock_checkpoint(at: Instant, phase: &str) -> io::Result<()> {
    if Instant::now() > at {
        return Err(io::Error::other(format!(
            "the {phase} phase did not finish before its observation time"
        )));
    }
    sleep_until(at).await;
    Ok(())
}

async fn wait_for_clock_lease_to_lapse(
    pauses: &ConfiguredFaultInjection,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    timeout(READY, async {
        while pauses.current_clock_write_lease(leader).is_some() {
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the cut-off leader never lost its writable lease"))
}

async fn admission_fault_plan(
    trace: SemanticTrace,
    faults: mpsc::Sender<FaultRequest>,
    controls: ConfiguredFaultInjection,
    launch_newcomer: StdArc<Notify>,
    fault: AdmissionFault,
) -> io::Result<()> {
    let first = ready(NODES[0]).await?;
    wait_for_voters(&first, &NODES[..2]).await?;
    let leader = observe_leader(&first, None).await?;
    if leader.as_str() != NODES[0] {
        return Err(io::Error::other(
            "the bootstrap node should still be leader",
        ));
    }
    let observer = controls.consensus_observer(&leader);
    let mut events = observer.subscribe_events();
    request(&faults, Fault::Sever(NODES[0], NODES[2])).await?;
    launch_newcomer.notify_one();
    let expected = match fault {
        AdmissionFault::LearnerTimeout => "raft membership wait timed out",
        AdmissionFault::LeaderChange => "raft add learner",
    };
    timeout(READY, async {
        loop {
            let event = events.recv().await.map_err(io::Error::other)?;
            if event.starts_with(expected) && event.contains("learner 'node-3'") {
                return Ok::<_, io::Error>(());
            }
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "the old leader never reported {expected} for the newcomer"
        ))
    })??;
    trace.record("observer", expected);

    match fault {
        AdmissionFault::LearnerTimeout => request(&faults, Fault::Mend(NODES[0], NODES[2])).await?,
        AdmissionFault::LeaderChange => {
            admission_leadership_change(&trace, &faults, &controls, leader).await?
        }
    }
    let newcomer = ready(NODES[2]).await?;
    wait_for_voters(&newcomer, &NODES).await?;
    trace.record(
        "observer",
        "the repaired link let the newcomer become a voter",
    );
    Ok(())
}

async fn admission_leadership_change(
    trace: &SemanticTrace,
    faults: &mpsc::Sender<FaultRequest>,
    controls: &ConfiguredFaultInjection,
    leader: ClusterNodeName,
) -> io::Result<()> {
    let successor: ClusterNodeName = NODES[1].parse().assured("the second voter is named");
    let newcomer = NODES[2].parse().assured("the simulated newcomer is named");
    let original = controls
        .gossiped_admission_verdicts(&leader, &leader)
        .await
        .ok_or_else(|| io::Error::other("the original leader has no published verdicts"))?;
    controls.request_leadership_transfer(leader.clone(), successor.clone());
    timeout(READY, async {
        loop {
            let old = controls.gossiped_admission_verdicts(&leader, &leader).await;
            let new = controls
                .gossiped_admission_verdicts(&successor, &successor)
                .await;
            if old.is_none()
                && new.is_some_and(|verdicts| verdicts.leader_term() > original.leader_term())
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other("leadership changed without replacing its verdict publication")
    })?;
    trace.record(
        "observer",
        "the old leader withdrew its verdicts and the successor published its own",
    );

    request(faults, Fault::Sever(NODES[1], NODES[2])).await?;
    request(faults, Fault::Mend(NODES[0], NODES[2])).await?;
    request(faults, Fault::Mend(NODES[1], NODES[2])).await?;
    timeout(READY, async {
        loop {
            let received = controls
                .gossiped_admission_verdicts(&newcomer, &successor)
                .await;
            if received.is_some_and(|verdicts| {
                verdicts.leader_term() > original.leader_term()
                    && verdicts.verdicts().iter().any(|(run, verdict)| {
                        run.node_id() == &newcomer && *verdict == AdmissionVerdict::Accepted
                    })
            }) {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the newcomer did not receive its verdict from the successor"))?;
    trace.record(
        "observer",
        "the newcomer received the successor's verdict after the link recovered",
    );
    Ok(())
}

async fn placement_fault_plan(
    trace: SemanticTrace,
    faults: mpsc::Sender<FaultRequest>,
    controls: ConfiguredFaultInjection,
    leader: ClusterNodeName,
) -> io::Result<()> {
    let joiner = NODES[2].parse().assured("the simulated joiner is named");
    if leader == joiner {
        return Err(io::Error::other("the held joiner unexpectedly leads"));
    }
    let leader_observer = controls.consensus_observer(&leader);
    request(&faults, Fault::Partition(NODES[2])).await?;
    controls.release_node_record_announcement(&joiner);
    sleep(Duration::from_secs(2)).await;
    if leader_observer.node_record(&joiner).is_some() {
        return Err(io::Error::other("the isolated joiner committed its record"));
    }
    trace.record("observer", "the isolated joiner has no committed record");
    let leader_probe = controls.consensus_probe_for_simulation(&leader);
    leader_probe.hold_admission_reply_to(joiner.clone());
    controls.refuse_runtime_installations_on(joiner.clone(), NonZeroUsize::MIN);
    request(&faults, Fault::Repair(NODES[2])).await?;
    let observer = controls.consensus_observer(&joiner);
    timeout(
        Duration::from_secs(10),
        leader_probe.wait_for_held_admission_reply(),
    )
    .await
    .map_err(|_| io::Error::other("the healed joiner did not request its strict read"))?;
    if observer.node_record(&joiner).is_none() {
        return Err(io::Error::other(
            "the joiner requested a read without a committed record",
        ));
    }
    request(&faults, Fault::Partition(NODES[2])).await?;
    leader_probe.release_admission_reply();
    sleep(Duration::from_secs(3)).await;
    if controls.runtime_installation_refusals_delivered(&joiner) {
        return Err(io::Error::other(
            "the partitioned joiner received the held read",
        ));
    }
    request(&faults, Fault::Repair(NODES[2])).await?;
    timeout(Duration::from_secs(10), async {
        while !controls.runtime_installation_refusals_delivered(&joiner) {
            consume_budget().await;
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the healed joiner did not reach runtime installation"))?;
    trace.record(
        "observer",
        "the repaired link carried the run's record and strict read",
    );

    let leader = placement_loss_leader(&observer, &leader, &controls).await?;
    let leader_observer = controls.consensus_observer(&leader);
    trace.record(
        "observer",
        format!("{leader} leads the repaired cluster before the health fault"),
    );
    let successor = NODES
        .into_iter()
        .find(|name| *name != NODES[2] && *name != leader.as_str())
        .assured("there is a second established voter");
    let successor = successor.parse().assured("the surviving voter is named");
    controls.fail_health_responses_between(leader.clone(), joiner.clone());
    wait_for_simulated_loss(&leader_observer, &joiner, true, READY).await?;
    trace.record(
        "observer",
        format!("{leader} recorded the loss of {joiner}"),
    );
    let observer = controls.consensus_observer(&successor);
    wait_for_simulated_loss(&observer, &joiner, true, READY).await?;
    trace.record(
        "observer",
        format!("{successor} also applied the loss of {joiner}"),
    );
    controls.hold_health_round(successor.clone());
    timeout(
        Duration::from_secs(5),
        controls.wait_for_held_health_round(&successor),
    )
    .await
    .map_err(|_| io::Error::other("the successor did not pause its health rounds"))?;
    trace.record(
        "observer",
        format!("{successor} held its next health round before the transfer"),
    );
    controls.request_leadership_transfer(leader, successor.clone());
    wait_for_simulated_loss(&observer, &joiner, false, Duration::from_secs(5)).await?;
    trace.record(
        "observer",
        "the new leader withdrew the loss using its previous probe",
    );
    controls.release_health_round(&successor);
    Ok(())
}

/// Finds the leader after both network cuts. If the repaired joiner won an election, hands
/// leadership back to an established voter so the test can fault just that leader's probes
/// of the joiner and leave the other voter's probes intact.
async fn placement_loss_leader(
    joiner: &nervix_consensus::Observer,
    initial_leader: &ClusterNodeName,
    controls: &ConfiguredFaultInjection,
) -> io::Result<ClusterNodeName> {
    let node = joiner.local_node_id();
    let mut topology = joiner.subscribe_topology();
    timeout(READY, async {
        loop {
            let tenure = topology.leader_tenure();
            if let Some(tenure) = &tenure {
                if tenure.leader_id() != node {
                    return Ok(tenure.leader_id().clone());
                }
                controls.request_leadership_transfer(node.clone(), initial_leader.clone());
            }
            if !topology.changed_tenure(tenure.as_ref()).await {
                return Err(io::Error::other(
                    "consensus stopped before the health fault",
                ));
            }
        }
    })
    .await
    .map_err(|_| io::Error::other("no established voter led the repaired cluster"))?
}

/// The Raft heartbeat and runtime-state retry interval of the barrier checks: longer than a
/// barrier's deadline, so neither paces a barrier that completes within `BARRIER_BOUND`.
const BARRIER_PACE: Duration = Duration::from_secs(60);

/// How soon after the event that completes it a barrier's relay creation must answer: far below
/// `BARRIER_PACE`, so only a barrier that is told about the event meets it.
const BARRIER_BOUND: Duration = Duration::from_secs(5);

/// The relay creation each barrier case runs, applied on every node behind their barriers.
fn relay_creation(relay: &str) -> String {
    format!("CREATE RELAY {relay} SCHEMA progress_event UNPARAMETRIZED;")
}

/// Starts creating `relay` through `session` and returns the creation's task.
fn begin_relay_creation(session: &Client, relay: &str) -> AbortOnDropHandle<io::Result<()>> {
    let session = session.clone();
    let statement = relay_creation(relay);
    AbortOnDropHandle::new(spawn(async move {
        command(&session, &statement).await?;
        Ok(())
    }))
}

/// Waits for `creating` to answer within `BARRIER_BOUND` of `completed_by`, the instant of the
/// event that lets its barriers complete.
async fn creation_completes_after(
    creating: AbortOnDropHandle<io::Result<()>>,
    relay: &str,
    completed_by: Instant,
) -> io::Result<Duration> {
    let deadline = completed_by
        .checked_add(BARRIER_BOUND)
        .assured("the bound after a simulated instant is representable");
    let answered = nervix_primitives::time::timeout_at(deadline, creating)
        .await
        .map_err(|_| {
            io::Error::other(format!(
                "creating {relay} did not complete within {BARRIER_BOUND:?} of the event that \
                 completes its barriers"
            ))
        })?;
    answered.map_err(io::Error::other)??;
    Ok(completed_by.elapsed())
}

/// Holds `node`'s progress reports and revision replies, so no barrier learns its progress until
/// one of them is released, and waits until both are held.
async fn hold_progress(
    controls: &ConfiguredFaultInjection,
    node: &ClusterNodeName,
) -> io::Result<()> {
    timeout(READY, async {
        controls
            .wait_for_application_progress_report_pause(node)
            .await;
        controls
            .wait_for_application_revision_response_pause(node)
            .await;
    })
    .await
    .map_err(|_| io::Error::other(format!("{node} never held a report and a revision reply")))
}

async fn wait_for_link_break(
    controls: &ConfiguredFaultInjection,
    receiver: &ClusterNodeName,
) -> io::Result<()> {
    timeout(READY, async {
        while !controls.link_broke_under(receiver, LinkBreakRequest::ApplicationProgressReport) {
            consume_budget().await;
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("no report broke its link to {receiver}")))
}

async fn barrier_fault_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: mpsc::Sender<FaultRequest>,
    controls: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    fault: BarrierFault,
) -> io::Result<()> {
    let leader_host = host_name(&leader)?;
    let mut followers = NODES.into_iter().filter(|name| *name != leader_host);
    let follower_host = followers.next().assured("three nodes leave two followers");
    let peer_host = followers.next().assured("three nodes leave two followers");
    let follower: ClusterNodeName = follower_host.parse().assured("the follower is named");
    let peer: ClusterNodeName = peer_host.parse().assured("the peer is named");
    let mut by_host = BTreeMap::new();
    for (name, session) in NODES.into_iter().zip(sessions) {
        by_host.insert(name, session);
    }
    let leader_session = *by_host
        .get(leader_host)
        .assured("the fixture opened one client session on every host");
    let follower_session = *by_host
        .get(follower_host)
        .assured("the fixture opened one client session on every host");
    command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for session in sessions {
        session.set_domain(Some(domain())).await;
    }
    command(leader_session, "CREATE SCHEMA progress_event ( id I64 );").await?;
    command(leader_session, "START;").await?;
    trace.record(
        "observer",
        format!("leader {leader}, follower {follower}, peer {peer}"),
    );

    match fault {
        BarrierFault::LostLinks => {
            // The follower's view exchange is held by the leader while the peer's progress is
            // held. Its link to the leader breaks under its own report, which ends the held
            // exchange with it, and the released peer's reports then complete the barriers
            // through the exchange sent again once the link returns.
            controls.pause_application_progress_reports_from(peer.clone());
            controls.pause_application_revision_responses_from(peer.clone());
            controls.pause_application_progress_reports_from(follower.clone());
            let creating = begin_relay_creation(follower_session, "lost_view_events");
            hold_progress(&controls, &peer).await?;
            timeout(
                READY,
                controls.wait_for_application_progress_report_pause(&follower),
            )
            .await
            .map_err(|_| io::Error::other("the follower never held its report"))?;
            controls
                .break_link_under_next(leader.clone(), LinkBreakRequest::ApplicationProgressReport);
            controls.release_application_progress_reports_from(&follower);
            wait_for_link_break(&controls, &leader).await?;
            trace.record(
                "observer",
                "the follower's link broke with its view exchange held",
            );
            let released = Instant::now();
            controls.release_application_progress_reports_from(&peer);
            let took = creation_completes_after(creating, "lost_view_events", released).await?;
            controls.release_application_revision_responses_from(&peer);
            trace.record(
                "observer",
                format!("the view sent again after the link returned completed it in {took:?}"),
            );

            // The follower cannot reach the peer, whose record it would follow, but the leader
            // can: the peer's reports reach the follower through the leader's view.
            request(&faults, Fault::Sever(follower_host, peer_host)).await?;
            let started = Instant::now();
            let creating = begin_relay_creation(follower_session, "cut_off_events");
            let took = creation_completes_after(creating, "cut_off_events", started).await?;
            request(&faults, Fault::Mend(follower_host, peer_host)).await?;
            trace.record(
                "observer",
                format!(
                    "the follower cut off from the peer completed through the leader's view in \
                     {took:?}"
                ),
            );

            // Only the peer's report can tell the barriers its progress. Its link to the leader
            // breaks under it, and the report owed is sent again once the link returns.
            controls.pause_application_progress_reports_from(peer.clone());
            controls.pause_application_revision_responses_from(peer.clone());
            controls.pause_application_progress_reports_from(follower.clone());
            let creating = begin_relay_creation(leader_session, "owed_report_events");
            hold_progress(&controls, &peer).await?;
            timeout(
                READY,
                controls.wait_for_application_progress_report_pause(&follower),
            )
            .await
            .map_err(|_| io::Error::other("the follower never held its report"))?;
            controls
                .break_link_under_next(leader.clone(), LinkBreakRequest::ApplicationProgressReport);
            controls.release_application_progress_reports_from(&peer);
            wait_for_link_break(&controls, &leader).await?;
            let released = Instant::now();
            controls.release_application_progress_reports_from(&follower);
            let took = creation_completes_after(creating, "owed_report_events", released).await?;
            controls.release_application_revision_responses_from(&peer);
            trace.record(
                "observer",
                format!("the report owed after its link broke completed it in {took:?}"),
            );
        }
        BarrierFault::LeaderChange => {
            controls.pause_application_progress_reports_from(peer.clone());
            controls.pause_application_revision_responses_from(peer.clone());
            let creating = begin_relay_creation(follower_session, "leader_change_events");
            hold_progress(&controls, &peer).await?;
            controls.request_leadership_transfer(leader.clone(), follower.clone());
            let observer = controls.consensus_observer(&peer);
            timeout(READY, async {
                loop {
                    consume_budget().await;
                    if let Some(tenure) = observer.current_leader_tenure()
                        && tenure.leader_id() == &follower
                    {
                        return;
                    }
                    sleep(POLL).await;
                }
            })
            .await
            .map_err(|_| io::Error::other("leadership never moved to the follower"))?;
            trace.record(
                "observer",
                format!("leadership moved to {follower} while barriers wait"),
            );
            let released = Instant::now();
            controls.release_application_progress_reports_from(&peer);
            let took = creation_completes_after(creating, "leader_change_events", released).await?;
            controls.release_application_revision_responses_from(&peer);
            trace.record(
                "observer",
                format!("the barriers moved to the new leader's view and completed in {took:?}"),
            );
        }
        BarrierFault::Retirement => {
            request(&faults, Fault::Partition(peer_host)).await?;
            let creating = begin_relay_creation(follower_session, "retired_peer_events");
            sleep(BARRIER_BOUND).await;
            if creating.is_finished() {
                return Err(io::Error::other(
                    "the creation completed while the leader still held the peer live",
                ));
            }
            wait_for_node_lost(leader_session, peer_host).await?;
            let retired = Instant::now();
            let took = creation_completes_after(creating, "retired_peer_events", retired).await?;
            trace.record(
                "observer",
                format!("the barriers stopped waiting for the retired peer within {took:?}"),
            );
            request(&faults, Fault::Repair(peer_host)).await?;
            wait_for_node_live(leader_session, peer_host).await?;
            trace.record("observer", "the retired peer returned");
        }
    }
    Ok(())
}

/// The creation of a VHOST without TLS: every node's HTTPS listener installs the revision that
/// changes the VHOSTs, and the creation confirms each installation before it answers.
fn vhost_creation(vhost: &str, host: &str) -> String {
    format!("CREATE VHOST {vhost} {host}.example.com;")
}

/// Starts `statement` through `session` and returns its task.
fn begin_command(session: &Client, statement: String) -> AbortOnDropHandle<io::Result<()>> {
    let session = session.clone();
    AbortOnDropHandle::new(spawn(async move {
        command(&session, &statement).await?;
        Ok(())
    }))
}

/// Restarts `host` with its next runtime preparation held, so its new run has installed its
/// listener's certificates but recorded nothing yet, and waits until that run holds the pause and
/// `observer` serves it live.
async fn restart_holding_preparation(
    faults: &mpsc::Sender<FaultRequest>,
    controls: &ConfiguredFaultInjection,
    observer: &Client,
    host: &'static str,
    node: &ClusterNodeName,
) -> io::Result<()> {
    request(faults, Fault::Crash(host)).await?;
    controls.pause_runtime_preparation_on(node.clone());
    request(faults, Fault::Restart(host)).await?;
    timeout(READY, controls.wait_for_runtime_preparation_pause(node))
        .await
        .map_err(|_| io::Error::other(format!("{node}'s new run never held its preparation")))?;
    wait_for_node_live(observer, host).await
}

/// The entries after which a node seals a snapshot, and how many covered entries it keeps, in the
/// snapshot catch-up of a returning node: few enough that the changes it misses purge its log.
const REGISTRY_SNAPSHOT_ENTRIES: u64 = 8;
const REGISTRY_RETAINED_ENTRIES: u64 = 2;
/// How long a read through the partitioned returning node has to answer a graph definition, which
/// it must not do before it caught up.
const REGISTRY_HELD_READ: Duration = Duration::from_secs(20);

/// Labels the relay of each of the two registry domains with `step`, through `session`.
async fn label_registry_domains(session: &Client, step: &str) -> io::Result<()> {
    for (domain, relay) in [
        ("registry_orders", "order_events"),
        ("registry_billing", "billing_events"),
    ] {
        session
            .set_domain(Some(
                domain.parse().assured("the registry domain name is valid"),
            ))
            .await;
        command(
            session,
            &format!("SET LABELS ON RELAY {relay} {{ 'step' = '{step}' }};"),
        )
        .await?;
    }
    Ok(())
}

/// Whether `refusal` names the wait for the live cluster parameters a node is in before it can
/// serve a graph read: a node cut off from its peers learns them only from the cluster.
fn explains_wait(refusal: &io::Error) -> bool {
    let refusal = refusal.to_string();
    [
        "waiting for a live cluster parameter publication",
        "catching up with its live cluster parameter publication",
        "completing initialization with its live cluster parameters",
    ]
    .iter()
    .any(|wait| refusal.contains(wait))
}

/// Reads `relay` of `domain` through `session` until the node answers it, while it refuses the read
/// with the wait it is in, and answers the command's text.
async fn read_once_served(
    session: &Client,
    domain: &'static str,
    relay: &'static str,
) -> io::Result<String> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            match begin_read(session, domain, relay)
                .await
                .map_err(io::Error::other)?
            {
                Ok(answer) => return Ok(answer),
                Err(refusal) if explains_wait(&refusal) => sleep(POLL).await,
                Err(refusal) => return Err(refusal),
            }
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{relay} of {domain} was never read")))?
}

/// Reads `relay` of `domain` through `session`, and answers the command's text.
fn begin_read(
    session: &Client,
    domain: &'static str,
    relay: &'static str,
) -> AbortOnDropHandle<io::Result<String>> {
    let session = session.clone();
    AbortOnDropHandle::new(spawn(async move {
        session
            .set_domain(Some(
                domain.parse().assured("the registry domain name is valid"),
            ))
            .await;
        let outcome = command(&session, &format!("SHOW CREATE RELAY {relay};")).await?;
        Ok(outcome.message)
    }))
}

async fn password_rotation_plan(
    trace: SemanticTrace,
    faults: mpsc::Sender<FaultRequest>,
    controls: ConfiguredFaultInjection,
    leader: ClusterNodeName,
) -> io::Result<()> {
    use futures_util::FutureExt as _;

    let leader_host = host_name(&leader)?;
    let mut followers = NODES.into_iter().filter(|host| *host != leader_host);
    let isolated_host = followers.next().assured("three voters leave two followers");
    let majority_host = followers
        .next()
        .assured("the other follower stays on the majority side");
    let isolated_name = isolated_host
        .parse()
        .assured("the fixture names its follower");
    let majority_name = majority_host
        .parse()
        .assured("the fixture names its remaining voter");
    let administrator = ready(leader_host).await?;
    command(
        &administrator,
        "CREATE USER operator WITH PASSWORD 'password-before-change';",
    )
    .await?;
    let origin = format!("http://{isolated_host}:{SESSION_PORT}");
    let sign_in =
        || ConnectOptions::default().with_basic_auth("operator", "password-before-change");
    let held = Client::connect_with_options(&origin, None, sign_in())
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let isolated = controls.consensus_observer(&isolated_name);
    let cutoff = isolated.raft_log_retention().last_log_index;
    request(&faults, Fault::Partition(isolated_host)).await?;
    command(
        &administrator,
        "ALTER USER operator SET PASSWORD 'password-between-changes';",
    )
    .await?;
    controls.request_leadership_transfer(leader.clone(), majority_name);
    let successor = observe_leader(&administrator, Some(&leader)).await?;
    command(
        &administrator,
        "ALTER USER operator SET PASSWORD 'password-before-change';",
    )
    .await?;
    trace.record(
        "observer",
        "the quorum changed the credential twice while the follower stayed isolated",
    );

    let retention = controls.consensus_observer(&successor);
    timeout(READY, async {
        let mut round = 0_u64;
        while retention.raft_log_retention().purged_index <= cutoff {
            consume_budget().await;
            round = round
                .checked_add(1)
                .assured("the test runs within its simulation budget");
            command(
                &administrator,
                &format!("SET LABELS ON USER operator {{ 'note' = 'round-{round}' }};"),
            )
            .await?;
        }
        Ok::<(), io::Error>(())
    })
    .await
    .map_err(|_| {
        io::Error::other("the majority never compacted the isolated follower's missing log")
    })??;

    let mut ending = std::pin::pin!(async {
        loop {
            consume_budget().await;
            if let Err(report) = held.next_server_event().await {
                return report;
            }
        }
    });
    assert!(
        ending.as_mut().now_or_never().is_none(),
        "the isolated follower has applied neither password change"
    );
    request(&faults, Fault::Repair(isolated_host)).await?;
    let outcome = timeout(READY, ending).await.map_err(|_| {
        io::Error::other("the isolated follower never revoked the session it authenticated")
    })?;
    assert!(
        matches!(
            outcome.current_context(),
            ClientError::AuthenticationRevoked
        ),
        "{outcome:#}"
    );
    assert!(
        isolated.raft_log_retention().snapshot_index > cutoff,
        "the follower skipped the missing log and installed the snapshot"
    );

    let fresh = Client::connect_with_options(&origin, None, sign_in())
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    command(&fresh, "SHOW CLUSTER STATUS;").await?;
    trace.record(
        "observer",
        "the follower ended the earlier sign-in and accepted a fresh sign-in with the repeated \
         password",
    );
    Ok(())
}

async fn user_access_plan(
    trace: SemanticTrace,
    faults: mpsc::Sender<FaultRequest>,
    controls: ConfiguredFaultInjection,
    leader: ClusterNodeName,
) -> io::Result<()> {
    use futures_util::FutureExt as _;

    let leader_host = host_name(&leader)?;
    let mut followers = NODES.into_iter().filter(|host| *host != leader_host);
    let isolated_host = followers.next().assured("three voters leave two followers");
    let majority_host = followers
        .next()
        .assured("the other follower stays on the majority side");
    let isolated_name = isolated_host
        .parse()
        .assured("the fixture names its follower");
    let majority_name = majority_host
        .parse()
        .assured("the fixture names its remaining voter");
    let administrator = ready(leader_host).await?;
    command(
        &administrator,
        "CREATE USER sam WITH PASSWORD 'sam-turmoil-password' LABELS { 'team' = 'ops' };",
    )
    .await?;
    let origin = format!("http://{isolated_host}:{SESSION_PORT}");
    let sign_in = || ConnectOptions::default().with_basic_auth("sam", "sam-turmoil-password");
    let held = Client::connect_with_options(&origin, None, sign_in())
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let isolated = controls.consensus_observer(&isolated_name);
    let cutoff = isolated.raft_log_retention().last_log_index;
    request(&faults, Fault::Partition(isolated_host)).await?;
    command(&administrator, "ALTER USER sam DISABLE;").await?;
    controls.request_leadership_transfer(leader.clone(), majority_name);
    let successor = observe_leader(&administrator, Some(&leader)).await?;
    command(&administrator, "ALTER USER sam ENABLE;").await?;
    trace.record(
        "observer",
        "the quorum disabled and re-enabled sam across failover while the follower stayed isolated",
    );

    let retention = controls.consensus_observer(&successor);
    timeout(READY, async {
        let mut round = 0_u64;
        while retention.raft_log_retention().purged_index <= cutoff {
            consume_budget().await;
            round = round
                .checked_add(1)
                .assured("the test runs within its simulation budget");
            command(
                &administrator,
                &format!("SET LABELS ON USER sam {{ 'note' = 'round-{round}' }};"),
            )
            .await?;
        }
        Ok::<(), io::Error>(())
    })
    .await
    .map_err(|_| {
        io::Error::other("the majority never compacted the isolated follower's missing log")
    })??;

    let mut ending = std::pin::pin!(async {
        loop {
            consume_budget().await;
            if let Err(report) = held.next_server_event().await {
                return report;
            }
        }
    });
    assert!(
        ending.as_mut().now_or_never().is_none(),
        "the isolated follower has applied neither access change"
    );
    request(&faults, Fault::Repair(isolated_host)).await?;
    let outcome = timeout(READY, ending).await.map_err(|_| {
        io::Error::other("the isolated follower never revoked the suspended-and-restored session")
    })?;
    assert!(
        matches!(
            outcome.current_context(),
            ClientError::AuthenticationRevoked
        ),
        "{outcome:#}"
    );
    assert!(
        isolated.raft_log_retention().snapshot_index > cutoff,
        "the follower skipped the missing log and installed the snapshot"
    );

    let fresh = Client::connect_with_options(&origin, None, sign_in())
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    command(&fresh, "SHOW CLUSTER STATUS;").await?;
    command(&administrator, "ALTER USER sam DISABLE;").await?;
    let fresh_ending = std::pin::pin!(async {
        loop {
            consume_budget().await;
            if let Err(report) = fresh.next_server_event().await {
                return report;
            }
        }
    });
    let second_revocation = timeout(READY, fresh_ending).await.map_err(|_| {
        io::Error::other("disabling sam after healing did not revoke its fresh session")
    })?;
    assert!(
        matches!(
            second_revocation.current_context(),
            ClientError::AuthenticationRevoked
        ),
        "{second_revocation:#}"
    );
    let refused = Client::connect_with_options(&origin, None, sign_in()).await;
    assert!(
        refused.is_err(),
        "a disabled account cannot open a new session after healing"
    );
    trace.record(
        "observer",
        "the follower revoked the skipped suspension session, accepted fresh sign-in, and \
         enforced subsequent suspension",
    );
    Ok(())
}

async fn user_deletion_plan(
    trace: SemanticTrace,
    faults: mpsc::Sender<FaultRequest>,
    controls: ConfiguredFaultInjection,
    leader: ClusterNodeName,
) -> io::Result<()> {
    use futures_util::FutureExt as _;

    let leader_host = host_name(&leader)?;
    let mut followers = NODES.into_iter().filter(|host| *host != leader_host);
    let isolated_host = followers.next().assured("three voters leave two followers");
    let majority_host = followers
        .next()
        .assured("the other follower stays on the majority side");
    let isolated_name = isolated_host
        .parse()
        .assured("the fixture names its follower");
    let majority_name = majority_host
        .parse()
        .assured("the fixture names its remaining voter");
    let bootstrap_admin = ready(leader_host).await?;
    command(
        &bootstrap_admin,
        "CREATE USER admin WITH PASSWORD 'admin-turmoil-password';",
    )
    .await?;
    command(
        &bootstrap_admin,
        "CREATE USER sam WITH PASSWORD 'sam-turmoil-password' LABELS { 'team' = 'former' };",
    )
    .await?;
    let leader_origin = format!("http://{leader_host}:{SESSION_PORT}");
    let admin_sign_in =
        || ConnectOptions::default().with_basic_auth("admin", "admin-turmoil-password");
    let admin = Client::connect_with_options(&leader_origin, None, admin_sign_in())
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;

    let isolated_origin = format!("http://{isolated_host}:{SESSION_PORT}");
    let sam_sign_in = || ConnectOptions::default().with_basic_auth("sam", "sam-turmoil-password");
    let held_sam = Client::connect_with_options(&isolated_origin, None, sam_sign_in())
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let isolated = controls.consensus_observer(&isolated_name);
    let cutoff = isolated.raft_log_retention().last_log_index;

    request(&faults, Fault::Partition(isolated_host)).await?;
    command(&admin, "DELETE USER default;").await?;
    command(&admin, "DELETE USER sam;").await?;
    controls.request_leadership_transfer(leader.clone(), majority_name);
    let successor = observe_leader(&admin, Some(&leader)).await?;
    command(
        &admin,
        "CREATE USER sam WITH PASSWORD 'sam-turmoil-password' LABELS { 'team' = 'successor' };",
    )
    .await?;
    trace.record(
        "observer",
        "the quorum deleted default and sam, transferred leadership, and recreated sam while the \
         follower stayed isolated",
    );

    let retention = controls.consensus_observer(&successor);
    timeout(READY, async {
        let mut round = 0_u64;
        while retention.raft_log_retention().purged_index <= cutoff {
            consume_budget().await;
            round = round
                .checked_add(1)
                .assured("the test runs within its simulation budget");
            command(
                &admin,
                &format!("SET LABELS ON USER admin {{ 'note' = 'round-{round}' }};"),
            )
            .await?;
        }
        Ok::<(), io::Error>(())
    })
    .await
    .map_err(|_| {
        io::Error::other("the majority never compacted the isolated follower's missing log")
    })??;

    let mut ending = std::pin::pin!(async {
        loop {
            consume_budget().await;
            if let Err(report) = held_sam.next_server_event().await {
                return report;
            }
        }
    });
    assert!(
        ending.as_mut().now_or_never().is_none(),
        "the isolated follower has not applied the deletion yet"
    );

    request(&faults, Fault::Repair(isolated_host)).await?;
    let outcome = timeout(READY, ending).await.map_err(|_| {
        io::Error::other("the isolated follower never revoked the deleted-and-recreated session")
    })?;
    assert!(
        matches!(
            outcome.current_context(),
            ClientError::AuthenticationRevoked
        ),
        "{outcome:#}"
    );
    assert!(
        isolated.raft_log_retention().snapshot_index > cutoff,
        "the follower skipped the missing log and installed the snapshot"
    );

    let bootstrap_rejected = Client::connect_with_options(
        &isolated_origin,
        None,
        ConnectOptions::default().with_basic_auth("default", PASSWORD),
    )
    .await;
    assert!(
        bootstrap_rejected.is_err(),
        "the deleted initial bootstrap user must stay rejected on the returning follower"
    );

    let fresh_sam = Client::connect_with_options(&isolated_origin, None, sam_sign_in())
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    command(&fresh_sam, "SHOW CURRENT USER;").await?;

    command(&admin, "DELETE USER sam;").await?;
    let fresh_ending = std::pin::pin!(async {
        loop {
            consume_budget().await;
            if let Err(report) = fresh_sam.next_server_event().await {
                return report;
            }
        }
    });
    let second_revocation = timeout(READY, fresh_ending).await.map_err(|_| {
        io::Error::other("deleting recreated sam after healing did not revoke its fresh session")
    })?;
    assert!(
        matches!(
            second_revocation.current_context(),
            ClientError::AuthenticationRevoked
        ),
        "{second_revocation:#}"
    );
    let refused = Client::connect_with_options(&isolated_origin, None, sam_sign_in()).await;
    assert!(
        refused.is_err(),
        "a deleted account cannot open a new session after healing"
    );
    trace.record(
        "observer",
        "the follower revoked the former account's session across snapshot catch-up, rejected the \
         deleted bootstrap user, and enforced subsequent deletion of the replacement account",
    );
    Ok(())
}

async fn registry_admission_plan(
    trace: SemanticTrace,
    faults: mpsc::Sender<FaultRequest>,
    controls: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    fault: RegistryFault,
) -> io::Result<()> {
    let leader_host = host_name(&leader)?;
    let mut followers = NODES.into_iter().filter(|name| *name != leader_host);
    let returning_host = followers.next().assured("three nodes leave two followers");
    let other_host = followers.next().assured("three nodes leave two followers");
    let returning: ClusterNodeName = returning_host.parse().assured("the follower is named");
    let other: ClusterNodeName = other_host.parse().assured("the follower is named");
    // Changes go through the node that stays up and keeps a quorum with the leader, so none of
    // them depends on the node that crashes.
    let observer = &ready(other_host).await?;
    command(observer, "CREATE UNPACED DOMAIN registry_orders;").await?;
    command(observer, "CREATE UNPACED DOMAIN registry_billing;").await?;
    for (domain, schema, relay) in [
        ("registry_orders", "order_event", "order_events"),
        ("registry_billing", "billing_event", "billing_events"),
    ] {
        observer
            .set_domain(Some(
                domain.parse().assured("the registry domain name is valid"),
            ))
            .await;
        command(observer, &format!("CREATE SCHEMA {schema} ( value U32 );")).await?;
        command(
            observer,
            &format!(
                "CREATE RELAY {relay} SCHEMA {schema} UNPARAMETRIZED LABELS {{ 'step' = 'before' \
                 }};"
            ),
        )
        .await?;
    }
    let stopped_head = controls
        .consensus_observer(&returning)
        .raft_log_retention()
        .last_log_index;
    request(&faults, Fault::Crash(returning_host)).await?;
    trace.record("observer", format!("{returning} crashed"));
    label_registry_domains(observer, "after").await?;
    match fault {
        RegistryFault::LeaderChange => {
            controls.request_leadership_transfer(leader.clone(), other.clone());
            let leading = controls.consensus_observer(&other);
            timeout(READY, async {
                loop {
                    consume_budget().await;
                    if let Some(tenure) = leading.current_leader_tenure()
                        && tenure.leader_id() == &other
                    {
                        return;
                    }
                    sleep(POLL).await;
                }
            })
            .await
            .map_err(|_| io::Error::other("leadership never moved to the other follower"))?;
            trace.record("observer", format!("leadership moved to {other}"));
        }
        RegistryFault::SnapshotCatchUp => {
            let retention = controls.consensus_observer(&leader);
            timeout(READY, async {
                let mut round = 0_u64;
                loop {
                    consume_budget().await;
                    if retention.raft_log_retention().purged_index > stopped_head {
                        return Ok::<(), io::Error>(());
                    }
                    // Each round writes new labels, so each commits entries of its own.
                    round = round
                        .checked_add(1)
                        .assured("the bounded wait runs few rounds");
                    label_registry_domains(observer, &format!("filler-{round}")).await?;
                }
            })
            .await
            .map_err(|_| {
                io::Error::other("the leader never purged the log the follower needs")
            })??;
            trace.record(
                "observer",
                format!("the leader purged the log {returning} needs"),
            );
        }
    }
    request(&faults, Fault::Partition(returning_host)).await?;
    request(&faults, Fault::Restart(returning_host)).await?;
    let returning_session = ready(returning_host).await?;
    trace.record(
        "observer",
        format!("{returning} restarted behind a partition"),
    );
    // Cut off from both peers, the node has caught up with nothing, so a read through it answers no
    // graph definition: it is refused with the wait the node is in, or it waits.
    let orders = begin_read(&returning_session, "registry_orders", "order_events");
    sleep(REGISTRY_HELD_READ).await;
    let mut waiting_read = None;
    if orders.is_finished() {
        match orders.await.map_err(io::Error::other)? {
            Ok(answer) => {
                return Err(io::Error::other(format!(
                    "{returning} answered a graph read before it caught up with the cluster: \
                     {answer}"
                )));
            }
            Err(refusal) if explains_wait(&refusal) => {}
            Err(refusal) => {
                return Err(io::Error::other(format!(
                    "{returning} refused a graph read without naming the wait it is in: {refusal}"
                )));
            }
        }
    } else {
        waiting_read = Some(orders);
    }
    label_registry_domains(observer, "latest").await?;
    request(&faults, Fault::Repair(returning_host)).await?;
    trace.record("observer", format!("{returning}'s partition healed"));
    if let Some(orders) = waiting_read {
        let answered = timeout(READY, orders)
            .await
            .map_err(|_| io::Error::other("the waiting read never answered after the heal"))?
            .map_err(io::Error::other)??;
        if !answered.contains("'step' = 'latest'") {
            return Err(io::Error::other(format!(
                "{returning} answered the waiting read from another revision than the newest it \
                 caught up to: {answered}"
            )));
        }
    }
    // Once it serves reads again, it answers each domain from the newest revision.
    for (domain, relay) in [
        ("registry_orders", "order_events"),
        ("registry_billing", "billing_events"),
    ] {
        let answer = read_once_served(&returning_session, domain, relay).await?;
        if !answer.contains("'step' = 'latest'") {
            return Err(io::Error::other(format!(
                "{returning} answered {domain} from another revision than the newest it caught up \
                 to: {answer}"
            )));
        }
    }
    if fault == RegistryFault::SnapshotCatchUp {
        let installed = controls
            .consensus_observer(&returning)
            .raft_log_retention()
            .snapshot_index;
        if installed <= stopped_head {
            return Err(io::Error::other(format!(
                "{returning} caught up without installing a snapshot past its old log"
            )));
        }
    }
    trace.record(
        "observer",
        format!("{returning} answered both domains from the newest committed revision"),
    );
    Ok(())
}

async fn listener_fault_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: mpsc::Sender<FaultRequest>,
    controls: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    fault: ListenerFault,
) -> io::Result<()> {
    let leader_host = host_name(&leader)?;
    let mut followers = NODES.into_iter().filter(|name| *name != leader_host);
    let follower_host = followers.next().assured("three nodes leave two followers");
    let peer_host = followers.next().assured("three nodes leave two followers");
    let follower: ClusterNodeName = follower_host.parse().assured("the follower is named");
    let peer: ClusterNodeName = peer_host.parse().assured("the peer is named");
    let mut by_host = BTreeMap::new();
    for (name, session) in NODES.into_iter().zip(sessions) {
        by_host.insert(name, session);
    }
    let leader_session = *by_host
        .get(leader_host)
        .assured("the fixture opened one client session on every host");
    let follower_session = *by_host
        .get(follower_host)
        .assured("the fixture opened one client session on every host");
    command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for session in sessions {
        session.set_domain(Some(domain())).await;
    }
    trace.record(
        "observer",
        format!("leader {leader}, follower {follower}, peer {peer}"),
    );

    // A model change runs on the leader, whichever node its client reaches, so the creation, sent
    // through the follower, holds on the leader before its confirmation, once every node prepared
    // its revision. The peer then restarts, so its new run is live, has installed its listener's
    // certificates, and has recorded no installation the confirmation can read.
    controls.pause_https_listener_confirmation_on(leader.clone());
    let creating = begin_command(
        follower_session,
        vhost_creation("confirmed_edge", "confirmed"),
    );
    timeout(
        READY,
        controls.wait_for_https_listener_confirmation_pause(&leader),
    )
    .await
    .map_err(|_| io::Error::other("the creation never reached its listener confirmation"))?;
    restart_holding_preparation(&faults, &controls, leader_session, peer_host, &peer).await?;
    controls.release_https_listener_confirmation_pause(&leader);
    trace.record(
        "observer",
        format!("{leader}'s confirmation waits for {peer}'s new run"),
    );

    let (completed_by, event) = match fault {
        ListenerFault::LostLink => {
            // The peer's answers to the leader's record exchange are held, so only its report can
            // tell the confirmation that it installed. Its link to the leader breaks under that
            // report, and the report owed is sent again once the link returns.
            controls.pause_application_progress_reports_from(peer.clone());
            controls.pause_application_revision_responses_from(peer.clone());
            controls.release_runtime_preparation_pause(&peer);
            timeout(
                READY,
                controls.wait_for_application_progress_report_pause(&peer),
            )
            .await
            .map_err(|_| io::Error::other("the peer never held its report"))?;
            controls
                .break_link_under_next(leader.clone(), LinkBreakRequest::ApplicationProgressReport);
            controls.release_application_progress_reports_from(&peer);
            wait_for_link_break(&controls, &leader).await?;
            trace.record(
                "observer",
                format!("{peer}'s link to {leader} broke under its report"),
            );
            (Instant::now(), "the link broke under the peer's report")
        }
        ListenerFault::LeaderChange => {
            controls.request_leadership_transfer(leader.clone(), follower.clone());
            let observer = controls.consensus_observer(&peer);
            timeout(READY, async {
                loop {
                    consume_budget().await;
                    if let Some(tenure) = observer.current_leader_tenure()
                        && tenure.leader_id() == &follower
                    {
                        return;
                    }
                    sleep(POLL).await;
                }
            })
            .await
            .map_err(|_| io::Error::other("leadership never moved to the follower"))?;
            trace.record(
                "observer",
                format!("leadership moved to {follower} while {leader}'s confirmation waits"),
            );
            controls.release_runtime_preparation_pause(&peer);
            (Instant::now(), "the peer recorded its installation")
        }
        ListenerFault::Restart => {
            restart_holding_preparation(&faults, &controls, leader_session, peer_host, &peer)
                .await?;
            trace.record(
                "observer",
                format!("{peer} restarted again while the confirmation waits"),
            );
            if creating.is_finished() {
                return Err(io::Error::other(
                    "the creation completed before the peer's newest run installed",
                ));
            }
            controls.release_runtime_preparation_pause(&peer);
            (
                Instant::now(),
                "the peer's newest run recorded its installation",
            )
        }
    };
    let deadline = completed_by
        .checked_add(BARRIER_BOUND)
        .assured("the bound after a simulated instant is representable");
    let answered = nervix_primitives::time::timeout_at(deadline, creating)
        .await
        .map_err(|_| {
            io::Error::other(format!(
                "the VHOST creation was not confirmed within {BARRIER_BOUND:?} after {event}"
            ))
        })?;
    answered.map_err(io::Error::other)??;
    if fault == ListenerFault::LostLink {
        controls.release_application_revision_responses_from(&peer);
    }
    trace.record(
        "observer",
        format!(
            "the confirmation completed {:?} after {event}",
            completed_by.elapsed()
        ),
    );
    Ok(())
}

async fn wait_for_simulated_loss(
    observer: &nervix_consensus::Observer,
    node: &ClusterNodeName,
    lost: bool,
    budget: Duration,
) -> io::Result<()> {
    timeout(budget, async {
        loop {
            consume_budget().await;
            if observer.node_losses().contains_key(node) == lost {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        let expected = if lost {
            "recorded lost"
        } else {
            "recorded available"
        };
        io::Error::other(format!(
            "{} did not observe {node} {expected}. Leadership: {:?}. Recorded member: {:?}",
            observer.local_node_id(),
            observer.current_leader_tenure(),
            observer.recorded_members().get(node),
        ))
    })
}

async fn check_session_response_date(node: &str) -> io::Result<()> {
    let resolver = DnsResolver::simulated(DnsSettings::default());
    let addresses = resolver
        .resolve(node, SESSION_PORT, READY)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let address = addresses
        .into_iter()
        .next()
        .assured("the registered simulated node has one address");
    let stream = TcpStream::connect(address).await?;
    let (sender, connection) = h2::client::handshake(stream)
        .await
        .map_err(io::Error::other)?;
    let _connection = AbortOnDropHandle::new(spawn(connection));
    let mut sender = sender.ready().await.map_err(io::Error::other)?;
    let request = http::Request::get(format!("http://{node}:{SESSION_PORT}/"))
        .body(())
        .map_err(io::Error::other)?;
    let before = system_time();
    let (response, _) = sender
        .send_request(request, true)
        .map_err(io::Error::other)?;
    let response = response.await.map_err(io::Error::other)?;
    let date = response
        .headers()
        .get(http::header::DATE)
        .ok_or_else(|| io::Error::other("the session listener returned no Date header"))?;
    let date = date.to_str().map_err(io::Error::other)?;
    let observed = httpdate::parse_http_date(date).map_err(io::Error::other)?;
    // HTTP dates have one-second resolution, so the response can name any second in the exchange.
    let predates_request = before
        .duration_since(observed)
        .is_ok_and(|age| age >= Duration::from_secs(1));
    if predates_request || observed > system_time() {
        return Err(io::Error::other(format!(
            "the session listener returned {date} outside simulated request time"
        )));
    }
    Ok(())
}

/// The padding of each row, so that a delivery of one row takes two mebibytes.
const FORWARDED_PADDING_BYTES: usize = 2 * 1024 * 1024;
/// The rows each producer sends, collected into one relay batch by its ingestor.
const FORWARDED_ROWS: i64 = 10;

/// Two client emitters, each sending one row per delivery and keeping several attempts outstanding.
/// Each ingestor's route collects what its producer submits into one relay batch: an emitter that
/// waits for its application's ACK takes the next batch of its relay only once every message of the
/// one before is confirmed, and one submission carries no more than one session frame, so only a
/// relay batch of many submissions puts all these deliveries in flight together.
const FORWARDED_GRAPH: &str = "
    CREATE SCHEMA reading ( reading_id I64, padding STRING );
    CREATE RELAY east SCHEMA reading UNPARAMETRIZED;
    CREATE RELAY west SCHEMA reading UNPARAMETRIZED;
    CREATE CLIENT PRODUCER INGESTOR east_in FROM SCHEMA reading
        MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND
        TIMESTAMP NOW TO east INHERIT ALL UNPARAMETRIZED FLUSH EACH 5s MAX BATCH SIZE 24MiB;
    CREATE CLIENT PRODUCER INGESTOR west_in FROM SCHEMA reading
        MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND
        TIMESTAMP NOW TO west INHERIT ALL UNPARAMETRIZED FLUSH EACH 5s MAX BATCH SIZE 24MiB;
    CREATE CLIENT CONSUMER EMITTER east_out FROM east TO SCHEMA reading
        MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL BATCH MAX MESSAGES 1 MAX SIZE 4MiB FLUSH IMMEDIATE;
    CREATE CLIENT CONSUMER EMITTER west_out FROM west TO SCHEMA reading
        MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL BATCH MAX MESSAGES 1 MAX SIZE 4MiB FLUSH IMMEDIATE;
";

fn reading_fields() -> Vec<SchemaField> {
    let field = |name: &str, ty| SchemaField {
        name: name.parse().assured("the fixture column name is valid"),
        ty,
        optional: false,
        sensitive: false,
    };
    vec![
        field("reading_id", ParseAsType::I64),
        field("padding", ParseAsType::String),
    ]
}

/// Runs `east_out` on node-1 and `west_out` on node-2 and reads each through the other node, so
/// each node serves a consumer of the emitter the other runs. Once both emitters hold their rows,
/// the test fills Data on both nodes. Both readers must receive every row once and both producers
/// must receive their acknowledgements while those holds are active.
async fn forwarded_consumers_plan(
    trace: SemanticTrace,
    first: &Client,
    second: &Client,
    pauses: &ConfiguredFaultInjection,
) -> io::Result<()> {
    command(first, "CREATE UNPACED DOMAIN replay_domain;").await?;
    first.set_domain(Some(domain())).await;
    second.set_domain(Some(domain())).await;
    command(first, "BEGIN;").await?;
    command(first, FORWARDED_GRAPH).await?;
    command(first, "COMMIT;").await?;
    command(first, "START;").await?;
    command(
        first,
        "RELOCATE EMITTER east_out ONTO NODE node-1 IGNORE PREFERENCES;",
    )
    .await?;
    command(
        first,
        "RELOCATE EMITTER west_out ONTO NODE node-2 IGNORE PREFERENCES;",
    )
    .await?;
    let east = open_forwarded(second, first, "east_out").await?;
    let west = open_forwarded(first, second, "west_out").await?;
    trace.record(
        "observer",
        "each emitter's consumer reads through the node that runs the other",
    );
    let (east_producer, east_sent) = send_rows(first, "east_in").await?;
    let (west_producer, west_sent) = send_rows(second, "west_in").await?;
    let retained = format!("retained batches: {FORWARDED_ROWS}");
    wait_for_description(first, "east_out", &retained).await?;
    wait_for_description(first, "west_out", &retained).await?;
    let held = [NODES[0], NODES[1]]
        .into_iter()
        .map(|node| {
            let node = ClusterNodeName::parse(node).assured("the fixture node name is valid");
            let executor = pauses.executor_on(&node);
            let kind = nervix_execution::DataKind::Source;
            let reservation = executor
                .try_reserve(kind, executor.data_memory().available_bytes(kind))
                .map_err(|error| io::Error::other(error.into_error()))?;
            assert_eq!(
                executor.data_memory().total_bytes,
                executor.data_limits().data.as_u64()
            );
            Ok(reservation)
        })
        .collect::<io::Result<Vec<_>>>()?;
    trace.record(
        "observer",
        "both nodes hold Data full with all deliveries outstanding",
    );
    let east_read = read_every_row(&east).await?;
    trace.record(
        "observer",
        "the east consumer read every row through node-2",
    );
    let west_read = read_every_row(&west).await?;
    trace.record(
        "observer",
        "the west consumer read every row through node-1",
    );
    let expected = (0..FORWARDED_ROWS).collect::<Vec<_>>();
    if east_read != expected || west_read != expected {
        return Err(io::Error::other(format!(
            "every row arrives once: east read {east_read:?}, west read {west_read:?}"
        )));
    }
    for (producer, sent) in [(east_producer, east_sent), (west_producer, west_sent)] {
        for submission in sent {
            consume_budget().await;
            let outcome = producer
                .rejoin(submission)
                .await
                .map_err(|report| io::Error::other(report.into_error()))?;
            if outcome != ProducerOutcome::Completed {
                return Err(io::Error::other(format!(
                    "a producer batch did not complete: {outcome:?}"
                )));
            }
        }
    }
    drop(held);
    trace.record("observer", "every batch both producers sent completed");
    Ok(())
}

/// Opens a consumer of `emitter` through `serving`'s session, once the emitter runs on another node
/// than `serving`'s: until the relocation reached it, an open may attach on `serving` itself, which
/// the emitter's description shows, and is opened again.
async fn open_forwarded(
    serving: &Client,
    describing: &Client,
    emitter: &str,
) -> io::Result<EmitterConsumer> {
    let limits = ClientConsumerLimits {
        batches: NonZeroU32::new(16).assured("sixteen is positive"),
        bytes: NonZeroU64::new(8 * 1024 * 1024).assured("the window holds a delivery"),
    };
    timeout(READY, async {
        loop {
            consume_budget().await;
            let name = emitter.parse().assured("the fixture emitter name is valid");
            if let Ok(consumer) = serving
                .subscribe_emitter(domain(), name, reading_fields(), limits)
                .await
            {
                // The executing node counts a forwarded consumer before it answers the open.
                let description =
                    command(describing, &format!("DESCRIBE EMITTER {emitter};")).await;
                if let Ok(description) = description
                    && description.message.contains("forwarded consumers: 1")
                {
                    return consumer;
                }
                consumer
                    .close()
                    .await
                    .discarded("an open that attached on the serving node is opened again");
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "{emitter} never had a consumer served through another node"
        ))
    })
}

/// Opens a producer of `ingestor` and submits one row per batch, `0` up to [`FORWARDED_ROWS`],
/// without waiting for any of them to complete. The ingestor's route collects them into one relay
/// batch, whose rows their emitter sends as a delivery each, so its node fills as far as its bulk
/// pool allows.
async fn send_rows(client: &Client, ingestor: &str) -> io::Result<(Producer, Vec<SubmissionId>)> {
    let limits = ClientProducerLimits {
        batches: NonZeroU32::new(16).assured("sixteen is positive"),
        bytes: NonZeroU64::new(24 * 1024 * 1024).assured("the window holds every row"),
    };
    let name = ingestor
        .parse()
        .assured("the fixture ingestor name is valid");
    let producer = client
        .open_ingestor(domain(), name, reading_fields(), limits)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let mut sent = Vec::new();
    for reading in 0..FORWARDED_ROWS {
        consume_budget().await;
        let columns: Vec<arrow_array::ArrayRef> = vec![
            StdArc::new(Int64Array::from(vec![reading])),
            StdArc::new(StringArray::from(vec!["p".repeat(FORWARDED_PADDING_BYTES)])),
        ];
        let rows = RecordBatch::try_new(StdArc::new(producer.arrow_schema()), columns)
            .map_err(io::Error::other)?;
        let batch = producer
            .batch(&rows)
            .map_err(|report| io::Error::other(report.into_error()))?;
        let submission = producer
            .submit(batch)
            .await
            .map_err(|report| io::Error::other(report.into_error()))?;
        sent.push(submission);
    }
    Ok((producer, sent))
}

/// Reads and acknowledges [`FORWARDED_ROWS`] deliveries, and returns their readings in order.
async fn read_every_row(consumer: &EmitterConsumer) -> io::Result<Vec<i64>> {
    let mut readings = Vec::new();
    while readings.len() < usize::try_from(FORWARDED_ROWS).assured("ten rows fit usize") {
        consume_budget().await;
        let delivery = timeout(READY, consumer.next_batch())
            .await
            .map_err(|_| io::Error::other("a delivery never reached its consumer"))?
            .map_err(|report| io::Error::other(report.into_error()))?
            .ok_or_else(|| io::Error::other("the consumer ended before every row arrived"))?;
        let rows = delivery
            .record_batch()
            .map_err(|report| io::Error::other(report.into_error()))?;
        let column = rows
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| io::Error::other("the reading column is I64"))?;
        readings.extend(column.values().iter().copied());
        delivery
            .ack()
            .await
            .map_err(|report| io::Error::other(report.into_error()))?;
    }
    readings.sort_unstable();
    Ok(readings)
}

/// Waits until `DESCRIBE EMITTER emitter` reports `line`.
async fn wait_for_description(client: &Client, emitter: &str, line: &str) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, &format!("DESCRIBE EMITTER {emitter};")).await
                && outcome.message.contains(line)
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "DESCRIBE EMITTER {emitter} never reported '{line}'"
        ))
    })
}

async fn resource_join_plan(
    trace: SemanticTrace,
    observer: &Client,
    faults: mpsc::Sender<FaultRequest>,
    leader: ClusterNodeName,
    resource_dir: PathBuf,
) -> io::Result<()> {
    let leader_name = host_name(&leader)?;
    let joiner = NODES
        .into_iter()
        .find(|name| *name != leader_name && *name != NODES[0])
        .assured("the leader and observer leave a follower to restart");
    request(&faults, Fault::Crash(joiner)).await?;
    wait_for_node_lost(observer, joiner).await?;

    command(observer, "CREATE DOMAIN replay_domain;").await?;
    observer.set_domain(Some(domain())).await;
    command(observer, "CREATE RESOURCE event_archive;").await?;
    timeout(READY, upload(observer, "event_archive", &resource_dir))
        .await
        .map_err(|_| io::Error::other("the upload did not complete on the two live nodes"))??;
    trace.record("observer", format!("uploaded while {joiner} was stopped"));

    request(&faults, Fault::Restart(joiner)).await?;
    let returned = ready(joiner).await?;
    returned.set_domain(Some(domain())).await;
    wait_for_voters(observer, &NODES).await?;
    wait_for_resource_ready(&returned, joiner).await?;
    trace.record(
        "observer",
        format!("{joiner} joined and fetched the committed version"),
    );
    Ok(())
}

async fn resource_fault_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    resource_dir: PathBuf,
) -> io::Result<()> {
    let [first, second, third] = sessions;
    let leader_name = host_name(&leader)?;
    let destination = NODES
        .into_iter()
        .find(|name| *name != leader_name && *name != NODES[0])
        .assured("the leader and observer leave a follower to receive the resource");
    let destination_node: ClusterNodeName = destination
        .parse()
        .assured("the destination has a valid node name");
    let (_, destination_client) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == destination)
        .assured("the destination has a client session");
    let (_, survivor) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name != leader_name && *name != destination)
        .assured("a third node remains to elect the next leader");

    command(first, "CREATE DOMAIN replay_domain;").await?;
    first.set_domain(Some(domain())).await;
    command(first, "CREATE RESOURCE event_archive;").await?;
    for client in [first, second, third] {
        client.set_domain(Some(domain())).await;
    }
    pauses.pause_resource_fetch_after_first_chunk_on(destination_node.clone());
    pauses.pause_resource_installation_on(destination_node.clone());
    let uploading = (*first).clone();
    let _upload = AbortOnDropHandle::new(spawn(async move {
        uploading
            .upload_resource_from_directory("event_archive", resource_dir, |_| {})
            .await
    }));
    timeout(
        READY,
        pauses.wait_for_resource_fetch_chunk_pause(&destination_node),
    )
    .await
    .map_err(|_| io::Error::other("the destination never fetched its first archive chunk"))?;
    refuse_real_threads("the upload")?;

    request(&faults, Fault::Partition(destination)).await?;
    wait_for_node_lost(first, destination).await?;
    // A failed fetch from an apparently reachable source uses the declared retry. Wait until
    // this node has actually observed the source's loss, so repairing the partition supplies
    // the availability event that is supposed to wake it before that retry.
    for peer in NODES.into_iter().filter(|peer| *peer != destination) {
        wait_for_node_lost(destination_client, peer).await?;
    }
    trace.record(
        "observer",
        format!("{destination} observed its sources leave before the cut fetch ended"),
    );
    pauses.release_resource_fetch_chunk_pause(&destination_node);
    timeout(READY, async {
        loop {
            consume_budget().await;
            if pauses.resource_fetch_failures(&destination_node) > 0 {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the cut did not fail the in-flight archive fetch"))?;
    trace.record(
        "observer",
        format!("{destination}'s in-flight fetch failed"),
    );
    request(&faults, Fault::Repair(destination)).await?;
    wait_for_node_live(destination_client, leader_name).await?;
    trace.record(
        "observer",
        format!("{destination} sees its source available after repair"),
    );
    timeout(
        Duration::from_secs(5),
        pauses.wait_for_resource_installation_pause(&destination_node),
    )
    .await
    .map_err(|_| io::Error::other("the returning source did not beat the 30-second retry"))?;
    trace.record(
        "observer",
        format!("{destination} fetched after source repair and paused before publication"),
    );

    request(&faults, Fault::Crash(leader_name)).await?;
    pauses.release_resource_installation_pause(&destination_node);
    let new_leader = observe_leader(survivor, Some(&leader)).await?;
    wait_for_resource_ready(survivor, destination).await?;
    trace.record(
        "observer",
        format!("new leader {new_leader} committed {destination}'s ready copy"),
    );

    request(&faults, Fault::Restart(leader_name)).await?;
    let returned = ready(leader_name).await?;
    returned.set_domain(Some(domain())).await;
    wait_for_voters(survivor, &NODES).await?;
    wait_for_resource_ready(&returned, leader_name).await?;
    trace.record(
        "observer",
        format!("{leader_name} rejoined after the upload and holds its ready copy"),
    );
    Ok(())
}

/// How often each node's parametrizer partitions scan for expired branches in the checks of a
/// branch's removal, so the partition removes an idle branch soon after its TTL.
const FOLLOWING_SCAN: Duration = Duration::from_millis(100);
/// The parametrizer's TTL in `FOLLOWING_GRAPH`: long enough for the observer to hold the link
/// before the branch is idle for that long.
const FOLLOWING_TTL: Duration = Duration::from_secs(5);
/// How long the observer watches for a removal that must not come, after the TTL and again after
/// the partition's decision.
const FOLLOWING_MARGIN: Duration = Duration::from_secs(3);
/// The tenants that fill `FOLLOWING_GRAPH`'s limit of four branches beside an older one.
const FOLLOWING_NEWER_TENANTS: [&str; 3] = ["beta", "gamma", "delta"];

/// A parametrizer partition prefers the node that owns most of the relay partitions carrying its
/// keys. Two relays required on the partition's node draw it there, and the materialized relay is
/// required on another node, so that relay follows the partition's decisions across the link the
/// check holds. `anchor_in` and its relay run beside the partition, so what enters there needs
/// nothing of that link. `{owner}` and `{follower}` are the two nodes that do not lead.
const FOLLOWING_GRAPH: &str = "
    CREATE SCHEMA tenant_event ( tenant STRING, value I64 );
    CREATE SCHEMA tenant_branch ( tenant STRING );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5s MAX BRANCHES 4 EVICT LRU;
    CREATE RELAY tenant_state SCHEMA tenant_event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE RELAY owner_anchor SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE RELAY second_owner_anchor SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE CLIENT PRODUCER INGESTOR tenant_in FROM SCHEMA tenant_event
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO tenant_state INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE CLIENT PRODUCER INGESTOR anchor_in FROM SCHEMA tenant_event
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO owner_anchor INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE PLACEMENT state_on_follower FOR tenant_state
        REQUIRE NODES WHERE node.name = '{follower}';
    CREATE PLACEMENT anchors_on_owner FOR anchor_in, owner_anchor, second_owner_anchor
        REQUIRE NODES WHERE node.name = '{owner}';
";

/// A partition has as many branches as its limit allows when every message between its node and the
/// node of its materialized relay is held. It cannot hear what that node still has of an idle
/// branch, so it keeps the branch past its TTL. Its limit it applies alone: one more branch pushes
/// the oldest one out. The relay's node keeps that branch and its row until the removal reaches it,
/// because it decides nothing about a branch itself, and deletes the row once the held messages
/// arrive.
async fn branch_following_plan(
    trace: SemanticTrace,
    sessions: [&Client; 3],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let mut others = NODES
        .into_iter()
        .zip(sessions)
        .filter(|(name, _)| *name != leader.as_str());
    let (Some((owner, owner_session)), Some((follower, follower_session)), None) =
        (others.next(), others.next(), others.next())
    else {
        return Err(io::Error::other(format!(
            "the leader {leader} is not one of the three simulated nodes"
        )));
    };
    let leader_session = sessions[NODES
        .into_iter()
        .position(|name| name == leader.as_str())
        .assured("the leader is one of the simulated nodes")];
    command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for session in sessions {
        session.set_domain(Some(domain())).await;
    }
    command(leader_session, "BEGIN;").await?;
    command(
        leader_session,
        &FOLLOWING_GRAPH
            .replace("{owner}", owner)
            .replace("{follower}", follower),
    )
    .await?;
    command(leader_session, "COMMIT;").await?;
    command(leader_session, "START;").await?;
    publish_tenant(leader_session, "acme", 1).await?;
    for tenant in FOLLOWING_NEWER_TENANTS {
        consume_budget().await;
        publish_tenant_to(owner_session, "anchor_in", tenant, 1).await?;
    }
    request(faults, Fault::Hold(owner, follower)).await?;
    let held_at = Instant::now();
    trace.record(
        "observer",
        format!(
            "acme's row and three newer branches' were acknowledged; every message between \
             {owner} and {follower} is held"
        ),
    );
    wait_for_tenant_row(follower_session, follower, "acme", true).await?;
    sleep_until(held_at + FOLLOWING_TTL + FOLLOWING_MARGIN).await;
    let described = command(
        owner_session,
        "DESCRIBE RELAY owner_anchor WHERE (tenant = 'acme');",
    )
    .await?;
    if branch_existence(&described.message) != Some("exists") {
        return Err(io::Error::other(format!(
            "the partition on {owner} ended acme without hearing what {follower} has of it: '{}'",
            described.message
        )));
    }
    trace.record(
        "observer",
        format!("the partition on {owner}, which cannot hear {follower}, kept acme past its TTL"),
    );
    // The partition tells every follower of a new branch before it answers for it, so this
    // producer hears of its row only after the release.
    let producer = owner_session.clone();
    let placing = AbortOnDropHandle::new(spawn(async move {
        publish_tenant_to(&producer, "anchor_in", "epsilon", 1).await
    }));
    wait_for_existence(owner_session, "owner_anchor", "acme", "not exists").await?;
    let removed_at = Instant::now();
    trace.record(
        "observer",
        format!("the partition on {owner} removed acme by its limit"),
    );
    sleep_until(removed_at + FOLLOWING_MARGIN).await;
    if !tenant_row_held(follower_session, follower, "acme").await? {
        return Err(io::Error::other(format!(
            "{follower} deleted acme's row before the partition's removal could reach it"
        )));
    }
    let described = command(
        follower_session,
        "DESCRIBE RELAY tenant_state WHERE (tenant = 'acme');",
    )
    .await?;
    if branch_existence(&described.message) != Some("exists") {
        return Err(io::Error::other(format!(
            "{follower} reported acme as '{}' before the partition's removal could reach it",
            described.message
        )));
    }
    trace.record(
        "observer",
        format!("{follower} still holds acme and its row while the removal is held"),
    );
    request(faults, Fault::Release(owner, follower)).await?;
    wait_for_tenant_row(follower_session, follower, "acme", false).await?;
    wait_for_existence(follower_session, "tenant_state", "acme", "not exists").await?;
    trace.record(
        "observer",
        format!("{follower} deleted acme's row once the held removal arrived"),
    );
    timeout(READY, placing)
        .await
        .map_err(|_| io::Error::other("the branch that pushed acme out was never answered for"))?
        .map_err(io::Error::other)??;
    Ok(())
}

/// The delay the slow link adds to every message between the relay's node and its reader's node.
/// The chaos `delay` profile puts 180 ms on one direction; Turmoil delays both directions of a link
/// together, so here each round trip crosses it twice.
const SLOW_LINK_DELAY: Duration = Duration::from_millis(180);
/// The branches of the batches, one batch of each in turn, as `relocated-chain` writes them.
const SLOW_LINK_BRANCHES: [&str; 6] = ["a", "b", "c", "d", "e", "f"];
/// The batches the producer submits without waiting for any of them: as many as the relay holds.
const SLOW_LINK_BATCHES: usize = 16;
/// The rows of each batch. The window answers each row's acknowledgement when it takes the batch
/// in, so every batch sends this many acknowledgements back across the slow link.
const SLOW_LINK_ROWS: i64 = 8;
/// The most the 16 batches may take, from the first submission to the last completion. Batches of
/// six branches cross in three rounds, and a round costs four crossings of the link: the grant
/// request, the grant, the body and the admission outcome, 2.2 s for all three. The bound leaves
/// room for the last batch's activity report, which crosses the link and back before the window
/// runs the batch, its rows' acknowledgements, and the producer's pace. Over the same link the
/// relay took 18.6 s while it handed on one batch at a time.
const SLOW_LINK_BOUND: Duration = Duration::from_secs(5);
/// The fixed delay of every message between the observer and the relay's node, so each batch the
/// producer submits arrives after the one before it, as long after as it was sent.
const SLOW_LINK_SUBMISSION_LATENCY: Duration = Duration::from_millis(1);
/// How long the producer waits after submitting a batch before it submits the next. Each batch then
/// reaches the ingestor alone, as the readings of `relocated-chain`'s trickle do, and enters the
/// relay as a batch of its own rather than together with the next ones of its branch.
const SLOW_LINK_SUBMISSION_PACE: Duration = Duration::from_millis(20);
/// How long the plan waits for submitted batches before it reports how many completed.
const SLOW_LINK_PATIENCE: Duration = Duration::from_secs(120);

/// A parametrized relay on one follower, fed by an ingestor on the same follower, and the window
/// processor that reads it on the other. The relay holds up to 16 batches, as `direct_input` does
/// in the chaos scenario `relocated-chain`.
const SLOW_LINK_GRAPH: &str = "
    CREATE SCHEMA branch_reading ( branch_name STRING, reading_id I64 );
    CREATE SCHEMA reading_branch ( branch_name STRING );
    CREATE SCHEMA reading_count ( branch_name STRING, samples I64 );
    CREATE PARAMETRIZER by_reading_branch SCHEMA reading_branch TTL 1h MAX BRANCHES 16 EVICT LRU;
    CREATE RELAY slow_readings SCHEMA branch_reading PARAMETRIZED BY by_reading_branch
        CAPACITY 16;
    CREATE RELAY slow_counts SCHEMA reading_count PARAMETRIZED BY by_reading_branch;
    CREATE CLIENT PRODUCER INGESTOR slow_in FROM SCHEMA branch_reading
        MODE ACK PARALLEL MAX 64 ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO slow_readings INHERIT ALL
            PARAMETRIZED BY by_reading_branch SET branch_name = message.branch_name
            FLUSH IMMEDIATE;
    CREATE WINDOW PROCESSOR slow_window FROM slow_readings ATTACHED
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_reading_branch
        TO slow_counts
            SET branch_name = last(input.branch_name),
                samples = count(input.reading_id);
    CREATE PLACEMENT readings_on_owner FOR slow_in, slow_readings
        REQUIRE NODES WHERE node.name = '{owner}';
    CREATE PLACEMENT window_on_reader FOR slow_window, slow_counts
        REQUIRE NODES WHERE node.name = '{reader}';
";

/// The relay on one follower hands 16 batches of six branches to the window processor on the other
/// follower while every message between the two followers is 180 ms late. The producer submits
/// them through the relay's node without waiting, so the relay holds them all. They complete within
/// [`SLOW_LINK_BOUND`], rather than at the pace of one batch every second or more.
async fn slow_link_plan(
    trace: SemanticTrace,
    sessions: [&Client; 3],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let mut followers = NODES.into_iter().filter(|name| *name != leader.as_str());
    let (Some(owner), Some(reader), None) = (followers.next(), followers.next(), followers.next())
    else {
        return Err(io::Error::other(format!(
            "the leader {leader} is not one of the three simulated nodes"
        )));
    };
    let session_of = |node: &str| {
        sessions[NODES
            .into_iter()
            .position(|name| name == node)
            .assured("the plan names one of the simulated nodes")]
    };
    let leader_session = session_of(leader.as_str());
    command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for session in sessions {
        session.set_domain(Some(domain())).await;
    }
    command(leader_session, "BEGIN;").await?;
    command(
        leader_session,
        &SLOW_LINK_GRAPH
            .replace("{owner}", owner)
            .replace("{reader}", reader),
    )
    .await?;
    command(leader_session, "COMMIT;").await?;
    command(leader_session, "START;").await?;
    request(
        faults,
        Fault::Latency {
            node: owner,
            peer: reader,
            delay: SLOW_LINK_DELAY,
        },
    )
    .await?;
    trace.record(
        "observer",
        format!(
            "slow_readings runs on {owner} and slow_window on {reader}; every message between \
             them is 180 ms late"
        ),
    );
    request(
        faults,
        Fault::Latency {
            node: "observer",
            peer: owner,
            delay: SLOW_LINK_SUBMISSION_LATENCY,
        },
    )
    .await?;
    // The producer submits through the relay's own node, so its batches enter the relay there and
    // the clock measures the relay's hand-on across the slow link alone.
    let producer = open_slow_producer(session_of(owner)).await?;
    let mut next_reading = 0;
    // One batch of each branch first, so every branch exists on both followers before the clock
    // starts.
    let warm_up =
        submit_slow_batches(&producer, SLOW_LINK_BRANCHES.len(), &mut next_reading).await?;
    await_slow_batches(&producer, warm_up).await?;
    trace.record("observer", "one batch of every branch completed");
    let started = Instant::now();
    let submissions = submit_slow_batches(&producer, SLOW_LINK_BATCHES, &mut next_reading).await?;
    await_slow_batches(&producer, submissions).await?;
    let elapsed = started.elapsed();
    if elapsed > SLOW_LINK_BOUND {
        return Err(io::Error::other(format!(
            "{SLOW_LINK_BATCHES} batches of {} branches took {elapsed:?} to cross the slow link, \
             more than {SLOW_LINK_BOUND:?}",
            SLOW_LINK_BRANCHES.len()
        )));
    }
    trace.record(
        "observer",
        format!("all {SLOW_LINK_BATCHES} batches completed within {SLOW_LINK_BOUND:?}"),
    );
    Ok(())
}

/// Opens a producer of `slow_in` whose window admits every batch the plan submits at once.
async fn open_slow_producer(client: &Client) -> io::Result<Producer> {
    let limits = ClientProducerLimits {
        batches: NonZeroU32::new(16).assured("sixteen is positive"),
        bytes: NonZeroU64::new(1024 * 1024).assured("the window holds sixteen small batches"),
    };
    let field = |name: &str, ty| SchemaField {
        name: name.parse().assured("the fixture column name is valid"),
        ty,
        optional: false,
        sensitive: false,
    };
    let fields = vec![
        field("branch_name", ParseAsType::String),
        field("reading_id", ParseAsType::I64),
    ];
    let name = "slow_in"
        .parse()
        .assured("the fixture ingestor name is valid");
    client
        .open_ingestor(domain(), name, fields, limits)
        .await
        .map_err(|report| io::Error::other(report.into_error()))
}

/// Submits `count` batches of [`SLOW_LINK_ROWS`] rows each, the branches of
/// [`SLOW_LINK_BRANCHES`] in turn, without waiting for any of them to complete.
async fn submit_slow_batches(
    producer: &Producer,
    count: usize,
    next_reading: &mut i64,
) -> io::Result<Vec<SubmissionId>> {
    let mut sent = Vec::with_capacity(count);
    for index in 0..count {
        consume_budget().await;
        let branch = SLOW_LINK_BRANCHES[index % SLOW_LINK_BRANCHES.len()];
        let mut readings = Vec::new();
        for _ in 0..SLOW_LINK_ROWS {
            readings.push(*next_reading);
            *next_reading = next_reading
                .checked_add(1)
                .assured("the plan submits a few hundred readings");
        }
        let branches = readings.iter().map(|_| branch).collect::<Vec<_>>();
        let columns: Vec<arrow_array::ArrayRef> = vec![
            StdArc::new(StringArray::from(branches)),
            StdArc::new(Int64Array::from(readings)),
        ];
        let rows = RecordBatch::try_new(StdArc::new(producer.arrow_schema()), columns)
            .map_err(io::Error::other)?;
        let batch = producer
            .batch(&rows)
            .map_err(|report| io::Error::other(report.into_error()))?;
        let submission = producer
            .submit(batch)
            .await
            .map_err(|report| io::Error::other(report.into_error()))?;
        sent.push(submission);
        sleep(SLOW_LINK_SUBMISSION_PACE).await;
    }
    Ok(sent)
}

/// Waits until every submission completed, for at most [`SLOW_LINK_PATIENCE`].
async fn await_slow_batches(producer: &Producer, submissions: Vec<SubmissionId>) -> io::Result<()> {
    let total = submissions.len();
    let mut completed = 0_usize;
    let waited = timeout(SLOW_LINK_PATIENCE, async {
        for submission in submissions {
            consume_budget().await;
            let outcome = producer
                .rejoin(submission)
                .await
                .map_err(|report| io::Error::other(report.into_error()))?;
            if outcome != ProducerOutcome::Completed {
                return Err(io::Error::other(format!(
                    "a batch did not complete: {outcome:?}"
                )));
            }
            completed = completed
                .checked_add(1)
                .assured("the plan submits at most sixteen batches at a time");
        }
        Ok(())
    })
    .await;
    match waited {
        Ok(result) => result,
        Err(_) => Err(io::Error::other(format!(
            "only {completed} of {total} batches completed within {SLOW_LINK_PATIENCE:?}"
        ))),
    }
}

/// A reorderer whose route holds every row it releases until an hourly flush, a correlator that
/// holds every record until a partner that never comes, and a junction beside them. Detached, the
/// two answer a row's share once they hold it, so a publication ends while they hold its rows.
const HOLDING_GRAPH: &str = "
    CREATE SCHEMA tenant_event ( tenant STRING, value I64 );
    CREATE SCHEMA tenant_branch ( tenant STRING );
    CREATE SCHEMA value_key ( value I64 );
    CREATE SCHEMA event_order ( value I64 );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 16 EVICT LRU;
    CREATE RELAY incoming SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE RELAY answers SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE RELAY ordered SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE RELAY paired SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE RELAY routed SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE RELAY rates SCHEMA tenant_event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
    CREATE RELAY rated SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE CLIENT PRODUCER INGESTOR tenant_in FROM SCHEMA tenant_event
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE REORDERER held FROM incoming DETACHED BY SCHEMA event_order INHERIT value MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
    CREATE CORRELATOR pairs LEFT FROM incoming RIGHT FROM answers DETACHED
        CORRELATE BY SCHEMA value_key LEFT INHERIT value RIGHT INHERIT value
        MATCH EARLIEST MAX TIME 1h
        ON CORRELATION TIMEOUT DROP, DROP PARAMETRIZED BY by_tenant
        TO paired SET tenant = left.tenant, value = left.value FLUSH IMMEDIATE;
    CREATE JUNCTION route FROM incoming PARAMETRIZED BY by_tenant
        TO routed INHERIT ALL FLUSH IMMEDIATE;
    CREATE JUNCTION await_rate FROM incoming DETACHED PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE rates REQUIRED WAIT
        TO rated SET tenant = input.tenant, value = relay_state.rates.value FLUSH IMMEDIATE;
";

/// The graph nodes of [`HOLDING_GRAPH`] the plan moves onto the node it loses, each as its
/// `RELOCATE` names its kind and as `SHOW CLUSTER STATUS` does.
const HOLDING_NODES: [(&str, &str, &str); 4] = [
    ("REORDERER", "reorderer", "held"),
    ("CORRELATOR", "correlator", "pairs"),
    ("JUNCTION", "junction", "route"),
    ("JUNCTION", "junction", "await_rate"),
];

/// Loses the node that owns a reorderer, a correlator and two junctions while the first two hold rows
/// of two branches, once a replica holds a copy of every state replicas keep. Another junction there
/// makes the same rows wait for a materialized record that never comes. The leader's status names
/// those waiting messages, which no replica keeps, as the one state the failover reset, and names no
/// reset for the other three nodes. The nodes that took them over then hold every row of the
/// reorderer and every record of the correlator.
async fn unreplicated_state_plan(
    trace: SemanticTrace,
    sessions: [&Client; 3],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let Some(owner) = NODES.into_iter().find(|name| *name != leader.as_str()) else {
        return Err(io::Error::other(
            "the three simulated nodes leave none beside the leader",
        ));
    };
    let leader_session = sessions[NODES
        .into_iter()
        .position(|name| name == leader.as_str())
        .assured("the leader is one of the simulated nodes")];
    command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for session in sessions {
        session.set_domain(Some(domain())).await;
    }
    command(leader_session, "BEGIN;").await?;
    command(leader_session, HOLDING_GRAPH).await?;
    command(leader_session, "COMMIT;").await?;
    command(leader_session, "START;").await?;
    for (keyword, kind, name) in HOLDING_NODES {
        command(
            leader_session,
            &format!("RELOCATE {keyword} {name} ONTO NODE {owner} IGNORE PREFERENCES;"),
        )
        .await?;
        let placed = format!("owner={owner}");
        wait_for_status_line(
            leader_session,
            kind,
            name,
            &format!("placed on {owner}"),
            |fields| fields.contains(&placed.as_str()),
        )
        .await?;
    }
    for (tenant, value) in [("acme", 1), ("beta", 1), ("acme", 2), ("beta", 2)] {
        publish_tenant(leader_session, tenant, value).await?;
    }
    wait_for_held_rows(leader_session, "REORDERER held", "pending", 4).await?;
    wait_for_held_rows(leader_session, "CORRELATOR pairs", "left", 4).await?;
    trace.record(
        "observer",
        format!("the reorderer and the correlator on {owner} hold the rows of acme and beta"),
    );
    // The replica needs the processor records and each unit's list of branches before the crash.
    command(
        leader_session,
        "SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;",
    )
    .await?;
    request(faults, Fault::Crash(owner)).await?;
    trace.record("observer", format!("crashed {owner}"));
    let transition = format!("transition_from={owner}");
    let resets_by_node: [(&str, &str, &[&str]); 4] = [
        ("reorderer", "held", &[]),
        ("correlator", "pairs", &[]),
        ("junction", "route", &[]),
        (
            "junction",
            "await_rate",
            &["required_wait_messages:no_replica"],
        ),
    ];
    for (kind, name, expected) in resets_by_node {
        let line = wait_for_status_line(
            leader_session,
            kind,
            name,
            &format!("taken over from {owner}"),
            |fields| fields.contains(&transition.as_str()),
        )
        .await?;
        let fields = line.split_whitespace().collect::<Vec<_>>();
        let resets = status_resets(&fields);
        if resets != expected {
            return Err(io::Error::other(format!(
                "the failover of the {kind} {name} reset {resets:?} instead of {expected:?}"
            )));
        }
    }
    trace.record(
        "observer",
        "the failover reset the messages that waited for a materialized record and nothing else",
    );
    wait_for_held_rows(leader_session, "REORDERER held", "pending", 4).await?;
    wait_for_held_rows(leader_session, "CORRELATOR pairs", "left", 4).await?;
    trace.record(
        "observer",
        "the nodes that took over hold every row of the reorderer and record of the correlator",
    );
    Ok(())
}

/// A correlator that holds each request until its answer arrives. It is detached, so a producer's
/// batch ends once the correlator holds its rows, and nothing sends a held request again. The rule
/// places every graph node on `{owner}`, so the correlator's input and output need no other node.
const WAITING_GRAPH: &str = "
    CREATE SCHEMA tenant_event ( tenant STRING, value I64 );
    CREATE SCHEMA tenant_branch ( tenant STRING );
    CREATE SCHEMA value_key ( value I64 );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 16 EVICT LRU;
    CREATE RELAY requests SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE RELAY answers SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE RELAY paired SCHEMA tenant_event PARAMETRIZED BY by_tenant;
    CREATE CLIENT PRODUCER INGESTOR tenant_in FROM SCHEMA tenant_event
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO requests INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE CLIENT PRODUCER INGESTOR answer_in FROM SCHEMA tenant_event
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO answers INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE CORRELATOR pairs LEFT FROM requests RIGHT FROM answers DETACHED
        CORRELATE BY SCHEMA value_key LEFT INHERIT value RIGHT INHERIT value
        MATCH EARLIEST MAX TIME 1h
        ON CORRELATION TIMEOUT DROP, DROP PARAMETRIZED BY by_tenant
        TO paired SET tenant = left.tenant, value = left.value FLUSH IMMEDIATE;
    CREATE PLACEMENT beside_the_correlator DOMAIN WIDE
        PREFER NODES WHERE node.name = '{owner}';
";

/// Cuts a correlator's replica off while the owner saves two more of the requests it holds for two
/// branches, repairs the link and then loses the owner. The replica takes over with every request
/// the owner held, and an answer that arrives only then still pairs, in its own branch.
async fn waiting_records_plan(
    trace: SemanticTrace,
    sessions: [&Client; 3],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let mut others = NODES.into_iter().filter(|name| *name != leader.as_str());
    let (Some(owner), Some(replica), None) = (others.next(), others.next(), others.next()) else {
        return Err(io::Error::other(format!(
            "the leader {leader} is not one of the three simulated nodes"
        )));
    };
    let leader_session = sessions[NODES
        .into_iter()
        .position(|name| name == leader.as_str())
        .assured("the leader is one of the simulated nodes")];
    // The leader takes no unit, so every unit's replica runs on the one node that is left, and the
    // node that decides the failover is neither the owner nor the replica.
    command(leader_session, &format!("CORDON NODE {leader};")).await?;
    command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    leader_session.set_domain(Some(domain())).await;
    command(leader_session, "BEGIN;").await?;
    command(leader_session, &WAITING_GRAPH.replace("{owner}", owner)).await?;
    command(leader_session, "COMMIT;").await?;
    command(leader_session, "START;").await?;
    let owned = format!("owner={owner}");
    let copied = format!("replicas={replica}");
    let kept_apart = format!("on {owner} with its replica on {replica}");
    wait_for_status_line(
        leader_session,
        "correlator",
        "pairs",
        &kept_apart,
        |fields| fields.contains(&owned.as_str()) && fields.contains(&copied.as_str()),
    )
    .await?;
    for tenant in ["acme", "beta"] {
        publish_tenant(leader_session, tenant, 1).await?;
    }
    wait_for_held_rows(leader_session, "CORRELATOR pairs", "left", 2).await?;
    trace.record(
        "observer",
        format!("the correlator {kept_apart} holds a request of acme and one of beta"),
    );
    command(
        leader_session,
        "SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;",
    )
    .await?;
    request(faults, Fault::Partition(replica)).await?;
    for tenant in ["acme", "beta"] {
        publish_tenant(leader_session, tenant, 2).await?;
    }
    wait_for_held_rows(leader_session, "CORRELATOR pairs", "left", 4).await?;
    // A save makes a revision only when the records changed, so no later save offers these again.
    // The link is repaired well within the node unavailability timeout, so membership keeps the
    // replica.
    sleep(Duration::from_secs(3)).await;
    trace.record(
        "observer",
        format!("saved a second request of each branch while {replica} was cut off"),
    );
    request(faults, Fault::Repair(replica)).await?;
    // Pings find the connection the partition broke within one ping interval and timeout, 5 s and
    // 2.5 s at the 10 s node unavailability timeout. The owner then offers its copies again over a
    // new connection, well under the rest.
    sleep(Duration::from_secs(15)).await;
    wait_for_status_line(
        leader_session,
        "correlator",
        "pairs",
        &kept_apart,
        |fields| fields.contains(&owned.as_str()) && fields.contains(&copied.as_str()),
    )
    .await?;
    request(faults, Fault::Crash(owner)).await?;
    trace.record("observer", format!("crashed {owner}"));
    let promoted = format!("owner={replica}");
    let transition = format!("transition_from={owner}");
    let line = wait_for_status_line(
        leader_session,
        "correlator",
        "pairs",
        &format!("taken over from {owner} by {replica}"),
        |fields| fields.contains(&promoted.as_str()) && fields.contains(&transition.as_str()),
    )
    .await?;
    let fields = line.split_whitespace().collect::<Vec<_>>();
    let lost = status_resets(&fields)
        .into_iter()
        .filter(|reset| {
            reset.starts_with("correlator_records:") || reset.starts_with("branch_lifecycle:")
        })
        .collect::<Vec<_>>();
    if !lost.is_empty() {
        return Err(io::Error::other(format!(
            "the failover lost what the correlator's replica keeps: {lost:?}"
        )));
    }
    wait_for_held_rows(leader_session, "CORRELATOR pairs", "left", 4).await?;
    trace.record(
        "observer",
        format!("{replica} took over with every request of both branches"),
    );
    // One answer meets a request saved before the partition, the other one saved during it.
    for (tenant, value) in [("acme", 1), ("beta", 2)] {
        publish_tenant_to(leader_session, "answer_in", tenant, value).await?;
    }
    wait_for_held_rows(leader_session, "CORRELATOR pairs", "left", 2).await?;
    wait_for_held_rows(leader_session, "CORRELATOR pairs", "right", 0).await?;
    trace.record("observer", "an answer of each branch met its request");
    Ok(())
}

/// Waits until the leader's `SHOW CLUSTER STATUS` line of the scheduled graph node `kind` `name`
/// satisfies `reported`, and returns that line. `expected` names what the wait is for.
async fn wait_for_status_line(
    client: &Client,
    kind: &str,
    name: &str,
    expected: &str,
    reported: impl Fn(&[&str]) -> bool,
) -> io::Result<String> {
    let domain_field = format!("domain={DOMAIN}");
    let kind_field = format!("kind={kind}");
    let name_field = format!("name={name}");
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW CLUSTER STATUS;").await {
                for line in outcome.message.lines() {
                    let Some(line) = line.trim().strip_prefix("- ") else {
                        continue;
                    };
                    let fields = line.split_whitespace().collect::<Vec<_>>();
                    if fields.contains(&domain_field.as_str())
                        && fields.contains(&kind_field.as_str())
                        && fields.contains(&name_field.as_str())
                        && reported(&fields)
                    {
                        return line.to_owned();
                    }
                }
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("the {kind} {name} was never reported {expected}")))
}

/// The `component:cause` entries of a status line's `resets=` field, none when it names no reset.
fn status_resets<'a>(fields: &[&'a str]) -> Vec<&'a str> {
    let Some(resets) = fields
        .iter()
        .find_map(|field| field.strip_prefix("resets="))
    else {
        return Vec::new();
    };
    resets.split(',').collect()
}

/// Waits until `node`, a kind and a name such as `REORDERER held`, reports holding `rows` rows in
/// `table`.
async fn wait_for_held_rows(client: &Client, node: &str, table: &str, rows: u64) -> io::Result<()> {
    let statement = format!("SHOW {node} STATE {table};");
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, &statement).await
                && let Some(state) = outcome.state
                && let StateInspectionResult::Table(page) = state.result
                && page.rows == rows
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("the {node} never held {rows} rows")))
}

async fn publish_tenant(client: &Client, tenant: &str, value: i64) -> io::Result<()> {
    publish_tenant_to(client, "tenant_in", tenant, value).await
}

/// Sends one row of `tenant` through the client producer ingestor `ingestor` and waits until its
/// batch completes.
async fn publish_tenant_to(
    client: &Client,
    ingestor: &str,
    tenant: &str,
    value: i64,
) -> io::Result<()> {
    let limits = ClientProducerLimits {
        batches: NonZeroU32::MIN,
        bytes: NonZeroU64::new(65_536).assured("the test permits one small Arrow batch"),
    };
    let field = |name: &str, ty| SchemaField {
        name: name.parse().assured("the fixture column name is valid"),
        ty,
        optional: false,
        sensitive: false,
    };
    let fields = vec![
        field("tenant", ParseAsType::String),
        field("value", ParseAsType::I64),
    ];
    let name = ingestor
        .parse()
        .assured("the fixture ingestor name is valid");
    let producer = client
        .open_ingestor(domain(), name, fields, limits)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    let batch = RecordBatch::try_new(
        StdArc::new(producer.arrow_schema()),
        vec![
            StdArc::new(StringArray::from(vec![tenant])),
            StdArc::new(Int64Array::from(vec![value])),
        ],
    )
    .map_err(io::Error::other)?;
    let batch = producer
        .batch(&batch)
        .map_err(|report| io::Error::other(report.into_error()))?;
    let outcome = producer
        .send(batch)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    if outcome != ProducerOutcome::Completed {
        return Err(io::Error::other(format!(
            "the producer did not confirm {tenant}'s batch: {outcome:?}"
        )));
    }
    Ok(())
}

/// A parametrized deduplicator runs on one non-leader node while another node serves filtered
/// `SHOW ... STATE keys WHERE ...` reads over the simulated interconnect, including after a held
/// link between reader and owner is released.
async fn filtered_state_table_plan(
    trace: SemanticTrace,
    sessions: [&Client; 3],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let mut others = NODES
        .into_iter()
        .zip(sessions)
        .filter(|(name, _)| *name != leader.as_str());
    let (Some((owner_name, _owner_session)), Some((reader_name, reader_session)), None) =
        (others.next(), others.next(), others.next())
    else {
        return Err(io::Error::other(format!(
            "the leader {leader} is not one of the three simulated nodes"
        )));
    };
    let leader_session = sessions[NODES
        .into_iter()
        .position(|name| name == leader.as_str())
        .assured("the leader is one of the simulated nodes")];
    command(leader_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for session in sessions {
        session.set_domain(Some(domain())).await;
    }
    command(leader_session, "BEGIN;").await?;
    command(
        leader_session,
        &format!(
            "
            CREATE SCHEMA tenant_key ( tenant STRING );
            CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 10m MAX BRANCHES 64 EVICT LRU;
            CREATE SCHEMA tenant_event ( tenant STRING, value I64 );
            CREATE SCHEMA value_key ( value I64 );
            CREATE RELAY inbound SCHEMA tenant_event PARAMETRIZED BY by_tenant;
            CREATE RELAY deduped SCHEMA tenant_event PARAMETRIZED BY by_tenant;
            CREATE CLIENT PRODUCER INGESTOR tenant_in FROM SCHEMA tenant_event
                MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
                ON QUIESCE SUSPEND
                TIMESTAMP NOW TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
                SET tenant = message.tenant FLUSH IMMEDIATE;
            CREATE DEDUPLICATOR dedupe FROM inbound
                DEDUPLICATE ON SCHEMA value_key INHERIT value MAX TIME 10m
                PARAMETRIZED BY by_tenant
                TO deduped INHERIT ALL FLUSH IMMEDIATE;
            CREATE PLACEMENT pin_dedupe FOR dedupe REQUIRE NODES WHERE node.name = '{owner_name}';
            "
        ),
    )
    .await?;
    command(leader_session, "COMMIT;").await?;
    command(leader_session, "START;").await?;

    publish_tenant(leader_session, "alpha", 10).await?;
    publish_tenant(leader_session, "alpha", 20).await?;
    publish_tenant(leader_session, "beta", 30).await?;

    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(
                reader_session,
                "SHOW DEDUPLICATOR dedupe STATE keys FORMAT JSON;",
            )
            .await
                && let Some(state) = outcome.state
                && let StateInspectionResult::Table(table) = state.result
                && table.rows == 3
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("deduplicator never held all 3 keys"))?;

    let described = command(reader_session, "DESCRIBE DEDUPLICATOR dedupe;").await?;
    let actual_owner = described_owner(&described.message).ok_or_else(|| {
        io::Error::other(format!("DESCRIBE reported no owner: {}", described.message))
    })?;
    if actual_owner != owner_name {
        return Err(io::Error::other(format!(
            "dedupe owner {actual_owner} does not match pinned {owner_name}"
        )));
    }
    trace.record(
        "observer",
        format!("dedupe runs on {owner_name}; running filtered reads from remote {reader_name}"),
    );

    let state_filtered = command(
        reader_session,
        "SHOW DEDUPLICATOR dedupe STATE keys WHERE state.value = 20 FORMAT JSON;",
    )
    .await?;
    assert_filtered_dedupe_row(&state_filtered, "alpha", 20)?;

    let branch_filtered = command(
        reader_session,
        "SHOW DEDUPLICATOR dedupe STATE keys WHERE branch.tenant = 'beta' FORMAT JSON;",
    )
    .await?;
    assert_filtered_dedupe_row(&branch_filtered, "beta", 30)?;

    let empty_filtered = command(
        reader_session,
        "SHOW DEDUPLICATOR dedupe STATE keys WHERE state.value = 999 FORMAT JSON;",
    )
    .await?;
    assert_empty_filtered_dedupe(&empty_filtered)?;

    request(faults, Fault::Hold(reader_name, owner_name)).await?;
    request(faults, Fault::Release(reader_name, owner_name)).await?;
    let recovered = command(
        reader_session,
        "SHOW DEDUPLICATOR dedupe STATE keys WHERE branch.tenant = 'alpha' AND state.value > 15 \
         FORMAT JSON;",
    )
    .await?;
    assert_filtered_dedupe_row(&recovered, "alpha", 20)?;
    trace.record(
        "observer",
        format!("remote filtered state-table reads succeeded on {reader_name} from {owner_name}"),
    );
    Ok(())
}

fn assert_empty_filtered_dedupe(outcome: &CommandOutcome) -> io::Result<()> {
    let StateInspectionResult::Table(empty_table) = outcome
        .state
        .as_deref()
        .ok_or_else(|| io::Error::other("empty filtered read returned no state"))?
        .result
        .clone()
    else {
        return Err(io::Error::other("empty filtered read returned no table"));
    };
    if empty_table.rows != 0 || !empty_table.frames.is_empty() {
        return Err(io::Error::other(format!(
            "expected 0 matching rows, got {}",
            empty_table.rows
        )));
    }
    Ok(())
}

fn assert_filtered_dedupe_row(
    outcome: &CommandOutcome,
    expected_tenant: &str,
    expected_value: i64,
) -> io::Result<()> {
    let Some(state) = outcome.state.as_deref() else {
        return Err(io::Error::other("filtered read returned no typed state"));
    };
    let StateInspectionResult::Table(table) = &state.result else {
        return Err(io::Error::other(format!(
            "filtered read returned no flat table: {:?}",
            state.result
        )));
    };
    if table.table.as_str() != "keys" || table.rows != 1 || table.continuation.is_some() {
        return Err(io::Error::other(format!(
            "unexpected table header: table={} rows={} continuation={:?}",
            table.table, table.rows, table.continuation
        )));
    }
    let tenant_index = table
        .columns
        .iter()
        .position(|column| {
            column.scope == StateTableColumnScope::Branch && column.field.name.as_str() == "tenant"
        })
        .ok_or_else(|| io::Error::other("missing branch.tenant column"))?;
    let value_index = table
        .columns
        .iter()
        .position(|column| {
            column.scope == StateTableColumnScope::State && column.field.name.as_str() == "value"
        })
        .ok_or_else(|| io::Error::other("missing state.value column"))?;
    let mut matched = false;
    for frame in &table.frames {
        for row in frame.batch().rows() {
            if row.get(tenant_index) == Some(CellView::String(expected_tenant))
                && row.get(value_index) == Some(CellView::I64(expected_value))
            {
                matched = true;
            }
        }
    }
    if !matched {
        return Err(io::Error::other(format!(
            "expected ({expected_tenant}, {expected_value}) in {}",
            outcome.message
        )));
    }
    Ok(())
}

fn described_owner(output: &str) -> Option<&str> {
    let owner = output
        .lines()
        .find_map(|line| line.trim().strip_prefix("owner: "))?
        .trim();
    if owner == "-" { None } else { Some(owner) }
}

/// Whether the materialized relay's unit on `owner` holds a row of `tenant`.
async fn tenant_row_held(client: &Client, owner: &str, tenant: &str) -> io::Result<bool> {
    let described = command(client, "DESCRIBE RELAY tenant_state;").await?;
    let actual_owner = described_owner(&described.message).ok_or_else(|| {
        io::Error::other(format!(
            "the materialized relay reported no owner: {}",
            described.message
        ))
    })?;
    if actual_owner != owner {
        return Err(io::Error::other(format!(
            "the materialized relay runs on {actual_owner}, not on {owner}"
        )));
    }
    let outcome = command(client, "SHOW RELAY tenant_state MATERIALIZED STATE record;").await?;
    let Some(state) = outcome.state else {
        return Err(io::Error::other("the relay state read returned no state"));
    };
    let StateInspectionResult::Table(table) = state.result else {
        return Err(io::Error::other("the relay state read returned no table"));
    };
    let tenant_index = table
        .columns
        .iter()
        .position(|column| {
            column.scope == StateTableColumnScope::State && column.field.name.as_str() == "tenant"
        })
        .ok_or_else(|| io::Error::other("the relay table lacks state.tenant"))?;
    Ok(table.frames.iter().any(|frame| {
        frame
            .batch()
            .rows()
            .any(|row| row.get(tenant_index) == Some(CellView::String(tenant)))
    }))
}

async fn wait_for_tenant_row(
    client: &Client,
    owner: &str,
    tenant: &str,
    held: bool,
) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if tenant_row_held(client, owner, tenant).await.ok() == Some(held) {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "{owner} never reported {tenant}'s row as {}",
            if held { "held" } else { "deleted" }
        ))
    })
}

/// The existence `DESCRIBE RELAY … WHERE` answers for one branch, on the first line of its answer;
/// the answer for an existing branch goes on with the relay's capacity and metrics.
fn branch_existence(message: &str) -> Option<&str> {
    message.lines().next()
}

async fn wait_for_existence(
    client: &Client,
    relay: &str,
    tenant: &str,
    expected: &str,
) -> io::Result<()> {
    let query = format!("DESCRIBE RELAY {relay} WHERE (tenant = '{tenant}');");
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, &query).await
                && branch_existence(&outcome.message) == Some(expected)
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{relay} never reported {tenant} as '{expected}'")))
}

async fn wait_for_node_lost(client: &Client, node: &str) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW NODES;").await
                && let Some(inspection) = outcome.node_inspection
                && inspection
                    .nodes
                    .iter()
                    .any(|row| row.name.as_str() == node && !row.live)
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{node}'s loss never became visible")))
}

/// Waits until the cluster records `node`'s run lost. Unlike [`wait_for_node_lost`], it does not
/// need the answering node to stop seeing `node`: after a one-way loss the lost node still gossips
/// with every peer, while the leader's health probes of it fail.
async fn wait_for_node_recorded_lost(client: &Client, node: &str) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW NODES;").await
                && let Some(inspection) = outcome.node_inspection
                && inspection
                    .nodes
                    .iter()
                    .any(|row| row.name.as_str() == node && row.lost.is_some())
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("no loss of {node}'s run was ever recorded")))
}

async fn wait_for_node_live(client: &Client, node: &str) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW NODES;").await
                && let Some(inspection) = outcome.node_inspection
                && inspection
                    .nodes
                    .iter()
                    .any(|row| row.name.as_str() == node && row.live)
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{node}'s return never became visible")))
}

async fn wait_for_resource_ready(client: &Client, node: &str) -> io::Result<()> {
    let expected = format!("- {node} topology=alive state=ready");
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "DESCRIBE RESOURCE event_archive VERSION 1;").await
                && outcome.message.contains(&expected)
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{node} never reported its ready resource copy")))
}

async fn fault_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    owner: ClusterNodeName,
) -> io::Result<()> {
    let [observer, ..] = sessions;
    let coordinator = host_name(&leader)?;
    let source = host_name(&owner)?;
    if source == coordinator {
        return Err(io::Error::other(
            "the move needs a state owner that survives the leader crash",
        ));
    }
    let destination = NODES
        .into_iter()
        .find(|name| *name != coordinator && *name != source)
        .assured("the leader and state owner leave a third node to receive the state");
    let (_, survivor) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == source)
        .assured("the fixture opened one client session on the source host");
    request(&faults, Fault::Partition(destination)).await?;
    trace.record(
        "observer",
        format!("partitioned {destination} from its two peers"),
    );
    command(
        observer,
        "CREATE SCHEMA created_with_one_peer_isolated ( id I64 );",
    )
    .await?;
    request(&faults, Fault::Repair(destination)).await?;
    request(&faults, Fault::Crash(destination)).await?;
    let origin = format!("http://{destination}:{SESSION_PORT}");
    let options = ConnectOptions::default().with_basic_auth("default", PASSWORD);
    assert!(
        Client::connect_with_options(origin, None, options)
            .await
            .is_err()
    );
    request(&faults, Fault::Restart(destination)).await?;
    let returned = ready(destination).await?;
    returned.set_domain(Some(domain())).await;
    wait_for_state(&returned, Some(&owner)).await?;
    wait_for_voters(observer, &NODES).await?;
    trace.record(
        "observer",
        format!("{destination} reopened its stores and served the graph"),
    );

    let coordinator_client = ready(coordinator).await?;
    coordinator_client.set_domain(Some(domain())).await;
    let relocation =
        format!("RELOCATE DEDUPLICATOR dedupe ONTO NODE {destination} IGNORE PREFERENCES;");
    let relocation = coordinator_client.prepare_execution(relocation).await;
    let original_attempt = relocation.clone();
    let domain = domain();
    pauses.pause_ownership_handoff_commit(domain.clone());
    let moving = AbortOnDropHandle::new(spawn(async move {
        coordinator_client.execute_prepared(&original_attempt).await
    }));
    timeout(
        READY,
        pauses.wait_for_ownership_handoff_commit_pause(&domain),
    )
    .await
    .map_err(|_| io::Error::other("relocation never reached the commit pause"))?;
    trace.record(
        "observer",
        format!("moving the deduplicator from {source} to {destination}"),
    );
    request(&faults, Fault::Crash(coordinator)).await?;
    trace.record("observer", format!("crashed leader {coordinator}"));
    // The observer abandons the failed connection and keeps the admitted command's identity.
    moving.abort();
    match moving.await {
        Ok(Ok(outcome)) if outcome.succeeded() => {
            return Err(io::Error::other(
                "the move completed before its paused commit",
            ));
        }
        // The abort ended the observer's wait, or the move ended without completing.
        Ok(_) | Err(nervix_primitives::task::Cancelled) => {}
    }
    pauses.release_ownership_handoff_commit_pause(&domain);
    let elected = observe_leader(survivor, Some(&leader)).await?;
    trace.record(
        "observer",
        format!("leader {coordinator} crashed during the move, elected {elected}"),
    );
    let outcome = timeout(READY, survivor.execute_prepared(&relocation))
        .await
        .map_err(|_| io::Error::other("the surviving nodes never answered the admitted move"))?
        .map_err(|report| io::Error::other(report.into_error()))?;
    if !outcome.succeeded() {
        return Err(io::Error::other(format!(
            "the admitted move failed on the surviving nodes: {}",
            outcome.message
        )));
    }
    trace.record("observer", "the surviving nodes answered the admitted move");
    let destination = destination
        .parse()
        .assured("the destination is a valid node name");
    wait_for_state(survivor, Some(&destination)).await?;
    trace.record(
        "observer",
        format!("deduplicator on {destination} kept its key after the move"),
    );
    Ok(())
}

/// The first owner saves more keys while its replica is partitioned. The replica takes over from
/// its lower checkpoint, publishes a different key in its newer owner history, and gives that
/// checkpoint to a third node. The former owner returns with its higher local number. A second
/// failover must keep the successor's key rather than choosing the former owner's older history.
async fn former_owner_history_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let [first, ..] = sessions;
    let leader_host = host_name(leader)?;
    let preferred_owner = NODES
        .into_iter()
        .find(|name| *name != leader_host)
        .assured("the fixture has a non-leader owner");
    command(first, "CREATE UNPACED DOMAIN replay_domain;").await?;
    first.set_domain(Some(domain())).await;
    command(first, "BEGIN;").await?;
    command(first, GRAPH).await?;
    command(first, "COMMIT;").await?;
    command(first, "START;").await?;
    command(
        first,
        &format!("RELOCATE DEDUPLICATOR dedupe ONTO NODE {preferred_owner} IGNORE PREFERENCES;"),
    )
    .await?;
    publish(first, EVENT_KEY).await?;
    let expected_owner: ClusterNodeName = preferred_owner
        .parse()
        .assured("the preferred owner is a fixture node");
    let owner = wait_for_state(first, Some(&expected_owner)).await?;
    let owner_host = host_name(&owner)?;
    let described = command(first, "DESCRIBE DEDUPLICATOR dedupe;").await?;
    let replica = described
        .message
        .lines()
        .find_map(|line| line.trim().strip_prefix("replicas: "))
        .and_then(|replicas| replicas.split(',').map(str::trim).find(|name| *name != "-"))
        .ok_or_else(|| io::Error::other("the deduplicator has no replica"))?;
    let replica_host = NODES
        .into_iter()
        .find(|name| *name == replica)
        .ok_or_else(|| io::Error::other(format!("the replica {replica} is no fixture node")))?;
    let coordinator = NODES
        .into_iter()
        .find(|name| *name != owner_host && *name != replica_host)
        .assured("the fixture has one node other than the owner and replica");
    trace.record(
        "observer",
        format!("former owner {owner_host}, replica {replica_host}"),
    );
    for relocation in [
        format!("RELOCATE INGESTOR ingest ONTO NODE {owner_host} IGNORE PREFERENCES;"),
        format!("RELOCATE RELAY inbound ONTO NODE {owner_host} IGNORE PREFERENCES;"),
        format!("RELOCATE RELAY deduped ONTO NODE {owner_host} IGNORE PREFERENCES;"),
    ] {
        consume_budget().await;
        command(first, &relocation).await?;
    }

    // The original owner stores a higher local number while its replica is cut off. A successor
    // recovered from that replica will publish a lower number in a later committed history.
    sleep(Duration::from_secs(3)).await;
    let owner_client = ready(owner_host).await?;
    owner_client.set_domain(Some(domain())).await;
    request(faults, Fault::Partition(replica_host)).await?;
    for key in [EVENT_KEY + 1, EVENT_KEY + 2] {
        publish(&owner_client, key).await?;
        sleep(Duration::from_secs(2)).await;
    }
    wait_for_checkpoint_keys(&owner_client, Some(&owner), &[1, 2, 3]).await?;
    request(faults, Fault::Crash(owner_host)).await?;
    request(faults, Fault::Repair(replica_host)).await?;
    let observer = ready(coordinator).await?;
    observer.set_domain(Some(domain())).await;
    let promoted: ClusterNodeName = replica_host
        .parse()
        .assured("the replica is a valid node name");
    wait_for_checkpoint_keys(&observer, Some(&promoted), &[1]).await?;
    command(
        &observer,
        "ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 1, NODE_UNAVAILABILITY_TIMEOUT = 4s;",
    )
    .await?;
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(described) = command(&observer, "DESCRIBE DEDUPLICATOR dedupe;").await
                && described
                    .message
                    .lines()
                    .any(|line| line.trim() == format!("replicas: {coordinator}"))
            {
                break;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the successor never assigned the coordinator as its replica"))?;
    publish(&observer, EVENT_KEY + 3).await?;
    wait_for_checkpoint_keys(&observer, Some(&promoted), &[1, 4]).await?;
    trace.record("observer", format!("{replica_host} published key 4"));

    request(faults, Fault::Partition(owner_host)).await?;
    request(faults, Fault::Restart(owner_host)).await?;
    sleep(Duration::from_secs(2)).await;
    request(faults, Fault::Repair(owner_host)).await?;
    sleep(Duration::from_secs(15)).await;
    let described = command(&observer, "DESCRIBE DEDUPLICATOR dedupe;").await?;
    let replicas = described
        .message
        .lines()
        .find_map(|line| line.trim().strip_prefix("replicas: "));
    trace.record(
        "observer",
        format!("before successor loss: replicas {replicas:?}"),
    );
    if replicas != Some(coordinator) {
        return Err(io::Error::other(format!(
            "the successor lost its assigned replica before the final crash: {replicas:?}"
        )));
    }
    request(faults, Fault::Crash(replica_host)).await?;
    let recovered = match wait_for_checkpoint_keys(&observer, None, &[1, 4]).await {
        Ok(owner) => owner,
        Err(error) => {
            let observed_keys = command(&observer, "SHOW DEDUPLICATOR dedupe STATE keys;")
                .await
                .ok()
                .and_then(|outcome| outcome.state)
                .and_then(|state| match state.result {
                    StateInspectionResult::Table(table) => checkpoint_keys(&table),
                    _ => None,
                });
            let observed_owner = command(&observer, "DESCRIBE DEDUPLICATOR dedupe;")
                .await
                .ok()
                .and_then(|outcome| described_owner(&outcome.message).map(str::to_owned));
            return Err(io::Error::other(format!(
                "{error}; observed keys {observed_keys:?}, owner {observed_owner:?}"
            )));
        }
    };
    trace.record(
        "observer",
        format!("{recovered} took over with the successor's keys, not the former owner's"),
    );
    Ok(())
}

async fn restarted_owner_history_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: &mpsc::Sender<FaultRequest>,
    leader: &ClusterNodeName,
) -> io::Result<()> {
    let [first, ..] = sessions;
    let coordinator = host_name(leader)?;
    command(first, &format!("CORDON NODE {coordinator};")).await?;
    command(first, "CREATE UNPACED DOMAIN replay_domain;").await?;
    first.set_domain(Some(domain())).await;
    command(first, "BEGIN;").await?;
    command(first, GRAPH).await?;
    command(first, "COMMIT;").await?;
    command(first, "START;").await?;
    publish(first, EVENT_KEY).await?;
    let owner = wait_for_state(first, None).await?;
    let owner_host = host_name(&owner)?;
    let described = command(first, "DESCRIBE DEDUPLICATOR dedupe;").await?;
    let replica = described
        .message
        .lines()
        .find_map(|line| line.trim().strip_prefix("replicas: "))
        .and_then(|replicas| replicas.split(',').map(str::trim).find(|name| *name != "-"))
        .ok_or_else(|| io::Error::other("the deduplicator has no replica"))?;
    let replica_host = NODES
        .into_iter()
        .find(|name| *name == replica)
        .ok_or_else(|| io::Error::other(format!("the replica {replica} is no fixture node")))?;
    trace.record(
        "observer",
        format!("owner {owner_host}, replica {replica_host}, coordinator {coordinator}"),
    );

    // A graceful stop saves the seed. Later publications go to the replica without a scheduled
    // owner save, so a restart from disk must start a new committed checkpoint history.
    command(first, "STOP;").await?;
    command(
        first,
        "ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 10m, NODE_UNAVAILABILITY_TIMEOUT = \
         2m;",
    )
    .await?;
    command(first, "START;").await?;
    for key in [EVENT_KEY + 1, EVENT_KEY + 2] {
        publish(first, key).await?;
    }
    wait_for_checkpoint_keys(first, Some(&owner), &[1, 2, 3]).await?;
    sleep(Duration::from_secs(3)).await;
    // Keep the owner connected to the leader. While it is down, the isolated replica cannot form
    // a quorum with the leader and replace the owner before this restart tests its new history.
    request(faults, Fault::Partition(replica_host)).await?;
    request(faults, Fault::Crash(owner_host)).await?;
    request(faults, Fault::Restart(owner_host)).await?;
    request(faults, Fault::Repair(replica_host)).await?;
    let observer = ready(coordinator).await?;
    observer.set_domain(Some(domain())).await;
    // A forced ending restores the owner's last periodic save. The two later keys may be lost in
    // that crash; recovering them is not the checkpoint-lineage contract. The replica must follow
    // the restarted owner's newly published state, whatever that save contained.
    let (resumed_owner, resumed_keys) =
        wait_for_checkpoint_keys_containing(&observer, &[EVENT_KEY]).await?;
    trace.record(
        "observer",
        format!(
            "{owner_host} returned; committed owner {resumed_owner} serves keys {resumed_keys:?}"
        ),
    );

    publish_after_repair(&observer, EVENT_KEY + 3).await?;
    wait_for_checkpoint_keys_containing(&observer, &[EVENT_KEY, EVENT_KEY + 3]).await?;
    sleep(Duration::from_secs(15)).await;
    let (published_owner, published_keys) =
        wait_for_checkpoint_keys_containing(&observer, &[EVENT_KEY, EVENT_KEY + 3]).await?;
    trace.record(
        "observer",
        format!("{published_owner} published its current keys {published_keys:?}"),
    );
    let described = command(&observer, "DESCRIBE DEDUPLICATOR dedupe;").await?;
    let current_replica = described
        .message
        .lines()
        .find_map(|line| line.trim().strip_prefix("replicas: "))
        .and_then(|replicas| replicas.split(',').map(str::trim).find(|name| *name != "-"))
        .ok_or_else(|| io::Error::other("the current deduplicator has no replica"))?;
    let promoted: ClusterNodeName = current_replica
        .parse()
        .map_err(|_| io::Error::other(format!("{current_replica} is not a fixture node")))?;
    command(
        &observer,
        "ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;",
    )
    .await?;
    request(faults, Fault::Crash(host_name(&published_owner)?)).await?;
    wait_for_checkpoint_keys(&observer, Some(&promoted), &published_keys).await?;
    trace.record(
        "observer",
        format!("{promoted} took over with the current owner's published keys"),
    );
    Ok(())
}

async fn replica_freshness_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: mpsc::Sender<FaultRequest>,
    leader: ClusterNodeName,
) -> io::Result<()> {
    let [first, ..] = sessions;
    let coordinator = host_name(&leader)?;
    // The leader takes no unit, so neither the owner nor the replica is the node that decides the
    // failover.
    command(first, &format!("CORDON NODE {coordinator};")).await?;
    command(first, "CREATE UNPACED DOMAIN replay_domain;").await?;
    first.set_domain(Some(domain())).await;
    command(first, "BEGIN;").await?;
    command(first, GRAPH).await?;
    command(first, "COMMIT;").await?;
    command(first, "START;").await?;
    publish(first, EVENT_KEY).await?;
    let owner = wait_for_state(first, None).await?;
    let described = command(first, "DESCRIBE DEDUPLICATOR dedupe;").await?;
    let replica = described
        .message
        .lines()
        .find_map(|line| line.trim().strip_prefix("replicas: "))
        .and_then(|replicas| replicas.split(',').map(str::trim).find(|name| *name != "-"))
        .ok_or_else(|| io::Error::other("the deduplicator has no replica"))?
        .to_owned();
    let replica_host = NODES
        .into_iter()
        .find(|name| *name == replica)
        .ok_or_else(|| io::Error::other(format!("the replica {replica} is no fixture node")))?;
    let owner_host = host_name(&owner)?;
    trace.record(
        "observer",
        format!("deduplicator owned by {owner_host} with replica {replica_host}"),
    );
    // The ingestor and both relays run beside the owner, so cutting the replica off leaves the
    // owner its input and its output.
    for relocation in [
        format!("RELOCATE INGESTOR ingest ONTO NODE {owner_host} IGNORE PREFERENCES;"),
        format!("RELOCATE RELAY inbound ONTO NODE {owner_host} IGNORE PREFERENCES;"),
        format!("RELOCATE RELAY deduped ONTO NODE {owner_host} IGNORE PREFERENCES;"),
    ] {
        consume_budget().await;
        command(first, &relocation).await?;
    }
    request(&faults, Fault::Partition(replica_host)).await?;
    publish(first, EVENT_KEY + 1).await?;
    // A one-second save takes the key and offers it to the replica, whose link is down. A save
    // makes a revision only when the state changed, so no later save offers anything. The link is
    // repaired well within the node unavailability timeout, so membership keeps the replica.
    sleep(Duration::from_secs(3)).await;
    trace.record(
        "observer",
        format!("saved a second key while {replica_host} was cut off"),
    );
    request(&faults, Fault::Repair(replica_host)).await?;
    // The offer the save made waits for the replica's answer over a connection the partition broke.
    // Once pings end that connection, the owner sends the offer again over a new one.
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(described) = command(first, "DESCRIBE DEDUPLICATOR dedupe;").await
                && described.message.lines().any(|line| {
                    line.trim()
                        .strip_prefix("replicas: ")
                        .is_some_and(|replicas| {
                            replicas.split(',').any(|name| name.trim() == replica)
                        })
                })
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{replica_host} left the deduplicator's replicas")))?;
    trace.record("observer", format!("{replica_host} is still the replica"));
    // Pings find the broken connection within one ping interval and timeout of the partition, 5 s
    // and 2.5 s at the 10 s node unavailability timeout; dialing again, the offer and one catch-up
    // round take well under the rest.
    sleep(Duration::from_secs(15)).await;
    let (_, survivor) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name != owner_host)
        .assured("two of the three nodes survive the owner");
    survivor.set_domain(Some(domain())).await;
    request(&faults, Fault::Crash(owner_host)).await?;
    trace.record("observer", format!("crashed owner {owner_host}"));
    let promoted: ClusterNodeName = replica.parse().assured("the replica is a valid node name");
    let last_seen = StdArc::new(nervix_primitives::sync::blocking::Mutex::new(String::new()));
    let seen = last_seen.clone();
    timeout(READY, async move {
        loop {
            consume_budget().await;
            match command(survivor, "SHOW DEDUPLICATOR dedupe STATE keys;").await {
                Ok(outcome) => {
                    if let Some(state) = outcome.state
                        && let StateInspectionResult::Table(table) = state.result
                    {
                        let owner = command(survivor, "DESCRIBE DEDUPLICATOR dedupe;")
                            .await
                            .ok()
                            .and_then(|described| {
                                described_owner(&described.message)
                                    .and_then(|owner| owner.parse::<ClusterNodeName>().ok())
                            });
                        *seen.lock() = format!("rows {} owner {owner:?}", table.rows);
                        if table.rows == 2 && owner.as_ref() == Some(&promoted) {
                            return;
                        }
                    }
                }
                Err(error) => *seen.lock() = error.to_string(),
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "the promoted replica never served both keys its owner published; last seen: {}",
            last_seen.lock()
        ))
    })?;
    trace.record(
        "observer",
        format!("{replica_host} took over with both keys"),
    );
    Ok(())
}

/// How soon a statement through the third node must commit while the leader cannot reach one
/// follower. A failover swap that waited for the lost follower's deliveries would hold the
/// leader's application of every revision until the 30-second entity gate deadline.
const ONE_WAY_LOSS_STATEMENT_BOUND: Duration = Duration::from_secs(10);
/// How long the third node keeps committing statements after it reports the follower lost: longer
/// than one entity gate deadline, so a swap that waits on the lost follower holds one of them.
const ONE_WAY_LOSS_WINDOW: Duration = Duration::from_secs(45);
/// The pause between two statements of that window.
const ONE_WAY_LOSS_STATEMENT_INTERVAL: Duration = Duration::from_secs(1);

/// A one-way loss separates the leader from the follower it delivers to: either the relay that
/// its ingestor feeds or the emitter that its relay feeds. The two nodes that can communicate
/// keep a quorum, so statements through the third node must commit within their bound for the
/// whole window after the follower is reported lost.
async fn one_way_loss_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    target: OneWayLossTarget,
) -> io::Result<()> {
    let sender = host_name(&leader)?;
    let mut followers = NODES
        .into_iter()
        .zip(sessions)
        .filter(|(name, _)| *name != sender);
    let (receiver, _) = followers
        .next()
        .assured("three nodes leave a follower beside the leader");
    let (bystander, bystander_session) = followers
        .next()
        .assured("three nodes leave a second follower beside the leader");
    let (_, sender_session) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == sender)
        .assured("the fixture opened one client session on the leader's host");
    command(sender_session, "CREATE UNPACED DOMAIN replay_domain;").await?;
    for session in sessions {
        consume_budget().await;
        session.set_domain(Some(domain())).await;
    }
    command(sender_session, "BEGIN;").await?;
    command(sender_session, GRAPH).await?;
    if target == OneWayLossTarget::Emitter {
        command(
            sender_session,
            "CREATE CLIENT CONSUMER EMITTER output FROM inbound TO SCHEMA event
             MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
             INHERIT ALL BATCH MAX MESSAGES 1 MAX SIZE 4MiB FLUSH IMMEDIATE;",
        )
        .await?;
    }
    command(sender_session, "COMMIT;").await?;
    command(sender_session, "START;").await?;
    command(
        sender_session,
        &format!("RELOCATE INGESTOR ingest ONTO NODE {sender} IGNORE PREFERENCES;"),
    )
    .await?;
    let (from, to) = match target {
        OneWayLossTarget::RelayOwner => {
            command(
                sender_session,
                &format!("RELOCATE RELAY inbound ONTO NODE {receiver} IGNORE PREFERENCES;"),
            )
            .await?;
            publish(sender_session, EVENT_KEY).await?;
            wait_for_state(sender_session, None).await?;
            trace.record(
                "observer",
                format!("ingestor ingest on {sender} feeds relay inbound on {receiver}"),
            );
            (sender, receiver)
        }
        OneWayLossTarget::Emitter => {
            for entity in ["RELAY inbound", "RELAY deduped", "DEDUPLICATOR dedupe"] {
                command(
                    sender_session,
                    &format!("RELOCATE {entity} ONTO NODE {sender} IGNORE PREFERENCES;"),
                )
                .await?;
            }
            command(
                sender_session,
                &format!("RELOCATE EMITTER output ONTO NODE {receiver} IGNORE PREFERENCES;"),
            )
            .await?;
            let owner = format!("owner={sender}");
            let replica = format!("replicas={receiver}");
            wait_for_status_line(
                sender_session,
                "ingestor",
                "ingest",
                "on the sender with a replica on the emitter's server",
                |fields| fields.contains(&owner.as_str()) && fields.contains(&replica.as_str()),
            )
            .await?;
            pauses.pause_remote_relay_admission(DOMAIN);
            trace.record(
                "observer",
                format!("relay inbound on {sender} feeds emitter output on {receiver}"),
            );
            (receiver, sender)
        }
    };
    let sending = AbortOnDropHandle::new(spawn(keep_sending(sender_session.clone())));
    if target == OneWayLossTarget::Emitter {
        timeout(READY, pauses.wait_for_remote_relay_admission_pause(DOMAIN))
            .await
            .map_err(|_| io::Error::other("the batch never reached the emitter's node"))?;
    }
    request(&faults, Fault::OneWayLoss { from, to }).await?;
    trace.record(
        "observer",
        format!("{from} loses every packet it sends to {to}"),
    );
    if target == OneWayLossTarget::Emitter {
        pauses.release_remote_relay_admission_pause(DOMAIN);
    }
    wait_for_node_recorded_lost(bystander_session, receiver).await?;
    trace.record(
        "observer",
        format!("{bystander} reports the run of {receiver} recorded lost"),
    );
    let window_ends = Instant::now() + ONE_WAY_LOSS_WINDOW;
    let mut committed = 0_u32;
    while Instant::now() < window_ends {
        consume_budget().await;
        let statement = format!("CREATE SCHEMA during_one_way_loss_{committed} ( id I64 );");
        let answer = timeout(
            ONE_WAY_LOSS_STATEMENT_BOUND,
            command(bystander_session, &statement),
        )
        .await;
        let Ok(answer) = answer else {
            return Err(io::Error::other(format!(
                "statement {committed} through {bystander} did not commit within {}s while \
                 {sender} could not reach {receiver}",
                ONE_WAY_LOSS_STATEMENT_BOUND.as_secs()
            )));
        };
        answer?;
        committed = committed
            .checked_add(1)
            .assured("one window holds fewer statements than u32 counts");
        sleep(ONE_WAY_LOSS_STATEMENT_INTERVAL).await;
    }
    trace.record(
        "observer",
        format!("{bystander} committed {committed} statements, each within its bound"),
    );
    // Finish delivery cleanup while the simulated hosts can still run it.
    sending.abort();
    match sending.await {
        Ok(_) | Err(nervix_primitives::task::Cancelled) => {}
    }
    request(&faults, Fault::Repair(receiver)).await?;
    command(bystander_session, "STOP;").await?;
    Ok(())
}

/// Sends one-row batches through `client` until it is dropped, so a delivery from the ingestor to
/// its relay is on its way whenever the loss begins. A send the loss holds keeps waiting.
async fn keep_sending(client: Client) -> io::Result<()> {
    let producer = open_event_producer(&client).await?;
    let mut key = EVENT_KEY;
    loop {
        consume_budget().await;
        key = key
            .checked_add(1)
            .assured("the window sends far fewer batches than i64 counts");
        send_event(&producer, key).await?;
        sleep(POLL).await;
    }
}

/// The nodes a relocation of the deduplicator involves: the leader that runs it, the deduplicator's
/// owner and the third node it moves to.
struct MoveRoles {
    coordinator: &'static str,
    source: &'static str,
    destination: &'static str,
}

impl MoveRoles {
    fn of(leader: &ClusterNodeName, owner: &ClusterNodeName) -> io::Result<Self> {
        let coordinator = host_name(leader)?;
        let source = host_name(owner)?;
        if source == coordinator {
            return Err(io::Error::other(
                "the move needs a state owner other than the leader",
            ));
        }
        let destination = NODES
            .into_iter()
            .find(|name| *name != coordinator && *name != source)
            .assured("the leader and the state owner leave a third node to receive the state");
        Ok(Self {
            coordinator,
            source,
            destination,
        })
    }

    fn source_node(&self) -> ClusterNodeName {
        self.source
            .parse()
            .assured("the source is a valid node name")
    }

    fn destination_node(&self) -> ClusterNodeName {
        self.destination
            .parse()
            .assured("the destination is a valid node name")
    }
}

/// How long the link between the deduplicator's owner and the leader stays severed: well under the
/// cluster's unavailability timeout, so the cut costs the move time and loses no node.
const SEVERED: Duration = Duration::from_secs(2);

/// Relocates the deduplicator from its owner to the third node while `fault` strikes, and checks
/// through the client interface that the move is recorded beside the unit, that its command answers
/// once with the move it made, that the move ends, that the deduplicator holds its key on its new
/// node before anything else arrives, and that admission is open again.
async fn move_plan(
    trace: SemanticTrace,
    sessions: [&Client; NODES.len()],
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    roles: MoveRoles,
    fault: MoveFault,
) -> io::Result<()> {
    let (_, survivor) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == roles.source)
        .assured("the fixture opened one client session on the source host");
    let (_, destination_session) = NODES
        .into_iter()
        .zip(sessions)
        .find(|(name, _)| *name == roles.destination)
        .assured("the fixture opened one client session on the destination host");
    let coordinator = ready(roles.coordinator).await?;
    coordinator.set_domain(Some(domain())).await;
    let relocation = coordinator
        .prepare_execution(format!(
            "RELOCATE DEDUPLICATOR dedupe ONTO NODE {} IGNORE PREFERENCES;",
            roles.destination
        ))
        .await;
    let attempt = relocation.clone();
    let domain = domain();
    let answer = match fault {
        MoveFault::LeaderLostBeforeSwitch => {
            pauses.pause_ownership_handoff_commit(domain.clone());
            let moving = AbortOnDropHandle::new(spawn(async move {
                coordinator.execute_prepared(&attempt).await
            }));
            timeout(
                READY,
                pauses.wait_for_ownership_handoff_commit_pause(&domain),
            )
            .await
            .map_err(|_| io::Error::other("the relocation never reached its switch"))?;
            expect_move_line(survivor, roles.source, "preparing").await?;
            trace.record(
                "observer",
                format!("the move to {} is recorded preparing", roles.destination),
            );
            request(&faults, Fault::Crash(roles.coordinator)).await?;
            abandon(moving).await?;
            pauses.release_ownership_handoff_commit_pause(&domain);
            resume(&trace, survivor, &relocation, roles.coordinator).await?
        }
        MoveFault::LeaderLostAfterSwitch => {
            pauses.pause_ownership_handoff_activation(domain.clone());
            let moving = AbortOnDropHandle::new(spawn(async move {
                coordinator.execute_prepared(&attempt).await
            }));
            timeout(
                READY,
                pauses.wait_for_ownership_handoff_activation_pause(&domain),
            )
            .await
            .map_err(|_| io::Error::other("the relocation never reached its activation"))?;
            expect_move_line(survivor, roles.destination, "switched").await?;
            trace.record(
                "observer",
                format!("the move to {} is recorded switched", roles.destination),
            );
            request(&faults, Fault::Crash(roles.coordinator)).await?;
            abandon(moving).await?;
            pauses.release_ownership_handoff_activation_pause(&domain);
            resume(&trace, survivor, &relocation, roles.coordinator).await?
        }
        MoveFault::ReturningSourceAcrossLeaderChangeBeforeSwitch => {
            pauses.pause_ownership_handoff_commit(domain.clone());
            let moving = AbortOnDropHandle::new(spawn(async move {
                coordinator.execute_prepared(&attempt).await
            }));
            timeout(
                READY,
                pauses.wait_for_ownership_handoff_commit_pause(&domain),
            )
            .await
            .map_err(|_| io::Error::other("the relocation never reached its switch"))?;
            expect_move_line(destination_session, roles.source, "preparing").await?;
            pauses.hold_run_admission_decision(roles.source_node());
            request(&faults, Fault::Crash(roles.source)).await?;
            request(&faults, Fault::Restart(roles.source)).await?;
            request(&faults, Fault::Crash(roles.coordinator)).await?;
            abandon(moving).await?;
            pauses.release_ownership_handoff_commit_pause(&domain);
            pauses.release_run_admission_decision(&roles.source_node());
            trace.record(
                "observer",
                format!(
                    "{} returned and leader {} crashed before the switch",
                    roles.source, roles.coordinator
                ),
            );
            resume(&trace, destination_session, &relocation, roles.coordinator).await?
        }
        MoveFault::ReturningSourceAcrossLeaderChangeAfterSwitch => {
            pauses.pause_ownership_handoff_activation(domain.clone());
            let moving = AbortOnDropHandle::new(spawn(async move {
                coordinator.execute_prepared(&attempt).await
            }));
            timeout(
                READY,
                pauses.wait_for_ownership_handoff_activation_pause(&domain),
            )
            .await
            .map_err(|_| io::Error::other("the relocation never reached its activation"))?;
            expect_move_line(destination_session, roles.destination, "switched").await?;
            pauses.hold_run_admission_decision(roles.source_node());
            request(&faults, Fault::Crash(roles.source)).await?;
            request(&faults, Fault::Restart(roles.source)).await?;
            request(&faults, Fault::Crash(roles.coordinator)).await?;
            abandon(moving).await?;
            pauses.release_ownership_handoff_activation_pause(&domain);
            pauses.release_run_admission_decision(&roles.source_node());
            trace.record(
                "observer",
                format!(
                    "{} returned and leader {} crashed after the switch",
                    roles.source, roles.coordinator
                ),
            );
            resume(&trace, destination_session, &relocation, roles.coordinator).await?
        }
        MoveFault::DestinationRestartedBeforeSwitch => {
            pauses.pause_ownership_handoff_commit(domain.clone());
            pauses.hold_node_record_announcement(roles.destination_node());
            let moving = AbortOnDropHandle::new(spawn(async move {
                coordinator.execute_prepared(&attempt).await
            }));
            timeout(
                READY,
                pauses.wait_for_ownership_handoff_commit_pause(&domain),
            )
            .await
            .map_err(|_| io::Error::other("the relocation never reached its switch"))?;
            request(&faults, Fault::Crash(roles.destination)).await?;
            request(&faults, Fault::Restart(roles.destination)).await?;
            trace.record(
                "observer",
                format!(
                    "{} restarted after it confirmed its copy",
                    roles.destination
                ),
            );
            pauses.release_ownership_handoff_commit_pause(&domain);
            wait_for_dedupe_line(survivor, |line| {
                line.contains(&format!("owner={}", roles.destination))
            })
            .await?;
            trace.record(
                "observer",
                format!("the move switched to the restarted {}", roles.destination),
            );
            pauses.release_node_record_announcement(&roles.destination_node());
            settle(moving).await?
        }
        MoveFault::SourceCutOffDuringPreparation => {
            request(&faults, Fault::Sever(roles.source, roles.coordinator)).await?;
            let moving = AbortOnDropHandle::new(spawn(async move {
                coordinator.execute_prepared(&attempt).await
            }));
            sleep(SEVERED).await;
            request(&faults, Fault::Mend(roles.source, roles.coordinator)).await?;
            trace.record(
                "observer",
                format!(
                    "{} and leader {} were cut off while the move prepared",
                    roles.source, roles.coordinator
                ),
            );
            settle(moving).await?
        }
    };
    let moved = format!(
        "relocated 1 of 1 execution unit(s) onto node '{}'",
        roles.destination
    );
    if !answer.succeeded() || !answer.message.contains(&moved) {
        return Err(io::Error::other(format!(
            "the relocation did not answer with the move it made: {}",
            answer.message
        )));
    }
    trace.record(
        "observer",
        "the relocation answered once with the move it made",
    );
    let observer = match fault {
        MoveFault::ReturningSourceAcrossLeaderChangeBeforeSwitch
        | MoveFault::ReturningSourceAcrossLeaderChangeAfterSwitch => destination_session,
        _ => survivor,
    };
    wait_for_dedupe_line(observer, |line| !line.contains("move=")).await?;
    wait_for_state(observer, Some(&roles.destination_node())).await?;
    trace.record(
        "observer",
        format!(
            "the move ended and the deduplicator kept its key on {}",
            roles.destination
        ),
    );
    publish(observer, EVENT_KEY).await?;
    trace.record("observer", "admission is open again after the move");
    Ok(())
}

/// Waits for a leader other than `lost`, then executes the admitted relocation again through
/// `survivor` with its original identity, and answers what it answered.
async fn resume(
    trace: &SemanticTrace,
    survivor: &Client,
    relocation: &ExecutionHandle,
    lost: &str,
) -> io::Result<CommandOutcome> {
    let lost_node = lost.parse().assured("the lost leader is a valid node name");
    let elected = observe_leader(survivor, Some(&lost_node)).await?;
    trace.record(
        "observer",
        format!("leader {lost} crashed during the move, elected {elected}"),
    );
    timeout(READY, survivor.execute_prepared(relocation))
        .await
        .map_err(|_| io::Error::other("the surviving nodes never answered the admitted move"))?
        .map_err(|report| io::Error::other(report.into_error()))
}

/// Abandons an attempt that ran through a leader which crashed: the connection failed, and only the
/// admitted command's identity is kept.
async fn abandon<E>(moving: AbortOnDropHandle<Result<CommandOutcome, E>>) -> io::Result<()> {
    moving.abort();
    match moving.await {
        Ok(Ok(outcome)) if outcome.succeeded() => Err(io::Error::other(
            "the move completed before the step it was held at",
        )),
        Ok(_) | Err(nervix_primitives::task::Cancelled) => Ok(()),
    }
}

/// Waits for an attempt whose node survived, within the observer's bound, and answers its outcome.
async fn settle<E: std::error::Error + Send + Sync + 'static>(
    moving: AbortOnDropHandle<Result<CommandOutcome, error_stack::Report<E>>>,
) -> io::Result<CommandOutcome> {
    timeout(READY, moving)
        .await
        .map_err(|_| io::Error::other("the relocation never answered"))?
        .map_err(io::Error::other)?
        .map_err(|report| io::Error::other(report.into_error()))
}

/// Waits until the status `client` serves shows the deduplicator on `owner`, taking part in a
/// planned move in `phase`.
async fn expect_move_line(client: &Client, owner: &str, phase: &str) -> io::Result<()> {
    let wanted = [
        format!("owner={owner}"),
        "move_kind=planned".to_string(),
        format!("move_phase={phase}"),
    ];
    wait_for_dedupe_line(client, |line| {
        wanted.iter().all(|part| line.contains(part.as_str()))
    })
    .await
}

/// Waits until the deduplicator's line in the status `client` serves satisfies `wanted`.
async fn wait_for_dedupe_line(client: &Client, wanted: impl Fn(&str) -> bool) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW CLUSTER STATUS;").await
                && let Some(line) = outcome
                    .message
                    .lines()
                    .find(|line| line.contains("kind=deduplicator name=dedupe"))
                && wanted(line)
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the deduplicator's status line never showed the move's state"))
}

async fn request(faults: &mpsc::Sender<FaultRequest>, fault: Fault) -> io::Result<()> {
    let (applied, acknowledgement) = oneshot::channel();
    faults
        .send(FaultRequest { fault, applied })
        .await
        .map_err(|_| io::Error::other("the fault controller ended"))?;
    acknowledgement.await.map_err(io::Error::other)
}

async fn entity_drain_fault_plan(
    trace: SemanticTrace,
    observer: &Client,
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    owner: ClusterNodeName,
    fault: DrainFault,
) -> io::Result<()> {
    let coordinator = host_name(&leader)?;
    let source = host_name(&owner)?;
    let destination = NODES
        .into_iter()
        .find(|node| *node != coordinator && *node != source)
        .assured("a third node is available to receive the state");
    assert_ne!(
        source, coordinator,
        "this question crosses a real interconnect"
    );
    if fault == DrainFault::Ceiling {
        command(observer, "ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 5s;").await?;
    }
    let client = ready(coordinator).await?;
    client.set_domain(Some(domain())).await;
    let command_text =
        format!("RELOCATE DEDUPLICATOR dedupe ONTO NODE {destination} IGNORE PREFERENCES;");
    let relocation = client.prepare_execution(command_text).await;
    let original = relocation.clone();
    let domain = domain();
    pauses.pause_entity_drain_on(owner.clone(), domain.clone());
    let started = Instant::now();
    let moving = AbortOnDropHandle::new(spawn(
        async move { client.execute_prepared(&original).await },
    ));
    timeout(READY, pauses.wait_for_entity_drain_pause(&owner, &domain))
        .await
        .map_err(|_| io::Error::other("the former owner did not receive the drain question"))?;
    trace.record(
        "observer",
        format!("the drain question is held on {source}"),
    );

    match fault {
        DrainFault::Partition => request(&faults, Fault::Partition(source)).await?,
        DrainFault::Restart => {
            request(&faults, Fault::Crash(source)).await?;
            request(&faults, Fault::Restart(source)).await?;
        }
        DrainFault::LeaderLoss => {
            request(&faults, Fault::Crash(coordinator)).await?;
            moving.abort();
            let _ = moving.await;
            pauses.release_entity_drain_pause(&owner, &domain);
            let survivor = ready(source).await?;
            survivor.set_domain(Some(domain)).await;
            let elected = observe_leader(&survivor, Some(&leader)).await?;
            trace.record(
                "observer",
                format!("leader {elected} can answer the original move"),
            );
            let outcome = timeout(READY, survivor.execute_prepared(&relocation))
                .await
                .map_err(|_| io::Error::other("the surviving nodes did not answer the move"))?
                .map_err(|report| io::Error::other(report.into_error()))?;
            assert!(
                outcome.succeeded(),
                "the surviving nodes answered: {}",
                outcome.message
            );
            let destination = destination
                .parse()
                .assured("the fixture's destination is a node name");
            wait_for_state(&survivor, Some(&destination)).await?;
            return Ok(());
        }
        DrainFault::Ceiling => {}
    }

    let outcome = timeout(READY, moving)
        .await
        .map_err(|_| io::Error::other("the coordinator did not answer the interrupted move"))?
        .map_err(io::Error::other)?
        .map_err(|report| io::Error::other(report.into_error()))?;
    assert!(
        !outcome.succeeded(),
        "the coordinator did not hear that the former owner drained"
    );
    match fault {
        DrainFault::Ceiling => {
            assert!(started.elapsed() >= Duration::from_secs(5));
            assert!(
                outcome.message.contains("timed out draining domain"),
                "{}",
                outcome.message
            );
            assert!(
                outcome.message.contains(&format!("pending_node={source}")),
                "{}",
                outcome.message
            );
        }
        DrainFault::Partition | DrainFault::Restart => {
            assert!(
                outcome
                    .message
                    .contains("became unavailable during ownership handoff"),
                "{}",
                outcome.message
            );
        }
        DrainFault::LeaderLoss => unreachable!("the replacement coordinator answers above"),
    }
    trace.record("observer", outcome.message);
    pauses.release_entity_drain_pause(&owner, &domain);
    if fault == DrainFault::Partition {
        request(&faults, Fault::Repair(source)).await?;
    }
    Ok(())
}

/// How long a move whose gate engagement met a broken link may take in all: far below the gate's
/// deadline, so the move cannot have waited for that deadline and must have sent the engagement
/// again as the link returned.
const ENGAGEMENT_RESEND_BOUND: Duration = Duration::from_secs(10);

/// Moves the deduplicator from its owner to the third node while the requests the move sends its
/// former owner meet `fault`.
async fn gate_request_fault_plan(
    trace: SemanticTrace,
    faults: mpsc::Sender<FaultRequest>,
    controls: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    owner: ClusterNodeName,
    fault: GateRequestFault,
) -> io::Result<()> {
    let coordinator = host_name(&leader)?;
    let source = host_name(&owner)?;
    let destination = NODES
        .into_iter()
        .find(|node| *node != coordinator && *node != source)
        .assured("a third node is available to receive the state");
    assert_ne!(
        source, coordinator,
        "the move's requests cross a real interconnect"
    );
    let moved_to: ClusterNodeName = destination
        .parse()
        .assured("the fixture's destination is a node name");
    let domain = domain();
    let client = ready(coordinator).await?;
    client.set_domain(Some(domain.clone())).await;
    if fault == GateRequestFault::RestartedDiscard {
        return restarted_discard_plan(
            trace,
            &faults,
            &controls,
            &client,
            coordinator,
            source,
            destination,
        )
        .await;
    }
    if fault == GateRequestFault::LapsedBarrier {
        return lapsed_barrier_plan(
            trace,
            &faults,
            &controls,
            &client,
            &leader,
            &owner,
            destination,
        )
        .await;
    }
    let relocation =
        format!("RELOCATE DEDUPLICATOR dedupe ONTO NODE {destination} IGNORE PREFERENCES;");
    if fault == GateRequestFault::BrokenEngagement {
        controls.break_link_under_next(owner.clone(), LinkBreakRequest::EntityGateEngagement);
        let started = Instant::now();
        command(&client, &relocation).await?;
        let took = started.elapsed();
        if !controls.link_broke_under(&owner, LinkBreakRequest::EntityGateEngagement) {
            return Err(io::Error::other(
                "the move's engagement never met the broken link",
            ));
        }
        if took >= ENGAGEMENT_RESEND_BOUND {
            return Err(io::Error::other(format!(
                "the move took {took:?} after the link under its engagement broke"
            )));
        }
        wait_for_state(&client, Some(&moved_to)).await?;
        trace.record(
            "observer",
            format!("the engagement to {source} went again once its link returned"),
        );
        return Ok(());
    }

    controls.observe_ownership_handoff_release(domain.clone(), owner.clone());
    controls.pause_ownership_handoff_release(domain.clone());
    let moving = begin_command(&client, relocation);
    timeout(
        READY,
        controls.wait_for_ownership_handoff_release_pause(&domain),
    )
    .await
    .map_err(|_| io::Error::other("the move never reached the release of its holds"))?;
    match fault {
        GateRequestFault::PartitionedRelease => request(&faults, Fault::Partition(source)).await?,
        GateRequestFault::DepartedRelease => request(&faults, Fault::Crash(source)).await?,
        GateRequestFault::BrokenEngagement
        | GateRequestFault::RestartedDiscard
        | GateRequestFault::LapsedBarrier => unreachable!("those plans returned above"),
    }
    controls.release_ownership_handoff_release_pause(&domain);
    let moved = timeout(READY, moving)
        .await
        .map_err(|_| io::Error::other("the move did not answer while its former owner was out"))?
        .map_err(io::Error::other)?;
    moved?;
    trace.record(
        "observer",
        format!("the move completed and left {source}'s release to the background"),
    );
    if fault == GateRequestFault::PartitionedRelease {
        release_costs_no_requests_while_away(&controls, &domain, &owner).await?;
        trace.record(
            "observer",
            format!("the release owed to {source} sent nothing while {source} was away"),
        );
    }

    let repaired = Instant::now();
    let event = match fault {
        GateRequestFault::PartitionedRelease => {
            request(&faults, Fault::Repair(source)).await?;
            OwnershipHandoffReleaseEvent::HoldEnded
        }
        GateRequestFault::DepartedRelease => {
            drop_departed_node(&client, source).await?;
            OwnershipHandoffReleaseEvent::ParticipantLeft
        }
        GateRequestFault::BrokenEngagement
        | GateRequestFault::RestartedDiscard
        | GateRequestFault::LapsedBarrier => unreachable!("those plans returned above"),
    };
    timeout(
        READY,
        controls.wait_for_ownership_handoff_release(&domain, &owner, event),
    )
    .await
    .map_err(|_| io::Error::other(format!("the release owed to {source} never ended")))?;
    eprintln!(
        "the release owed to {source} ended {:?} after its node was repaired or dropped",
        repaired.elapsed()
    );
    trace.record(
        "observer",
        format!("the release owed to {source} ended once its node returned or left"),
    );
    Ok(())
}

/// How long a release owed to a node out of the live set is watched for sends: fifty intervals of
/// the removed 100ms retry.
const AWAY_WINDOW: Duration = Duration::from_secs(5);

/// Requires that the release owed to `owner` sends nothing while `owner` stays away, once its
/// first send found the node unreachable.
async fn release_costs_no_requests_while_away(
    controls: &ConfiguredFaultInjection,
    domain: &DomainName,
    owner: &ClusterNodeName,
) -> io::Result<()> {
    timeout(
        READY,
        controls.wait_for_ownership_handoff_release(
            domain,
            owner,
            OwnershipHandoffReleaseEvent::RetryUnanswered,
        ),
    )
    .await
    .map_err(|_| io::Error::other("the background release never found its node unreachable"))?;
    let before = controls.ownership_handoff_release_unanswered(domain, owner);
    sleep(AWAY_WINDOW).await;
    let sent = controls
        .ownership_handoff_release_unanswered(domain, owner)
        .checked_sub(before)
        .assured("the count of unanswered release requests only grows");
    eprintln!(
        "the release owed to an unreachable node went unanswered {before} time(s) before and \
         {sent} time(s) during {AWAY_WINDOW:?} away"
    );
    if sent != 0 {
        return Err(io::Error::other(format!(
            "the release owed to an unreachable node was sent {sent} more time(s) in \
             {AWAY_WINDOW:?}"
        )));
    }
    Ok(())
}

/// Refuses a prepared forced recovery of the deduplicator's owner and restarts the recovery's
/// destination while the discard of its preparation is owed.
///
/// The coordinator is cordoned, so the recovery prepares on the third node. Severing the
/// coordinator from the owner makes it recover the owner's work; mending the link before the
/// recovery is published brings the owner back, so the publication is refused and its preparation
/// owes a discard. The destination is partitioned before that publication, so the discard cannot
/// reach its first run, and it restarts while the discard is owed.
async fn restarted_discard_plan(
    trace: SemanticTrace,
    faults: &mpsc::Sender<FaultRequest>,
    controls: &ConfiguredFaultInjection,
    client: &Client,
    coordinator: &'static str,
    source: &'static str,
    destination: &'static str,
) -> io::Result<()> {
    let domain = domain();
    command(client, &format!("CORDON NODE {coordinator};")).await?;
    controls.pause_first_forced_recovery_publication(domain.clone());
    request(faults, Fault::Sever(coordinator, source)).await?;
    timeout(
        READY,
        controls.wait_for_forced_recovery_publication_pause(&domain),
    )
    .await
    .map_err(|_| io::Error::other("the coordinator never prepared the owner's recovery"))?;
    trace.record(
        "observer",
        format!("{coordinator} prepared the recovery of {source}'s work on {destination}"),
    );
    request(faults, Fault::Mend(coordinator, source)).await?;
    wait_for_node_live(client, source).await?;
    request(faults, Fault::Partition(destination)).await?;
    controls.release_forced_recovery_publication(&domain);
    trace.record(
        "observer",
        format!(
            "{source} answers again, so its recovery is refused while {destination} is cut off"
        ),
    );
    request(faults, Fault::Crash(destination)).await?;
    request(faults, Fault::Repair(destination)).await?;
    request(faults, Fault::Restart(destination)).await?;
    timeout(READY, controls.wait_for_forced_recovery_discard(&domain))
        .await
        .map_err(|_| {
            io::Error::other(format!(
                "{destination}'s new run never discarded the refused preparation"
            ))
        })?;
    trace.record(
        "observer",
        format!("{destination}'s new run discarded the refused preparation"),
    );
    Ok(())
}

/// How long the cut-off leader stays without a route to a quorum after the move's commit outcome
/// is lost: eight intervals of the removed 100ms retry, while the move stays recorded and its
/// former owner's hold stays in place.
const ISOLATED_BARRIER_WINDOW: Duration = Duration::from_millis(800);

/// Lapses the leader's lease while a move stays recorded after its commit outcome is lost, then
/// repairs every link.
///
/// The move's commit is held until every voter is cut off and the leader's lease lapsed. The leader
/// then loses what became of the commit, so the move stays recorded and its hold lasts until the
/// move ends. While no quorum acknowledges the leader, the hold stays in place. The followers'
/// elections are withheld, so after the repair the same leader can write in its term: it resumes
/// the move, finishes it, and the former owner's hold ends.
async fn lapsed_barrier_plan(
    trace: SemanticTrace,
    faults: &mpsc::Sender<FaultRequest>,
    controls: &ConfiguredFaultInjection,
    client: &Client,
    leader: &ClusterNodeName,
    owner: &ClusterNodeName,
    destination: &'static str,
) -> io::Result<()> {
    let domain = domain();
    let leader_host = host_name(leader)?;
    controls.observe_ownership_handoff_release(domain.clone(), owner.clone());
    controls.pause_ownership_handoff_commit(domain.clone());
    // Kept until the plan ends, so the session that runs the move stays open.
    let _moving = begin_command(
        client,
        format!("RELOCATE DEDUPLICATOR dedupe ONTO NODE {destination} IGNORE PREFERENCES;"),
    );
    timeout(
        READY,
        controls.wait_for_ownership_handoff_commit_pause(&domain),
    )
    .await
    .map_err(|_| io::Error::other("the move never reached its commit"))?;
    let starting_lease = controls
        .wait_for_clock_write_lease(leader)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    // A follower that could campaign might win the next term before the repaired leader reaches it,
    // and that leadership would take over the recorded move in a new term.
    for host in NODES.into_iter().filter(|host| *host != leader_host) {
        let follower = host.parse().assured("the fixture node name is valid");
        controls.withhold_consensus_elections(&follower);
    }
    for host in NODES {
        request(faults, Fault::Partition(host)).await?;
    }
    wait_for_clock_lease_to_lapse(controls, leader).await?;
    controls.lose_next_relocation_commit_outcome(domain.clone());
    controls.release_ownership_handoff_commit_pause(&domain);
    timeout(READY, async {
        while !controls.relocation_commit_refusal_delivered(&domain) {
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the move never met the lost commit outcome"))?;
    if timeout(
        ISOLATED_BARRIER_WINDOW,
        controls.wait_for_ownership_handoff_release(
            &domain,
            owner,
            OwnershipHandoffReleaseEvent::HoldEnded,
        ),
    )
    .await
    .is_ok()
    {
        return Err(io::Error::other(
            "the former owner's hold ended while the cut-off leader could not settle the move",
        ));
    }
    trace.record(
        "observer",
        format!("{leader_host} kept the recorded move held while its lease lapsed"),
    );

    for host in NODES {
        request(faults, Fault::Repair(host)).await?;
    }
    timeout(
        READY,
        controls.wait_for_ownership_handoff_release(
            &domain,
            owner,
            OwnershipHandoffReleaseEvent::HoldEnded,
        ),
    )
    .await
    .map_err(|_| io::Error::other("the resumed move never ended the former owner's hold"))?;
    let kept_tenure = controls
        .current_clock_write_lease(leader)
        .is_some_and(|lease| lease.tenure() == starting_lease.tenure());
    if !kept_tenure {
        return Err(io::Error::other("the repair changed the leader's term"));
    }
    trace.record(
        "observer",
        format!("{leader_host} finished the move once it could write in the same term"),
    );
    Ok(())
}

/// Drops `host` from the cluster once it is no longer live: membership refuses to drop a live node.
async fn drop_departed_node(client: &Client, host: &str) -> io::Result<()> {
    let statement = format!("DROP NODE {host};");
    timeout(READY, async {
        loop {
            consume_budget().await;
            if command(client, &statement).await.is_ok() {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{host} was never dropped from the cluster")))
}

/// A change to the running graph that pauses its domain: a schema change.
const PAUSING_CHANGE: &str = "ALTER SCHEMA event ADD FIELD note STRING OPTIONAL;";

/// How long a partition lasts: past the interconnect's liveness bound, so the exchange that
/// carried the question ends, and within the node unavailability timeout and the drain's own.
const DRAIN_PARTITION: Duration = Duration::from_secs(8);

/// How long the test watches an operation that must not finish while a node has not applied the
/// state it waits for.
const HELD_WINDOW: Duration = Duration::from_secs(5);

/// The domain drain timeout, which every question here ends well within.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

async fn domain_drain_fault_plan(
    trace: SemanticTrace,
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    owner: ClusterNodeName,
    fault: DomainDrainFault,
) -> io::Result<()> {
    let coordinator = host_name(&leader)?;
    let held = host_name(&owner)?;
    assert_ne!(
        held, coordinator,
        "the question crosses a real interconnect"
    );
    let domain = domain();
    let client = ready(coordinator).await?;
    client.set_domain(Some(domain.clone())).await;
    let question = match fault {
        DomainDrainFault::PausePartition | DomainDrainFault::PauseAppliedLate => {
            HeldDomainQuestion::PausedDomain
        }
        DomainDrainFault::CutRestart => HeldDomainQuestion::BackupCut(
            nervix_interconnect::backup::BackupCutDrainStep::StillQuiet,
        ),
        DomainDrainFault::DropReportDeparture => HeldDomainQuestion::DropReport,
        DomainDrainFault::StopPartition => HeldDomainQuestion::StopDrain(StopDrainStep::Release),
        DomainDrainFault::StopLeaderPartition => {
            HeldDomainQuestion::StopDrain(StopDrainStep::Settle)
        }
        DomainDrainFault::StopReportRestart | DomainDrainFault::StopReportLeaderPartition => {
            HeldDomainQuestion::StopReport
        }
    };
    pauses.pause_domain_question_on(owner.clone(), domain.clone(), question);
    let archive = tempfile::tempdir()?;
    let statement = match fault {
        DomainDrainFault::PausePartition | DomainDrainFault::PauseAppliedLate => {
            PAUSING_CHANGE.to_string()
        }
        DomainDrainFault::CutRestart => format!(
            "BACKUP DOMAIN {DOMAIN} TO '{}' TIMEOUT 2m;",
            archive.path().join("cut.nvxb").display()
        ),
        DomainDrainFault::DropReportDeparture => "DROP DEDUPLICATOR dedupe;".to_string(),
        DomainDrainFault::StopPartition
        | DomainDrainFault::StopReportRestart
        | DomainDrainFault::StopLeaderPartition
        | DomainDrainFault::StopReportLeaderPartition => "STOP;".to_string(),
    };
    let running = AbortOnDropHandle::new(spawn(async move { client.execute(&statement).await }));
    timeout(
        READY,
        pauses.wait_for_domain_question_pause(&owner, &domain, question),
    )
    .await
    .map_err(|_| io::Error::other("the node did not receive the domain's question"))?;
    trace.record(
        "observer",
        format!("the domain's question is held on {held}"),
    );

    match fault {
        DomainDrainFault::PausePartition => {
            request(&faults, Fault::Partition(held)).await?;
            pauses.release_domain_question_pause(&owner, &domain, question);
            sleep(DRAIN_PARTITION).await;
            request(&faults, Fault::Repair(held)).await?;
            trace.record("observer", format!("{held} was partitioned and repaired"));
        }
        DomainDrainFault::PauseAppliedLate => {
            // The node's next run installs nothing until the test lets it.
            pauses.pause_runtime_installation_on(owner.clone());
            request(&faults, Fault::Crash(held)).await?;
            pauses.release_domain_question_pause(&owner, &domain, question);
            request(&faults, Fault::Restart(held)).await?;
            timeout(READY, pauses.wait_for_runtime_installation_pause(&owner))
                .await
                .map_err(|_| {
                    io::Error::other("the restarted node did not begin its installation")
                })?;
            sleep(HELD_WINDOW).await;
            assert!(
                !running.is_finished(),
                "the alteration finished before the restarted node applied its pause"
            );
            trace.record(
                "observer",
                format!("the alteration waits for {held} to apply its pause"),
            );
            pauses.release_runtime_installation_pause(&owner);
        }
        DomainDrainFault::CutRestart => {
            request(&faults, Fault::Crash(held)).await?;
            pauses.release_domain_question_pause(&owner, &domain, question);
            request(&faults, Fault::Restart(held)).await?;
            trace.record(
                "observer",
                format!("{held} restarted before the cut's last look"),
            );
            // The cut asks the last look of the restarted run and its drain ends. The run lost what
            // it held with its crash, so the capture either finds its state or refuses the cut,
            // never taking a cut without it; the drain neither waits for the old run nor times out.
            let outcome = timeout(READY, running)
                .await
                .map_err(|_| io::Error::other("the backup did not answer"))?
                .map_err(io::Error::other)?
                .map_err(|report| io::Error::other(report.into_error()))?;
            assert!(
                !outcome.message.contains("timed out draining domain"),
                "{}",
                outcome.message
            );
            assert!(
                outcome.succeeded() || outcome.message.contains("failed to capture domain"),
                "{}",
                outcome.message
            );
            let ended = if outcome.succeeded() {
                "the backup succeeded"
            } else {
                "the backup was refused at its capture"
            };
            trace.record(
                "observer",
                format!("the cut's drain ended after the restart, and {ended}"),
            );
            return Ok(());
        }
        DomainDrainFault::StopPartition => {
            request(&faults, Fault::Partition(held)).await?;
            pauses.release_domain_question_pause(&owner, &domain, question);
            sleep(DRAIN_PARTITION).await;
            request(&faults, Fault::Repair(held)).await?;
            trace.record(
                "observer",
                format!("{held} was partitioned holding the stop's release step and repaired"),
            );
        }
        DomainDrainFault::StopReportRestart => {
            request(&faults, Fault::Crash(held)).await?;
            pauses.release_domain_question_pause(&owner, &domain, question);
            request(&faults, Fault::Restart(held)).await?;
            // The restarted run holds no report for the stop, and what the crashed run cut left
            // with it, so the stop names the node unreported, through membership or the new run's
            // answer, never through a timer.
            let outcome = timeout(READY, running)
                .await
                .map_err(|_| io::Error::other("the stop did not answer"))?
                .map_err(io::Error::other)?
                .map_err(|report| io::Error::other(report.into_error()))?;
            assert!(
                outcome.succeeded(),
                "the stop answered: {}",
                outcome.message
            );
            assert!(
                outcome.message.contains(&format!("not reported by {held}")),
                "{}",
                outcome.message
            );
            trace.record(
                "observer",
                format!("the stop named {held} as not reporting after its restart"),
            );
            return Ok(());
        }
        DomainDrainFault::StopLeaderPartition | DomainDrainFault::StopReportLeaderPartition => {
            // The statement waits on the node it runs on for the committed end of the stop, so it
            // answers once the stop's next owner ends the stop and records its report.
            request(&faults, Fault::Partition(coordinator)).await?;
            pauses.release_domain_question_pause(&owner, &domain, question);
            sleep(DRAIN_PARTITION).await;
            request(&faults, Fault::Repair(coordinator)).await?;
            trace.record(
                "observer",
                format!("the stop's owner {coordinator} was partitioned and repaired"),
            );
        }
        DomainDrainFault::DropReportDeparture => {
            let crashed = Instant::now();
            request(&faults, Fault::Crash(held)).await?;
            pauses.release_domain_question_pause(&owner, &domain, question);
            let outcome = timeout(READY, running)
                .await
                .map_err(|_| io::Error::other("the drop did not answer"))?
                .map_err(io::Error::other)?
                .map_err(|report| io::Error::other(report.into_error()))?;
            assert!(
                outcome.succeeded(),
                "the drop answered: {}",
                outcome.message
            );
            assert!(
                outcome.message.contains(&format!("not reported by {held}")),
                "{}",
                outcome.message
            );
            assert!(
                crashed.elapsed() < DRAIN_TIMEOUT,
                "the drop named the departed node only at its ceiling"
            );
            trace.record(
                "observer",
                format!("the drop named {held} as not reporting"),
            );
            return Ok(());
        }
    }

    let outcome = timeout(READY, running)
        .await
        .map_err(|_| io::Error::other("the operation did not answer"))?
        .map_err(io::Error::other)?
        .map_err(|report| io::Error::other(report.into_error()))?;
    assert!(
        outcome.succeeded(),
        "the operation answered: {}",
        outcome.message
    );
    trace.record(
        "observer",
        "the operation finished once every node answered",
    );
    Ok(())
}

/// [`GRAPH`] with a deduplicator whose route keeps a row for an hour, so the batch of a producer
/// completes only once something makes the deduplicator flush.
fn resting_graph() -> String {
    let resting = "TO deduped INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;";
    let graph = GRAPH.replace("TO deduped INHERIT ALL FLUSH IMMEDIATE;", resting);
    assert!(
        graph.contains(resting),
        "the graph's deduplicator has one route"
    );
    graph
}

/// A planned move of the client ingestor waits for a row that rests on a node taking no part in the
/// move. That node is partitioned from the others while the leader asks it to deliver the row, so the
/// question ends with its link. The leader asks again once the node is reachable, the row is
/// delivered, its producer hears that the batch completed, and the move finishes within the entity
/// gate's deadline.
async fn record_delivery_plan(
    trace: SemanticTrace,
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    leader: ClusterNodeName,
) -> io::Result<()> {
    let coordinator = host_name(&leader)?;
    let mut others = NODES.into_iter().filter(|name| *name != coordinator);
    let (Some(holding), Some(destination), None) = (others.next(), others.next(), others.next())
    else {
        return Err(io::Error::other(format!(
            "the leader {leader} is not one of the three simulated nodes"
        )));
    };
    let holder: ClusterNodeName = holding.parse().assured("the simulated holder is named");
    let domain = domain();
    let client = ready(coordinator).await?;
    command(&client, "CREATE UNPACED DOMAIN replay_domain;").await?;
    client.set_domain(Some(domain.clone())).await;
    command(&client, "BEGIN;").await?;
    command(&client, &resting_graph()).await?;
    command(&client, "COMMIT;").await?;
    command(&client, "START;").await?;
    for placed in [
        format!(
            "RELOCATE INGESTOR ingest, RELAY inbound ONTO NODE {coordinator} IGNORE PREFERENCES;"
        ),
        format!(
            "RELOCATE DEDUPLICATOR dedupe, RELAY deduped ONTO NODE {holding} IGNORE PREFERENCES;"
        ),
    ] {
        consume_budget().await;
        command(&client, &placed).await?;
    }
    let producer = open_event_producer(&client).await?;
    let sending =
        AbortOnDropHandle::new(spawn(async move { send_event(&producer, EVENT_KEY).await }));
    wait_for_state(&client, Some(&holder)).await?;
    assert!(
        !sending.is_finished(),
        "the batch waits for the row to be delivered"
    );
    trace.record("observer", format!("the row rests on {holding}"));

    let question = HeldDomainQuestion::RecordDelivery;
    pauses.pause_domain_question_on(holder.clone(), domain.clone(), question);
    let moving = client.clone();
    let statement = format!("RELOCATE INGESTOR ingest ONTO NODE {destination} IGNORE PREFERENCES;");
    let running = AbortOnDropHandle::new(spawn(async move { moving.execute(&statement).await }));
    timeout(
        READY,
        pauses.wait_for_domain_question_pause(&holder, &domain, question),
    )
    .await
    .map_err(|_| io::Error::other("the leader did not ask the node that holds the row"))?;
    trace.record(
        "observer",
        format!("the move asks {holding}, which takes no part in it, to deliver the row"),
    );
    request(&faults, Fault::Partition(holding)).await?;
    pauses.release_domain_question_pause(&holder, &domain, question);
    sleep(DRAIN_PARTITION).await;
    assert!(
        !running.is_finished(),
        "the move finished while its ingestor's row was out of reach"
    );
    request(&faults, Fault::Repair(holding)).await?;
    trace.record(
        "observer",
        format!("{holding} was partitioned and repaired"),
    );

    let outcome = timeout(READY, running)
        .await
        .map_err(|_| io::Error::other("the move did not answer"))?
        .map_err(io::Error::other)?
        .map_err(|report| io::Error::other(report.into_error()))?;
    assert!(
        outcome.succeeded(),
        "the move answered: {}",
        outcome.message
    );
    let sent = timeout(READY, sending)
        .await
        .map_err(|_| io::Error::other("the producer never heard of its batch"))?
        .map_err(io::Error::other)??;
    assert_eq!(sent, ProducerOutcome::Completed);
    trace.record(
        "observer",
        "the row was delivered, its batch completed and the move finished",
    );
    Ok(())
}

/// Two topics feed one inherited parametrizer. The simulated network has no broker, so the test
/// reports each topic's partitions. The two counts differ, which keeps both readers suspended, and
/// a suspended reader opens no client.
const INHERITED_GRAPH: &str = "
    CREATE SCHEMA event ( tenant STRING, seq I64 );
    CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
    CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
    CREATE SCHEMA tenant_key ( tenant STRING );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED
        MAX BRANCHES 1024 EVICT LRU;
    CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
    CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = 'broker:9092' };
    CREATE KAFKA TOPIC INGESTOR first_reader FROM broker TOPIC 'first'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
    CREATE KAFKA TOPIC INGESTOR second_reader FROM broker TOPIC 'second'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
";

/// How long the leader is left alone after the domain started, so what the start commits is behind
/// the first try, and how long a try is waited for that nothing allows. The leader looks at the
/// topics once a second, so a publication tried again at each look would show many times over.
const QUIET: Duration = Duration::from_secs(10);

/// What the leader told a session about its tries to publish a topology.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublicationNews {
    Failed,
    Published,
}

/// The next try to publish a topology that the leader reports to `client`.
async fn next_publication_news(client: &Client) -> io::Result<PublicationNews> {
    loop {
        consume_budget().await;
        let event = client
            .next_server_event()
            .await
            .map_err(|report| io::Error::other(report.into_error()))?;
        if event
            .message
            .contains("partition topology could not be published")
        {
            return Ok(PublicationNews::Failed);
        }
        // The leader reports the disagreement once the topology that records it is committed.
        if event
            .message
            .contains("observes different external partition counts")
        {
            return Ok(PublicationNews::Published);
        }
    }
}

/// Requires that the leader makes no try to publish a topology for `window`.
async fn expect_no_publication(client: &Client, window: Duration, during: &str) -> io::Result<()> {
    if let Ok(news) = timeout(window, next_publication_news(client)).await {
        return Err(io::Error::other(format!(
            "the leader tried to publish the topology {during}: {:?}",
            news?
        )));
    }
    Ok(())
}

/// The leader's commits of a partition topology are refused, so its first try fails and it has
/// every node rehearse the publication. One node is partitioned while it is asked, for less time
/// than it takes to lose it, so the question ends with its link and no input of the publication
/// changes. The leader makes no other try until the node, reachable again, has answered the question
/// asked anew. That try fails too, and then nothing but a changed input allows another: the leader
/// stays quiet although commits would succeed again, until the node restarts. The node's new run
/// allows the try that publishes.
async fn publication_rehearsal_plan(
    trace: SemanticTrace,
    faults: mpsc::Sender<FaultRequest>,
    pauses: ConfiguredFaultInjection,
    leader: ClusterNodeName,
) -> io::Result<()> {
    let coordinator = host_name(&leader)?;
    let held = NODES
        .into_iter()
        .find(|name| *name != coordinator)
        .assured("two of the three simulated nodes follow");
    let node: ClusterNodeName = held.parse().assured("the simulated follower is named");
    let domain = domain();
    for (reader, partitions) in [("first_reader", 12), ("second_reader", 16)] {
        pauses.report_topic_partitions(
            domain.clone(),
            reader.parse().assured("the simulated reader is named"),
            NonZeroU32::new(partitions).assured("both simulated topics have partitions"),
        );
    }
    pauses.refuse_partition_topology_commits(domain.clone());
    pauses.hold_partition_observation_pass(domain.clone());
    let client = ready(coordinator).await?;
    let session = ready(coordinator).await?;
    command(&client, "CREATE UNPACED DOMAIN replay_domain;").await?;
    client.set_domain(Some(domain.clone())).await;
    command(&client, "BEGIN;").await?;
    command(&client, INHERITED_GRAPH).await?;
    command(&client, "COMMIT;").await?;
    command(&client, "START;").await?;
    timeout(
        READY,
        pauses.wait_for_partition_observation_pass_hold(&domain),
    )
    .await
    .map_err(|_| io::Error::other("the leader never looked at the domain's topics"))?;
    sleep(QUIET).await;

    let question = HeldDomainQuestion::PublicationRehearsal;
    pauses.pause_domain_question_on(node.clone(), domain.clone(), question);
    pauses.release_partition_observation_pass(&domain);
    let first = timeout(READY, next_publication_news(&session))
        .await
        .map_err(|_| io::Error::other("the leader never tried to publish the topology"))??;
    assert_eq!(first, PublicationNews::Failed, "the commit is refused");
    timeout(
        READY,
        pauses.wait_for_domain_question_pause(&node, &domain, question),
    )
    .await
    .map_err(|_| io::Error::other("the leader never asked a follower to rehearse"))?;
    trace.record(
        "observer",
        format!("the first try failed and {held} is asked to rehearse it"),
    );

    // A follower that hears nothing from its leader runs a pre-vote each time its election timeout
    // passes. After the repair the leader grants the first such pre-vote that reaches it, unless its
    // own append reached the follower before. The follower would then lead, start the tries afresh
    // and report them on its own node, so the node that is cut off does not campaign.
    let observer = pauses.consensus_observer(&leader);
    let tenure = observer.current_leader_tenure();
    pauses.withhold_consensus_elections(&node);
    request(&faults, Fault::Partition(held)).await?;
    pauses.release_domain_question_pause(&node, &domain, question);
    expect_no_publication(
        &session,
        DRAIN_PARTITION,
        "while a node that rehearses it was out of reach",
    )
    .await?;
    request(&faults, Fault::Repair(held)).await?;
    let second = timeout(READY, next_publication_news(&session))
        .await
        .map_err(|_| io::Error::other("a rehearsal that fits allowed no further try"))??;
    assert_eq!(
        second,
        PublicationNews::Failed,
        "the commit is refused again"
    );
    trace.record(
        "observer",
        format!("{held} answered once it was reachable again, and the second try failed"),
    );

    pauses.accept_partition_topology_commits(&domain);
    expect_no_publication(
        &session,
        QUIET,
        "a third time on the inputs that failed twice",
    )
    .await?;
    assert_eq!(
        observer.current_leader_tenure(),
        tenure,
        "one leader made both tries and then stayed quiet"
    );
    request(&faults, Fault::Crash(held)).await?;
    request(&faults, Fault::Restart(held)).await?;
    // The node's new run may win the next term as it joins, and a try can meet the node while it
    // still joins. So this waits for the committed topology, whoever leads and however many tries
    // that takes.
    let mut schedules = observer.subscribe_schedule();
    let published = async {
        loop {
            consume_budget().await;
            let current = observer.current_schedule().await;
            if let Some(scheduled) = current.domain(&domain)
                && !scheduled.schedule.partition_topology.sources.is_empty()
            {
                return io::Result::Ok(());
            }
            schedules.changed().await.map_err(io::Error::other)?;
        }
    };
    timeout(READY, published)
        .await
        .map_err(|_| io::Error::other("the node's new run never let the topology through"))??;
    trace.record(
        "observer",
        format!("the restart of {held} let the topology be published"),
    );
    Ok(())
}

const RETIREMENT_DOMAIN: &str = "retire_domain";

/// Longer than the whole simulated run, so no cadence can retire the transition: only the owners'
/// answers to the leader's question can.
const RETIREMENT_SNAPSHOT_INTERVAL: Duration = Duration::from_secs(600);

/// Eight keys over four partitions, so some move when the count grows to eight.
const RETIREMENT_KEYS: std::ops::RangeInclusive<i64> = 1..=8;

const PARTITIONED_GRAPH: &str = "
    CREATE SCHEMA keyed_event ( tenant I64, seq I64 );
    CREATE SCHEMA tenant_key ( tenant I64 );
    CREATE SCHEMA seen_key ( seq I64 );
    CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024
        EVICT LRU;
    CREATE RELAY keyed_inbound SCHEMA keyed_event PARAMETRIZED BY by_tenant;
    CREATE RELAY keyed_deduped SCHEMA keyed_event PARAMETRIZED BY by_tenant;
    CREATE CLIENT PRODUCER INGESTOR keyed_ingest FROM SCHEMA keyed_event
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND
        TIMESTAMP NOW TO keyed_inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant FLUSH IMMEDIATE;
    CREATE DEDUPLICATOR keyed_dedupe FROM keyed_inbound
        DEDUPLICATE ON SCHEMA seen_key INHERIT seq MAX TIME 1h PARAMETRIZED BY by_tenant
        TO keyed_deduped INHERIT ALL FLUSH IMMEDIATE;
";

/// The leader asks the node that runs every unit of a deduplicator, pinned there, about the
/// deduplicator's partition transition, and the node holds the question at the test's pause. The
/// fault strikes while the question is held and before any key moved; the moved keys are sent
/// once it healed. The transition must retire on the answer of the owner's current run to the
/// current leader: a question lost with its link or its run is asked again, and a new leader asks
/// its own.
async fn retirement_fault_plan(
    trace: SemanticTrace,
    faults: mpsc::Sender<FaultRequest>,
    controls: ConfiguredFaultInjection,
    leader: ClusterNodeName,
    fault: RetirementFault,
) -> io::Result<()> {
    let coordinator = host_name(&leader)?;
    let owner_name = NODES
        .into_iter()
        .find(|name| *name != coordinator)
        .assured("three nodes have a follower");
    let owner: ClusterNodeName = owner_name.parse().assured("the simulated owner is named");
    let domain: DomainName = RETIREMENT_DOMAIN
        .parse()
        .assured("the test domain name is valid");
    let client = ready(coordinator).await?;
    command(
        &client,
        &format!("CREATE UNPACED DOMAIN {RETIREMENT_DOMAIN};"),
    )
    .await?;
    client.set_domain(Some(domain.clone())).await;
    command(&client, "BEGIN;").await?;
    command(&client, PARTITIONED_GRAPH).await?;
    command(
        &client,
        &format!(
            "CREATE PLACEMENT pinned FOR keyed_dedupe REQUIRE NODES WHERE node.name = \
             '{owner_name}';"
        ),
    )
    .await?;
    command(&client, "COMMIT;").await?;
    command(&client, "START;").await?;
    for tenant in RETIREMENT_KEYS {
        publish_keyed(&client, &domain, tenant, 1).await?;
    }
    trace.record(
        "observer",
        format!("eight keys reached the deduplicator, whose units run on {owner_name}"),
    );

    let question = HeldDomainQuestion::PartitionTransition;
    controls.pause_domain_question_on(owner.clone(), domain.clone(), question);
    command(&client, "ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;").await?;
    timeout(
        READY,
        controls.wait_for_domain_question_pause(&owner, &domain, question),
    )
    .await
    .map_err(|_| io::Error::other("the owner did not receive the leader's transition question"))?;
    trace.record(
        "observer",
        format!("the transition question is held on {owner_name}"),
    );

    let reader = match fault {
        RetirementFault::OwnerPartition => {
            request(&faults, Fault::Partition(owner_name)).await?;
            controls.release_domain_question_pause(&owner, &domain, question);
            sleep(DRAIN_PARTITION).await;
            request(&faults, Fault::Repair(owner_name)).await?;
            trace.record(
                "observer",
                format!("{owner_name} was partitioned and repaired"),
            );
            client
        }
        RetirementFault::OwnerRestart => {
            request(&faults, Fault::Crash(owner_name)).await?;
            controls.release_domain_question_pause(&owner, &domain, question);
            request(&faults, Fault::Restart(owner_name)).await?;
            trace.record("observer", format!("{owner_name} restarted"));
            client
        }
        RetirementFault::LeaderChange => {
            let successor: ClusterNodeName = NODES
                .into_iter()
                .find(|name| *name != coordinator && *name != owner_name)
                .assured("three nodes have a third")
                .parse()
                .assured("the simulated successor is named");
            controls.request_leadership_transfer(leader.clone(), successor.clone());
            let observer = controls.consensus_observer(&owner);
            timeout(READY, async {
                loop {
                    consume_budget().await;
                    if let Some(tenure) = observer.current_leader_tenure()
                        && tenure.leader_id() == &successor
                    {
                        return;
                    }
                    sleep(POLL).await;
                }
            })
            .await
            .map_err(|_| io::Error::other("leadership never moved to the successor"))?;
            controls.release_domain_question_pause(&owner, &domain, question);
            trace.record(
                "observer",
                format!("leadership moved to {successor} while {owner_name} held the question"),
            );
            let reader = ready(host_name(&successor)?).await?;
            reader.set_domain(Some(domain.clone())).await;
            reader
        }
    };

    // Every key's second record reaches its partition under eight, which claims the keys that
    // moved; the holders forget them and the owner's units settle.
    for tenant in RETIREMENT_KEYS {
        publish_keyed(&reader, &domain, tenant, 2).await?;
    }
    wait_for_retired_transition(&reader).await?;
    trace.record(
        "observer",
        "the transition retired on the owner's answer to the current leader",
    );
    Ok(())
}

/// Waits until the first change of `by_tenant`'s partition count has ended.
async fn wait_for_retired_transition(client: &Client) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "DESCRIBE PARAMETRIZER by_tenant;").await
                && outcome.message.contains("partition epoch: 2")
                && !outcome.message.contains("previous partitions")
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the partition transition never retired"))
}

/// Sends one record of `tenant` with `seq` through the keyed client producer, and waits for its
/// outcome.
async fn publish_keyed(
    client: &Client,
    domain: &DomainName,
    tenant: i64,
    seq: i64,
) -> io::Result<()> {
    let limits = ClientProducerLimits {
        batches: NonZeroU32::MIN,
        bytes: NonZeroU64::new(65_536).assured("the test permits one small Arrow batch"),
    };
    let field = |name: &str| SchemaField {
        name: name.parse().assured("the fixture column name is valid"),
        ty: ParseAsType::I64,
        optional: false,
        sensitive: false,
    };
    let name: nervix_models::IngestorName = "keyed_ingest"
        .parse()
        .assured("the fixture ingestor name is valid");
    timeout(READY, async {
        loop {
            consume_budget().await;
            let producer = client
                .open_ingestor(
                    domain.clone(),
                    name.clone(),
                    vec![field("tenant"), field("seq")],
                    limits,
                )
                .await;
            if let Ok(producer) = producer {
                let columns: Vec<arrow_array::ArrayRef> = vec![
                    StdArc::new(Int64Array::from(vec![tenant])),
                    StdArc::new(Int64Array::from(vec![seq])),
                ];
                let batch = RecordBatch::try_new(StdArc::new(producer.arrow_schema()), columns)
                    .map_err(io::Error::other)?;
                let batch = producer
                    .batch(&batch)
                    .map_err(|report| io::Error::other(report.into_error()))?;
                if let Ok(ProducerOutcome::Completed) = producer.send(batch).await {
                    return Ok(());
                }
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("the record of tenant {tenant} was never delivered")))?
}

fn host_name(node: &ClusterNodeName) -> io::Result<&'static str> {
    NODES
        .into_iter()
        .find(|name| *name == node.as_str())
        .ok_or_else(|| io::Error::other(format!("unexpected cluster member {node}")))
}

async fn publish(client: &Client, key: i64) -> io::Result<()> {
    let producer = open_event_producer(client).await?;
    publish_through(&producer, key).await
}

/// Publishes `key` soon after the repair of a partition, through a node that may still hold a
/// producer link the partition broke.
///
/// The simulated network does not repeat a lost segment, so a link that lost one stays silent. The
/// node ends that link at its silence limit, refuses an open that waited on it, attaches nothing,
/// and says that opening again may succeed. This client opens again, as the contract allows. Any
/// other refusal fails the run.
async fn publish_after_repair(client: &Client, key: i64) -> io::Result<()> {
    let producer = timeout(READY, async {
        loop {
            consume_budget().await;
            let report = match try_open_event_producer(client).await {
                Ok(producer) => return Ok(producer),
                Err(report) => report,
            };
            let ClientError::ProducerRefused {
                refusal: ClientProducerRefusal::EndpointUnavailable,
                ..
            } = report.current_context()
            else {
                return Err(io::Error::other(report.into_error()));
            };
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other("the ingestor's node never answered an open after the repair")
    })??;
    publish_through(&producer, key).await
}

/// Sends one event with `key` through `producer` and requires that it completes.
async fn publish_through(producer: &Producer, key: i64) -> io::Result<()> {
    let outcome = send_event(producer, key).await?;
    if outcome != ProducerOutcome::Completed {
        return Err(io::Error::other(format!(
            "the producer did not confirm the batch: {outcome:?}"
        )));
    }
    Ok(())
}

/// A producer of the graph's `ingest` ingestor through `client`'s session.
async fn open_event_producer(client: &Client) -> io::Result<Producer> {
    try_open_event_producer(client)
        .await
        .map_err(|report| io::Error::other(report.into_error()))
}

/// One open of a producer of the graph's `ingest` ingestor through `client`'s session.
async fn try_open_event_producer(client: &Client) -> error_stack::Result<Producer, ClientError> {
    let limits = ClientProducerLimits {
        batches: NonZeroU32::MIN,
        bytes: NonZeroU64::new(65_536).assured("the test permits one small Arrow batch"),
    };
    let fields = vec![SchemaField {
        name: "event_id"
            .parse()
            .assured("the fixture column name is valid"),
        ty: ParseAsType::I64,
        optional: false,
        sensitive: false,
    }];
    let name = "ingest"
        .parse()
        .assured("the fixture ingestor name is valid");
    client.open_ingestor(domain(), name, fields, limits).await
}

/// Sends one event with `key` through `producer` and returns what became of it.
async fn send_event(producer: &Producer, key: i64) -> io::Result<ProducerOutcome> {
    let array = StdArc::new(Int64Array::from(vec![key]));
    let batch = RecordBatch::try_new(StdArc::new(producer.arrow_schema()), vec![array])
        .map_err(io::Error::other)?;
    let batch = producer
        .batch(&batch)
        .map_err(|report| io::Error::other(report.into_error()))?;
    producer
        .send(batch)
        .await
        .map_err(|report| io::Error::other(report.into_error()))
}

async fn wait_for_state(
    client: &Client,
    owner: Option<&ClusterNodeName>,
) -> io::Result<ClusterNodeName> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW DEDUPLICATOR dedupe STATE keys;").await
                && let Some(state) = outcome.state
                && let StateInspectionResult::Table(table) = state.result
                && table.rows == 1
                && contains_key(&table)
                && let Ok(described) = command(client, "DESCRIBE DEDUPLICATOR dedupe;").await
                && let Some(actual_owner) = described_owner(&described.message)
                && let Ok(actual_owner) = actual_owner.parse::<ClusterNodeName>()
            {
                match owner {
                    None => return actual_owner,
                    Some(expected) if expected == &actual_owner => return actual_owner,
                    Some(_) => {}
                }
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "the deduplicator did not report its key on owner {owner:?}"
        ))
    })
}

async fn wait_for_checkpoint_keys(
    client: &Client,
    owner: Option<&ClusterNodeName>,
    expected: &[i64],
) -> io::Result<ClusterNodeName> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW DEDUPLICATOR dedupe STATE keys;").await
                && let Some(state) = outcome.state
                && let StateInspectionResult::Table(table) = state.result
                && checkpoint_keys(&table).as_deref() == Some(expected)
                && let Ok(described) = command(client, "DESCRIBE DEDUPLICATOR dedupe;").await
                && let Some(actual_owner) = described_owner(&described.message)
                && let Ok(actual_owner) = actual_owner.parse::<ClusterNodeName>()
            {
                match owner {
                    None => return actual_owner,
                    Some(expected_owner) if expected_owner == &actual_owner => return actual_owner,
                    Some(_) => {}
                }
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "the deduplicator did not keep {expected:?} on owner {owner:?}"
        ))
    })
}

async fn wait_for_checkpoint_keys_containing(
    client: &Client,
    required: &[i64],
) -> io::Result<(ClusterNodeName, Vec<i64>)> {
    let mut last_keys = None;
    let mut last_owner = None;
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW DEDUPLICATOR dedupe STATE keys;").await
                && let Some(state) = outcome.state
                && let StateInspectionResult::Table(table) = state.result
                && let Some(keys) = checkpoint_keys(&table)
            {
                last_keys = Some(keys.clone());
                if let Ok(described) = command(client, "DESCRIBE DEDUPLICATOR dedupe;").await {
                    last_owner = described_owner(&described.message).map(str::to_owned);
                    if let Some(owner) = last_owner
                        .as_deref()
                        .and_then(|name| name.parse::<ClusterNodeName>().ok())
                        && required.iter().all(|key| keys.contains(key))
                    {
                        return (owner, keys);
                    }
                }
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "the deduplicator did not report keys containing {required:?} on its committed owner; \
             last keys: {last_keys:?}, last owner: {last_owner:?}"
        ))
    })
}

fn checkpoint_keys(table: &StateTablePage) -> Option<Vec<i64>> {
    let key_index = table.columns.iter().position(|column| {
        column.scope == StateTableColumnScope::State && column.field.name.as_str() == "event_id"
    })?;
    let mut keys = Vec::new();
    for frame in &table.frames {
        for row in frame.batch().rows() {
            match row.get(key_index) {
                Some(CellView::I64(key)) => keys.push(key),
                _ => return None,
            }
        }
    }
    keys.sort_unstable();
    Some(keys)
}

fn contains_key(table: &StateTablePage) -> bool {
    let Some(key_index) = table.columns.iter().position(|column| {
        column.scope == StateTableColumnScope::State && column.field.name.as_str() == "event_id"
    }) else {
        return false;
    };
    for frame in &table.frames {
        if frame
            .batch()
            .rows()
            .any(|row| row.get(key_index) == Some(CellView::I64(EVENT_KEY)))
        {
            return true;
        }
    }
    false
}

const GRAPH: &str = "
    CREATE SCHEMA event ( event_id I64 );
    CREATE RELAY inbound SCHEMA event UNPARAMETRIZED;
    CREATE RELAY deduped SCHEMA event UNPARAMETRIZED;
    CREATE CLIENT PRODUCER INGESTOR ingest FROM SCHEMA event
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND
        TIMESTAMP NOW TO inbound INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
    CREATE DEDUPLICATOR dedupe FROM inbound
        DEDUPLICATE ON SCHEMA event INHERIT ALL MAX TIME 10m UNPARAMETRIZED
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
";

fn domain() -> DomainName {
    DOMAIN.parse().assured("the test domain name is valid")
}

async fn ready(name: &str) -> io::Result<Client> {
    let origin = format!("http://{name}:{SESSION_PORT}");
    timeout(READY, async {
        loop {
            consume_budget().await;
            let options = ConnectOptions::default().with_basic_auth("default", PASSWORD);
            if let Ok(client) = Client::connect_with_options(&origin, None, options).await
                && command(&client, "SHOW CLUSTER STATUS;").await.is_ok()
            {
                return client;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other(format!("{name} never served cluster status")))
}

async fn wait_for_voters(client: &Client, nodes: &[&str]) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            if let Ok(outcome) = command(client, "SHOW NODES;").await
                && let Some(inspection) = outcome.node_inspection
                && nodes.iter().all(|name| {
                    inspection
                        .nodes
                        .iter()
                        .any(|row| row.name.as_str() == *name && row.live && row.voter)
                })
            {
                return;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other(format!(
            "the simulated hosts {nodes:?} never became live voters"
        ))
    })
}

async fn observe_leader(
    client: &Client,
    excluding: Option<&ClusterNodeName>,
) -> io::Result<ClusterNodeName> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            let observed = match client.leadership() {
                Some(Leadership::ServingNode(node)) => Some(node),
                Some(Leadership::Remote(endpoints)) => Some(endpoints.node),
                Some(Leadership::Unknown) | None => None,
            };
            if let Some(node) = observed
                && excluding != Some(&node)
            {
                return node;
            }
            sleep(POLL).await;
        }
    })
    .await
    .map_err(|_| io::Error::other("the session never observed an elected leader"))
}

/// Uploads `directory` from the observer as the next version of `resource`.
async fn upload(client: &Client, resource: &str, directory: &Path) -> io::Result<()> {
    let uploaded = client
        .upload_resource_from_directory(resource, directory, |_| {})
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    if !uploaded.succeeded() {
        return Err(io::Error::other(format!(
            "{resource} was not uploaded: {}",
            uploaded.message
        )));
    }
    refuse_real_threads("the upload")
}

/// Fails when `work` left the observer for a real thread.
///
/// The observer is a simulated host too, so its client's file work has to stay on it. A blocking
/// thread of Tokio's wakes the host at a moment no seed chooses, which can change the order of its
/// packets long after that work. Two runs only sometimes differ by it, so this looks for the thread
/// itself, which Tokio keeps for some seconds after its last job.
fn refuse_real_threads(work: &str) -> io::Result<()> {
    let threads = real_threads();
    if threads > 0 {
        return Err(io::Error::other(format!(
            "{work} left the simulated host for {threads} real threads"
        )));
    }
    Ok(())
}

/// The blocking threads that Tokio has started for the running host.
#[cfg(tokio_unstable)]
fn real_threads() -> usize {
    nervix_primitives::runtime::Handle::current()
        .metrics()
        .num_blocking_threads()
}

/// Only a build with Tokio's unstable features can count them, and the runner runs no other.
#[cfg(not(tokio_unstable))]
fn real_threads() -> usize {
    0
}

async fn command(client: &Client, query: &str) -> io::Result<CommandOutcome> {
    let outcome = client
        .execute(query)
        .await
        .map_err(|report| io::Error::other(report.into_error()))?;
    if !outcome.succeeded() {
        return Err(io::Error::other(format!(
            "'{}': {}",
            query.trim(),
            outcome.message
        )));
    }
    Ok(outcome)
}

/// Commits the transaction that is open on `client`, for a plan that commits after a loss, a
/// restart or a change of leader.
///
/// The leader reacts to these in its own time, so it can publish another schedule of the domain
/// between the last statement and the commit. The server then refuses the commit, applies nothing
/// and keeps the transaction open. The client inspects the plan that stands now and commits again,
/// as the contract asks of every client. Every other refusal fails the run.
async fn commit(client: &Client) -> io::Result<()> {
    timeout(READY, async {
        loop {
            consume_budget().await;
            let outcome = client
                .execute("COMMIT;")
                .await
                .map_err(|report| io::Error::other(report.into_error()))?;
            if outcome.succeeded() {
                return Ok(());
            }
            let CommandDisposition::PreviewStale { .. } = outcome.disposition else {
                return Err(io::Error::other(format!("'COMMIT;': {}", outcome.message)));
            };
            command(client, "DESCRIBE TRANSACTION;").await?;
        }
    })
    .await
    .map_err(|_| {
        io::Error::other("every preview of the transaction went stale before its commit")
    })?
}
