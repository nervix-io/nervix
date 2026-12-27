//! Which row a read finds of a key that two partitions of a grown topic hold.
//!
//! Layer: test harness.
//!
//! - **Owns.** Tests of the read that selects a key's row by its origin among the units of a
//!   materialized relay, while the relay's parametrizer follows a topic that got more partitions.
//! - **Depends on.** The rows that each unit keeps on the reading node, and the routing of the
//!   revision that changes the partitions.
//! - **Must not know.** How a partition takes a key over, or how a row travels between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{ParseAsType, PartitionEpochNumber, ResolvedParametrization};

use super::*;
use crate::{
    registry::NodePartitionTransition,
    runtime::{
        materialized_state::MaterializedRelayStateOriginator, test_fixtures::inherited_tenant_key,
    },
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// The epoch in which the topic had four partitions.
const FORMER: PartitionEpochNumber = PartitionEpochNumber::FIRST;

fn inherited(count: u16) -> ResolvedParametrizerPartitions {
    ResolvedParametrizerPartitions::Inherited(
        std::num::NonZeroU16::new(count).assured("the fixture uses positive partition counts"),
    )
}

/// A row of the tenant `acme`.
struct HeldRow {
    /// The partition of the topic that the row's record came from. Its unit keeps the row.
    partition: u32,
    /// The epoch in which that record arrived.
    epoch: PartitionEpochNumber,
    value: i64,
    /// Optional earlier epoch from which the row was retained, or whether it was claimed in
    /// `epoch`.
    standing: nervix_models::InheritedCopyStanding,
}

/// A materialized relay whose parametrizer follows a topic that grew from four partitions to eight.
/// Every unit runs on the node that reads.
struct GrownRelay {
    runtime: Runtime,
    domain: DomainName,
    relay: RelayName,
    routing: DomainRoutingSnapshot,
    /// A unit publishes its rows for as long as its state may be updated.
    _units: Vec<MaterializedRelayStateOriginator>,
}

impl GrownRelay {
    async fn holding(rows: &[HeldRow]) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let relay = named::<RelayName>("profiles");
        let schema = test_schema(&[("value", ParseAsType::I64)]);
        let mut parametrization = test_parametrization(&[("tenant", ParseAsType::String)]);
        let ResolvedParametrization::Parametrized { partitions, .. } = &mut parametrization else {
            unreachable!("the fixture declares a named parametrizer");
        };
        *partitions = inherited(8);

        let mut units = Vec::new();
        for partition in 0..8 {
            let unit = Unit::partition(partition);
            runtime.publish_unit_state_assignment(
                DomainNodeUnitRef::new(
                    DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, &relay),
                    unit,
                ),
                ScheduledStateAssignment {
                    checkpoint_lineage: nervix_models::CheckpointLineage::new(0),
                    identity: ScheduledStateIdentity {
                        inferencer_model: None,
                        schema_fingerprint: nervix_models::SchemaFingerprint::from_digest([7; 32]),
                        wasm_state_generations: None,
                    },
                    checkpoint_owners: None,
                },
            );
            let placement = runtime
                .owner_state_placement_for_unit(
                    &domain,
                    RuntimeStateKind::MaterializedRelay,
                    ModelKind::Relay,
                    &relay,
                    unit,
                    None,
                )
                .assured("each unit has its own state identity");
            let mut state = runtime
                .replicated_materialized_stream_state(
                    placement,
                    schema.arrow_schema(),
                    None,
                    Vec::new(),
                    None,
                )
                .originator
                .take()
                .assured("the reading node owns every unit");
            for held in rows {
                if held.partition != partition {
                    continue;
                }
                let key = Some(inherited_tenant_key("acme", held.partition, held.epoch));
                let row = test_runtime_row([("value".to_string(), RuntimeValue::I64(held.value))]);
                match held.standing {
                    nervix_models::InheritedCopyStanding::Retained => {
                        let earlier = Some(inherited_tenant_key("acme", held.partition, FORMER));
                        runtime
                            .apply_materialized_stream_records(&mut state, &earlier, [row])
                            .await
                            .assured("the unit takes the row of its earlier epoch");
                        state
                            .rebind_key(&key)
                            .assured("rebinding to a newer epoch marks the row Retained");
                    }
                    nervix_models::InheritedCopyStanding::Begun => {
                        runtime
                            .apply_materialized_stream_records(&mut state, &key, [row])
                            .await
                            .assured("the unit takes the row of its partition");
                    }
                    nervix_models::InheritedCopyStanding::Claimed => {
                        runtime
                            .apply_materialized_stream_records(&mut state, &key, [row])
                            .await
                            .assured("the unit takes the row of its partition");
                        state
                            .note_claimed_standing(&key)
                            .assured("marking a claimed row promotes its standing");
                    }
                }
            }
            units.push(state);
        }

        let specs = [(
            relay.clone(),
            RuntimeMaterializedRelaySpec::new(
                schema.arrow_schema(),
                VmSchemaSensitivity::default(),
                parametrization.clone(),
            ),
        )]
        .into_iter()
        .collect();
        let parametrizer = parametrization
            .parametrizer()
            .cloned()
            .assured("the fixture declares a parametrizer");
        let routing = DomainRoutingSnapshot {
            relay_parametrizations: [(relay.clone(), parametrization)].into_iter().collect(),
            relay_transitions: [(
                relay.clone(),
                NodePartitionTransition {
                    parametrizer,
                    epoch: FORMER.next(),
                    previous: inherited(4),
                    holding: Vec::new(),
                },
            )]
            .into_iter()
            .collect(),
            materialized_stream_reads: runtime.materialized_relay_publications(
                &domain,
                &specs,
                &HashMap::default(),
            ),
            materialized_stream_specs: specs,
            ..DomainRoutingSnapshot::default()
        };
        Self {
            runtime,
            domain,
            relay,
            routing,
            _units: units,
        }
    }

    /// The value that a record of `key` reads.
    async fn read(
        &self,
        key: BranchKey,
    ) -> error_stack::Result<Option<RuntimeValue>, MaterializedReadError> {
        let values = self
            .runtime
            .load_materialized_dependency_values(
                &self.routing,
                &self.domain,
                &Some(key),
                &self.relay,
            )
            .await?;
        let Some(values) = values else {
            return Ok(None);
        };
        Ok(values.get("relay_state.profiles.value").cloned())
    }

    /// The value that a record of `acme` reads which arrived from the topic's partition `partition`
    /// in `epoch`.
    async fn read_from(&self, partition: u32, epoch: PartitionEpochNumber) -> Option<RuntimeValue> {
        self.read(inherited_tenant_key("acme", partition, epoch))
            .await
            .assured("one of the rows is the one this record belongs to")
    }
}

/// Older records of a key can still arrive in its former partition while newer ones go to another.
/// Each partition then runs a branch of its own for the key, with a row of its own. A record reads
/// the row of the branch it belongs to.
#[nervix_primitives::test]
async fn each_branch_of_a_key_reads_the_row_of_its_own_partition() {
    let current = FORMER.next();
    let relay = GrownRelay::holding(&[
        HeldRow {
            partition: 1,
            epoch: current,
            value: 10,
            standing: nervix_models::InheritedCopyStanding::Begun,
        },
        HeldRow {
            partition: 5,
            epoch: current,
            value: 20,
            standing: nervix_models::InheritedCopyStanding::Begun,
        },
    ])
    .await;
    assert_eq!(
        relay.read_from(1, current).await,
        Some(RuntimeValue::I64(10))
    );
    assert_eq!(
        relay.read_from(5, current).await,
        Some(RuntimeValue::I64(20))
    );
}

/// A key's only row stays in the former partition until the branch moves, and a record finds it
/// there whichever partition it arrived in.
#[nervix_primitives::test]
async fn a_row_that_has_yet_to_move_is_read_from_both_partitions() {
    let current = FORMER.next();
    let relay = GrownRelay::holding(&[HeldRow {
        partition: 1,
        epoch: FORMER,
        value: 10,
        standing: nervix_models::InheritedCopyStanding::Begun,
    }])
    .await;
    for partition in [1, 5] {
        assert_eq!(
            relay.read_from(partition, current).await,
            Some(RuntimeValue::I64(10)),
            "a record of partition {partition} reads the row where it lies"
        );
    }
}

/// A row that a record wrote since the topic grew shows where the key's branch goes on. It is read
/// before one from before the change, wherever the reader is.
#[nervix_primitives::test]
async fn a_row_written_since_the_topic_grew_is_read_before_one_from_before() {
    let current = FORMER.next();
    let relay = GrownRelay::holding(&[
        HeldRow {
            partition: 1,
            epoch: FORMER,
            value: 10,
            standing: nervix_models::InheritedCopyStanding::Begun,
        },
        HeldRow {
            partition: 5,
            epoch: current,
            value: 20,
            standing: nervix_models::InheritedCopyStanding::Begun,
        },
    ])
    .await;
    for (partition, epoch) in [(1, FORMER), (1, current), (5, current)] {
        assert_eq!(
            relay.read_from(partition, epoch).await,
            Some(RuntimeValue::I64(20)),
            "read from partition {partition}"
        );
    }
}

/// When two units hold rows of the same epoch, a reader in a third partition picks by standing
/// (`Claimed > Begun > Retained`), matching `locate_partition_key`.
#[nervix_primitives::test]
async fn a_third_partition_reads_same_epoch_rows_by_standing() {
    let second = FORMER.next();
    let third = second.next();

    // Case A: Claimed in partition 1 beats Begun in partition 5.
    let case_a = GrownRelay::holding(&[
        HeldRow {
            partition: 1,
            epoch: second,
            value: 10,
            standing: nervix_models::InheritedCopyStanding::Claimed,
        },
        HeldRow {
            partition: 5,
            epoch: second,
            value: 20,
            standing: nervix_models::InheritedCopyStanding::Begun,
        },
    ])
    .await;
    assert_eq!(
        case_a.read_from(7, third).await,
        Some(RuntimeValue::I64(10))
    );

    // Case B: Begun in partition 1 beats Retained in partition 5.
    let case_b = GrownRelay::holding(&[
        HeldRow {
            partition: 1,
            epoch: second,
            value: 10,
            standing: nervix_models::InheritedCopyStanding::Begun,
        },
        HeldRow {
            partition: 5,
            epoch: second,
            value: 20,
            standing: nervix_models::InheritedCopyStanding::Retained,
        },
    ])
    .await;
    assert_eq!(
        case_b.read_from(7, third).await,
        Some(RuntimeValue::I64(10))
    );
}

/// A key that names no partition belongs to none of the branches, so nothing chooses between their
/// rows when both have equal standing.
#[nervix_primitives::test]
async fn a_read_that_names_no_partition_does_not_choose_between_two_branches() {
    let current = FORMER.next();
    let relay = GrownRelay::holding(&[
        HeldRow {
            partition: 1,
            epoch: current,
            value: 10,
            standing: nervix_models::InheritedCopyStanding::Begun,
        },
        HeldRow {
            partition: 5,
            epoch: current,
            value: 20,
            standing: nervix_models::InheritedCopyStanding::Begun,
        },
    ])
    .await;
    let unplaced = string_branch_key("tenant", "acme").assured("a tenant forms a branch key");
    let Err(refused) = relay.read(unplaced).await else {
        panic!("either row may be the one the caller means");
    };
    assert!(
        matches!(
            refused.current_context(),
            MaterializedReadError::AmbiguousCopies { .. }
        ),
        "{refused:#}"
    );
}

/// Across two topic growths (three partitions), partition 1 still holds the former row for
/// partition 5 while partition 13 began a fresh branch and wrote a newer-epoch row. Partition 5
/// reads partition 1's held row rather than partition 13's fresh row, and partition 13 reads
/// nothing until it writes its own row rather than observing partition 5's row.
#[nervix_primitives::test]
async fn a_third_partitions_fresh_row_is_never_read_by_the_second_partition_or_vice_versa() {
    let epoch_2 = FORMER.next();
    let epoch_3 = epoch_2.next();
    let begun_anew = nervix_branches::EpochLifetimes::of(epoch_3).first();
    let relay = GrownRelay::holding(&[
        HeldRow {
            partition: 1,
            epoch: FORMER,
            value: 10,
            standing: nervix_models::InheritedCopyStanding::Retained,
        },
        HeldRow {
            partition: 7,
            epoch: epoch_3,
            value: 30,
            standing: nervix_models::InheritedCopyStanding::Begun,
        },
    ])
    .await;
    let parametrizer = named::<ParametrizerName>("test_branch");
    let owner = named::<ClusterNodeName>("node-1");
    let p1 = relay.runtime.install_test_branch_partition_of_epoch(
        &relay.domain,
        &parametrizer,
        Unit::partition(1),
        epoch_3,
        owner.clone(),
    );
    p1.replace(1, []);
    let p5 = relay.runtime.install_test_branch_partition_of_epoch(
        &relay.domain,
        &parametrizer,
        Unit::partition(5),
        epoch_3,
        owner.clone(),
    );
    p5.replace(1, [(inherited_tenant_key("acme", 5, epoch_3), 4)]);
    let p7 = relay.runtime.install_test_branch_partition_of_epoch(
        &relay.domain,
        &parametrizer,
        Unit::partition(7),
        epoch_3,
        owner,
    );
    p7.replace(1, [(inherited_tenant_key("acme", 7, epoch_3), begun_anew)]);

    assert_eq!(
        relay.read_from(5, epoch_3).await,
        Some(RuntimeValue::I64(10)),
        "partition 5 must read its held row from partition 1 rather than partition 7's fresh row"
    );
    assert_eq!(
        relay.read_from(7, epoch_3).await,
        Some(RuntimeValue::I64(30)),
        "partition 7 reads its own fresh row"
    );

    // Before partition 7 writes its own row, its fresh branch must not observe partition 5's row.
    let before_third_write = GrownRelay::holding(&[HeldRow {
        partition: 1,
        epoch: FORMER,
        value: 10,
        standing: nervix_models::InheritedCopyStanding::Retained,
    }])
    .await;
    let owner = named::<ClusterNodeName>("node-1");
    let p5 = before_third_write
        .runtime
        .install_test_branch_partition_of_epoch(
            &before_third_write.domain,
            &parametrizer,
            Unit::partition(5),
            epoch_3,
            owner.clone(),
        );
    p5.replace(1, [(inherited_tenant_key("acme", 5, epoch_3), 4)]);
    let p7 = before_third_write
        .runtime
        .install_test_branch_partition_of_epoch(
            &before_third_write.domain,
            &parametrizer,
            Unit::partition(7),
            epoch_3,
            owner,
        );
    p7.replace(1, [(inherited_tenant_key("acme", 7, epoch_3), begun_anew)]);
    assert_eq!(
        before_third_write.read_from(7, epoch_3).await,
        None,
        "a fresh branch in partition 7 must not observe partition 5's row held in partition 1"
    );
}
