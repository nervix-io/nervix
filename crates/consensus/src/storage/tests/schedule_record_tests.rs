//! What one change of a domain's schedule stores through the actual state store.
//!
//! Layer: test harness.
//! - **Owns.** The log entry of one unit's move, and the records its application stores among many.
//! - **Depends on.** The production state writer, the schedule vocabulary and the crash disk.
//! - **Must not know.** Placement decisions, runtime publication or Raft scheduling.

use super::*;

/// A move of one unit is one log entry that holds that unit alone, and applying it writes the unit's
/// record and the state's metadata, however many units its domain schedules.
#[nervix_primitives::test]
async fn a_unit_move_writes_its_record_and_metadata_amid_unrelated_units() -> TestResult {
    let harness = Harness::new().await?;
    let domain = Harness::domain("tenant").id;
    let mut preceding = StateMachineData::default();
    let mut relays = Vec::new();
    for index in 0..1_000 {
        let relay = NodeSchedule::new(
            Model::Relay(nervix_models::CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: RelayName::parse(&format!("relay_{index}"))?,
                schema: nervix_models::SchemaName::parse("event")?,
                buffer: std::num::NonZeroUsize::MIN,
                parametrization: nervix_models::RelayParametrization::Unparametrized,
                materialized_state: None,
            }),
            SchemaFingerprint::from_digest([1; 32]),
        );
        relays.push(relay.placed_on(Some(Harness::node()), vec![Harness::node()]));
    }
    let scheduled = ScheduledDomain::new(domain.clone(), relays, vec![]);
    preceding.schedule_domain(&domain, Some(&scheduled));

    let inputs = preceding.domain_planning_inputs(&domain);
    let moved = nervix_models::NodeUnitRef::new(
        nervix_models::NodeRef::new(
            nervix_models::ModelKind::Relay,
            nervix_models::ModelName::parse("relay_500")?,
        ),
        nervix_models::Unit::SINGLE,
    );
    let destination = ClusterNodeName::parse("destination")?;
    let mut after = scheduled.clone();
    let placed = after
        .placement
        .unit_mut(&moved)
        .ok_or("the fixture schedules the moved relay")?;
    placed.primary_node = Some(destination.clone());
    placed.assigned_nodes = vec![destination.clone()];
    let command = ConsensusCommand::ChangeDomainSchedule {
        tenure: None,
        change: Box::new(inputs.placement_change(Some(&after))),
        mutation: None,
    };
    let entry = DurableBatch::encode(&command, 64 * 1024)?;
    assert!(
        entry.len() < 1024,
        "the move of one unit encoded {} bytes",
        entry.len()
    );

    let mut succeeding = preceding.clone();
    let applied = apply_consensus_command(&mut succeeding, &command);
    assert_eq!(applied.response, ConsensusResponse::Applied);
    assert_eq!(succeeding.schedule.scheduled(&domain), Some(after));
    succeeding.last_applied_log_id = Some(Harness::log_id(2));
    succeeding.record_runtime_revision(2, &applied, false);
    let working_set = harness.store.inner.admit(StorageCharge::Commands).await?;
    let mut batch = DurableBatch::new(&working_set.reservation)?;
    succeeding.write_changes(&preceding, &mut batch, &harness.store.inner.sm)?;
    let disk = CrashDisk::default();
    batch.commit(&disk)?;
    let state = disk.state.lock();
    assert_eq!(state.written_records, 2);
    assert!(
        state.written_bytes < 1024,
        "the move of one unit stored {} bytes",
        state.written_bytes
    );
    Ok(())
}
