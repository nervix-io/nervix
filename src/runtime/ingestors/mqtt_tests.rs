use std::collections::BTreeMap;

use meticulous::ResultExt as _;
use nervix_connector::SessionRetirementServices as _;
use nervix_models::{
    DomainName, IngestorName, ModelKind, ModelName, NodeRef, NodeUnitRef, OwedSessionRetirements,
    RecordGeneration, Unit,
};

use super::{MqttSessionRetirementPaymentError, NodeSessionRetirementRecord, OwedSettlement};
use crate::runtime::{Executor, Runtime};

fn named<T>(value: &str) -> T
where
    T: for<'a> TryFrom<&'a str>,
    for<'a> <T as TryFrom<&'a str>>::Error: std::fmt::Debug,
{
    T::try_from(value).expect("valid fixture name")
}

fn instance(name: &IngestorName, index: u64) -> NodeUnitRef {
    NodeUnitRef::new(
        NodeRef::new(ModelKind::Ingestor, ModelName::from(name)),
        Unit::try_instance(index).assured("a small instance index"),
    )
}

/// The committed state in which `domain`'s instances `instances` of `name` owe a retirement since
/// `generation`.
fn committed(
    domain: &DomainName,
    name: &IngestorName,
    instances: &[u64],
    generation: RecordGeneration,
) -> BTreeMap<DomainName, OwedSessionRetirements> {
    let mut owed = Vec::new();
    for index in instances {
        owed.push((instance(name, *index), generation));
    }
    BTreeMap::from([(domain.clone(), owed.into_iter().collect())])
}

/// The record through which instance `index` pays the debt of `generation` on `runtime`.
fn record(
    runtime: &Runtime,
    domain: &DomainName,
    name: &IngestorName,
    index: u64,
    generation: RecordGeneration,
) -> NodeSessionRetirementRecord {
    NodeSessionRetirementRecord {
        runtime: runtime.clone(),
        domain: domain.clone(),
        unit: instance(name, index),
        generation,
    }
}

/// Answers the first payment an instance of `runtime` asks for with `outcome`, and returns the
/// generation it named.
fn answer_next_payment(
    runtime: Runtime,
    outcome: Result<(), error_stack::Report<MqttSessionRetirementPaymentError>>,
) -> nervix_primitives::task::JoinHandle<RecordGeneration> {
    nervix_primitives::task::spawn(async move {
        loop {
            // A payment asked for after the queue is read leaves a permit that ends the wait.
            let requested = runtime.mqtt_session_retirement_payment_requested();
            let mut payments = runtime.take_mqtt_session_retirement_payments();
            if let Some(payment) = payments.pop() {
                let generation = payment.generation;
                payment.answer(outcome);
                return generation;
            }
            requested.await;
        }
    })
}

#[nervix_primitives::test]
async fn an_instance_owes_what_the_cluster_committed_until_this_node_records_its_payment() {
    let runtime = Runtime::with_executor(Executor::default());
    let domain: DomainName = named("sessions");
    let name: IngestorName = named("orders_ingestor");
    let first = RecordGeneration::FIRST.next();
    runtime.sync_mqtt_session_retirements(&committed(&domain, &name, &[0], first));
    assert_eq!(
        runtime.mqtt_session_settlement(&domain, &name, 0),
        Some(OwedSettlement::Unretired)
    );
    assert!(
        runtime.mqtt_session_settlement(&domain, &name, 1).is_none(),
        "an instance the cluster owes nothing for retires nothing"
    );

    let answering = answer_next_payment(runtime.clone(), Ok(()));
    record(&runtime, &domain, &name, 0, first)
        .record_retired()
        .await
        .assured("the committed payment is recorded");
    assert_eq!(
        answering.await.assured("the answering task ends"),
        first,
        "the payment names the generation of the debt it pays"
    );
    assert!(
        runtime.mqtt_session_settlement(&domain, &name, 0).is_none(),
        "a payment this node made settles the debt before it applies the payment's revision"
    );

    // An older committed state, which still owes the debt, does not undo the payment.
    runtime.sync_mqtt_session_retirements(&committed(&domain, &name, &[0], first));
    assert!(runtime.mqtt_session_settlement(&domain, &name, 0).is_none());

    // A later change owes the session again.
    let second = first.next();
    runtime.sync_mqtt_session_retirements(&committed(&domain, &name, &[0], second));
    assert_eq!(
        runtime.mqtt_session_settlement(&domain, &name, 0),
        Some(OwedSettlement::Unretired)
    );
}

#[nervix_primitives::test]
async fn a_payment_the_cluster_did_not_record_leaves_the_debt_owed() {
    let runtime = Runtime::with_executor(Executor::default());
    let domain: DomainName = named("sessions");
    let name: IngestorName = named("orders_ingestor");
    let generation = RecordGeneration::FIRST;
    runtime.sync_mqtt_session_retirements(&committed(&domain, &name, &[0], generation));
    let answering = answer_next_payment(
        runtime.clone(),
        Err(error_stack::Report::new(
            MqttSessionRetirementPaymentError::NotRecorded,
        )),
    );
    let refused = record(&runtime, &domain, &name, 0, generation)
        .record_retired()
        .await;
    answering.await.assured("the answering task ends");
    assert!(refused.is_err());
    assert_eq!(
        runtime.mqtt_session_settlement(&domain, &name, 0),
        Some(OwedSettlement::Unretired)
    );
}

#[nervix_primitives::test]
async fn a_session_this_node_retired_is_only_recorded_and_a_new_debt_retires_it_again() {
    let runtime = Runtime::with_executor(Executor::default());
    let domain: DomainName = named("sessions");
    let name: IngestorName = named("orders_ingestor");
    let first = RecordGeneration::FIRST;
    runtime.sync_mqtt_session_retirements(&committed(&domain, &name, &[0, 1], first));
    runtime.record_retired_mqtt_sessions(&domain, &name, &std::collections::BTreeSet::from([0]));
    assert_eq!(
        runtime.mqtt_session_settlement(&domain, &name, 0),
        Some(OwedSettlement::RetiredHere)
    );
    assert_eq!(
        runtime.mqtt_session_settlement(&domain, &name, 1),
        Some(OwedSettlement::Unretired)
    );

    // A retirement under an earlier debt settles nothing of a later one.
    runtime.sync_mqtt_session_retirements(&committed(&domain, &name, &[0, 1], first.next()));
    assert_eq!(
        runtime.mqtt_session_settlement(&domain, &name, 0),
        Some(OwedSettlement::Unretired)
    );

    // A domain the cluster no longer owes anything for forgets every debt.
    runtime.sync_mqtt_session_retirements(&BTreeMap::new());
    assert!(runtime.mqtt_session_settlement(&domain, &name, 0).is_none());
}
