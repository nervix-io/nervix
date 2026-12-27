//! Complete cluster statuses through JNI and the public Java records.
//!
//! Layer: test harness.
//! - **Owns.** The status of a node that runs its graphs, and of one that runs none.
//! - **Depends on.** The actual binding exports and the Java fixtures.
//! - **Must not know.** How a node loads its graphs, or how a status travels.

use jni::{Env, jni_sig, jni_str, objects::JValue};
use meticulous::ResultExt as _;
use nervix_client_host as host;
use nervix_models::{
    ClusterNodeName, ClusterStatus, DomainName, ModelKind, ModelName, NodeGraphs, NodeRef,
    RefusedGraphs, UnderReplicatedUnit, Unit,
};
use nervix_primitives::sync::Arc;

/// The Java outcome of a status of `node-3` that says `graphs` and `under_replicated_units`.
fn outcome<'local>(
    env: &mut Env<'local>,
    graphs: NodeGraphs,
    under_replicated_units: Vec<UnderReplicatedUnit>,
) -> jni::errors::Result<jni::objects::JObject<'local>> {
    let mut outcome = super::command_reports::completed();
    outcome.cluster_status = Some(Box::new(ClusterStatus {
        node: ClusterNodeName::parse("node-3").assured("the fixture node name is valid"),
        graphs,
        under_replicated_units,
    }));
    let value = crate::handles::Value::Outcome(Arc::new(host::Outcome::new(outcome)));
    // The production Handle constructor owns this allocation, and Java closes it.
    env.new_object(
        jni_str!("io/nervix/client/Nervix$Outcome"),
        jni_sig!("(J)V"),
        &[JValue::Long(value.into_handle())],
    )
}

#[test]
fn a_cluster_status_names_what_the_node_loaded_and_what_it_refused() {
    super::vm()
        .attach_current_thread(|env| -> jni::errors::Result<()> {
            let refusing = outcome(
                env,
                NodeGraphs {
                    loaded_revision: None,
                    refused: Some(RefusedGraphs {
                        revision: u64::MAX,
                        domain: DomainName::parse("orders")
                            .assured("the fixture domain name is valid"),
                        reason: "relay 'paid' names no schema".to_string(),
                    }),
                },
                vec![
                    UnderReplicatedUnit {
                        domain: DomainName::parse("orders")
                            .assured("the fixture domain name is valid"),
                        node: NodeRef::new(
                            ModelKind::Deduplicator,
                            ModelName::parse("ledger").assured("valid fixture model name"),
                        ),
                        unit: Unit::SINGLE,
                        replicas: 0,
                        requested_replicas: 1,
                    },
                    UnderReplicatedUnit {
                        domain: DomainName::parse("orders")
                            .assured("the fixture domain name is valid"),
                        node: NodeRef::new(
                            ModelKind::Relay,
                            ModelName::parse("latest").assured("valid fixture model name"),
                        ),
                        unit: Unit::partition(3),
                        replicas: 1,
                        requested_replicas: 2,
                    },
                ],
            )?;
            let running = outcome(
                env,
                NodeGraphs {
                    loaded_revision: Some(u64::MAX),
                    refused: None,
                },
                Vec::new(),
            )?;
            let result = env.call_static_method(
                jni_str!("io/nervix/client/Properties"),
                jni_str!("clusterStatus"),
                jni_sig!("(Lio/nervix/client/Nervix$Outcome;Lio/nervix/client/Nervix$Outcome;)V"),
                &[
                    JValue::Object(refusing.as_ref()),
                    JValue::Object(running.as_ref()),
                ],
            );
            if result.is_err() {
                env.exception_describe();
                env.exception_clear();
            }
            result?;
            Ok(())
        })
        .assured("a cluster status reaches the Java records");
}
