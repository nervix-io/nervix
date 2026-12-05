//! A payment of an MQTT session retirement across the production command wire.
//!
//! Layer: test harness.
//! - **Owns.** Generation of current payment requests and every refusal, and the complete
//!   round-trip oracle of both through the bounded interconnect codec.
//! - **Depends on.** The payment request, its refusal and the bounded interconnect codec.
//! - **Must not know.** How a payment is committed or what an instance retired.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests the MQTT session retirement payment wire")
)]

use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain};
use nervix_execution::Executor;
use nervix_interconnect::{InterconnectRequest, RkyvMessage};
use nervix_models::{ModelKind, ModelName, NodeRef, NodeUnitRef};

use super::{MqttSessionRetirementRefusal, PayMqttSessionRetirementRequest};

const CASE_BYTES: usize = 256;

/// Encodes `message` as one node sends it and decodes it as its peer does.
async fn through_the_wire<M: RkyvMessage + Clone>(executor: &Executor, message: &M) -> M {
    let class = PayMqttSessionRetirementRequest::CLASS;
    let limit = class.payload_limit(executor);
    let (encoded, _encoded_charge) = message
        .clone()
        .encode_rkyv(executor.clone(), class, limit)
        .await
        .assured("a payment and its answer fit the command payload limit");
    let (decoded, _decoded_charge) = M::decode_rkyv(executor.clone(), class, encoded)
        .await
        .verified("the bytes were just encoded by the production codec");
    decoded
}

#[test]
fn bolero_mqtt_session_retirement_payments_round_trip() {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .assured("the ordinary property runtime builds");
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let request = PayMqttSessionRetirementRequest {
                domain: arbitrary.rule_name(),
                unit: NodeUnitRef::new(
                    NodeRef::new(ModelKind::Ingestor, arbitrary.rule_name::<ModelName>()),
                    arbitrary.unit(),
                ),
                generation: arbitrary.record_generation(),
            };
            let answers: [Result<(), MqttSessionRetirementRefusal>; 3] = [
                Ok(()),
                Err(MqttSessionRetirementRefusal::NotLeader),
                Err(MqttSessionRetirementRefusal::NotCommitted),
            ];
            let executor = Executor::default();
            runtime.block_on(async {
                assert_eq!(through_the_wire(&executor, &request).await, request);
                for answer in answers {
                    assert_eq!(through_the_wire(&executor, &answer).await, answer);
                }
            });
        });
}
