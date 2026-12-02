//! Checks how the connector reads back each setting of a rendered MQTT ingestor plan.

use super::*;
use crate::topic::test_fixtures::ingestor_client_id;

#[derive(Debug, bolero::TypeGenerator)]
struct RenderedPlanCase {
    suffix: u16,
    persistent: bool,
    qos: u8,
    acknowledged_window: Option<u16>,
    headroom: u8,
    #[generator(bolero::generator::produce_with::<Vec<Option<bool>>>().len(1_usize..=4))]
    configured_ids: Vec<Option<bool>>,
}

impl RenderedPlanCase {
    fn rendered_client_ids(&self) -> Vec<Option<&'static str>> {
        self.configured_ids
            .iter()
            .map(|configured| match configured {
                Some(false) => Some("broker-a"),
                Some(true) => Some("broker-b"),
                None => None,
            })
            .collect()
    }
}

#[test]
fn bolero_rendered_mqtt_ingestor_plan_preserves_every_setting() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(128)
        .with_type::<RenderedPlanCase>()
        .for_each(|case| {
            let domain = format!("domain_{}", case.suffix);
            let ingestor = format!("input_{}", case.suffix);
            let topic = format!("events/{}", case.suffix);
            let base_id = format!("{domain}~{ingestor}");
            let session = if case.persistent {
                MqttSession::Persistent
            } else {
                MqttSession::Clean
            };
            let (qos, wire_qos) = match case.qos % 3 {
                0 => (MqttQos::Qos0, QoS::AtMostOnce),
                1 => (MqttQos::Qos1, QoS::AtLeastOnce),
                _ => (MqttQos::Qos2, QoS::ExactlyOnce),
            };
            let mut window = None;
            if case.persistent
                && qos != MqttQos::Qos0
                && let Some(configured) = case.acknowledged_window
            {
                window = NonZeroU64::new(u64::from(configured) + 1);
            }
            let headroom = NonZeroUsize::new(usize::from(case.headroom) + 1)
                .assured("the fixture adds one to the generated read-ahead setting");
            let read_ahead = MqttReadAheadSettings::resolve(Some(headroom))
                .assured("this fixture's read-ahead fits within the client's channel");

            let client_ids = case.rendered_client_ids();
            let mut rendered = Vec::with_capacity(client_ids.len());
            for client_id in &client_ids {
                let mut entries = vec![ClientConfigEntry {
                    key: "addr".to_owned(),
                    value: "mqtt://127.0.0.1:1883".to_owned(),
                }];
                if let Some(id) = client_id {
                    entries.push(ClientConfigEntry {
                        key: "client_id".to_owned(),
                        value: (*id).to_owned(),
                    });
                }
                rendered.push(entries);
            }

            let plan = MqttTopicIngestorPlan::new(MqttTopicIngestorSettings {
                instances: rendered.clone().into(),
                default_client_id: ingestor_client_id(&domain, &ingestor),
                share_group: base_id.clone(),
                topic: topic.clone(),
                session,
                qos,
                acknowledgement_window: window,
                read_ahead,
            });
            assert_eq!(plan.instances.as_ref(), rendered.as_slice());
            assert_eq!(plan.subscribe_filter, format!("$share/{base_id}/{topic}"));
            assert_eq!(plan.session, session);
            assert_eq!(plan.qos, wire_qos);
            assert!(plan.first_connection_retirement.is_none());
            let expected_acknowledgement = match window {
                Some(window) => {
                    let total = window.get() + u64::from(case.headroom) + 1;
                    let bounded = u16::try_from(total).unwrap_or(u16::MAX);
                    let receive_maximum = NonZeroU16::new(bounded)
                        .assured("the sum of two positive values is bounded by the MQTT limit");
                    IngestorAcknowledgement::Manual {
                        receive_maximum,
                        headroom,
                    }
                }
                None => IngestorAcknowledgement::OnReceipt { headroom },
            };
            assert_eq!(plan.acknowledgement, expected_acknowledgement);

            for (index, client_id) in (0_u64..).zip(&client_ids) {
                let identity = plan
                    .session_identity(index)
                    .assured("every fixture instance declares a valid broker");
                let expected = match client_id {
                    Some(id) => (*id).to_owned(),
                    None if client_ids.len() == 1 => base_id.clone(),
                    None => format!("{base_id}~{index}"),
                };
                assert_eq!(identity.client_id, expected);
                assert_eq!(identity.broker.host(), "127.0.0.1");
                assert_eq!(identity.broker.port().get(), 1883);
                assert!(!identity.tls);
            }

            let mut conflict = None;
            for name in ["broker-a", "broker-b"] {
                let count = client_ids.iter().filter(|id| **id == Some(name)).count();
                if count > 1 {
                    let instances = NonZeroU64::new(count.arch_into())
                        .assured("at least two instances share this explicit identity");
                    conflict = Some(MqttClientIdError::SharedIdentity {
                        client_id: name.to_owned(),
                        instances,
                    });
                    break;
                }
            }
            assert_eq!(plan.client_id_conflict, conflict);
        });
}
