//! Tests of which Models take a memory request, and of what a request leaves alone.

use std::collections::BTreeSet;

use nonzero_ext::nonzero;
use strum::IntoEnumIterator as _;

use super::*;
use crate::{
    AlterCorrelator, AlterDeduplicator, AlterDeduplicatorOperation, AlterEmitter,
    AlterEmitterOperation, AlterGenerator, AlterGeneratorOperation, AlterHostProcessorOperation,
    AlterJunction, AlterProcessorOperation, AlterReingestor, AlterRelay, AlterRelayOperation,
    AlterReorderer, AlterReordererOperation, AlterWasmProcessor, AlterWindowProcessor,
    BatchMessageLimit, EmitterBatchLegality, EmitterBatchPolicy, ModelChangeAspect,
    entity_labels::tests::generated_model_in,
};

fn request(bytes: NonZeroU64) -> MemoryRequest {
    MemoryRequest::new(bytes)
}

/// A Model of every variant that takes a request, as a statement can write it, writing none.
fn models_that_take_a_request() -> Vec<Model> {
    let mut models = Vec::new();
    for variant in nervix_arbitrary::ModelVariant::ALL {
        let mut model = generated_model_in(nervix_arbitrary::Domain::Plexus, variant);
        let Some(written) = model.memory_request_mut() else {
            continue;
        };
        *written = None;
        if let Model::Emitter(emitter) = &mut model {
            // An alteration re-checks the batching contract, which is not what these tests cover,
            // so normalize the emitter's batch clause to one its destination accepts.
            emitter.batch = match emitter.connector.batch_legality() {
                EmitterBatchLegality::Required { .. } => Some(EmitterBatchPolicy {
                    max_messages: BatchMessageLimit::try_from(10u32)
                        .expect("ten messages fit in the batch limit"),
                    max_size: "1KiB"
                        .parse()
                        .expect("one kibibyte is a whole number of bytes"),
                }),
                EmitterBatchLegality::Optional { .. }
                | EmitterBatchLegality::Unavailable { .. } => None,
            };
        }
        models.push(model);
    }
    models
}

#[test]
fn every_graph_node_that_holds_host_memory_alone_takes_a_request() {
    let mut taking = BTreeSet::new();
    for model in models_that_take_a_request() {
        taking.insert(model.kind().as_str());
    }
    // A parametrizer holds no records. An inferencer's models lie on the devices they run on. A
    // hash map is loaded whole on every server, and no ALTER changes one.
    let without = [
        ModelKind::Parametrizer,
        ModelKind::Inferencer,
        ModelKind::Lookup,
    ];
    for kind in ModelKind::iter() {
        let expected = kind.is_schedulable() && !without.contains(&kind);
        assert_eq!(taking.contains(kind.as_str()), expected, "{kind:?}");
        assert_eq!(kind.takes_memory_request(), expected, "{kind:?}");
    }
}

#[test]
fn a_request_changes_nothing_a_node_runs_by() {
    for original in models_that_take_a_request() {
        let kind = original.kind();
        let mut candidate = original.clone();
        *candidate
            .memory_request_mut()
            .expect("every model of the list takes a request") = Some(request(nonzero!(1024u64)));

        assert_eq!(
            original.execution_configuration(),
            candidate.execution_configuration(),
            "{kind:?}"
        );
        assert!(
            candidate
                .execution_configuration()
                .memory_request()
                .is_none(),
            "{kind:?}"
        );
        for (from, to) in [(&original, &candidate), (&candidate, &original)] {
            let changes = from.change_aspects_against(to);
            assert_eq!(
                changes.aspects(),
                &[ModelChangeAspect::MemoryRequest],
                "{kind:?}"
            );
            assert!(changes.is_control_plane_only(), "{kind:?}");
            assert!(changes.dynamic_updates().is_empty(), "{kind:?}");
            assert!(changes.state_purges().is_empty(), "{kind:?}");
        }
    }
}

#[test]
fn a_statement_writes_its_request_once_and_only_when_it_has_one() {
    for mut model in models_that_take_a_request() {
        let kind = model.kind();
        let without = model
            .to_canonical_plexus()
            .expect("the generated model renders");
        assert!(!without.contains("MEMORY REQUEST"), "{kind:?}: {without}");

        *model
            .memory_request_mut()
            .expect("every model of the list takes a request") =
            Some(request(nonzero!(262_144u64)));
        let with = model
            .to_canonical_plexus()
            .expect("the generated model renders");
        assert_eq!(
            with.matches("MEMORY REQUEST 256KiB").count(),
            1,
            "{kind:?}: {with}"
        );
    }
}

/// `model` after an `ALTER` of its kind made `alteration` to it.
fn altered(mut model: Model, alteration: MemoryRequestAlteration) -> Model {
    let host = || vec![AlterHostProcessorOperation::AlterMemoryRequest { alteration }];
    let processor = || AlterProcessorOperation::AlterMemoryRequest { alteration };
    match &mut model {
        Model::Relay(relay) => {
            let alter = AlterRelay {
                relay: relay.name.clone(),
                operations: vec![AlterRelayOperation::AlterMemoryRequest { alteration }],
            };
            relay.apply_alter(&alter).expect("the relay alters");
        }
        Model::Generator(generator) => {
            let alter = AlterGenerator {
                generator: generator.name.clone(),
                operations: vec![AlterGeneratorOperation::AlterMemoryRequest { alteration }],
            };
            generator.apply_alter(&alter).expect("the generator alters");
        }
        Model::Junction(junction) => {
            let alter = AlterJunction {
                junction: junction.name.clone(),
                operations: vec![processor()],
            };
            junction.apply_alter(&alter).expect("the junction alters");
        }
        Model::Reingestor(reingestor) => {
            let alter = AlterReingestor {
                reingestor: reingestor.name.clone(),
                operations: vec![processor()],
            };
            reingestor
                .apply_alter(&alter)
                .expect("the reingestor alters");
        }
        Model::Deduplicator(deduplicator) => {
            let alter = AlterDeduplicator {
                deduplicator: deduplicator.name.clone(),
                operations: vec![AlterDeduplicatorOperation::Processor(Box::new(processor()))],
            };
            deduplicator
                .apply_alter(&alter)
                .expect("the deduplicator alters");
        }
        Model::Reorderer(reorderer) => {
            let alter = AlterReorderer {
                reorderer: reorderer.name.clone(),
                operations: vec![AlterReordererOperation::Processor(Box::new(processor()))],
            };
            reorderer.apply_alter(&alter).expect("the reorderer alters");
        }
        Model::WindowProcessor(window) => {
            let alter = AlterWindowProcessor {
                window_processor: window.name.clone(),
                operations: host(),
            };
            window
                .apply_alter(&alter)
                .expect("the window processor alters");
        }
        Model::Correlator(correlator) => {
            let alter = AlterCorrelator {
                correlator: correlator.name.clone(),
                operations: host(),
            };
            correlator
                .apply_alter(&alter)
                .expect("the correlator alters");
        }
        Model::WasmProcessor(wasm) => {
            let alter = AlterWasmProcessor {
                wasm_processor: wasm.name.clone(),
                operations: host(),
            };
            wasm.apply_alter(&alter).expect("the WASM processor alters");
        }
        Model::Emitter(emitter) => {
            let alter = AlterEmitter {
                emitter: emitter.name.clone(),
                kind: emitter.connector.kind(),
                operations: vec![AlterEmitterOperation::AlterMemoryRequest { alteration }],
            };
            emitter.apply_alter(&alter).expect("the emitter alters");
        }
        other => panic!("{:?} has no ALTER this test knows", other.kind()),
    }
    model
}

/// `ALTER … SET MEMORY REQUEST` writes the request whether the node had one, and `DROP MEMORY
/// REQUEST` takes it away whether the node had one. An ingestor's `ALTER` names the pair it reads,
/// so its own tests cover it.
#[test]
fn an_alter_sets_and_drops_the_request_of_every_kind() {
    let first = request(nonzero!(1024u64));
    let second = request(nonzero!(4096u64));
    for original in models_that_take_a_request() {
        if original.kind() == ModelKind::Ingestor {
            continue;
        }
        let kind = original.kind();
        let mut expected = original.clone();
        for alteration in [
            MemoryRequestAlteration::Set { request: first },
            MemoryRequestAlteration::Set { request: second },
            MemoryRequestAlteration::Drop,
            MemoryRequestAlteration::Drop,
        ] {
            let result = altered(expected.clone(), alteration);
            *expected
                .memory_request_mut()
                .expect("every model of the list takes a request") = alteration.request();
            assert_eq!(result, expected, "{kind:?} after {alteration}");
        }
        assert_eq!(expected, original, "{kind:?}");
    }
}

#[test]
fn a_request_and_its_alteration_read_as_statements_write_them() {
    let request = request(nonzero!(3_145_728u64));
    assert_eq!(request.to_string(), "MEMORY REQUEST 3MiB");
    assert_eq!(
        MemoryRequestAlteration::Set { request }.to_string(),
        "SET MEMORY REQUEST 3MiB"
    );
    assert_eq!(
        MemoryRequestAlteration::Drop.to_string(),
        "DROP MEMORY REQUEST"
    );
}
