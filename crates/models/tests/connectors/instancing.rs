//! Current ingestor instancing declarations and their serialization boundaries.
//!
//! Layer: test harness.
//! - **Owns.** Count bounds, the transport-partition choice, the option choices each instancing
//!   form requires, and complete JSON/archive preservation.
//! - **Depends on.** The vocabulary's instancing declaration and its production encodings.
//! - **Must not know.** Placement allocation, connector drivers or runtime state.

use std::num::NonZeroU64;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    IngestorEntityCapabilities, IngestorEntityKind, IngestorExternalPartitions, IngestorInstances,
    IngestorInstancingCapability, OptionDeclaration, OptionForm,
};

#[test]
fn instancing_declaration_keeps_eight_byte_native_and_archive_layout() {
    assert_eq!(std::mem::size_of::<IngestorInstances>(), 8);
    assert_eq!(std::mem::size_of::<rkyv::Archived<IngestorInstances>>(), 8);
    assert_eq!(std::mem::align_of::<rkyv::Archived<IngestorInstances>>(), 8);
    for declaration in [
        IngestorInstances::ONE,
        IngestorInstances::Count(NonZeroU64::MAX),
        IngestorInstances::PerTransportPartition,
    ] {
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&declaration)
            .assured("every current instancing declaration has an archive encoding");
        assert_eq!(bytes.len(), 8);
        assert_eq!(
            rkyv::from_bytes::<IngestorInstances, rkyv::rancor::Error>(&bytes)
                .assured("a current instancing declaration decodes"),
            declaration,
        );
    }
}

#[test]
fn bolero_instancing_preserves_its_count_or_partition_form() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(8)
        .for_each(|bytes: &[u8]| {
            let count = u64::from_le_bytes(std::array::from_fn(|index| {
                bytes.get(index).copied().unwrap_or(0)
            }));
            let count = NonZeroU64::new(count).unwrap_or(NonZeroU64::MIN);
            for declaration in [
                IngestorInstances::Count(count),
                IngestorInstances::Count(NonZeroU64::MIN),
                IngestorInstances::Count(NonZeroU64::MAX),
                IngestorInstances::PerTransportPartition,
            ] {
                let json =
                    serde_json::to_vec(&declaration).expect("the current declaration serializes");
                assert_eq!(
                    serde_json::from_slice::<IngestorInstances>(&json)
                        .expect("the current JSON decodes"),
                    declaration
                );
                let archive = rkyv::to_bytes::<rkyv::rancor::Error>(&declaration)
                    .expect("the current declaration archives");
                assert_eq!(
                    rkyv::from_bytes::<IngestorInstances, rkyv::rancor::Error>(&archive)
                        .expect("the current archive decodes"),
                    declaration
                );
            }
        });
}

#[test]
fn instancing_count_preserves_the_complete_positive_u64_range() {
    for count in [1_u64, 65_536, u64::from(u32::MAX) + 1, u64::MAX] {
        let json = format!("{{\"Count\":{count}}}");
        let declaration = serde_json::from_str::<IngestorInstances>(&json)
            .expect("every positive full-width instance count is a current declaration");
        assert_eq!(declaration.to_string(), count.to_string());
        let archive = rkyv::to_bytes::<rkyv::rancor::Error>(&declaration)
            .expect("the current declaration archives");
        assert_eq!(
            rkyv::from_bytes::<IngestorInstances, rkyv::rancor::Error>(&archive)
                .expect("the current declaration decodes"),
            declaration,
        );
    }
}

/// Only a transport that keeps partitions, which Nervix observes, has partitions to follow: an
/// entity offers `INSTANCES PER TRANSPORT PARTITION` exactly when it declares an enumerable external
/// partition set, and its `INSTANCES` option offers exactly the forms its capability permits.
#[test]
fn only_entities_with_transport_partitions_offer_the_transport_partition_form() {
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        let enumerated = matches!(
            declared.external_partitions,
            IngestorExternalPartitions::Enumerated(_)
        );
        let option = declared.option(OptionDeclaration::INSTANCES.keywords);
        match declared.instancing {
            IngestorInstancingCapability::Single => {
                assert!(
                    option.is_none(),
                    "{kind} runs one instance yet offers INSTANCES"
                );
            }
            IngestorInstancingCapability::Instances => {
                assert!(
                    !enumerated,
                    "{kind} has transport partitions it cannot follow"
                );
                assert_eq!(
                    option.map(|option| option.form),
                    Some(OptionDeclaration::INSTANCES.form),
                    "{kind} offers a count only"
                );
            }
            IngestorInstancingCapability::PerTransportPartition { .. } => {
                assert!(
                    enumerated,
                    "{kind} follows partitions its transport does not keep"
                );
                assert_eq!(
                    option.map(|option| option.form),
                    Some(OptionDeclaration::TRANSPORT_PARTITION_INSTANCES.form),
                    "{kind} offers a count and the transport-partition form"
                );
            }
        }
        assert!(declared.instancing.permits(IngestorInstances::ONE) || option.is_none());
        assert_eq!(
            declared
                .instancing
                .permits(IngestorInstances::PerTransportPartition),
            matches!(
                declared.instancing,
                IngestorInstancingCapability::PerTransportPartition { .. }
            ),
            "{kind}"
        );
    }
}

/// A requirement of the transport-partition form names choices its entity declares, as every
/// requirement of an instancing form does.
#[test]
fn a_transport_partition_requirement_names_choices_its_entity_declares() {
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        let IngestorInstancingCapability::PerTransportPartition { requires, .. } =
            declared.instancing
        else {
            continue;
        };
        assert_eq!(
            declared
                .instancing
                .requires(IngestorInstances::PerTransportPartition),
            requires,
            "{kind}"
        );
        assert_names_declared_choices(kind, IngestorInstances::PerTransportPartition);
    }
}

/// A count above one makes instances that compete for the whole source, so an entity can require
/// choices for it, such as a Pulsar subscription type that more than one consumer reads. Every count
/// above one requires the same choices, one instance requires none, and the requirement names
/// choices its entity declares.
#[test]
fn a_competing_count_requirement_names_choices_its_entity_declares() {
    assert!(!IngestorInstances::ONE.competes());
    assert!(!IngestorInstances::PerTransportPartition.competes());
    for kind in IngestorEntityKind::all() {
        let declared = IngestorEntityCapabilities::of(kind);
        assert!(
            declared
                .instancing
                .requires(IngestorInstances::ONE)
                .is_empty(),
            "{kind} requires nothing of one instance"
        );
        for count in [2, 3, u64::MAX] {
            let instances =
                IngestorInstances::Count(NonZeroU64::new(count).assured("the counts are positive"));
            assert!(instances.competes(), "{instances}");
            assert_eq!(
                declared.instancing.requires(instances),
                declared.instancing.competing_requires(),
                "{kind} {instances}"
            );
            assert_names_declared_choices(kind, instances);
        }
    }
}

/// A requirement of the instancing form `instances` names choices the entity `kind` declares, so a
/// statement can meet it: each names a declared option that offers choices, and only choices that
/// option declares. The vocabulary then refuses the form beside every other choice of that option,
/// naming the form and the choice the statement makes, and requires nothing of one instance.
fn assert_names_declared_choices(kind: IngestorEntityKind, instances: IngestorInstances) {
    let declared = IngestorEntityCapabilities::of(kind);
    let requires = declared.instancing.requires(instances);
    for requirement in requires {
        let Some(option) = declared.option(requirement.option) else {
            panic!(
                "{kind} requires a choice of the undeclared option {}",
                requirement.option
            );
        };
        let OptionForm::Choice(choices) = option.form else {
            panic!(
                "{kind} requires a choice of {}, which offers none",
                option.keywords
            );
        };
        for required in requirement.choices {
            assert!(
                option.choice(required).is_some(),
                "{kind} requires the undeclared choice {} {required}",
                option.keywords
            );
        }
        for choice in choices {
            let chosen =
                |keywords: &str| choosing(requires, option.keywords, choice.name, keywords);
            let unmet = declared.unmet_instancing(kind, instances, &chosen);
            if requirement.accepts(choice.name) {
                assert_eq!(unmet, None, "{kind} {} {}", option.keywords, choice.name);
                continue;
            }
            let Some(unmet) = unmet else {
                panic!(
                    "{kind} accepts INSTANCES {instances} beside {} {}",
                    option.keywords, choice.name
                );
            };
            let message = unmet.to_string();
            assert!(
                message.contains(&format!(
                    "the statement writes {} {}",
                    option.keywords, choice.name
                )),
                "{message}"
            );
            assert!(
                message.starts_with(&format!(
                    "{kind} ingestors write INSTANCES {instances} only with "
                )),
                "{message}"
            );
            assert_eq!(
                declared.unmet_instancing(kind, IngestorInstances::ONE, &chosen),
                None,
                "{kind}"
            );
        }
    }
}

/// The choice a statement makes for the option `keywords` opens when it chooses `choice` for the
/// option `option` opens and meets every other requirement of `requires` with its first choice.
fn choosing(
    requires: &[nervix_models::ChoiceRequirement],
    option: &str,
    choice: &'static str,
    keywords: &str,
) -> Option<&'static str> {
    if keywords == option {
        return Some(choice);
    }
    for requirement in requires {
        if requirement.option == keywords {
            return requirement.choices.first().copied();
        }
    }
    None
}
