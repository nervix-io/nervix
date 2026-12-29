//! Models and statements keep every field through their archived forms, and a stored Model's
//! resource versions survive widening into the versions a statement asks for.
//!
//! The domain is the vocabulary's: every Model family and statement form, including states Plexus
//! cannot spell, such as negative and non-finite literals, empty arrays and collection casts. A
//! stored Model binds concrete resource versions; a statement carries `LATEST` or a number.

use meticulous::ResultExt as _;
use nervix_arbitrary::{Arbitrary, Domain, StatementVariant};
use nervix_models::{Expression, Model, RequestedResourceVersion, Statement};

/// Pins every resource version `model` asks for to a number, as planning does before a Model is
/// stored. `LATEST` pins to zero, which is as much a version number as any other.
fn pinned(model: Model<RequestedResourceVersion>) -> Model {
    let pinned: Result<Model, std::convert::Infallible> =
        model.try_map_resource_versions(|_, version| match version {
            RequestedResourceVersion::Number(number) => Ok(number),
            RequestedResourceVersion::Latest => Ok(0),
        });
    match pinned {
        Ok(model) => model,
        Err(never) => match never {},
    }
}

#[test]
fn archived_model_corpus_reaches_resumed_restore() {
    let bytes = include_bytes!(
        "__fuzz__/models__bolero_models_and_statements_round_trip_through_their_archives/corpus/\
         resume"
    );
    let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
    let _stored = pinned(arbitrary.model());
    let Statement::Restore(restore) = arbitrary.statement() else {
        panic!("the resume corpus entry generates a current restore statement");
    };
    assert_eq!(restore.lifecycle, nervix_models::RestoreLifecycle::Resume);
}

#[test]
fn placement_rules_and_exact_relocation_selectors_keep_their_archived_values() {
    use std::num::NonZeroU64;

    use nervix_models::{
        AlterPlacement, AlterPlacementOperation, CreatePlacement, ModelKind, PlacementPolicy,
        Relocation, RelocationMember, RelocationPreferenceOverride, RelocationPreferenceStrategy,
        RelocationSelection, RelocationUnitSelection,
    };

    for policy in [
        PlacementPolicy::Neutral,
        PlacementPolicy::RequireColocation,
        PlacementPolicy::PreferColocation,
        PlacementPolicy::SuggestSeparation,
    ] {
        for rank in [None, NonZeroU64::new(u64::MAX)] {
            for placement in [
                CreatePlacement::new(
                    "corridor".try_into().assured("valid name"),
                    vec!["incoming".try_into().assured("valid name")],
                    vec!["outgoing".try_into().assured("valid name")],
                    policy,
                    rank,
                )
                .assured("nonempty corridor"),
                CreatePlacement::domain_wide(
                    "domain_rule".try_into().assured("valid name"),
                    policy,
                    rank,
                ),
            ] {
                let model: Model = Model::Placement(placement);
                assert_eq!(crate::archive_round_trip!(&model, Model), model);
            }
        }
    }

    let selector = nervix_models::Expression::Binary {
        operator: nervix_models::BinaryOperator::Equal,
        left: Box::new(nervix_models::Expression::Call {
            function: nervix_models::BuiltinFunctionName::parse(nervix_models::NODE_TAG_FUNCTION)
                .assured("tag is a builtin function name"),
            arguments: vec![nervix_models::Expression::Literal(
                nervix_models::Literal::String("zone".to_owned()),
            )],
            result_type: None,
        }),
        right: Box::new(nervix_models::Expression::Literal(
            nervix_models::Literal::String("eu".to_owned()),
        )),
    };
    for policy in [
        nervix_models::NodePolicy::Require(selector.clone()),
        nervix_models::NodePolicy::Prefer(selector.clone()),
        nervix_models::NodePolicy::Any,
    ] {
        for scope in [
            nervix_models::NodeRuleScope::Members(vec![
                "scorer".try_into().assured("valid name"),
                "enrich".try_into().assured("valid name"),
            ]),
            nervix_models::NodeRuleScope::DomainWide,
        ] {
            for rank in [None, NonZeroU64::new(u64::MAX)] {
                let placement = CreatePlacement::node_rule(
                    "node_rule".try_into().assured("valid name"),
                    scope.clone(),
                    policy.clone(),
                    rank,
                )
                .assured("a node rule over a nonempty member list or the domain");
                let model: Model = Model::Placement(placement);
                assert_eq!(crate::archive_round_trip!(&model, Model), model);
            }
        }
    }

    let alter = Statement::AlterPlacement(AlterPlacement {
        placement: "corridor".try_into().assured("valid name"),
        operations: vec![
            AlterPlacementOperation::SetDomainWide,
            AlterPlacementOperation::SetNodePolicy {
                policy: nervix_models::NodePolicy::Require(selector),
            },
            AlterPlacementOperation::SetNodeMembers {
                members: vec!["scorer".try_into().assured("valid name")],
            },
        ],
    });
    assert_eq!(crate::archive_round_trip!(&alter, Statement), alter);

    let mut partition = RelocationMember::new(
        ModelKind::Relay,
        "incoming".try_into().assured("valid name"),
    );
    partition.selection = RelocationUnitSelection::Partition(u32::MAX);
    let mut instance = RelocationMember::new(
        ModelKind::Ingestor,
        "reader".try_into().assured("valid name"),
    );
    instance.selection = RelocationUnitSelection::Instance(u64::MAX);
    let relocation = Statement::Relocate(Relocation {
        selection: RelocationSelection::List(vec![partition, instance.clone()]),
        destination: "node-3".try_into().assured("valid node name"),
        strategy: RelocationPreferenceStrategy::Follow,
        overrides: vec![RelocationPreferenceOverride {
            member: instance,
            strategy: RelocationPreferenceStrategy::Ignore,
        }],
    });
    assert_eq!(
        crate::archive_round_trip!(&relocation, Statement),
        relocation
    );
}

#[test]
fn bolero_models_and_statements_round_trip_through_their_archives() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(4096)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);

            let stored = pinned(arbitrary.model());
            assert_eq!(crate::archive_round_trip!(&stored, Model), stored);

            // A stored Model widens into the versions a statement asks for and pins back to itself.
            let requested = Model::<RequestedResourceVersion>::from(stored.clone());
            assert_eq!(pinned(requested), stored);

            let statement = arbitrary.statement();
            assert_eq!(crate::archive_round_trip!(&statement, Statement), statement);

            let parametrizer = Model::Parametrizer(arbitrary.create_parametrizer());
            assert_eq!(
                crate::archive_round_trip!(&parametrizer, Model),
                parametrizer
            );

            let preview = arbitrary.statement_of(StatementVariant::ShowNodes);
            assert_eq!(crate::archive_round_trip!(&preview, Statement), preview);
            if let Statement::ShowNodes(preview) = preview
                && let Some(selector) = preview.selector
            {
                assert_eq!(crate::archive_round_trip!(&selector, Expression), selector);
            }
        });
}

/// Every pointer-sized count in the vocabulary is exercised through its actual owning record.
fn assert_archived_count_records(count: usize) {
    use std::num::{NonZeroU64, NonZeroUsize};

    use meticulous::ResultExt as _;
    use nervix_models::{
        AlterRelay, AlterRelayOperation, ClusterNodeName, CreateRelay, ImpactPlanningBasis,
        RelayName, RelayParametrization, SchemaName, TransactionCommitPlanHeader,
        TransactionOperationNumber, TransactionPosition, TransactionPreviewIdentity,
        WasmCheckpointCounts, WasmRecoveryCounts, WasmReplicaProgress, WasmStateGeneration,
        WasmStateProgress, WasmUnitStateInspection, WasmUnitStatePage,
    };

    let capacity = match NonZeroUsize::new(count) {
        Some(capacity) => capacity,
        None => NonZeroUsize::MIN,
    };
    let relay = CreateRelay {
        labels: Default::default(),
        memory_request: None,
        name: RelayName::parse("notifications").assured("the literal follows the name rule"),
        schema: SchemaName::parse("notification").assured("the literal follows the name rule"),
        buffer: capacity,
        parametrization: RelayParametrization::Unparametrized,
        materialized_state: None,
    };
    assert_eq!(crate::archive_round_trip!(&relay, CreateRelay), relay);
    let alter = AlterRelay {
        relay: relay.name.clone(),
        operations: vec![AlterRelayOperation::SetCapacity { capacity }],
    };
    assert_eq!(crate::archive_round_trip!(&alter, AlterRelay), alter);
    let operation = TransactionOperationNumber::new(capacity);
    assert_eq!(
        crate::archive_round_trip!(&operation, TransactionOperationNumber),
        operation
    );
    let position = TransactionPosition::new(count);
    assert_eq!(
        crate::archive_round_trip!(&position, TransactionPosition),
        position
    );
    let header = TransactionCommitPlanHeader {
        preview: TransactionPreviewIdentity {
            transaction_id: "transaction-counts".to_string(),
            position,
            planning_basis: ImpactPlanningBasis::new([7; 32]),
        },
        step_count: count,
    };
    assert_eq!(
        crate::archive_round_trip!(&header, TransactionCommitPlanHeader),
        header
    );

    for fact in 0..4 {
        let mut counts = WasmCheckpointCounts {
            total: count,
            ..Default::default()
        };
        match fact {
            0 => counts.empty = count,
            1 => counts.awaiting_storage = count,
            2 => counts.awaiting_replicas = count,
            _ => counts.failed = count,
        }
        assert_eq!(
            crate::archive_round_trip!(&counts, WasmCheckpointCounts),
            counts
        );
        let mut recoveries = WasmRecoveryCounts::default();
        match fact % 3 {
            0 => recoveries.attempted = count,
            1 => recoveries.recovered = count,
            _ => recoveries.failed = count,
        }
        assert_eq!(
            crate::archive_round_trip!(&recoveries, WasmRecoveryCounts),
            recoveries
        );
        // A count of zero stands for a revision nothing has reached.
        let revision =
            NonZeroU64::new(u64::try_from(count).assured("a count of this target fits u64"));
        let progress = WasmStateProgress {
            published_revision: revision,
            persisted_revision: None,
            replicas: vec![
                WasmReplicaProgress {
                    node: ClusterNodeName::parse("node-2")
                        .assured("the literal follows the name rule"),
                    replicated_revision: revision,
                },
                WasmReplicaProgress {
                    node: ClusterNodeName::parse("node-3")
                        .assured("the literal follows the name rule"),
                    replicated_revision: None,
                },
            ],
        };
        assert_eq!(
            crate::archive_round_trip!(&progress, WasmStateProgress),
            progress
        );
        let state = WasmUnitStateInspection {
            default_generation: WasmStateGeneration::FIRST,
            reset: None,
            entries: count,
            checkpoints: counts,
            progress,
            recoveries,
            branches: Vec::new(),
        };
        assert_eq!(
            crate::archive_round_trip!(&state, WasmUnitStateInspection),
            state
        );
        let page = WasmUnitStatePage {
            state,
            more: count > 0,
        };
        assert_eq!(crate::archive_round_trip!(&page, WasmUnitStatePage), page);
    }
}

#[test]
fn archived_counts_preserve_their_boundaries() {
    use meticulous::ResultExt as _;

    for count in [0, u64::from(u32::MAX) + 1, u64::MAX] {
        let count = usize::try_from(count).assured("the native test target addresses 64 bits");
        assert_archived_count_records(count);
    }
}

#[test]
fn bolero_archived_counts_round_trip() {
    use meticulous::ResultExt as _;
    use nervix_arbitrary::Entropy;

    bolero::check!()
        .with_iterations(256)
        .with_max_len(16)
        .for_each(|bytes: &[u8]| {
            let count = Entropy::new(bytes).any_u64();
            let count = usize::try_from(count).assured("the native test target addresses 64 bits");
            assert_archived_count_records(count);
        });
}
