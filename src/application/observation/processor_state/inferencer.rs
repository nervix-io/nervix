//! Layer: control plane.
//! Owns: admitted inference inspection schemas and their sensitivity at one committed revision.
//! Depends on: owned schedule snapshots, typed configuration and bounded execution admission.
//! Must not know: ONNX values, branch tasks, checkpoint storage or tensor encoding.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns inferencer inspection layouts")
)]

use nervix_execution::{
    Attempt, Cancellation, CpuForm, Executor, GrowingCharge, MemoryClass, Reservation,
};
use nervix_models::CreateInferencer;

use super::*;

/// Lay out an inferencer's inspection sections under a charge of `class` for their metadata. A
/// class without room for that charge holds the layout back: it runs again, from the same owned
/// schedule, once the whole charge is free.
pub(super) async fn prepare(
    executor: &Executor,
    class: MemoryClass,
    mut schedule: ClusterSchedule,
    domain: &DomainName,
    processor: &NodeRef,
) -> Result<ProcessorLayout, StateInspectionRejection> {
    let schedule = schedule
        .domains
        .remove(domain)
        .ok_or(StateInspectionRejection::UnknownEntity)?;
    let processor = processor.clone();
    executor
        .run_growing(
            CpuForm::Inline,
            class,
            1,
            schedule,
            move |schedule, memory, cancellation| {
                if let Err(cancelled) = cancellation.check() {
                    return Attempt::Finished(Err(inspection_refusal(
                        cancelled,
                        StateInspectionRejection::Deadline,
                    )));
                }
                layout(schedule, &processor, memory, cancellation)
            },
        )
        .await
        .map_err(|error| inspection_refusal(error, StateInspectionRejection::NotReady))?
}

/// The metadata a layout admitted before it takes the processor out of its domain.
struct MeasuredLayout {
    moving_partitions: Option<nervix_models::ResolvedParametrizerPartitions>,
    sections: Vec<SectionLayout>,
    memory: Reservation,
}

/// How measuring a layout's metadata went: admitted, or short of room in its class.
enum Measured {
    Admitted(MeasuredLayout),
    Short { needed: u64 },
}

/// One attempt at a layout. Only the last step takes the processor out of `domain`, so an attempt
/// short of room hands the domain back whole.
fn layout(
    mut domain: ScheduledDomain,
    processor: &NodeRef,
    memory: Reservation,
    cancellation: &Cancellation,
) -> Attempt<Result<ProcessorLayout, StateInspectionRejection>, ScheduledDomain> {
    let measured = match measure(&domain.schedule, processor, memory, cancellation) {
        Ok(Measured::Admitted(measured)) => measured,
        Ok(Measured::Short { needed }) => {
            return Attempt::Short {
                input: domain,
                needed,
            };
        }
        Err(rejection) => return Attempt::Finished(Err(rejection)),
    };
    // Move the node from the owned snapshot instead of copying its model and INITIAL expressions.
    let Some(scheduled) = domain.take_node(processor) else {
        return Attempt::Finished(Err(StateInspectionRejection::UnknownEntity));
    };
    Attempt::Finished(Ok(ProcessorLayout {
        scheduled,
        moving_partitions: measured.moving_partitions,
        sections: measured.sections,
        _metadata: Some(measured.memory),
    }))
}

fn measure(
    schedule: &DomainSchedule,
    processor: &NodeRef,
    memory: Reservation,
    cancellation: &Cancellation,
) -> Result<Measured, StateInspectionRejection> {
    let inferencer = schedule
        .scheduled::<CreateInferencer>(processor.identifier.clone())
        .ok_or(StateInspectionRejection::UnknownEntity)?;
    let Some(state) = &inferencer.config.state else {
        return Err(StateInspectionRejection::NotMaterialized);
    };
    let state_schema = schedule
        .configured::<CreateSchema>(&state.schema)
        .ok_or(StateInspectionRejection::NotReady)?;
    let relay_name = inferencer
        .config
        .from
        .relays()
        .first()
        .ok_or(StateInspectionRejection::NotReady)?;
    let relay = schedule
        .configured::<CreateRelay>(relay_name)
        .ok_or(StateInspectionRejection::NotReady)?;
    let input = schedule
        .configured::<CreateSchema>(&relay.schema)
        .ok_or(StateInspectionRejection::NotReady)?;
    let (branch, moving_partitions) = match &inferencer.node.resolved_parametrization {
        Some(ResolvedParametrization::Parametrized {
            parametrizer,
            partitions,
            schema,
            ..
        }) => (
            schema.fields.as_slice(),
            schedule
                .partition_transition_of(parametrizer)
                .map(|_| *partitions),
        ),
        // An inherited parametrizer whose external topology is not yet committed has its key fields
        // but no partitions, so no partition of it is moving.
        Some(ResolvedParametrization::AwaitingTopology { schema, .. }) => {
            (schema.fields.as_slice(), None)
        }
        Some(ResolvedParametrization::Unparametrized) | None => (&[][..], None),
    };
    let mut sensitive = false;
    for field in input.fields.iter().chain(branch) {
        cancellation
            .check()
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::Deadline))?;
        if field.sensitive {
            sensitive = true;
            break;
        }
    }
    let admitted = admitted_sections(
        &state_schema.fields,
        sensitive,
        branch,
        memory,
        cancellation,
    )?;
    let (sections, memory) = match admitted {
        AdmittedSections::Admitted { sections, memory } => (sections, memory),
        AdmittedSections::Short { needed } => return Ok(Measured::Short { needed }),
    };
    Ok(Measured::Admitted(MeasuredLayout {
        moving_partitions,
        sections,
        memory,
    }))
}

/// The declared sections under their charge, or the charge they need when its class has no room
/// for it now.
enum AdmittedSections {
    Admitted {
        sections: Vec<SectionLayout>,
        memory: Reservation,
    },
    Short {
        needed: u64,
    },
}

#[derive(Default)]
struct SchemaAllocation {
    fields: u64,
    names: u64,
    arrow: u64,
}

fn layout_slots<T>(length: usize) -> Result<u64, StateInspectionRejection> {
    let bytes = length
        .checked_mul(std::mem::size_of::<T>())
        .ok_or(StateInspectionRejection::ReplyTooLarge)?;
    Ok(u64::try_from(bytes).assured("a resident allocation fits u64"))
}

fn layout_sum<const N: usize>(parts: [u64; N]) -> Result<u64, StateInspectionRejection> {
    let mut bytes = 0_u64;
    for part in parts {
        bytes = bytes
            .checked_add(part)
            .ok_or(StateInspectionRejection::ReplyTooLarge)?;
    }
    Ok(bytes)
}

fn schema_allocation(
    fields: &[SchemaField],
    cancellation: &Cancellation,
) -> Result<SchemaAllocation, StateInspectionRejection> {
    let mut measured = SchemaAllocation {
        fields: layout_slots::<SchemaField>(fields.len())?,
        names: layout_slots::<String>(fields.len())?,
        arrow: layout_slots::<arrow_schema::Schema>(1)?,
    };
    for field in fields {
        cancellation
            .check()
            .map_err(|error| inspection_refusal(error, StateInspectionRejection::Deadline))?;
        // FieldName clones share the text. An Arrow projection creates its own name and Field.
        let name = layout_slots::<u8>(field.name.as_str().len())?;
        measured.names = layout_sum([measured.names, name])?;
        measured.arrow = layout_sum([
            measured.arrow,
            layout_slots::<arrow_schema::FieldRef>(1)?,
            layout_slots::<arrow_schema::Field>(1)?,
            name,
        ])?;
        let mut ty = &field.ty;
        while let ParseAsType::Array { element, .. } | ParseAsType::Vec { element } = ty {
            cancellation
                .check()
                .map_err(|error| inspection_refusal(error, StateInspectionRejection::Deadline))?;
            measured.fields = layout_sum([measured.fields, layout_slots::<ParseAsType>(1)?])?;
            measured.arrow = layout_sum([
                measured.arrow,
                layout_slots::<arrow_schema::Field>(1)?,
                layout_slots::<u8>("item".len())?,
            ])?;
            ty = element;
        }
    }
    Ok(measured)
}

fn section_allocation(
    schema: &SchemaAllocation,
    branch_fields: u64,
) -> Result<u64, StateInspectionRejection> {
    // Keep the section layout, the copy passed to projection and the complete fields projection
    // returns. Arrow owns its fields and names. Row presentation clones the projected fields and
    // the branch schema into its RowSchema.
    layout_sum([
        schema.fields,
        schema.fields,
        schema.fields,
        schema.arrow,
        schema.fields,
        branch_fields,
    ])
}

/// The `header` and `state` sections of an inferencer whose state schema has `state_fields`, under
/// a charge for their metadata. Every state field is sensitive when any input or branch-key field
/// is, `sensitive`, or when the schema declares it so.
fn admitted_sections(
    state_fields: &[SchemaField],
    sensitive: bool,
    branch: &[SchemaField],
    memory: Reservation,
    cancellation: &Cancellation,
) -> Result<AdmittedSections, StateInspectionRejection> {
    let header = ProcessorStateSection::Header.inferencer_fields(&[], false);
    let state = ProcessorStateSection::State.inferencer_fields(state_fields, sensitive);
    let branch_fields = schema_allocation(branch, cancellation)?.fields;
    let header_allocation = schema_allocation(&header, cancellation)?;
    let state_allocation = schema_allocation(&state, cancellation)?;
    let header_bytes = section_allocation(&header_allocation, branch_fields)?;
    let state_bytes = section_allocation(&state_allocation, branch_fields)?;
    let layout = layout_slots::<SectionLayout>(2)?;
    let bytes = layout_sum([
        layout,
        layout,
        header_bytes,
        state_bytes,
        header_allocation.names,
        state_allocation.names,
        state_allocation.fields,
    ])?;
    let mut charge = GrowingCharge::new(memory);
    if let InspectionGrowth::Short { needed } = grow_inspection(&mut charge, bytes)? {
        return Ok(AdmittedSections::Short { needed });
    }
    let memory = charge.into_reservation();
    let sections = vec![
        SectionLayout {
            section: ProcessorStateSection::Header,
            complete_fields: header.clone(),
            payload: header,
            sensitive_keys: Vec::new(),
            key: Vec::new(),
        },
        SectionLayout {
            section: ProcessorStateSection::State,
            complete_fields: state.clone(),
            payload: state,
            sensitive_keys: Vec::new(),
            key: Vec::new(),
        },
    ];
    Ok(AdmittedSections::Admitted { sections, memory })
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "loom"))))]
mod tests {
    use nervix_execution::ADMISSION_TOKEN_BYTES;

    use super::*;

    #[nervix_primitives::test]
    async fn inferencer_state_inspection_layout_admits_metadata_before_allocating_its_sections() {
        let executor = Executor::default();
        let fields = state_fields();
        for (sensitive, expected) in [(false, [false, true, false]), (true, [true, true, true])] {
            let memory = executor
                .try_reserve(MemoryClass::Bulk, ADMISSION_TOKEN_BYTES)
                .assured("fixture admission");
            let declared = fields.clone();
            let result = executor
                .run(CpuForm::Inline, memory, move |memory, cancellation| {
                    admitted_sections(&declared, sensitive, &[], memory, cancellation)
                })
                .await
                .assured("the bounded metadata job completes");
            let AdmittedSections::Admitted { sections, memory } =
                result.assured("a state section fits the class")
            else {
                panic!("an empty bulk class has room for a state section");
            };
            assert_eq!(
                sections
                    .iter()
                    .map(|section| section.section)
                    .collect::<Vec<_>>(),
                [ProcessorStateSection::Header, ProcessorStateSection::State]
            );
            assert!(memory.bytes() > 1);
            let state = &sections[1].payload;
            assert_eq!(
                state
                    .iter()
                    .map(|field| (field.name.as_str(), field.ty.clone(), field.optional))
                    .collect::<Vec<_>>(),
                fields
                    .iter()
                    .map(|field| (field.name.as_str(), field.ty.clone(), false))
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                state
                    .iter()
                    .map(|field| field.sensitive)
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }

    /// A state schema of a scalar, a pair and a declared-sensitive matrix.
    fn state_fields() -> Vec<SchemaField> {
        let field = |name: &str, ty: ParseAsType, sensitive: bool| SchemaField {
            name: nervix_models::FieldName::parse(name).assured("a fixture field name"),
            ty,
            optional: false,
            sensitive,
        };
        let array = |element: ParseAsType, len: u32| ParseAsType::Array {
            element: Box::new(element),
            len: std::num::NonZeroU32::new(len).assured("a fixture length is positive"),
        };
        vec![
            field("count", ParseAsType::F32, false),
            field("hidden", array(array(ParseAsType::F32, 3), 2), true),
            field("total", array(ParseAsType::F32, 2), false),
        ]
    }

    /// A bulk class without room for the layout's metadata is backpressure: the attempt reports
    /// the charge it needs rather than refusing the inspection.
    #[nervix_primitives::test]
    async fn a_full_bulk_class_holds_the_layout_back_instead_of_refusing_it() {
        let executor = Executor::default();
        let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
        let memory = executor
            .try_reserve(MemoryClass::Bulk, ADMISSION_TOKEN_BYTES)
            .assured("fixture admission");
        let _held = executor
            .try_reserve(MemoryClass::Bulk, capacity - ADMISSION_TOKEN_BYTES)
            .assured("the test holds the rest of the bulk class");
        let result = executor
            .run(CpuForm::Inline, memory, move |memory, cancellation| {
                admitted_sections(&state_fields(), true, &[], memory, cancellation)
            })
            .await
            .assured("the bounded metadata job completes");
        let AdmittedSections::Short { needed } =
            result.assured("a full class is no reason to refuse the layout")
        else {
            panic!("a full bulk class has no room for the layout's metadata");
        };
        assert!(needed > 1);
    }
}
