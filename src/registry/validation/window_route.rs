//! Whether a window route's aggregates hold their type contracts when the processor is applied.
//!
//! Layer: decisions.
//!
//! - **Owns.** Compiling a window route's aggregate program with the compiler the runtime uses,
//!   against the declared input, output, branch and materialized-state schemas.
//! - **Depends on.** The VM's window route compiler and the schema and binding rules.
//! - **Must not know.** How a window executes, emits or keeps its state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::cell::OnceCell;

use ahash::HashSet;
use arrow_schema::{DataType, Schema};
use error_stack::{Report, ResultExt as _};
use nervix_models::{CreateSchema, CreateWindowProcessor, FieldName, ProcessorOutput};
use nervix_primitives::sync::StdArc;
use nervix_vm::{
    AssignmentTypes, CompileOptions, FrontendResult,
    program::{FieldRef, Program, Span, SpannedNode},
    window::{
        CompiledWindowRoute, WindowAggregateExpr, WindowAggregateProgram, WindowCollectionBound,
        WindowRouteSchemas, lower_window_assignments,
    },
};

use crate::registry::{
    error::RegistryError,
    validation::{
        materialized_state::referenced_materialized_stream_bindings,
        processor::ModelValidationContext,
        schema::{
            arrow_schema_for_internal_schema, readonly_binding_for_internal_schema,
            schema_sensitivity_for_internal_schema,
        },
        vm::{BRANCH_NAMESPACE, udf_compile_options},
    },
};

/// The output declaration and its Arrow projection, shared by route lowering and compilation.
pub(in crate::registry) struct WindowOutputSchema<'a> {
    model: &'a CreateSchema,
    arrow: OnceCell<StdArc<Schema>>,
}

impl<'a> WindowOutputSchema<'a> {
    pub(in crate::registry) fn new(model: &'a CreateSchema) -> Self {
        Self {
            model,
            arrow: OnceCell::new(),
        }
    }

    fn arrow(&self) -> &StdArc<Schema> {
        self.arrow
            .get_or_init(|| arrow_schema_for_internal_schema(self.model))
    }

    pub(in crate::registry) fn lower(
        &self,
        context: ModelValidationContext<'_, '_>,
        output: &ProcessorOutput,
    ) -> error_stack::Result<SpannedNode<WindowAggregateProgram>, RegistryError> {
        match lower_window_assignments(&output.construction, self) {
            Ok(aggregate) => Ok(aggregate),
            Err(error) => {
                // InvalidModel carries the established command diagnostic and retains the VM report.
                let reason = format!("window output '{}' is invalid: {error:#}", output.relay);
                Err(error.change_context(RegistryError::InvalidModel {
                    domain: context.domain.as_str().to_owned(),
                    identifier: context.identifier.as_str().to_owned(),
                    reason,
                }))
            }
        }
    }
}

impl AssignmentTypes for WindowOutputSchema<'_> {
    fn field_type(&self, field: &FieldName, span: Span) -> FrontendResult<DataType> {
        self.arrow().as_ref().field_type(field, span)
    }
}

/// Compile the route's aggregate program with the compiler the runtime uses, so every argument
/// type, result type, nullability and sensitivity contract of its aggregates holds when the
/// processor is applied rather than surfacing when a branch first runs it.
pub(in crate::registry) fn validate_window_route_types(
    context: ModelValidationContext<'_, '_>,
    output: &ProcessorOutput,
    aggregate: &WindowAggregateProgram,
    processor: &CreateWindowProcessor,
    output_schema: &WindowOutputSchema<'_>,
    input_schema: &CreateSchema,
    branch_schema: Option<&CreateSchema>,
) -> Result<(), Report<RegistryError>> {
    let compiled = compile_window_route(
        context,
        output,
        aggregate,
        processor,
        output_schema,
        input_schema,
        branch_schema,
    )?;
    let ModelValidationContext {
        domain, identifier, ..
    } = context;
    for (demand_index, demand) in compiled.demands.iter().enumerate() {
        let unbounded = WindowCollectionBound::RetainedRows.first_unmet(
            demand.functions.iter(),
            &processor.width,
            processor.state_limit,
        );
        if let Some(function) = unbounded {
            return Err(Report::new(RegistryError::WindowCollectionMissingBound {
                domain: domain.clone(),
                processor: identifier.clone(),
                route: output.relay.clone(),
                function,
            }));
        }
        for (argument_index, argument) in demand.arguments.iter().enumerate() {
            if contains_bytes(&argument.data_type) {
                return Err(Report::new(RegistryError::WindowArgumentContainsBytes {
                    domain: domain.clone(),
                    processor: identifier.clone(),
                    route: output.relay.clone(),
                    demand: demand_index,
                    argument: argument_index,
                }));
            }
        }
    }
    Ok(())
}

/// The route's aggregate program of `window` compiled against the declared input, output, branch
/// and materialized-state schemas, exactly as the runtime compiles it.
pub(in crate::registry) fn compile_window_route(
    context: ModelValidationContext<'_, '_>,
    output: &ProcessorOutput,
    aggregate: &WindowAggregateProgram,
    window: &CreateWindowProcessor,
    output_schema: &WindowOutputSchema<'_>,
    input_schema: &CreateSchema,
    branch_schema: Option<&CreateSchema>,
) -> Result<CompiledWindowRoute, Report<RegistryError>> {
    let ModelValidationContext {
        domain,
        identifier,
        models,
    } = context;
    let width = &window.width;
    for demand in aggregate.demands() {
        let unfixed = WindowCollectionBound::ExactMessageCount.first_unmet(
            demand.functions.iter(),
            width,
            window.state_limit,
        );
        if unfixed.is_some() {
            return Err(Report::new(RegistryError::WindowFixedCollectionWidth {
                domain: domain.clone(),
                processor: identifier.clone(),
                route: output.relay.clone(),
                width: width.clone(),
            }));
        }
    }
    let mut readable = Vec::new();
    if let Some(branch_schema) = branch_schema {
        readable.push(readonly_binding_for_internal_schema(
            BRANCH_NAMESPACE,
            branch_schema,
        ));
    }
    let local_namespaces = HashSet::from_iter([
        "input".to_string(),
        "output".to_string(),
        BRANCH_NAMESPACE.to_string(),
    ]);
    readable.extend(referenced_materialized_stream_bindings(
        domain,
        identifier,
        models,
        &window_value_program(aggregate),
        &local_namespaces,
        "window route SET",
    )?);
    let input_arrow_schema = arrow_schema_for_internal_schema(input_schema);
    let input_sensitivity = schema_sensitivity_for_internal_schema(input_schema);
    let output_sensitivity = schema_sensitivity_for_internal_schema(output_schema.model);
    CompiledWindowRoute::compile(
        aggregate,
        WindowRouteSchemas {
            input: &input_arrow_schema,
            input_sensitivity: &input_sensitivity,
            readable: &readable,
            output: output_schema.arrow(),
            output_sensitivity: &output_sensitivity,
        },
        &udf_compile_options(
            models,
            CompileOptions {
                window_message_width: width.fixed_message_width(),
                ..CompileOptions::default()
            },
        ),
    )
    .change_context(RegistryError::WindowRouteCompile {
        domain: domain.clone(),
        processor: identifier.clone(),
        route: output.relay.clone(),
    })
}

fn contains_bytes(data_type: &DataType) -> bool {
    match data_type {
        DataType::Binary => true,
        DataType::List(field) | DataType::FixedSizeList(field, _) => {
            contains_bytes(field.data_type())
        }
        _ => false,
    }
}

/// Every scalar value a window route assigns, as one program whose references can be walked.
fn window_value_program(aggregate: &WindowAggregateProgram) -> SpannedNode<Program> {
    let mut set = Vec::new();
    for assignment in &aggregate.assignments {
        let mut pending = vec![&assignment.value.inner];
        while let Some(value) = pending.pop() {
            match value {
                WindowAggregateExpr::Scalar(expr) => {
                    set.push((
                        FieldRef {
                            relay: assignment.target.relay.clone(),
                            field: assignment.target.field.clone(),
                        },
                        expr.clone(),
                    ));
                }
                WindowAggregateExpr::Array(items) => {
                    pending.extend(items.iter().map(|item| &item.inner));
                }
            }
        }
    }
    SpannedNode {
        inner: Program {
            filter: None,
            set,
            invoke: Vec::new(),
        },
        span: (0..0).into(),
    }
}
