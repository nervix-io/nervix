//! The ordering group the emitter host evaluates for every record it publishes.
//!
//! Layer: data plane.
//! - **Owns.** Compiling the ordering group an emitter's plan declares, evaluating it over each
//!   filtered source batch, carrying the result beside the batch through the emitter's route
//!   selection, and the reason a row has no group.
//! - **Depends on.** The emitter's start plan, the expression VM that evaluates a group expression,
//!   and the relay batches it runs over.
//! - **Must not know.** Which emitter writes records under a group, what the external system does with
//!   it, or when the emitter publishes.
//!
//! An emitter that orders records per group receives each record's group already evaluated, so the
//! expression that produced it, and the reason a record has none, both stay with the host.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use arrow_array::UInt64Array;
use error_stack::ResultExt as _;

use super::{filter_map::ExecutedFilterMap, vm_compile::EmitterFilterMapScope, *};

/// The column a compiled ordering-group expression writes each row's group into.
const ORDERING_GROUP_FIELD: &str = "ordering_group";

/// How the host evaluates the ordering group of an emitter whose plan declares one.
#[derive(Debug, Clone)]
pub(super) enum CompiledOrderingGroup {
    /// Branch-dependent expressions are compiled against each source's resolved schema.
    Sources(Box<OrderingGroupSources>),
    /// Every record is published under the `STRING` this program produces for its source row.
    Expression(CompiledProgramWithMaterializedInterest),
}

/// One boxed owner keeps source-specific programs out of the common program's inline storage.
#[derive(Clone)]
pub(super) struct OrderingGroupSources {
    by_relay: BTreeMap<RelayName, CompiledProgramWithMaterializedInterest>,
}

impl std::fmt::Debug for OrderingGroupSources {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.by_relay, formatter)
    }
}

impl CompiledOrderingGroup {
    /// Compiles the group `declared` against the emitter's input schema.
    pub(super) fn compile(
        declared: &EmitterOrderingGroupPlan,
        emitter: &EmitterName,
        input: RuntimeVmSchema,
        context: RuntimeVmCompileContext<'_>,
    ) -> RuntimeVmCompileResult<Self> {
        let node = ModelName::from(emitter);
        let EmitterOrderingGroupPlan::Expression {
            program: expression,
            sources,
        } = declared;
        if !sources.is_empty() {
            let mut programs = BTreeMap::new();
            for (relay, parametrization) in sources {
                let context = RuntimeVmCompileContext {
                    current_parametrization: parametrization,
                    ..context
                };
                let program = Self::compile_program(
                    expression,
                    &node,
                    input.clone(),
                    context,
                    context.branch_binding(),
                )?;
                programs.insert(relay.clone(), program);
            }
            return Ok(Self::Sources(Box::new(OrderingGroupSources {
                by_relay: programs,
            })));
        }
        Self::compile_program(expression, &node, input, context, None).map(Self::Expression)
    }

    fn compile_program(
        expression: &nervix_vm::program::SpannedNode<nervix_vm::program::Program>,
        node: &ModelName,
        input: RuntimeVmSchema,
        context: RuntimeVmCompileContext<'_>,
        branch_binding: Option<VmCompileBinding>,
    ) -> RuntimeVmCompileResult<CompiledProgramWithMaterializedInterest> {
        let output_schema = StdArc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            ORDERING_GROUP_FIELD,
            ArrowDataType::Utf8,
            false,
        )]));
        let error_sites =
            compiled_message_error_sites(expression, &[MessageErrorOperation::Set], None)
                .change_context_lazy(|| RuntimeVmCompileError::CompileFilterMap {
                    node: node.clone(),
                })?;
        let program = compile_emitter_filter_map_part(
            node,
            expression.clone(),
            RuntimeVmSchemaPair {
                input: input.schema,
                input_sensitivity: input.sensitivity,
                output: output_schema,
                output_sensitivity: VmSchemaSensitivity::default(),
            },
            EmitterFilterMapScope {
                codec_route: true,
                header_writes: None,
                branch_binding,
            },
            error_sites,
            context,
        )?;
        Ok(program)
    }

    /// The ordering group of every row of `batch`.
    ///
    /// Fails only when the group cannot be evaluated over the batch at all. A row whose own group
    /// cannot be evaluated keeps its reason, and the emitter rejects that row when it publishes.
    pub(super) async fn evaluate(
        &self,
        executor: &Executor,
        ack_timing: &SharedRemoteAckTiming,
        source_relay: &RelayName,
        batch: &RelayRecordBatch,
        execution_now: Timestamp,
        side_inputs: &HashMap<String, RuntimeValue>,
    ) -> Result<OrderingGroups, PlannedGeneralFailure> {
        let program = match self {
            Self::Sources(programs) => programs
                .by_relay
                .get(source_relay)
                .verified("every admitted source has its compiled ordering group"),
            Self::Expression(program) => program,
        };
        let executed = execute_filter_map_program_on_batch(
            ProgramRun {
                executor,
                now: execution_now,
                ack_timing,
            },
            program,
            FilterMapBatchInputs {
                carrier: &batch.batch,
                namespace_batches: &[],
                keys: &batch.keys,
                side_inputs,
                ingest_metadata: None,
            },
            batch.acks.clone(),
            None,
        )
        .await?;
        let groups = EvaluatedOrderingGroups::from_executed(batch, executed)
            .map_err(|error| PlannedGeneralFailure::new(error, batch.acks.clone()))?;
        Ok(OrderingGroups::Evaluated(groups))
    }
}

/// Why one row has no ordering group. The emitter rejects that row when it publishes it.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(super) enum OrderingGroupError {
    #[error("ordering group expression omitted its input row")]
    OmittedInputRow,
    #[error("ordering group expression failed with {} at {span}", .code.as_str())]
    ExpressionFailed {
        code: nervix_vm::ErrorCode,
        span: VmSpan,
    },
    #[error("ordering group expression produced NULL")]
    Null,
}

/// The ordering group of every row of one emitter batch, as the host evaluated it.
#[derive(Debug, Clone)]
pub(super) enum OrderingGroups {
    /// Each row's own group, evaluated from the emitter's expression.
    Evaluated(EvaluatedOrderingGroups),
}

impl OrderingGroups {
    /// The groups of `source_rows`, in that order: the rows an emitter route kept, each with the
    /// group its own source row produced.
    pub(super) fn select(&self, source_rows: &[usize]) -> EmitterRuntimeResult<Self> {
        match self {
            Self::Evaluated(groups) => {
                let selected = groups.select(source_rows)?;
                Ok(Self::Evaluated(selected))
            }
        }
    }

    /// How many rows these groups describe, absent when they describe every row alike.
    pub(super) fn row_count(&self) -> Option<usize> {
        match self {
            Self::Evaluated(groups) => Some(groups.groups.len()),
        }
    }

    /// The group row `row` is published under, or why it has none. `None` means these groups
    /// describe no such row.
    pub(super) fn group(&self, row: usize) -> Option<Result<&str, &OrderingGroupError>> {
        match self {
            Self::Evaluated(groups) => groups.group(row),
        }
    }

    /// The bytes these groups hold beyond the batch they describe.
    pub(super) fn estimated_bytes(&self) -> u64 {
        match self {
            Self::Evaluated(groups) => groups.groups.values().len().arch_into(),
        }
    }

    /// The bytes the groups of `rows` hold beyond the batch they describe, as
    /// [`Self::estimated_bytes`] measures them for every row.
    pub(super) fn estimated_bytes_of_rows(&self, rows: &[usize]) -> u64 {
        let Self::Evaluated(groups) = self;
        let mut bytes = 0_u64;
        for row in rows {
            // A row without a group holds only the reason it has none.
            let Some(Ok(group)) = groups.group(*row) else {
                continue;
            };
            let group_bytes: u64 = group.len().arch_into();
            bytes = bytes
                .checked_add(group_bytes)
                .assured("every term counts bytes of a group this node already holds in memory");
        }
        bytes
    }
}

/// Each row's own ordering group, as one Arrow column beside the batch.
///
/// A row whose group could not be evaluated is null in `groups`, and `failures` holds its reason.
/// They are only written together, by [`EvaluatedOrderingGroupsBuilder`] and
/// [`Self::select`], so every null has exactly one reason and every reason one null.
#[derive(Debug, Clone)]
pub(super) struct EvaluatedOrderingGroups {
    groups: StringArray,
    failures: BTreeMap<usize, OrderingGroupError>,
}

impl EvaluatedOrderingGroups {
    /// The groups `executed` produced for the rows of `batch`.
    ///
    /// The program selects each input row it evaluated, so a row it left out, a row whose
    /// evaluation recorded an error, and a row it produced no value for are the rows without a
    /// group.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the VM iterator maps selected output rows to the admitted input batch"
        )
    )]
    fn from_executed(
        batch: &RelayRecordBatch,
        executed: ExecutedFilterMap,
    ) -> PlannedGeneralResult<Self> {
        let row_count = batch.batch.batch().num_rows();
        let evaluated = executed.batch;
        let Ok(column_index) = evaluated.schema().index_of(ORDERING_GROUP_FIELD) else {
            return Err(Report::new(PlannedGeneralError::OrderingGroupColumn));
        };
        let column = evaluated.column(column_index).to_array_ref();
        let Some(values) = column.as_any().downcast_ref::<StringArray>() else {
            return Err(Report::new(PlannedGeneralError::OrderingGroupType {
                data_type: column.data_type().clone(),
            }));
        };

        // A program that evaluated every row in order, without an error or a missing value,
        // produced exactly the column the groups are.
        if let nervix_vm::RowSelection::All(selected) = &executed.selected_rows
            && *selected == row_count
            && evaluated.errors().is_error_free()
            && values.null_count() == 0
        {
            return Ok(Self {
                groups: values.clone(),
                failures: BTreeMap::new(),
            });
        }

        let mut output_rows = vec![None; row_count];
        for (output_row, input_row) in executed.selected_rows.iter().enumerate() {
            let Some(slot) = output_rows.get_mut(input_row) else {
                return Err(Report::new(PlannedGeneralError::OrderingGroupRow {
                    row: input_row,
                }));
            };
            *slot = Some(output_row);
        }
        let mut builder = EvaluatedOrderingGroupsBuilder::with_capacity(row_count);
        for output_row in output_rows {
            let Some(output_row) = output_row else {
                builder.push_failure(OrderingGroupError::OmittedInputRow);
                continue;
            };
            if let Some(error) = evaluated.errors().row(output_row).first() {
                builder.push_failure(OrderingGroupError::ExpressionFailed {
                    code: error.code(),
                    span: error.span,
                });
                continue;
            }
            if values.is_null(output_row) {
                builder.push_failure(OrderingGroupError::Null);
                continue;
            }
            builder.push_group(values.value(output_row));
        }
        Ok(builder.finish())
    }

    /// The groups of `source_rows`, in that order.
    fn select(&self, source_rows: &[usize]) -> EmitterRuntimeResult<Self> {
        let row_count = self.groups.len();
        if source_rows.iter().copied().eq(0..row_count) {
            return Ok(self.clone());
        }
        let mut indices = Vec::with_capacity(source_rows.len());
        let mut failures = BTreeMap::new();
        for (output_row, source_row) in source_rows.iter().copied().enumerate() {
            if source_row >= row_count {
                return Err(Report::new(
                    EmitterRuntimeError::OrderingGroupRowOutOfBounds {
                        row: source_row,
                        row_count,
                    },
                ));
            }
            if let Some(failure) = self.failures.get(&source_row) {
                failures.insert(output_row, failure.clone());
            }
            let index: u64 = source_row.arch_into();
            indices.push(index);
        }
        let selected = take_arrow_array(&self.groups, &UInt64Array::from(indices), None)
            .map_err(|error| emitter_report(EmitterRuntimeError::SelectOrderingGroups, error))?;
        let groups = selected
            .as_any()
            .downcast_ref::<StringArray>()
            .assured("taking rows of a string column yields a string column")
            .clone();
        Ok(Self { groups, failures })
    }

    fn group(&self, row: usize) -> Option<Result<&str, &OrderingGroupError>> {
        if row >= self.groups.len() {
            return None;
        }
        if self.groups.is_valid(row) {
            return Some(Ok(self.groups.value(row)));
        }
        let failure = self
            .failures
            .get(&row)
            .assured("every null group is written together with the reason it has none");
        Some(Err(failure))
    }

    /// Groups built row by row, for tests that need a particular mix of groups and failures.
    #[cfg(test)]
    pub(super) fn from_rows<'a>(
        rows: impl IntoIterator<Item = Result<&'a str, OrderingGroupError>>,
    ) -> Self {
        let mut builder = EvaluatedOrderingGroupsBuilder::with_capacity(0);
        for row in rows {
            match row {
                Ok(group) => builder.push_group(group),
                Err(failure) => builder.push_failure(failure),
            }
        }
        builder.finish()
    }
}

/// The group bytes a builder reserves before its rows are appended: none.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a group is as long as its row's expression makes it, so the builder reserves \
                  offsets for its known rows and no value bytes it cannot know yet"
    )
)]
const RESERVED_GROUP_BYTES: usize = 0;

/// Writes each row's group, or its null and the reason for it, in row order.
struct EvaluatedOrderingGroupsBuilder {
    groups: StringBuilder,
    failures: BTreeMap<usize, OrderingGroupError>,
}

impl EvaluatedOrderingGroupsBuilder {
    fn with_capacity(rows: usize) -> Self {
        Self {
            groups: StringBuilder::with_capacity(rows, RESERVED_GROUP_BYTES),
            failures: BTreeMap::new(),
        }
    }

    fn push_group(&mut self, group: &str) {
        self.groups.append_value(group);
    }

    fn push_failure(&mut self, failure: OrderingGroupError) {
        self.failures.insert(self.groups.len(), failure);
        self.groups.append_null();
    }

    fn finish(mut self) -> EvaluatedOrderingGroups {
        EvaluatedOrderingGroups {
            groups: self.groups.finish(),
            failures: self.failures,
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::ParseAsType;

    use super::*;
    use crate::runtime_schema::test_runtime_row;

    fn compile_expression(
        group: &str,
        input_schema: &Arc<CompiledSchema>,
    ) -> CompiledOrderingGroup {
        let emitter = named("ordered_notifications");
        let declared = EmitterOrderingGroupPlan::expression(
            &emitter,
            &expression(group),
            input_schema.arrow_schema().as_ref(),
        )
        .expect("the ordering group expression must lower");
        CompiledOrderingGroup::compile(
            &declared,
            &emitter,
            RuntimeVmSchema {
                schema: input_schema.arrow_schema(),
                sensitivity: VmSchemaSensitivity::default(),
            },
            RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &HashMap::default(),
                available_lookups: &HashMap::default(),
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        )
        .expect("the ordering group expression must compile")
    }

    fn unparametrized_batch(
        input_schema: Arc<CompiledSchema>,
        rows: Vec<Vec<(&str, RuntimeValue)>>,
    ) -> RelayRecordBatch {
        let messages = rows
            .into_iter()
            .map(|fields| {
                let (acks, _completion) = AckSet::root();
                let fields = fields
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), value));
                RelayMessage {
                    key: None,
                    record: test_runtime_row(fields),
                    acks,
                }
            })
            .collect::<Vec<_>>();
        RelayRecordBatch::from_messages(input_schema, messages)
            .expect("the source batch must build")
    }

    async fn evaluate(group: &CompiledOrderingGroup, batch: &RelayRecordBatch) -> OrderingGroups {
        group
            .evaluate(
                &Executor::default(),
                &SharedRemoteAckTiming::default(),
                &named("source"),
                batch,
                Timestamp::from_unix_nanos(1),
                &HashMap::default(),
            )
            .await
            .expect("the ordering group must evaluate over the batch")
    }

    fn rows(groups: &OrderingGroups, row_count: usize) -> Vec<Result<&str, &OrderingGroupError>> {
        (0..row_count)
            .map(|row| {
                groups
                    .group(row)
                    .expect("the groups must describe every row of the batch")
            })
            .collect()
    }

    #[nervix_primitives::test]
    async fn a_branch_group_binds_each_sources_own_branch_schema() {
        let input = test_schema(&[("tenant", ParseAsType::String)]);
        let emitter = named("grouped");
        let mut declared = EmitterOrderingGroupPlan::expression(
            &emitter,
            &expression("branch.tenant"),
            input.arrow_schema().as_ref(),
        )
        .expect("the group lowers");
        let EmitterOrderingGroupPlan::Expression { sources, .. } = &mut declared;
        for (source, fields) in [
            ("first", vec![("tenant", ParseAsType::String)]),
            (
                "second",
                vec![("zone", ParseAsType::I64), ("tenant", ParseAsType::String)],
            ),
        ] {
            sources.insert(
                named(source),
                ResolvedParametrization::parametrized(
                    named(source),
                    nervix_models::CreateSchema {
                        labels: Default::default(),
                        name: named(source),
                        fields: fields
                            .into_iter()
                            .map(|(name, ty)| nervix_models::SchemaField {
                                name: named(name),
                                ty,
                                optional: false,
                                sensitive: false,
                            })
                            .collect(),
                    },
                    nervix_models::ResolvedParametrizerPartitions::ONE,
                ),
            );
        }
        let group = CompiledOrderingGroup::compile(
            &declared,
            &emitter,
            RuntimeVmSchema {
                schema: input.arrow_schema(),
                sensitivity: VmSchemaSensitivity::default(),
            },
            RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &HashMap::default(),
                available_lookups: &HashMap::default(),
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        )
        .expect("each source's branch schema binds independently");
        for (source, expected, fields) in [
            (
                "first",
                "acme",
                vec![("tenant", RuntimeValue::String("acme".to_owned()))],
            ),
            (
                "second",
                "beta",
                vec![
                    ("zone", RuntimeValue::I64(9)),
                    ("tenant", RuntimeValue::String("beta".to_owned())),
                ],
            ),
        ] {
            nervix_primitives::task::consume_budget().await;
            let key = BranchKey::from_fields(
                fields.into_iter().map(|(name, value)| (named(name), value)),
            )
            .expect("the branch key is valid");
            let (acks, _completion) = AckSet::root();
            let batch = RelayRecordBatch::from_messages(
                input.clone(),
                vec![RelayMessage {
                    key: Some(key),
                    record: test_runtime_row([(
                        "tenant".to_owned(),
                        RuntimeValue::String("message".to_owned()),
                    )]),
                    acks,
                }],
            )
            .expect("the source batch builds");
            let groups = group
                .evaluate(
                    &Executor::default(),
                    &SharedRemoteAckTiming::default(),
                    &named(source),
                    &batch,
                    Timestamp::from_unix_nanos(1),
                    &HashMap::default(),
                )
                .await
                .expect("the source group evaluates");
            assert_eq!(groups.group(0), Some(Ok(expected)));
        }
    }

    #[nervix_primitives::test]
    async fn an_expression_group_is_evaluated_per_source_row_in_order() {
        let input_schema = test_schema(&[
            ("tenant", ParseAsType::String),
            ("region", ParseAsType::String),
        ]);
        let group = compile_expression("concat(input.tenant, '-', input.region)", &input_schema);
        let batch = unparametrized_batch(
            input_schema,
            [("acme", "us"), ("globex", "eu"), ("acme", "ap")]
                .into_iter()
                .map(|(tenant, region)| {
                    vec![
                        ("tenant", RuntimeValue::String(tenant.to_string())),
                        ("region", RuntimeValue::String(region.to_string())),
                    ]
                })
                .collect(),
        );

        let groups = evaluate(&group, &batch).await;

        assert_eq!(groups.row_count(), Some(3));
        assert_eq!(
            rows(&groups, 3),
            vec![Ok("acme-us"), Ok("globex-eu"), Ok("acme-ap")]
        );
        let group_bytes: u64 = "acme-usglobex-euacme-ap".len().arch_into();
        assert_eq!(groups.estimated_bytes(), group_bytes);
    }

    #[nervix_primitives::test]
    async fn an_expression_group_fails_only_the_row_whose_evaluation_failed() {
        let input_schema =
            test_schema(&[("left", ParseAsType::I64), ("divisor", ParseAsType::I64)]);
        let group = compile_expression("(input.left / input.divisor) AS STRING", &input_schema);
        let batch = unparametrized_batch(
            input_schema,
            [(7, 2), (7, 0), (9, 3)]
                .into_iter()
                .map(|(left, divisor)| {
                    vec![
                        ("left", RuntimeValue::I64(left)),
                        ("divisor", RuntimeValue::I64(divisor)),
                    ]
                })
                .collect(),
        );

        let groups = evaluate(&group, &batch).await;

        let outcomes = rows(&groups, 3);
        let [divided, failed, last] = outcomes[..] else {
            panic!("every input row must produce an ordering group outcome: {outcomes:?}");
        };
        assert_eq!(divided, Ok("3"));
        assert_eq!(last, Ok("3"));
        let Err(OrderingGroupError::ExpressionFailed { code, .. }) = failed else {
            panic!("dividing by zero must fail only its own row: {failed:?}");
        };
        assert_eq!(*code, nervix_vm::ErrorCode::DivisionByZero);
        assert!(
            failed
                .map_err(|failure| failure.to_string())
                .is_err_and(|message| message
                    .starts_with("ordering group expression failed with division_by_zero at ")),
            "the failure names the code: {failed:?}"
        );
    }

    fn executed(
        field: arrow_schema::Field,
        column: VmTypedArray,
        selected_rows: nervix_vm::RowSelection,
    ) -> ExecutedFilterMap {
        let schema = StdArc::new(arrow_schema::Schema::new(vec![field]));
        ExecutedFilterMap {
            batch: VmTypedBatch::try_new(schema, vec![column])
                .expect("the program output batch must build"),
            selected_rows,
            invocations: Vec::new(),
            acks: Vec::new(),
        }
    }

    #[test]
    fn rows_the_program_gave_no_value_have_no_group() {
        let input_schema = test_schema(&[("tenant", ParseAsType::String)]);
        let batch = unparametrized_batch(
            input_schema,
            ["acme", "globex", "initech"]
                .into_iter()
                .map(|tenant| vec![("tenant", RuntimeValue::String(tenant.to_string()))])
                .collect(),
        );
        let nullable_group =
            arrow_schema::Field::new(ORDERING_GROUP_FIELD, ArrowDataType::Utf8, true);

        let groups = EvaluatedOrderingGroups::from_executed(
            &batch,
            executed(
                nullable_group.clone(),
                VmTypedArray::Utf8(StringArray::from(vec![Some("initech"), None])),
                nervix_vm::RowSelection::Selected(vec![2, 0]),
            ),
        )
        .expect("a partial selection must still produce groups");
        let groups = OrderingGroups::Evaluated(groups);
        assert_eq!(
            rows(&groups, 3),
            vec![
                Err(&OrderingGroupError::Null),
                Err(&OrderingGroupError::OmittedInputRow),
                Ok("initech"),
            ]
        );

        for (field, column, selected_rows, expected, reason) in [
            (
                arrow_schema::Field::new("unrelated", ArrowDataType::Utf8, false),
                VmTypedArray::Utf8(StringArray::from(vec!["acme"; 3])),
                nervix_vm::RowSelection::All(3),
                PlannedGeneralError::OrderingGroupColumn,
                "produced no ordering group column",
            ),
            (
                arrow_schema::Field::new(ORDERING_GROUP_FIELD, ArrowDataType::Int64, false),
                VmTypedArray::Int64(arrow_array::Int64Array::from(vec![1_i64; 3])),
                nervix_vm::RowSelection::All(3),
                PlannedGeneralError::OrderingGroupType {
                    data_type: ArrowDataType::Int64,
                },
                "produced Int64, expected STRING",
            ),
            (
                nullable_group.clone(),
                VmTypedArray::Utf8(StringArray::from(vec![Some("acme")])),
                nervix_vm::RowSelection::Selected(vec![3]),
                PlannedGeneralError::OrderingGroupRow { row: 3 },
                "referenced missing input row 3",
            ),
        ] {
            let error = EvaluatedOrderingGroups::from_executed(
                &batch,
                executed(field, column, selected_rows),
            )
            .expect_err("an output the groups cannot be read from fails the batch");
            assert_eq!(error.current_context(), &expected);
            assert_eq!(
                format!("{error:#}"),
                format!("ordering group expression {reason}")
            );
        }
    }

    #[test]
    fn selecting_rows_keeps_each_row_with_its_own_group_or_reason() {
        let groups = OrderingGroups::Evaluated(EvaluatedOrderingGroups::from_rows([
            Ok("alpha"),
            Err(OrderingGroupError::Null),
            Ok("beta"),
            Err(OrderingGroupError::OmittedInputRow),
        ]));

        let selected = groups
            .select(&[3, 2, 1])
            .expect("rows inside the groups must select");

        assert_eq!(selected.row_count(), Some(3));
        assert_eq!(
            rows(&selected, 3),
            vec![
                Err(&OrderingGroupError::OmittedInputRow),
                Ok("beta"),
                Err(&OrderingGroupError::Null),
            ]
        );
        assert_eq!(selected.group(3), None);

        let unchanged = groups
            .select(&[0, 1, 2, 3])
            .expect("every row in order must select");
        assert_eq!(rows(&unchanged, 4), rows(&groups, 4));

        let error = groups
            .select(&[1, 4])
            .expect_err("a row outside the groups cannot be selected");
        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::OrderingGroupRowOutOfBounds {
                row: 4,
                row_count: 4,
            }
        );
    }
}
