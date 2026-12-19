//! Runtime bindings for programs accepted by the expression VM.
//!
//! Layer: data plane.
//! - **Owns.** Binding planned expression programs to runtime schemas, state and UDFs.
//! - **Depends on.** Typed execution plans, the expression VM and runtime infrastructure.
//! - **Must not know.** Plexus text, parser state or control-plane transactions.
//!
//! Ingestor, reingestor, emitter and message-error programs arrive lowered by their decision-layer
//! plans. Some processor compile functions still receive semantic Models directly instead of
//! validated execution plans.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_connector::TypedRecordHeader;
use nervix_models::HeaderValues;
use nervix_vm::{
    DeclaredResult, execute_program_with_selection_in_context, lower_assignment_value,
    program::{FieldRef, Program},
};

use super::*;

#[derive(Debug, Clone, Copy, strum::Display)]
pub(in crate::runtime) enum KeyProjectionKind {
    #[strum(serialize = "deduplicator")]
    Deduplicator,
    #[strum(serialize = "reorderer")]
    Reorderer,
    /// The key one side of a correlator constructs from its own record.
    #[strum(serialize = "correlator")]
    Correlator(nervix_models::CorrelatorSide),
}

impl KeyProjectionKind {
    pub(in crate::runtime) const fn clause(self) -> &'static str {
        match self {
            Self::Deduplicator => "DEDUPLICATE ON",
            Self::Reorderer => "BY",
            Self::Correlator(nervix_models::CorrelatorSide::Left) => "CORRELATE BY LEFT",
            Self::Correlator(nervix_models::CorrelatorSide::Right) => "CORRELATE BY RIGHT",
        }
    }

    /// The operation a key part that cannot be computed for a row reports.
    pub(in crate::runtime) const fn error_operation(self) -> MessageErrorOperation {
        match self {
            Self::Deduplicator => MessageErrorOperation::Deduplicate,
            Self::Reorderer => MessageErrorOperation::Reorder,
            Self::Correlator(_) => MessageErrorOperation::Correlate,
        }
    }

    /// The record a named key of this kind is constructed from.
    const fn key_input(self) -> nervix_vm::KeyInput {
        match self {
            Self::Correlator(side) => nervix_vm::KeyInput::Correlator(side),
            Self::Deduplicator | Self::Reorderer => nervix_vm::KeyInput::Input,
        }
    }
}

#[derive(Debug, Clone)]
pub(in crate::runtime) struct KeyProjectionTarget {
    kind: KeyProjectionKind,
    processor: ModelName,
}

impl KeyProjectionTarget {
    pub(in crate::runtime) fn new(kind: KeyProjectionKind, processor: ModelName) -> Self {
        Self { kind, processor }
    }
}

impl std::fmt::Display for KeyProjectionTarget {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{} '{}' {}",
            self.kind,
            self.processor,
            self.kind.clause()
        )
    }
}

/// A deduplicator's or reorderer's compiled key: the program that computes its parts, and what
/// each part reports when it cannot be computed for a row.
#[derive(Debug)]
pub(in crate::runtime) struct CompiledKeyProjection {
    pub(in crate::runtime) program: VmCompiledProgram,
    pub(in crate::runtime) part_errors: KeyPartErrors,
}

/// What a key part that cannot be computed for a row reports: the key it belongs to, and the part's
/// zero-based position and the fields it reads, keyed by the span the VM reports for every
/// operation of that part.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct KeyPartErrors {
    target: KeyProjectionTarget,
    sites: CompiledMessageErrorSites,
}

impl KeyPartErrors {
    /// The error of a row whose key part reported `side_error`, which leaves the row without a key:
    /// an `evaluation` error of the key's operation whose message names the node, the key's clause,
    /// the kind and the reason, as every side error's message does, with the failed part's position
    /// and the fields it reads.
    pub(in crate::runtime) fn raise(
        &self,
        side_error: &nervix_vm::SideError,
        execution_now: Timestamp,
    ) -> RaisedMessageError {
        let message = format!(
            "{} side error {}: {} at {}",
            self.target,
            side_error.code().as_str(),
            side_error.reason,
            side_error.span
        );
        let operation = self.target.kind.error_operation();
        let Some(site) = self.sites.get(&side_error.span) else {
            return raised_message_error(
                execution_now,
                MessageErrorClass::EVALUATION,
                message,
                operation,
                None,
                std::iter::empty(),
            );
        };
        raised_message_error(
            execution_now,
            MessageErrorClass::EVALUATION,
            message,
            operation,
            site.operation_index,
            site.fields.iter().cloned(),
        )
    }
}

/// Why the runtime could not bind a semantic expression program to the expression VM.
#[derive(Debug, Error)]
pub(in crate::runtime) enum RuntimeVmCompileError {
    #[error(
        "materialized relay 'relay_state.{relay}' uses parametrization \
         {materialized_parametrization:?} but current input uses {current_parametrization:?}"
    )]
    MaterializedParametrizationMismatch {
        relay: RelayName,
        materialized_parametrization: ResolvedParametrization,
        current_parametrization: ResolvedParametrization,
    },
    #[error("materialized relay '{relay}' has no field '{field}'")]
    MissingMaterializedField { relay: RelayName, field: String },
    #[error(
        "message-error metadata has {operations} SET operations for {assignments} lowered \
         assignments"
    )]
    MessageErrorSetCountMismatch {
        operations: usize,
        assignments: usize,
    },
    #[error("too many ordered {operation:?} operations; index {index} does not fit in u32")]
    MessageErrorOperationIndexOverflow {
        operation: MessageErrorOperation,
        index: usize,
    },
    #[error("message-error metadata is missing the filter operation")]
    MissingMessageErrorFilterOperation,
    #[error("failed to rewrite LOOKUP_HASH_MAP calls in an error arm of '{node}'")]
    RewriteMessageErrorLookups { node: ModelName },
    #[error("failed to compile LOOKUP_HASH_MAP calls in an error arm of '{node}'")]
    CompileMessageErrorLookups { node: ModelName },
    #[error("error arm {} compile failed for '{node}'", .part.clause())]
    CompileMessageError {
        node: ModelName,
        part: MessageErrorProgramPart,
    },
    #[error("{target} requires at least one input relay")]
    MissingKeyProjectionInput { target: KeyProjectionTarget },
    #[error("{target} is invalid")]
    InvalidKeyProjection { target: KeyProjectionTarget },
    #[error("{target} type inference failed")]
    InferKeyProjection { target: KeyProjectionTarget },
    #[error("{target} inferred {actual} key fields for {expected} expressions")]
    KeyProjectionFieldCountMismatch {
        target: KeyProjectionTarget,
        expected: usize,
        actual: usize,
    },
    #[error("{target} compile failed")]
    CompileKeyProjection { target: KeyProjectionTarget },
    #[error("constant expression is invalid")]
    InvalidConstantExpression,
    #[error("constant expression type inference failed")]
    InferConstantExpression,
    #[error("constant expression compile failed")]
    CompileConstantExpression,
    #[error("failed to build the constant expression input batch")]
    BuildConstantInput,
    #[error("constant expression execution failed")]
    ExecuteConstantExpression,
    #[error("constant expression did not produce exactly one row")]
    ConstantExpressionRowCount,
    #[error("failed to read field '{field}' from the constant expression output")]
    ReadConstantOutput { field: FieldName },
    #[error("constant expression produced NULL")]
    NullConstantExpression,
    #[error("reorderer '{processor}' requires at least one BY expression")]
    MissingReordererOrder { processor: ModelName },
    #[error("filter for '{node}' is invalid")]
    InvalidFilter { node: ModelName },
    #[error("filter compile failed for '{node}'")]
    CompileFilter { node: ModelName },
    #[error("failed to compile a RATE LIMIT measure for '{node}'")]
    CompileRateLimitMeasure { node: ModelName },
    #[error("output construction for '{node}' is invalid")]
    InvalidOutputConstruction { node: ModelName },
    #[error("FILTER-MAP compile failed for '{node}'")]
    CompileFilterMap { node: ModelName },
    #[error("parametrization compile failed for '{node}'")]
    CompileParametrization { node: ModelName },
    #[error("WASM output construction for '{node}' is invalid")]
    InvalidWasmOutputConstruction { node: ModelName },
    #[error("generator '{generator}' output '{relay}' compile failed")]
    CompileGeneratorOutput {
        generator: GeneratorName,
        relay: RelayName,
    },
}

pub(in crate::runtime) type RuntimeVmCompileResult<T> =
    error_stack::Result<T, RuntimeVmCompileError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum MaterializedLookupKeyMode {
    CurrentBranch,
    Root,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct MaterializedFieldInterest {
    pub(super) name: String,
    pub(super) column_index: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) struct MaterializedRelayInterest {
    pub(super) relay: RelayName,
    pub(super) schema: StdArc<arrow_schema::Schema>,
    pub(super) fields: Vec<MaterializedFieldInterest>,
    pub(super) key_mode: MaterializedLookupKeyMode,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct MaterializedProgramInterest {
    pub(super) relays: Vec<MaterializedRelayInterest>,
}

#[derive(Debug, Clone)]
pub(crate) struct RuntimeMaterializedRelaySpec {
    pub(in crate::runtime) schema: StdArc<arrow_schema::Schema>,
    pub(in crate::runtime) sensitivity: VmSchemaSensitivity,
    pub(in crate::runtime) parametrization: ResolvedParametrization,
    pub(super) fields: Arc<Vec<MaterializedFieldInterest>>,
}

impl RuntimeMaterializedRelaySpec {
    pub(crate) fn new(
        schema: StdArc<arrow_schema::Schema>,
        sensitivity: VmSchemaSensitivity,
        parametrization: ResolvedParametrization,
    ) -> Self {
        let fields = Arc::new(
            schema
                .fields()
                .iter()
                .enumerate()
                .map(|(column_index, field)| MaterializedFieldInterest {
                    name: field.name().clone(),
                    column_index,
                })
                .collect(),
        );
        Self {
            schema,
            sensitivity,
            parametrization,
            fields,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CompiledProgramWithMaterializedInterest {
    pub(in crate::runtime) compiled: Arc<VmCompiledProgram>,
    pub(crate) materialized_interest: MaterializedProgramInterest,
    pub(super) output_namespace_input: OutputNamespaceInput,
    pub(super) lookup_hash_maps: Vec<LookupHashMapCall>,
    pub(super) error_sites: CompiledMessageErrorSites,
}

#[derive(Debug, Clone)]
pub(in crate::runtime) struct CompiledParametrizationProgram {
    pub(super) program: CompiledProgramWithMaterializedInterest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OutputNamespaceInput {
    Uninitialized,
    Finalized,
}

/// Message-error metadata for one lowered operation, keyed by the span the VM reports when that
/// operation fails.
///
/// Spans are two `usize`s, so ordered comparison is cheaper than hashing them.
pub(super) type CompiledMessageErrorSites = BTreeMap<VmSpan, CompiledMessageErrorSite>;

#[derive(Debug, Clone)]
pub(super) struct CompiledMessageErrorSite {
    pub(super) operation: MessageErrorOperation,
    pub(super) operation_index: Option<u32>,
    pub(super) fields: SortedSet<FieldPath>,
}

impl CompiledProgramWithMaterializedInterest {
    pub(super) fn captures_partial_output(&self) -> bool {
        self.error_sites.values().any(|site| {
            matches!(
                site.operation,
                MessageErrorOperation::Inherit | MessageErrorOperation::Set
            )
        })
    }

    /// The error a side error of this program raises: an expression that could not be computed, as
    /// any class type that holds the `REJECTED` group, so an emitter's record rejection keeps it in
    /// that group by its type.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the caller supplies the class type, a total conversion of the REJECTED group"
        )
    )]
    pub(super) fn structured_side_error<Class: From<RejectedErrorClass>>(
        &self,
        execution_now: Timestamp,
        reason: String,
        span: VmSpan,
        fallback_operation: MessageErrorOperation,
    ) -> RaisedMessageError<Class> {
        let site = self.error_sites.get(&span);
        let operation = match site {
            Some(site) => site.operation,
            None => fallback_operation,
        };
        raised_message_error(
            execution_now,
            Class::from(RejectedErrorClass::Evaluation),
            reason,
            operation,
            site.and_then(|site| site.operation_index),
            site.map(|site| site.fields.iter().cloned())
                .into_iter()
                .flatten(),
        )
    }
}

/// One row's `write_header` writes in written order, in the form its emitter's entity declares
/// their values: text, or values of the exact types the entity declares.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) enum EmitterHeaders {
    Text(Vec<(String, String)>),
    Typed(Vec<TypedRecordHeader>),
}

#[derive(Debug, Clone)]
pub(in crate::runtime) struct CompiledEmitterFilterMapProgram {
    pub(in crate::runtime) body: CompiledProgramWithMaterializedInterest,
    pub(in crate::runtime) codec_route: bool,
    /// The values the route's `write_header` calls write, as the emitter's entity declares them,
    /// or `None` for an entity whose messages carry no transport headers.
    pub(in crate::runtime) header_writes: Option<HeaderValues>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RuntimeVmCompileContext<'a> {
    pub(crate) settings: nervix_vm::VmSettings,
    pub(crate) available_materialized_streams: &'a HashMap<RelayName, RuntimeMaterializedRelaySpec>,
    pub(crate) available_lookups: &'a HashMap<LookupName, Arc<LookupRuntime>>,
    pub(crate) current_parametrization: &'a ResolvedParametrization,
    pub(crate) udfs: Option<&'a UdfExecutor>,
}

#[derive(Debug, Clone)]
pub(super) struct RuntimeVmSchema {
    pub(super) schema: StdArc<arrow_schema::Schema>,
    pub(super) sensitivity: VmSchemaSensitivity,
}

impl RuntimeVmSchema {
    pub(super) fn from_parametrization(parametrization: &ResolvedParametrization) -> Option<Self> {
        let schema = compile_schema(parametrization.schema()?);
        Some(Self {
            schema: schema.arrow_schema(),
            sensitivity: schema.vm_sensitivity(),
        })
    }
}

impl RuntimeVmCompileContext<'_> {
    pub(super) fn branch_binding(&self) -> Option<VmCompileBinding> {
        let schema = self.current_parametrization.schema()?;
        let schema = compile_schema(schema);
        Some(
            VmCompileBinding::readonly(BRANCH_NAMESPACE, schema.arrow_schema())
                .with_sensitivity(schema.vm_sensitivity()),
        )
    }

    pub(super) fn compile_options(&self, mut options: VmCompileOptions) -> VmCompileOptions {
        options.settings = self.settings;
        runtime_udf_compile_options(self.udfs, options)
    }
}

/// The signatures a compile resolves calls against: the domain's when it has a UDF executor, and
/// none when it has not.
pub(super) fn runtime_udf_signatures(udfs: Option<&UdfExecutor>) -> VmUdfSignatures {
    match udfs {
        Some(udfs) => udfs.signatures().clone(),
        None => VmUdfSignatures::default(),
    }
}

pub(super) fn runtime_udf_compile_options(
    udfs: Option<&UdfExecutor>,
    mut options: VmCompileOptions,
) -> VmCompileOptions {
    if let Some(udfs) = udfs {
        options.udf_signatures = udfs.signatures().clone();
        options.injector = Some(Arc::new(Box::new(udfs.clone())));
    }
    options
}

#[derive(Debug, Clone)]
pub(super) struct RuntimeVmSchemaPair {
    pub(super) input: StdArc<arrow_schema::Schema>,
    pub(super) input_sensitivity: VmSchemaSensitivity,
    pub(super) output: StdArc<arrow_schema::Schema>,
    pub(super) output_sensitivity: VmSchemaSensitivity,
}

#[derive(Debug, Clone)]
pub(crate) struct CompiledDomainUdfs {
    pub(super) programs: Vec<UdfProgram>,
    pub(super) executor: UdfExecutor,
}

pub(super) fn referenced_materialized_stream_bindings(
    parsed: &nervix_vm::program::SpannedNode<nervix_vm::program::Program>,
    writable_namespaces: &HashSet<String>,
    available_materialized_streams: &HashMap<RelayName, RuntimeMaterializedRelaySpec>,
    current_parametrization: &ResolvedParametrization,
) -> RuntimeVmCompileResult<(Vec<VmCompileBinding>, MaterializedProgramInterest)> {
    let mut fields_by_relay = HashMap::<RelayName, BTreeSet<String>>::default();
    for (relay, field) in collect_program_field_refs(&parsed.inner) {
        if writable_namespaces.contains(&relay)
            || relay == INGEST_METADATA_NAMESPACE
            || relay == BRANCH_NAMESPACE
        {
            continue;
        }
        let Some(relay_name) = relay.strip_prefix("relay_state.") else {
            continue;
        };
        let Ok(relay) = RelayName::parse(relay_name) else {
            continue;
        };
        let Some(spec) = available_materialized_streams.get(&relay) else {
            continue;
        };
        // A program reads the materialized relay by its key's fields, which are the same under
        // every partition count of the parametrizer; while a count change activates, the relay and
        // its readers are rebound in turn and may name the branch with different counts.
        if !spec.parametrization.is_unparametrized()
            && !spec.parametrization.same_key_as(current_parametrization)
        {
            return Err(Report::new(
                RuntimeVmCompileError::MaterializedParametrizationMismatch {
                    relay,
                    materialized_parametrization: spec.parametrization.clone(),
                    current_parametrization: current_parametrization.clone(),
                },
            ));
        }
        fields_by_relay.entry(relay).or_default().insert(field);
    }

    let mut bindings = Vec::with_capacity(fields_by_relay.len());
    let mut interest = Vec::with_capacity(fields_by_relay.len());
    for (relay, fields) in fields_by_relay {
        let Some(spec) = available_materialized_streams.get(&relay) else {
            continue;
        };
        // The referenced fields are a set, so schema projection tests membership by key while
        // still walking the set in the sorted order the binding and interest lists require.
        let ordered_fields = fields;
        let projected_fields = spec
            .schema
            .fields()
            .iter()
            .filter(|field| ordered_fields.contains(field.name()))
            .cloned()
            .collect::<Vec<_>>();
        let projected_sensitivity = VmSchemaSensitivity::from_sensitive_fields(
            ordered_fields
                .iter()
                .filter(|field| spec.sensitivity.is_sensitive(field))
                .cloned(),
        );
        let field_interests = ordered_fields
            .iter()
            .map(|name| {
                let mapping_input =
                    spec.schema
                        .index_of(name)
                        .map(|column_index| MaterializedFieldInterest {
                            name: name.clone(),
                            column_index,
                        });
                match mapping_input {
                    Ok(mapped_value) => Ok(mapped_value),
                    Err(_) => Err(Report::new(
                        RuntimeVmCompileError::MissingMaterializedField {
                            relay: relay.clone(),
                            field: name.clone(),
                        },
                    )),
                }
            })
            .collect::<RuntimeVmCompileResult<Vec<_>>>()?;
        bindings.push(
            VmCompileBinding::readonly(
                format!("relay_state.{}", relay.as_str()),
                StdArc::new(arrow_schema::Schema::new(projected_fields)),
            )
            .with_sensitivity(projected_sensitivity),
        );
        interest.push(MaterializedRelayInterest {
            relay,
            schema: spec.schema.clone(),
            fields: field_interests,
            key_mode: if spec.parametrization.is_unparametrized() {
                MaterializedLookupKeyMode::Root
            } else {
                MaterializedLookupKeyMode::CurrentBranch
            },
        });
    }
    interest.sort_by(|left, right| left.relay.as_str().cmp(right.relay.as_str()));

    Ok((bindings, MaterializedProgramInterest { relays: interest }))
}

pub(super) fn collect_expression_field_paths(
    expression: &SpannedExpr,
    fields: &mut Vec<FieldPath>,
) {
    match &expression.inner {
        Expr::FieldRef(field) => {
            fields.push(FieldPath::new(format!("{}.{}", field.relay, field.field)));
        }
        Expr::InternalFieldRef(_) => {}
        Expr::Membership { operand, set } => {
            collect_expression_field_paths(operand, fields);
            for element in set {
                collect_expression_field_paths(element, fields);
            }
        }
        Expr::Between { operand, low, high } => {
            collect_expression_field_paths(operand, fields);
            collect_expression_field_paths(low, fields);
            collect_expression_field_paths(high, fields);
        }
        Expr::Unary { expr, .. } | Expr::Cast { expr, .. } | Expr::Json { document: expr, .. } => {
            collect_expression_field_paths(expr, fields);
        }
        Expr::Binary { left, right, .. } => {
            collect_expression_field_paths(left, fields);
            collect_expression_field_paths(right, fields);
        }
        Expr::Call { args, .. } => {
            for argument in args {
                collect_expression_field_paths(argument, fields);
            }
        }
        Expr::Case {
            operand,
            branches,
            else_result,
        } => {
            if let Some(operand) = operand {
                collect_expression_field_paths(operand, fields);
            }
            for branch in branches {
                collect_expression_field_paths(&branch.when, fields);
                collect_expression_field_paths(&branch.result, fields);
            }
            if let Some(else_result) = else_result {
                collect_expression_field_paths(else_result, fields);
            }
        }
        Expr::Literal(_) => {}
    }
}

pub(super) fn compiled_message_error_sites(
    program: &nervix_vm::program::SpannedNode<nervix_vm::program::Program>,
    set_operations: &[MessageErrorOperation],
    filter_operation: Option<MessageErrorOperation>,
) -> RuntimeVmCompileResult<CompiledMessageErrorSites> {
    if set_operations.len() != program.inner.set.len() {
        return Err(Report::new(
            RuntimeVmCompileError::MessageErrorSetCountMismatch {
                operations: set_operations.len(),
                assignments: program.inner.set.len(),
            },
        ));
    }
    let mut sites = CompiledMessageErrorSites::new();
    for (index, (assignment, operation)) in program.inner.set.iter().zip(set_operations).enumerate()
    {
        let (target, expression) = assignment;
        let mut fields = vec![FieldPath::new(format!("{}.{}", target.relay, target.field))];
        collect_expression_field_paths(expression, &mut fields);
        sites.insert(
            expression.span,
            CompiledMessageErrorSite {
                operation: *operation,
                operation_index: Some(u32::try_from(index).map_err(|_| {
                    Report::new(RuntimeVmCompileError::MessageErrorOperationIndexOverflow {
                        operation: *operation,
                        index,
                    })
                })?),
                fields: SortedSet::from_unsorted(fields),
            },
        );
    }
    if let Some(expression) = &program.inner.filter {
        let mut fields = Vec::new();
        collect_expression_field_paths(expression, &mut fields);
        sites.insert(
            expression.span,
            CompiledMessageErrorSite {
                operation: filter_operation.ok_or_else(|| {
                    Report::new(RuntimeVmCompileError::MissingMessageErrorFilterOperation)
                })?,
                operation_index: None,
                fields: SortedSet::from_unsorted(fields),
            },
        );
    }
    for (index, invocation) in program.inner.invoke.iter().enumerate() {
        let mut fields = Vec::new();
        for argument in &invocation.inner.args {
            collect_expression_field_paths(argument, &mut fields);
        }
        sites.insert(
            invocation.span,
            CompiledMessageErrorSite {
                operation: MessageErrorOperation::Invoke,
                operation_index: Some(u32::try_from(index).map_err(|_| {
                    Report::new(RuntimeVmCompileError::MessageErrorOperationIndexOverflow {
                        operation: MessageErrorOperation::Invoke,
                        index,
                    })
                })?),
                fields: SortedSet::from_unsorted(fields),
            },
        );
    }
    Ok(sites)
}

/// An error site for each written key assignment, with its zero-based position and the fields it
/// reads. Lowering prepends assignments for inherited fields.
fn key_part_error_sites(
    program: &nervix_vm::program::SpannedNode<nervix_vm::program::Program>,
    operation: MessageErrorOperation,
    inherited_fields: usize,
) -> RuntimeVmCompileResult<CompiledMessageErrorSites> {
    let mut sites = CompiledMessageErrorSites::new();
    for (index, (_key_field, expression)) in
        program.inner.set.iter().skip(inherited_fields).enumerate()
    {
        let mut fields = Vec::new();
        collect_expression_field_paths(expression, &mut fields);
        let operation_index = u32::try_from(index).map_err(|_| {
            Report::new(RuntimeVmCompileError::MessageErrorOperationIndexOverflow {
                operation,
                index,
            })
        })?;
        sites.insert(
            expression.span,
            CompiledMessageErrorSite {
                operation,
                operation_index: Some(operation_index),
                fields: SortedSet::from_unsorted(fields),
            },
        );
    }
    Ok(sites)
}

pub(super) fn all_optional_arrow_schema(schema: &CompiledSchema) -> StdArc<arrow_schema::Schema> {
    StdArc::new(arrow_schema::Schema::new(
        schema
            .arrow_schema()
            .fields()
            .iter()
            .map(|field| field.as_ref().clone().with_nullable(true))
            .collect::<Vec<_>>(),
    ))
}

/// The part of an error arm a program computes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MessageErrorProgramPart {
    Where,
    Set,
}

impl MessageErrorProgramPart {
    const fn clause(self) -> &'static str {
        match self {
            Self::Where => "WHERE",
            Self::Set => "SET",
        }
    }
}

/// Compiles the `SET` that constructs the record a `SEND TO` of an error arm sends to a relay of
/// `output_schema`.
pub(super) fn compile_message_error_set_program(
    node: &ModelName,
    program: &nervix_vm::program::SpannedNode<nervix_vm::program::Program>,
    output_schema: Arc<CompiledSchema>,
    schemas: MessageErrorCompileSchemas,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<CompiledProgramWithMaterializedInterest> {
    compile_message_error_program(
        node,
        program,
        MessageErrorProgramPart::Set,
        RuntimeVmSchema {
            schema: output_schema.arrow_schema(),
            sensitivity: output_schema.vm_sensitivity(),
        },
        schemas,
        context,
    )
}

/// Compiles the `WHERE` that decides whether an error arm handles an error. It constructs nothing,
/// so its output namespace holds no field.
pub(super) fn compile_message_error_condition(
    node: &ModelName,
    program: &nervix_vm::program::SpannedNode<nervix_vm::program::Program>,
    schemas: MessageErrorCompileSchemas,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<CompiledProgramWithMaterializedInterest> {
    compile_message_error_program(
        node,
        program,
        MessageErrorProgramPart::Where,
        RuntimeVmSchema {
            schema: StdArc::new(arrow_schema::Schema::empty()),
            sensitivity: VmSchemaSensitivity::default(),
        },
        schemas,
        context,
    )
}

/// Compiles one program of an error arm against every scope an arm reads.
fn compile_message_error_program(
    node: &ModelName,
    program: &nervix_vm::program::SpannedNode<nervix_vm::program::Program>,
    part: MessageErrorProgramPart,
    output: RuntimeVmSchema,
    schemas: MessageErrorCompileSchemas,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<CompiledProgramWithMaterializedInterest> {
    let RuntimeVmSchema {
        schema: output_schema,
        sensitivity: output_sensitivity,
    } = output;
    let set_operations = vec![MessageErrorOperation::Set; program.inner.set.len()];
    let error_sites = compiled_message_error_sites(
        program,
        &set_operations,
        Some(MessageErrorOperation::RouteWhere),
    )?;
    let mut bindings = vec![
        VmCompileBinding::writable("error_output", output_schema.clone())
            .with_sensitivity(output_sensitivity.clone()),
    ];
    if let Some(input) = schemas.input {
        bindings.push(
            VmCompileBinding::readonly("input", input.arrow_schema())
                .with_sensitivity(input.vm_sensitivity()),
        );
    }
    for (side, schema) in [("left", schemas.left), ("right", schemas.right)] {
        let Some(schema) = schema else {
            continue;
        };
        let arrow = if schemas.sides_optional {
            all_optional_arrow_schema(schema.as_ref())
        } else {
            schema.arrow_schema()
        };
        bindings.push(
            VmCompileBinding::readonly(side, arrow).with_sensitivity(schema.vm_sensitivity()),
        );
    }
    if let Some(metadata) = schemas.ingest_metadata
        && let Some(schema) = metadata.arrow_schema()
    {
        bindings.push(
            VmCompileBinding::readonly(INGEST_METADATA_NAMESPACE, StdArc::new(schema))
                // Ingest metadata is never sensitive, so a conversion error may show its value.
                .with_sensitivity(VmSchemaSensitivity::empty()),
        );
    }
    if let Some(partial_output) = schemas.partial_output {
        bindings.push(
            VmCompileBinding::readonly(
                "partial_output",
                all_optional_arrow_schema(partial_output.as_ref()),
            )
            .with_sensitivity(partial_output.vm_sensitivity()),
        );
    }
    bindings.push(
        VmCompileBinding::readonly("error", StructuredMessageError::scope_arrow_schema())
            .with_sensitivity(VmSchemaSensitivity::from_sensitive_fields(
                StructuredMessageError::SCOPE_SENSITIVE_FIELDS,
            )),
    );

    let local_namespaces = HashSet::from_iter([
        "error_output".to_string(),
        "input".to_string(),
        "left".to_string(),
        "right".to_string(),
        "partial_output".to_string(),
        "error".to_string(),
        INGEST_METADATA_NAMESPACE.to_string(),
    ]);
    let (materialized_bindings, materialized_interest) = referenced_materialized_stream_bindings(
        program,
        &local_namespaces,
        context.available_materialized_streams,
        &schemas.current_parametrization,
    )?;
    bindings.extend(materialized_bindings);
    let (parsed, pending_lookup_calls) =
        rewrite_lookup_hash_map_program(program, context.available_lookups).change_context_lazy(
            || RuntimeVmCompileError::RewriteMessageErrorLookups { node: node.clone() },
        )?;
    let (lookup_hash_maps, lookup_binding) = compile_lookup_hash_map_calls(
        pending_lookup_calls,
        "error_output",
        &bindings,
        context.udfs,
        context.settings,
    )
    .change_context_lazy(|| RuntimeVmCompileError::CompileMessageErrorLookups {
        node: node.clone(),
    })?;
    if let Some(lookup_binding) = lookup_binding {
        bindings.push(lookup_binding);
    }
    let compiled = compile_vm_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        output_schema,
        output_sensitivity,
        bindings,
        context.compile_options(VmCompileOptions {
            output_mode: VmOutputMode::ExplicitOnly,
            allow_header_reads: schemas.allow_header_reads,
            ..VmCompileOptions::default()
        }),
    )
    .change_context_lazy(|| RuntimeVmCompileError::CompileMessageError {
        node: node.clone(),
        part,
    })?;
    Ok(CompiledProgramWithMaterializedInterest {
        compiled: Arc::new(compiled),
        materialized_interest,
        output_namespace_input: OutputNamespaceInput::Uninitialized,
        lookup_hash_maps,
        error_sites,
    })
}

pub(super) fn compile_finalized_output_filter_program(
    node: &ModelName,
    filter: Option<&nervix_models::Expression>,
    output_schema: StdArc<arrow_schema::Schema>,
    output_sensitivity: VmSchemaSensitivity,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<Option<CompiledProgramWithMaterializedInterest>> {
    compile_scoped_filter_program(
        node,
        filter,
        RuntimeVmSchema {
            schema: output_schema,
            sensitivity: output_sensitivity,
        },
        MessageErrorOperation::RouteWhere,
        context,
        RuntimeFilterScope::FinalizedOutput,
    )
}

#[derive(Debug, Clone, Copy)]
pub(super) enum RuntimeFilterScope {
    Ingestor {
        allow_header_reads: bool,
        metadata: IngestorMetadataDeclaration,
        payload: nervix_models::IngestorPayloadDeclaration,
    },
    Source {
        namespace: &'static str,
        allow_header_reads: bool,
        allow_metadata: bool,
    },
    FinalizedOutput,
}

impl RuntimeFilterScope {
    pub(super) const fn namespace(self) -> &'static str {
        match self {
            Self::Ingestor { .. } => "input",
            Self::Source { namespace, .. } => namespace,
            Self::FinalizedOutput => "output",
        }
    }

    pub(super) const fn allow_header_reads(self) -> bool {
        match self {
            Self::Ingestor {
                allow_header_reads, ..
            } => allow_header_reads,
            Self::Source {
                allow_header_reads, ..
            } => allow_header_reads,
            Self::FinalizedOutput => false,
        }
    }

    pub(super) const fn allow_metadata(self) -> bool {
        match self {
            Self::Ingestor { metadata, .. } => !metadata.is_empty(),
            Self::Source { allow_metadata, .. } => allow_metadata,
            Self::FinalizedOutput => false,
        }
    }
}

pub(super) fn compile_scoped_filter_program(
    node: &ModelName,
    filter: Option<&nervix_models::Expression>,
    input: RuntimeVmSchema,
    filter_operation: MessageErrorOperation,
    context: RuntimeVmCompileContext<'_>,
    scope: RuntimeFilterScope,
) -> RuntimeVmCompileResult<Option<CompiledProgramWithMaterializedInterest>> {
    let Some(filter) = filter else {
        return Ok(None);
    };
    let parsed = match scope {
        RuntimeFilterScope::Source { .. } | RuntimeFilterScope::Ingestor { .. } => {
            lower_route_construction(
                &RouteConstruction {
                    where_clause: Some(filter.clone()),
                    ..RouteConstruction::default()
                },
                SemanticScopePolicy::read_only("input"),
            )
        }
        RuntimeFilterScope::FinalizedOutput => {
            lower_finalized_output_filter(filter, input.schema.as_ref())
        }
    }
    .change_context_lazy(|| RuntimeVmCompileError::InvalidFilter { node: node.clone() })?;
    bind_scoped_filter_program(node, &parsed, input, filter_operation, context, scope).map(Some)
}

/// Binds a lowered predicate over one input message to this node's schemas, state, lookups and
/// UDFs.
pub(super) fn bind_scoped_filter_program(
    node: &ModelName,
    parsed: &nervix_vm::program::SpannedNode<nervix_vm::program::Program>,
    input: RuntimeVmSchema,
    filter_operation: MessageErrorOperation,
    context: RuntimeVmCompileContext<'_>,
    scope: RuntimeFilterScope,
) -> RuntimeVmCompileResult<CompiledProgramWithMaterializedInterest> {
    let failure = || RuntimeVmCompileError::CompileFilter { node: node.clone() };
    let RuntimeVmSchema {
        schema,
        sensitivity,
    } = input;
    let error_sites = compiled_message_error_sites(parsed, &[], Some(filter_operation))
        .change_context_lazy(failure)?;
    let mut local_namespaces =
        HashSet::from_iter([scope.namespace().to_string(), BRANCH_NAMESPACE.to_string()]);
    if scope.allow_metadata() {
        local_namespaces.insert(INGEST_METADATA_NAMESPACE.to_string());
    }
    let mut bindings = vec![
        VmCompileBinding::writable(scope.namespace(), schema.clone())
            .with_sensitivity(sensitivity.clone()),
    ];
    if let RuntimeFilterScope::Ingestor {
        metadata, payload, ..
    } = scope
    {
        if let Some(schema) = metadata.arrow_schema() {
            bindings.push(
                VmCompileBinding::readonly(INGEST_METADATA_NAMESPACE, StdArc::new(schema))
                    // Ingest metadata is never sensitive, so a conversion error may show its value.
                    .with_sensitivity(VmSchemaSensitivity::empty()),
            );
        }
        local_namespaces.insert(INGEST_PAYLOAD_NAMESPACE.to_string());
        if let Some(binding) = ingestor_payload_binding(payload, parsed) {
            bindings.push(binding);
        }
    }
    if let Some(binding) = context.branch_binding() {
        bindings.push(binding);
    }
    let (materialized_bindings, materialized_interest) = referenced_materialized_stream_bindings(
        parsed,
        &local_namespaces,
        context.available_materialized_streams,
        context.current_parametrization,
    )
    .change_context_lazy(failure)?;
    bindings.extend(materialized_bindings);
    let (parsed, pending_lookup_calls) =
        rewrite_lookup_hash_map_program(parsed, context.available_lookups)
            .change_context_lazy(failure)?;
    let (lookup_hash_maps, lookup_binding) = compile_lookup_hash_map_calls(
        pending_lookup_calls,
        scope.namespace(),
        &bindings,
        context.udfs,
        context.settings,
    )
    .change_context_lazy(failure)?;
    if let Some(lookup_binding) = lookup_binding {
        bindings.push(lookup_binding);
    }
    let compiled = compile_vm_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        schema,
        sensitivity.clone(),
        bindings,
        context.compile_options(VmCompileOptions {
            allow_header_reads: scope.allow_header_reads(),
            ..VmCompileOptions::default()
        }),
    )
    .change_context_lazy(failure)?;
    Ok(CompiledProgramWithMaterializedInterest {
        compiled: Arc::new(compiled),
        materialized_interest,
        output_namespace_input: match scope {
            RuntimeFilterScope::Source { .. } | RuntimeFilterScope::Ingestor { .. } => {
                OutputNamespaceInput::Uninitialized
            }
            RuntimeFilterScope::FinalizedOutput => OutputNamespaceInput::Finalized,
        },
        lookup_hash_maps,
        error_sites,
    })
}

/// Binds a lowered `RATE LIMIT` measure to what an ingestor's payloads carry before their codec
/// decodes them: the metadata fields and payload facts its entity declares, and its headers where
/// the entity has them. The program writes one exact, required `U64` per payload and reads nothing
/// else: no decoded field, materialized state, lookup or branch.
pub(super) fn bind_ingestor_measure_program(
    node: &ModelName,
    measure: &crate::registry::LoweredMeasure,
    metadata: nervix_models::IngestorMetadataDeclaration,
    payload: nervix_models::IngestorPayloadDeclaration,
    allow_header_reads: bool,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<CompiledProgramWithMaterializedInterest> {
    let failure = || RuntimeVmCompileError::CompileRateLimitMeasure { node: node.clone() };
    let parsed = measure.program();
    let error_sites =
        compiled_message_error_sites(parsed, &[MessageErrorOperation::RateLimit], None)
            .change_context_lazy(failure)?;
    let output = StdArc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        crate::registry::LoweredMeasure::FIELD,
        arrow_schema::DataType::UInt64,
        false,
    )]));
    let mut bindings = vec![VmCompileBinding::writeonly(
        crate::registry::LoweredMeasure::NAMESPACE,
        output.clone(),
    )];
    if let Some(schema) = metadata.arrow_schema() {
        bindings.push(
            VmCompileBinding::readonly(INGEST_METADATA_NAMESPACE, StdArc::new(schema))
                // Ingest metadata is never sensitive, so a conversion error may show its value.
                .with_sensitivity(VmSchemaSensitivity::empty()),
        );
    }
    if let Some(binding) = ingestor_payload_binding(payload, parsed) {
        bindings.push(binding);
    }
    let compiled = compile_vm_program_with_options_for_bindings_with_sensitivity(
        parsed,
        output,
        nervix_vm::SchemaSensitivity::empty(),
        bindings,
        context.compile_options(VmCompileOptions {
            output_mode: nervix_vm::OutputMode::ExplicitOnly,
            allow_sensitive_output: false,
            allow_header_reads,
            ..VmCompileOptions::default()
        }),
    )
    .change_context_lazy(failure)?;
    Ok(CompiledProgramWithMaterializedInterest {
        compiled: Arc::new(compiled),
        materialized_interest: MaterializedProgramInterest::default(),
        output_namespace_input: OutputNamespaceInput::Uninitialized,
        lookup_hash_maps: Vec::new(),
        error_sites,
    })
}

pub(super) fn compile_processor_output_filter_map_program(
    node: &ModelName,
    input_relays: &[RelayName],
    output_relay: &RelayName,
    construction: &RouteConstruction,
    schemas: RuntimeVmSchemaPair,
    inferencer_tensors: Option<InferencerFilterMapTensors<'_>>,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<Option<CompiledProgramWithMaterializedInterest>> {
    let RuntimeVmSchemaPair {
        input: input_schema,
        input_sensitivity,
        output: output_schema,
        output_sensitivity,
    } = schemas;
    let parsed = if let Some(tensors) = inferencer_tensors {
        lower_generated_route(
            construction,
            output_schema.as_ref(),
            tensors.output_arrow_schema().as_ref(),
        )
    } else {
        lower_transforming_route(construction, &input_schema, &output_schema)
    }
    .change_context_lazy(|| RuntimeVmCompileError::InvalidOutputConstruction {
        node: node.clone(),
    })?;
    let inherited_count = if inferencer_tensors.is_some() {
        0
    } else {
        parsed
            .inner
            .set
            .len()
            .checked_sub(construction.assignments.len())
            .verified(
                "a compiled construction lists one set operation per inherited field before its \
                 assignments",
            )
    };
    let set_operations = (0..parsed.inner.set.len())
        .map(|index| {
            if index < inherited_count {
                MessageErrorOperation::Inherit
            } else {
                MessageErrorOperation::Set
            }
        })
        .collect::<Vec<_>>();
    bind_processor_output_filter_map_program(
        node,
        input_relays,
        output_relay,
        RouteProgram {
            program: &parsed,
            set_operations: &set_operations,
        },
        RuntimeVmSchemaPair {
            input: input_schema,
            input_sensitivity,
            output: output_schema,
            output_sensitivity,
        },
        inferencer_tensors,
        context,
    )
    .map(Some)
}

/// A lowered transforming route and the operation each of its SET steps reports failures as.
#[derive(Clone, Copy)]
pub(super) struct RouteProgram<'a> {
    pub(super) program: &'a nervix_vm::program::SpannedNode<nervix_vm::program::Program>,
    pub(super) set_operations: &'a [MessageErrorOperation],
}

/// Binds a lowered processor or reingestor route to this node's schemas, state, lookups and UDFs.
pub(super) fn bind_processor_output_filter_map_program(
    node: &ModelName,
    input_relays: &[RelayName],
    output_relay: &RelayName,
    route: RouteProgram<'_>,
    schemas: RuntimeVmSchemaPair,
    inferencer_tensors: Option<InferencerFilterMapTensors<'_>>,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<CompiledProgramWithMaterializedInterest> {
    let failure = || RuntimeVmCompileError::CompileFilterMap { node: node.clone() };
    let RuntimeVmSchemaPair {
        input: input_schema,
        input_sensitivity,
        output: output_schema,
        output_sensitivity,
    } = schemas;
    let RouteProgram {
        program: parsed,
        set_operations,
    } = route;
    let error_sites = compiled_message_error_sites(
        parsed,
        set_operations,
        Some(MessageErrorOperation::RouteWhere),
    )
    .change_context_lazy(failure)?;
    let mut bindings = vec![
        VmCompileBinding::writable("output", output_schema.clone())
            .with_sensitivity(output_sensitivity.clone()),
    ];
    if let Some(tensors) = inferencer_tensors {
        bindings.push(
            VmCompileBinding::readonly("generated", tensors.output_arrow_schema())
                .with_sensitivity(input_sensitivity),
        );
    } else {
        bindings.insert(
            0,
            VmCompileBinding::readonly("input", input_schema.clone())
                .with_sensitivity(input_sensitivity.clone()),
        );
        for relay in input_relays {
            bindings.push(
                VmCompileBinding::readonly(relay.as_str(), input_schema.clone())
                    .with_sensitivity(input_sensitivity.clone()),
            );
        }
    }
    if let Some(binding) = context.branch_binding() {
        bindings.push(binding);
    }
    let mut local_namespaces = HashSet::from_iter([
        "input".to_string(),
        "output".to_string(),
        "generated".to_string(),
        BRANCH_NAMESPACE.to_string(),
    ]);
    if inferencer_tensors.is_none() {
        local_namespaces.extend(input_relays.iter().map(|relay| relay.as_str().to_string()));
        local_namespaces.insert(output_relay.as_str().to_string());
    }
    let (materialized_bindings, materialized_interest) = referenced_materialized_stream_bindings(
        parsed,
        &local_namespaces,
        context.available_materialized_streams,
        context.current_parametrization,
    )
    .change_context_lazy(failure)?;
    bindings.extend(materialized_bindings);
    let (parsed, pending_lookup_calls) =
        rewrite_lookup_hash_map_program(parsed, context.available_lookups)
            .change_context_lazy(failure)?;
    let (lookup_hash_maps, lookup_binding) = compile_lookup_hash_map_calls(
        pending_lookup_calls,
        "output",
        &bindings,
        context.udfs,
        context.settings,
    )
    .change_context_lazy(failure)?;
    if let Some(lookup_binding) = lookup_binding {
        bindings.push(lookup_binding);
    }

    let compiled = compile_vm_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        output_schema,
        output_sensitivity.clone(),
        bindings,
        context.compile_options(VmCompileOptions {
            output_mode: VmOutputMode::ExplicitOnly,
            ..VmCompileOptions::default()
        }),
    )
    .change_context_lazy(failure)?;
    Ok(CompiledProgramWithMaterializedInterest {
        compiled: Arc::new(compiled),
        materialized_interest,
        output_namespace_input: OutputNamespaceInput::Uninitialized,
        lookup_hash_maps,
        error_sites,
    })
}

/// Binds a lowered parametrization, which writes the outgoing branch key of one route's
/// records, to this node's schemas, state, lookups and UDFs.
pub(super) fn bind_parametrization_program(
    node: &ModelName,
    parsed: &nervix_vm::program::SpannedNode<nervix_vm::program::Program>,
    input: RuntimeVmSchema,
    output: RuntimeVmSchema,
    branch_schema: RuntimeVmSchema,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<CompiledParametrizationProgram> {
    let failure = || RuntimeVmCompileError::CompileParametrization { node: node.clone() };
    let error_sites = compiled_message_error_sites(
        parsed,
        &vec![MessageErrorOperation::Parametrization; parsed.inner.set.len()],
        None,
    )
    .change_context_lazy(failure)?;
    let mut bindings = vec![
        VmCompileBinding::readonly("input", input.schema.clone())
            .with_sensitivity(input.sensitivity),
        VmCompileBinding::readonly("output", output.schema.clone())
            .with_sensitivity(output.sensitivity.clone()),
        VmCompileBinding::readonly("message", output.schema).with_sensitivity(output.sensitivity),
        VmCompileBinding::writable(BRANCH_NAMESPACE, branch_schema.schema.clone())
            .with_sensitivity(branch_schema.sensitivity.clone()),
    ];
    let local_namespaces = HashSet::from_iter([
        "input".to_string(),
        "output".to_string(),
        "message".to_string(),
        BRANCH_NAMESPACE.to_string(),
    ]);
    let (materialized_bindings, materialized_interest) = referenced_materialized_stream_bindings(
        parsed,
        &local_namespaces,
        context.available_materialized_streams,
        context.current_parametrization,
    )
    .change_context_lazy(failure)?;
    bindings.extend(materialized_bindings);
    let (parsed, pending_lookup_calls) =
        rewrite_lookup_hash_map_program(parsed, context.available_lookups)
            .change_context_lazy(failure)?;
    let (lookup_hash_maps, lookup_binding) = compile_lookup_hash_map_calls(
        pending_lookup_calls,
        BRANCH_NAMESPACE,
        &bindings,
        context.udfs,
        context.settings,
    )
    .change_context_lazy(failure)?;
    if let Some(lookup_binding) = lookup_binding {
        bindings.push(lookup_binding);
    }
    let compiled = compile_vm_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        branch_schema.schema,
        branch_schema.sensitivity,
        bindings,
        context.compile_options(VmCompileOptions {
            output_mode: VmOutputMode::ExplicitOnly,
            ..VmCompileOptions::default()
        }),
    )
    .change_context_lazy(failure)?;
    Ok(CompiledParametrizationProgram {
        program: CompiledProgramWithMaterializedInterest {
            compiled: Arc::new(compiled),
            materialized_interest,
            output_namespace_input: OutputNamespaceInput::Uninitialized,
            lookup_hash_maps,
            error_sites,
        },
    })
}

pub(super) fn compile_wasm_output_filter_map_program(
    node: &ModelName,
    construction: &RouteConstruction,
    output_schema: StdArc<arrow_schema::Schema>,
    output_sensitivity: VmSchemaSensitivity,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<Option<CompiledProgramWithMaterializedInterest>> {
    let failure = || RuntimeVmCompileError::CompileFilterMap { node: node.clone() };
    let parsed =
        lower_generated_route(construction, output_schema.as_ref(), output_schema.as_ref())
            .change_context_lazy(|| RuntimeVmCompileError::InvalidWasmOutputConstruction {
                node: node.clone(),
            })?;
    let set_operations = vec![MessageErrorOperation::Set; parsed.inner.set.len()];
    let error_sites = compiled_message_error_sites(
        &parsed,
        &set_operations,
        Some(MessageErrorOperation::RouteWhere),
    )
    .change_context_lazy(failure)?;

    let original_parsed = parsed.clone();
    let mut bindings = vec![
        VmCompileBinding::readonly("generated", output_schema.clone())
            .with_sensitivity(output_sensitivity.clone()),
        VmCompileBinding::writable("output", output_schema.clone())
            .with_sensitivity(output_sensitivity.clone()),
    ];
    if let Some(binding) = context.branch_binding() {
        bindings.push(binding);
    }
    let local_namespaces = HashSet::from_iter([
        "generated".to_string(),
        "output".to_string(),
        BRANCH_NAMESPACE.to_string(),
    ]);
    let (materialized_bindings, materialized_interest) = referenced_materialized_stream_bindings(
        &original_parsed,
        &local_namespaces,
        context.available_materialized_streams,
        context.current_parametrization,
    )
    .change_context_lazy(failure)?;
    bindings.extend(materialized_bindings);
    let (parsed, pending_lookup_calls) =
        rewrite_lookup_hash_map_program(&parsed, context.available_lookups)
            .change_context_lazy(failure)?;
    let (lookup_hash_maps, lookup_binding) = compile_lookup_hash_map_calls(
        pending_lookup_calls,
        "output",
        &bindings,
        context.udfs,
        context.settings,
    )
    .change_context_lazy(failure)?;
    if let Some(lookup_binding) = lookup_binding {
        bindings.push(lookup_binding);
    }

    let compiled = compile_vm_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        output_schema,
        output_sensitivity.clone(),
        bindings,
        context.compile_options(VmCompileOptions {
            output_mode: VmOutputMode::ExplicitOnly,
            ..VmCompileOptions::default()
        }),
    )
    .change_context_lazy(failure)?;
    Ok(Some(CompiledProgramWithMaterializedInterest {
        compiled: Arc::new(compiled),
        materialized_interest,
        output_namespace_input: OutputNamespaceInput::Uninitialized,
        lookup_hash_maps,
        error_sites,
    }))
}

pub(in crate::runtime) fn compile_emitter_filter_map_program(
    emitter: &EmitterName,
    route: Option<&EmitterRoutePlan>,
    schemas: RuntimeVmSchemaPair,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<Option<CompiledEmitterFilterMapProgram>> {
    let Some(route) = route else {
        return Ok(None);
    };
    let node = ModelName::from(emitter);
    let parsed = route.program.clone();
    let set_operations = (0..parsed.inner.set.len())
        .map(|index| {
            if index < route.inherited_count {
                MessageErrorOperation::Inherit
            } else {
                MessageErrorOperation::Set
            }
        })
        .collect::<Vec<_>>();
    let error_sites = compiled_message_error_sites(
        &parsed,
        &set_operations,
        Some(MessageErrorOperation::RouteWhere),
    )
    .change_context_lazy(|| RuntimeVmCompileError::CompileFilterMap { node: node.clone() })?;

    let body = compile_emitter_filter_map_part(
        &node,
        parsed,
        schemas,
        EmitterFilterMapScope {
            codec_route: route.codec_route,
            header_writes: route.header_writes,
            branch_binding: None,
        },
        error_sites,
        context,
    )?;
    Ok(Some(CompiledEmitterFilterMapProgram {
        body,
        codec_route: route.codec_route,
        header_writes: route.header_writes,
    }))
}

/// The namespaces and header writes this emitter program is permitted to use.
pub(super) struct EmitterFilterMapScope {
    pub(super) codec_route: bool,
    pub(super) header_writes: Option<HeaderValues>,
    pub(super) branch_binding: Option<VmCompileBinding>,
}

pub(super) fn compile_emitter_filter_map_part(
    node: &ModelName,
    parsed: nervix_vm::program::SpannedNode<nervix_vm::program::Program>,
    schemas: RuntimeVmSchemaPair,
    scope: EmitterFilterMapScope,
    error_sites: CompiledMessageErrorSites,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<CompiledProgramWithMaterializedInterest> {
    let failure = || RuntimeVmCompileError::CompileFilterMap { node: node.clone() };
    let EmitterFilterMapScope {
        codec_route,
        header_writes,
        branch_binding,
    } = scope;
    let RuntimeVmSchemaPair {
        input: input_schema,
        input_sensitivity,
        output: output_schema,
        output_sensitivity,
    } = schemas;
    let mut bindings = if codec_route {
        vec![
            VmCompileBinding::readonly("input", input_schema.clone())
                .with_sensitivity(input_sensitivity.clone()),
            VmCompileBinding::writable("output", output_schema.clone())
                .with_sensitivity(output_sensitivity.clone()),
        ]
    } else {
        vec![
            VmCompileBinding::writable("input", input_schema.clone())
                .with_sensitivity(input_sensitivity.clone()),
            VmCompileBinding::readonly("message", input_schema).with_sensitivity(input_sensitivity),
        ]
    };
    let mut local_namespaces = HashSet::from_iter([
        "input".to_string(),
        "message".to_string(),
        "output".to_string(),
    ]);
    if let Some(branch) = branch_binding {
        bindings.push(branch);
        local_namespaces.insert(BRANCH_NAMESPACE.to_string());
    }
    let (materialized_bindings, materialized_interest) = referenced_materialized_stream_bindings(
        &parsed,
        &local_namespaces,
        context.available_materialized_streams,
        context.current_parametrization,
    )
    .change_context_lazy(failure)?;
    bindings.extend(materialized_bindings);
    let (parsed, pending_lookup_calls) =
        rewrite_lookup_hash_map_program(&parsed, context.available_lookups)
            .change_context_lazy(failure)?;
    let lookup_output_namespace = if codec_route { "output" } else { "input" };
    let (lookup_hash_maps, lookup_binding) = compile_lookup_hash_map_calls(
        pending_lookup_calls,
        lookup_output_namespace,
        &bindings,
        context.udfs,
        context.settings,
    )
    .change_context_lazy(failure)?;
    if let Some(lookup_binding) = lookup_binding {
        bindings.push(lookup_binding);
    }
    let compiled = compile_vm_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        output_schema,
        output_sensitivity.clone(),
        bindings,
        context.compile_options(VmCompileOptions {
            output_mode: if codec_route {
                VmOutputMode::ExplicitOnly
            } else {
                VmOutputMode::PassthroughByName
            },
            allow_sensitive_output: false,
            header_writes,
            ..VmCompileOptions::default()
        }),
    )
    .change_context_lazy(failure)?;
    Ok(CompiledProgramWithMaterializedInterest {
        compiled: Arc::new(compiled),
        materialized_interest,
        output_namespace_input: OutputNamespaceInput::Uninitialized,
        lookup_hash_maps,
        error_sites,
    })
}

fn compile_order_projection(
    processor: &ModelName,
    input_relays: &[RelayName],
    expressions: &[nervix_models::Expression],
    input_schema: StdArc<arrow_schema::Schema>,
    udfs: Option<&UdfExecutor>,
    vm_settings: nervix_vm::VmSettings,
) -> RuntimeVmCompileResult<CompiledKeyProjection> {
    let target = KeyProjectionTarget {
        kind: KeyProjectionKind::Reorderer,
        processor: processor.clone(),
    };
    if input_relays.is_empty() {
        return Err(Report::new(
            RuntimeVmCompileError::MissingKeyProjectionInput { target },
        ));
    }
    let assignments = expressions
        .iter()
        .enumerate()
        .map(|(index, expression)| {
            Ok(nervix_models::Assignment {
                target: nervix_models::AssignmentTarget::bare(
                    FieldName::parse(&format!("key_{index}")).assured(
                        "key targets contain a fixed alphabet and at most one usize of digits",
                    ),
                ),
                value: expression.clone(),
            })
        })
        .collect::<RuntimeVmCompileResult<Vec<_>>>()?;
    let parsed = lower_route_construction(
        &RouteConstruction {
            assignments,
            ..RouteConstruction::default()
        },
        SemanticScopePolicy::read_write("input", "input"),
    )
    .change_context(RuntimeVmCompileError::InvalidKeyProjection {
        target: target.clone(),
    })?;
    let bindings = vec![VmCompileBinding::writable("input", input_schema.clone())];
    let signatures = runtime_udf_signatures(udfs);
    let key_types =
        infer_vm_set_expr_types_for_bindings_with_udfs(&parsed, bindings.clone(), signatures)
            .change_context(RuntimeVmCompileError::InferKeyProjection {
                target: target.clone(),
            })?;
    if key_types.len() != expressions.len() {
        return Err(Report::new(
            RuntimeVmCompileError::KeyProjectionFieldCountMismatch {
                target,
                expected: expressions.len(),
                actual: key_types.len(),
            },
        ));
    }
    let output_schema = StdArc::new(arrow_schema::Schema::new(
        key_types
            .into_iter()
            .map(|inferred| {
                arrow_schema::Field::new(inferred.field, inferred.data_type, inferred.nullable)
            })
            .collect::<Vec<_>>(),
    ));
    let part_errors = KeyPartErrors {
        target: target.clone(),
        sites: key_part_error_sites(&parsed, target.kind.error_operation(), 0)?,
    };
    let program = compile_vm_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        output_schema,
        VmSchemaSensitivity::default(),
        bindings,
        runtime_udf_compile_options(
            udfs,
            VmCompileOptions {
                settings: vm_settings,
                output_mode: VmOutputMode::ExplicitOnly,
                ..VmCompileOptions::default()
            },
        ),
    )
    .change_context(RuntimeVmCompileError::CompileKeyProjection { target })?;
    Ok(CompiledKeyProjection {
        program,
        part_errors,
    })
}

/// Compiles a named key that `target` constructs from records of `input_schema`. A correlator
/// side's written reads name its own scope and its inherited fields read `input`; both bind that
/// side's record.
pub(super) fn compile_named_key_projection(
    target: KeyProjectionTarget,
    key: &crate::registry::ProcessorKeyPlan,
    input_schema: &CompiledSchema,
    udfs: Option<&UdfExecutor>,
    settings: nervix_vm::VmSettings,
) -> RuntimeVmCompileResult<CompiledKeyProjection> {
    let key_input = target.kind.key_input();
    let schema = crate::runtime_schema::compile_schema(key.schema.as_ref());
    let parsed = nervix_vm::lower_processor_key(
        &key.declaration,
        key_input,
        &input_schema.arrow_schema(),
        &schema.arrow_schema(),
    )
    .change_context_lazy(|| RuntimeVmCompileError::InvalidKeyProjection {
        target: target.clone(),
    })?;
    let inherited_fields = parsed
        .inner
        .set
        .len()
        .checked_sub(key.declaration.assignments.len())
        .assured("a lowered key includes each written SET assignment after inheritance");
    let part_errors = KeyPartErrors {
        target: target.clone(),
        sites: key_part_error_sites(&parsed, target.kind.error_operation(), inherited_fields)?,
    };
    let mut bindings = vec![
        VmCompileBinding::readonly("input", input_schema.arrow_schema())
            .with_sensitivity(input_schema.vm_sensitivity()),
        VmCompileBinding::writeonly("output", schema.arrow_schema()),
    ];
    if let nervix_vm::KeyInput::Correlator(side) = key_input {
        bindings.push(
            VmCompileBinding::readonly(side.scope_name(), input_schema.arrow_schema())
                .with_sensitivity(input_schema.vm_sensitivity()),
        );
    }
    let program = compile_vm_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        schema.arrow_schema(),
        schema.vm_sensitivity(),
        bindings,
        runtime_udf_compile_options(
            udfs,
            VmCompileOptions {
                settings,
                output_mode: VmOutputMode::ExplicitOnly,
                ..VmCompileOptions::default()
            },
        ),
    )
    .change_context(RuntimeVmCompileError::CompileKeyProjection { target })?;
    Ok(CompiledKeyProjection {
        program,
        part_errors,
    })
}

const CONSTANT_OUTPUT_NAMESPACE: &str = "constant";

pub(super) fn lower_constant_expression_vm(
    expression: &nervix_models::Expression,
    target: DeclaredResult<'_>,
) -> RuntimeVmCompileResult<SpannedExpr> {
    lower_assignment_value(
        expression,
        SemanticScopePolicy::read_write("input", CONSTANT_OUTPUT_NAMESPACE),
        target,
    )
    .change_context(RuntimeVmCompileError::InvalidConstantExpression)
}

pub(super) async fn evaluate_constant_expression_vm(
    executor: &Executor,
    value: SpannedExpr,
    udfs: Option<&UdfExecutor>,
    execution_now: Timestamp,
    vm_settings: nervix_vm::VmSettings,
) -> RuntimeVmCompileResult<RuntimeValue> {
    const OUTPUT_FIELD: &str = "value";
    let parsed = Program::single_assignment(
        FieldRef {
            relay: CONSTANT_OUTPUT_NAMESPACE.to_owned(),
            field: OUTPUT_FIELD.to_owned(),
        },
        value,
    );
    let empty_schema = StdArc::new(arrow_schema::Schema::empty());
    let infer_bindings = vec![
        VmCompileBinding::readonly("input", empty_schema.clone()),
        VmCompileBinding::writeonly(CONSTANT_OUTPUT_NAMESPACE, empty_schema),
    ];
    let inferred = infer_vm_set_expr_types_for_bindings_with_udfs(
        &parsed,
        infer_bindings,
        runtime_udf_signatures(udfs),
    )
    .change_context(RuntimeVmCompileError::InferConstantExpression)?;
    let output_schema = StdArc::new(arrow_schema::Schema::new(
        inferred
            .into_iter()
            .map(|inferred| {
                arrow_schema::Field::new(inferred.field, inferred.data_type, inferred.nullable)
            })
            .collect::<Vec<_>>(),
    ));
    let bindings = vec![
        VmCompileBinding::readonly("input", StdArc::new(arrow_schema::Schema::empty())),
        VmCompileBinding::writeonly(CONSTANT_OUTPUT_NAMESPACE, output_schema.clone()),
    ];
    let compiled = Arc::new(
        compile_vm_program_with_options_for_bindings_with_sensitivity(
            &parsed,
            output_schema,
            VmSchemaSensitivity::default(),
            bindings,
            runtime_udf_compile_options(
                udfs,
                VmCompileOptions {
                    settings: vm_settings,
                    output_mode: VmOutputMode::ExplicitOnly,
                    ..VmCompileOptions::default()
                },
            ),
        )
        .change_context(RuntimeVmCompileError::CompileConstantExpression)?,
    );
    let input = VmTypedBatch::try_new_with_row_count(
        compiled.input_schema.clone(),
        compiled
            .input_schema
            .fields()
            .iter()
            .map(|field| VmTypedArray::uninitialized(field.data_type().clone(), 1))
            .collect(),
        1,
    )
    .change_context(RuntimeVmCompileError::BuildConstantInput)?;
    let result = execute_program_with_selection_in_context(
        executor,
        &compiled,
        &input,
        &VmExecutionContext {
            now: execution_now,
            injector: None,
        },
    )
    .await
    .change_context(RuntimeVmCompileError::ExecuteConstantExpression)?;
    if !result.selected_rows.is_single(0) {
        return Err(Report::new(
            RuntimeVmCompileError::ConstantExpressionRowCount,
        ));
    }
    let output_field = FieldName::parse(OUTPUT_FIELD)
        .assured("value is a language-defined constant output field name");
    vm_output_value(&result.batch, 0, OUTPUT_FIELD)
        .map_err(|reason| {
            Report::new(RuntimeVmCompileError::ReadConstantOutput {
                field: output_field,
            })
            .attach_printable(reason)
        })?
        .ok_or_else(|| Report::new(RuntimeVmCompileError::NullConstantExpression))
}

pub(super) fn compile_reorderer_program(
    processor: &ModelName,
    input_relays: &[RelayName],
    order_by: &[nervix_models::Expression],
    input_schema: StdArc<arrow_schema::Schema>,
    udfs: Option<&UdfExecutor>,
    vm_settings: nervix_vm::VmSettings,
) -> RuntimeVmCompileResult<CompiledReordererProgram> {
    if order_by.is_empty() {
        return Err(Report::new(RuntimeVmCompileError::MissingReordererOrder {
            processor: processor.clone(),
        }));
    }
    let compiled = compile_order_projection(
        processor,
        input_relays,
        order_by,
        input_schema,
        udfs,
        vm_settings,
    )?;
    Ok(CompiledReordererProgram {
        key_column_offset: 0,
        key_count: order_by.len(),
        program: Arc::new(compiled.program),
        part_errors: compiled.part_errors,
    })
}

/// Binds a lowered ingestor route, which reads the decoded message and the ingestor's metadata, to
/// this node's schemas, state, lookups and UDFs.
pub(super) fn bind_ingestor_filter_map_program(
    node: &ModelName,
    metadata: IngestorMetadataDeclaration,
    payload: nervix_models::IngestorPayloadDeclaration,
    allow_header_reads: bool,
    construction: &LoweredConstruction,
    schemas: RuntimeVmSchemaPair,
    context: RuntimeVmCompileContext<'_>,
) -> RuntimeVmCompileResult<CompiledProgramWithMaterializedInterest> {
    let failure = || RuntimeVmCompileError::CompileFilterMap { node: node.clone() };
    let parsed = construction.program();
    let error_sites = compiled_message_error_sites(
        parsed,
        &construction.set_operations(),
        Some(MessageErrorOperation::RouteWhere),
    )
    .change_context_lazy(failure)?;

    let mut bindings = vec![
        VmCompileBinding::readonly("input", schemas.input.clone())
            .with_sensitivity(schemas.input_sensitivity),
        VmCompileBinding::writable("output", schemas.output.clone())
            .with_sensitivity(schemas.output_sensitivity.clone()),
    ];
    let writable_namespaces = HashSet::from_iter(["input".to_string(), "output".to_string()]);
    if let Some(metadata_schema) = metadata.arrow_schema() {
        bindings.push(
            VmCompileBinding::readonly(INGEST_METADATA_NAMESPACE, StdArc::new(metadata_schema))
                // Ingest metadata is never sensitive, so a conversion error may show its value.
                .with_sensitivity(VmSchemaSensitivity::empty()),
        );
    }
    if let Some(binding) = ingestor_payload_binding(payload, parsed) {
        bindings.push(binding);
    }
    let (materialized_bindings, materialized_interest) = referenced_materialized_stream_bindings(
        parsed,
        &writable_namespaces,
        context.available_materialized_streams,
        context.current_parametrization,
    )
    .change_context_lazy(failure)?;
    bindings.extend(materialized_bindings);
    let (parsed, pending_lookup_calls) =
        rewrite_lookup_hash_map_program(parsed, context.available_lookups)
            .change_context_lazy(failure)?;
    let (lookup_hash_maps, lookup_binding) = compile_lookup_hash_map_calls(
        pending_lookup_calls,
        "output",
        &bindings,
        context.udfs,
        context.settings,
    )
    .change_context_lazy(failure)?;
    if let Some(lookup_binding) = lookup_binding {
        bindings.push(lookup_binding);
    }

    let compiled = compile_vm_program_with_options_for_bindings_with_sensitivity(
        &parsed,
        schemas.output,
        schemas.output_sensitivity.clone(),
        bindings,
        context.compile_options(VmCompileOptions {
            output_mode: VmOutputMode::ExplicitOnly,
            allow_header_reads,
            ..VmCompileOptions::default()
        }),
    )
    .change_context_lazy(failure)?;
    Ok(CompiledProgramWithMaterializedInterest {
        compiled: Arc::new(compiled),
        materialized_interest,
        output_namespace_input: OutputNamespaceInput::Uninitialized,
        lookup_hash_maps,
        error_sites,
    })
}

/// Required payload inputs are bound only when read, so an unread declaration needs no null column.
fn ingestor_payload_binding(
    payload: nervix_models::IngestorPayloadDeclaration,
    parsed: &nervix_vm::program::SpannedNode<nervix_vm::program::Program>,
) -> Option<VmCompileBinding> {
    let read = collect_program_field_refs(&parsed.inner)
        .into_iter()
        .filter_map(|(namespace, field)| (namespace == INGEST_PAYLOAD_NAMESPACE).then_some(field))
        .collect::<HashSet<_>>();
    let fields = payload
        .fields()
        .iter()
        .filter(|field| read.contains(field.name()))
        .map(|field| field.arrow_field())
        .collect::<Vec<_>>();
    (!fields.is_empty()).then(|| {
        VmCompileBinding::readonly(
            INGEST_PAYLOAD_NAMESPACE,
            StdArc::new(arrow_schema::Schema::new(fields)),
        )
    })
}

/// The schema surface a generator's set-only route compiles against: the output it constructs, that
/// output's sensitivity, the materialized source it reads, and the branch it preserves.
pub(super) struct GeneratorSetProgramSchemas {
    pub(super) output: RuntimeVmSchema,
    pub(super) source: RuntimeVmSchema,
    pub(super) branch: Option<RuntimeVmSchema>,
}

pub(super) fn compile_generator_set_program(
    generator: &GeneratorName,
    source_relay: &RelayName,
    route: &GeneratorRoutePlan,
    schemas: GeneratorSetProgramSchemas,
    udfs: Option<&UdfExecutor>,
    vm_settings: nervix_vm::VmSettings,
) -> RuntimeVmCompileResult<CompiledProgramWithMaterializedInterest> {
    let failure = || RuntimeVmCompileError::CompileGeneratorOutput {
        generator: generator.clone(),
        relay: route.relay.clone(),
    };
    let GeneratorSetProgramSchemas {
        output: output_schema,
        source: source_schema,
        branch: branch_schema,
    } = schemas;
    let parsed = &route.program;
    let error_sites = compiled_message_error_sites(
        parsed,
        &vec![MessageErrorOperation::Set; parsed.inner.set.len()],
        Some(MessageErrorOperation::RouteWhere),
    )
    .change_context_lazy(failure)?;
    let mut bindings = vec![
        VmCompileBinding::writable("output", output_schema.schema.clone())
            .with_sensitivity(output_schema.sensitivity.clone()),
        VmCompileBinding::readonly(format!("relay_state.{source_relay}"), source_schema.schema)
            .with_sensitivity(source_schema.sensitivity),
    ];
    if let Some(branch_schema) = branch_schema {
        bindings.push(
            VmCompileBinding::readonly("branch", branch_schema.schema)
                .with_sensitivity(branch_schema.sensitivity),
        );
    }
    let compiled = compile_vm_program_with_options_for_bindings_with_sensitivity(
        parsed,
        output_schema.schema,
        output_schema.sensitivity.clone(),
        bindings,
        runtime_udf_compile_options(
            udfs,
            VmCompileOptions {
                settings: vm_settings,
                output_mode: VmOutputMode::ExplicitOnly,
                ..VmCompileOptions::default()
            },
        ),
    )
    .change_context_lazy(failure)?;
    Ok(CompiledProgramWithMaterializedInterest {
        compiled: Arc::new(compiled),
        materialized_interest: MaterializedProgramInterest::default(),
        output_namespace_input: OutputNamespaceInput::Uninitialized,
        lookup_hash_maps: Vec::new(),
        error_sites,
    })
}

pub(super) fn relay_schema_for_routing(
    routing: &DomainRoutingSnapshot,
    domain: &DomainName,
    relay: &RelayName,
) -> Result<Arc<CompiledSchema>, Report<DomainRoutingError>> {
    routing.relay_schemas.get(relay).cloned().ok_or_else(|| {
        Report::new(DomainRoutingError::RelaySchemaNotInstantiated {
            domain: domain.clone(),
            relay: relay.clone(),
        })
    })
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use ahash::{HashMap, HashSet};
    use nervix_models::{CreateSchema, ModelName, ParseAsType, Timestamp};
    use nervix_primitives::sync::Arc;

    use super::*;
    use crate::runtime_schema::{RuntimeValue, compile_schema, test_runtime_row};

    fn program_with_filter(
        expression: Expr,
    ) -> nervix_vm::program::SpannedNode<nervix_vm::program::Program> {
        nervix_vm::program::SpannedNode {
            inner: nervix_vm::program::Program {
                filter: Some(nervix_vm::program::SpannedNode {
                    inner: expression,
                    span: (0..0).into(),
                }),
                set: Vec::new(),
                invoke: Vec::new(),
            },
            span: (0..0).into(),
        }
    }

    fn materialized_reference_program(
        relay: &RelayName,
        field: &str,
    ) -> nervix_vm::program::SpannedNode<nervix_vm::program::Program> {
        program_with_filter(Expr::FieldRef(nervix_vm::program::FieldRef {
            relay: format!("relay_state.{relay}"),
            field: field.to_string(),
        }))
    }

    #[test]
    fn message_error_metadata_mismatch_carries_both_counts() {
        let program = nervix_vm::program::SpannedNode {
            inner: nervix_vm::program::Program {
                filter: None,
                set: Vec::new(),
                invoke: Vec::new(),
            },
            span: (0..0).into(),
        };

        let error = compiled_message_error_sites(&program, &[MessageErrorOperation::Set], None)
            .expect_err("metadata and lowered assignments must have equal cardinality");

        let RuntimeVmCompileError::MessageErrorSetCountMismatch {
            operations,
            assignments,
        } = error.current_context()
        else {
            panic!("unexpected VM compile error: {error:#}");
        };
        assert_eq!((*operations, *assignments), (1, 0));
    }

    #[test]
    fn materialized_binding_errors_carry_relay_fields_and_branches() {
        let relay = named::<RelayName>("state");
        let value = named::<FieldName>("value");
        let expected_materialized_parametrization =
            test_named_parametrization("state_branch", &[("tenant", ParseAsType::String)]);
        let expected_current_parametrization =
            test_named_parametrization("input_branch", &[("tenant", ParseAsType::String)]);
        let schema = StdArc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            value.as_str(),
            ArrowDataType::Int64,
            false,
        )]));
        let mut available = HashMap::default();
        available.insert(
            relay.clone(),
            RuntimeMaterializedRelaySpec::new(
                schema.clone(),
                VmSchemaSensitivity::default(),
                expected_materialized_parametrization.clone(),
            ),
        );

        let program = materialized_reference_program(&relay, value.as_str());
        let error = referenced_materialized_stream_bindings(
            &program,
            &HashSet::default(),
            &available,
            &expected_current_parametrization,
        )
        .expect_err("different parametrizations must be rejected");
        let RuntimeVmCompileError::MaterializedParametrizationMismatch {
            relay: actual_relay,
            materialized_parametrization,
            current_parametrization,
        } = error.current_context()
        else {
            panic!("unexpected VM compile error: {error:#}");
        };
        assert_eq!(actual_relay, &relay);
        assert_eq!(
            materialized_parametrization,
            &expected_materialized_parametrization
        );
        assert_eq!(current_parametrization, &expected_current_parametrization);

        available.insert(
            relay.clone(),
            RuntimeMaterializedRelaySpec::new(
                schema,
                VmSchemaSensitivity::default(),
                ResolvedParametrization::unparametrized(),
            ),
        );
        let missing = "missing";
        let program = materialized_reference_program(&relay, missing);
        let error = referenced_materialized_stream_bindings(
            &program,
            &HashSet::default(),
            &available,
            &ResolvedParametrization::unparametrized(),
        )
        .expect_err("an unknown materialized field must be rejected");
        let RuntimeVmCompileError::MissingMaterializedField {
            relay: actual_relay,
            field,
        } = error.current_context()
        else {
            panic!("unexpected VM compile error: {error:#}");
        };
        assert_eq!(actual_relay, &relay);
        assert_eq!(field, missing);
    }

    #[test]
    fn key_projection_errors_carry_the_processor_kind_and_name() {
        let processor = named::<ModelName>("ordered_messages");
        let expressions = [expression("missing")];
        let input = test_schema(&[("value", nervix_models::ParseAsType::I64)]);
        let error = compile_order_projection(
            &processor,
            &[],
            &expressions,
            input.arrow_schema(),
            None,
            nervix_vm::VmSettings::default(),
        )
        .expect_err("the reorderer requires an input relay");
        let RuntimeVmCompileError::MissingKeyProjectionInput { target } = error.current_context()
        else {
            panic!("unexpected VM compile error: {error:#}");
        };
        assert_eq!(target.processor, processor);
        assert_eq!(
            error.to_string(),
            "reorderer 'ordered_messages' BY requires at least one input relay"
        );

        let processor = named::<ModelName>("unique_messages");
        let key = test_key_plan(
            "SET key_value = input.missing",
            &[OptionalTestField {
                name: "key_value",
                ty: nervix_models::ParseAsType::I64,
                optional: false,
            }],
        );
        let error = compile_named_key_projection(
            KeyProjectionTarget::new(KeyProjectionKind::Deduplicator, processor.clone()),
            &key,
            &input,
            None,
            nervix_vm::VmSettings::default(),
        )
        .expect_err("an unknown key field must be rejected");
        let RuntimeVmCompileError::InvalidKeyProjection { target } = error.current_context() else {
            panic!("unexpected VM compile error: {error:#}");
        };
        assert!(matches!(target.kind, KeyProjectionKind::Deduplicator));
        assert_eq!(target.processor, processor);
    }

    #[test]
    fn named_key_errors_report_the_written_assignment_index() {
        let input = test_schema(&[
            ("tenant", ParseAsType::String),
            ("amount", ParseAsType::I64),
            ("divisor", ParseAsType::I64),
        ]);
        let key = test_key_plan(
            "INHERIT tenant SET amount = input.amount, amount = (output.amount / input.divisor) + \
             1",
            &[
                OptionalTestField {
                    name: "tenant",
                    ty: ParseAsType::String,
                    optional: false,
                },
                OptionalTestField {
                    name: "amount",
                    ty: ParseAsType::I64,
                    optional: false,
                },
            ],
        );
        let compiled = compile_named_key_projection(
            KeyProjectionTarget::new(KeyProjectionKind::Deduplicator, named("deduplicated")),
            &key,
            &input,
            None,
            nervix_vm::VmSettings::default(),
        )
        .expect("the named key compiles");
        let sites = &compiled.part_errors.sites;
        assert_eq!(sites.len(), 2);
        let site = sites
            .values()
            .find(|site| site.operation_index == Some(1))
            .expect("the second written SET gets index one");
        assert_eq!(site.operation, MessageErrorOperation::Deduplicate);
        assert_eq!(
            site.fields
                .iter()
                .map(FieldPath::as_str)
                .collect::<Vec<_>>(),
            ["input.divisor", "output.amount"],
        );
    }

    #[test]
    fn missing_filter_metadata_and_reorderer_order_are_typed() {
        let program = program_with_filter(Expr::Literal(Literal::Bool(true)));
        let error = compiled_message_error_sites(&program, &[], None)
            .expect_err("a lowered filter must have operation metadata");
        assert!(matches!(
            error.current_context(),
            RuntimeVmCompileError::MissingMessageErrorFilterOperation
        ));

        let processor = named::<ModelName>("ordered_messages");
        let error = compile_reorderer_program(
            &processor,
            &[],
            &[],
            StdArc::new(arrow_schema::Schema::empty()),
            None,
            nervix_vm::VmSettings::default(),
        )
        .expect_err("a reorderer must declare at least one order expression");
        let RuntimeVmCompileError::MissingReordererOrder {
            processor: actual_processor,
        } = error.current_context()
        else {
            panic!("unexpected VM compile error: {error:#}");
        };
        assert_eq!(actual_processor, &processor);
    }

    #[test]
    fn filter_map_rejects_branch_namespace_without_branch_schema() {
        let schema = test_schema(&[("tenant", ParseAsType::String)]);
        let error = compile_processor_output_filter_map_program(
            &named("project_notifications"),
            &[named("notifications")],
            &named("projected_notifications"),
            &construction("INHERIT ALL WHERE branch.tenant = output.tenant"),
            RuntimeVmSchemaPair {
                input: schema.arrow_schema(),
                input_sensitivity: VmSchemaSensitivity::default(),
                output: schema.arrow_schema(),
                output_sensitivity: VmSchemaSensitivity::default(),
            },
            None,
            RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &HashMap::default(),
                available_lookups: &HashMap::default(),
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        )
        .expect_err("branch namespace must require a branch schema");
        let error = format!("{error:#}");

        assert!(
            error.contains("branch.tenant") || error.contains("namespace 'branch'"),
            "expected branch namespace error, got {error}"
        );
    }

    #[test]
    fn route_type_failures_keep_the_vm_report_at_each_runtime_binding() {
        let identifier = named::<ModelName>("invalid_mapping");
        let relay = named::<RelayName>("mapped");
        let schema = test_schema(&[("value", ParseAsType::I64)]).arrow_schema();
        let route = construction("SET value = \"text\"");
        let available_materialized_streams = HashMap::default();
        let available_lookups = HashMap::default();
        let parametrization = ResolvedParametrization::unparametrized();
        let context = || RuntimeVmCompileContext {
            settings: nervix_vm::VmSettings::default(),
            available_materialized_streams: &available_materialized_streams,
            available_lookups: &available_lookups,
            current_parametrization: &parametrization,
            udfs: None,
        };
        let schemas = || RuntimeVmSchemaPair {
            input: schema.clone(),
            input_sensitivity: VmSchemaSensitivity::default(),
            output: schema.clone(),
            output_sensitivity: VmSchemaSensitivity::default(),
        };
        let lowered = LoweredConstruction::transforming(&route, &schema, &schema)
            .expect("the invalid assignment still lowers as a route");

        let failures = [
            (
                "processor",
                compile_processor_output_filter_map_program(
                    &identifier,
                    &[named("source")],
                    &relay,
                    &route,
                    schemas(),
                    None,
                    context(),
                )
                .expect_err("a processor cannot assign STRING to an I64 output"),
            ),
            (
                "WASM processor",
                compile_wasm_output_filter_map_program(
                    &identifier,
                    &route,
                    schema.clone(),
                    VmSchemaSensitivity::default(),
                    context(),
                )
                .expect_err("a WASM route cannot assign STRING to an I64 output"),
            ),
            (
                "ingestor",
                bind_ingestor_filter_map_program(
                    &identifier,
                    IngestorMetadataDeclaration::NONE,
                    nervix_models::IngestorPayloadDeclaration::BYTES,
                    true,
                    &lowered,
                    schemas(),
                    context(),
                )
                .expect_err("an ingestor cannot assign STRING to an I64 output"),
            ),
        ];
        for (kind, error) in failures {
            let RuntimeVmCompileError::CompileFilterMap { node } = error.current_context() else {
                panic!("{kind} must name its FILTER-MAP compile failure: {error:#}");
            };
            assert_eq!(node, &identifier, "{kind}");
            let Some(compile_error) = error.downcast_ref::<nervix_vm::CompileError>() else {
                panic!("{kind} lost its VM compile report: {error:#}");
            };
            let rendered = format!("{error:#}");
            assert!(
                rendered.starts_with("FILTER-MAP compile failed for 'invalid_mapping': "),
                "{kind}: {rendered}"
            );
            assert!(
                rendered.contains(&compile_error.message),
                "{kind} lost the VM's safe message: {rendered}"
            );
        }
    }

    #[test]
    fn processor_key_expressions_reject_relay_qualified_fields() {
        assert!(nervix_plexus::parse_expression("incoming_notifications.sequence").is_err());
    }

    #[nervix_primitives::test]
    async fn ingestor_filter_map_accepts_missing_optional_input_fields() {
        let input_schema = Arc::new(compile_schema(&CreateSchema {
            labels: Default::default(),
            name: named("optional_logic"),
            fields: vec![
                nervix_models::SchemaField {
                    name: named("tenant"),
                    ty: ParseAsType::String,
                    optional: false,
                    sensitive: false,
                },
                nervix_models::SchemaField {
                    name: named("raw"),
                    ty: ParseAsType::String,
                    optional: true,
                    sensitive: false,
                },
            ],
        }));
        let output_schema = Arc::new(compile_schema(&CreateSchema {
            labels: Default::default(),
            name: named("optional_logic_output"),
            fields: vec![
                nervix_models::SchemaField {
                    name: named("tenant"),
                    ty: ParseAsType::String,
                    optional: false,
                    sensitive: false,
                },
                nervix_models::SchemaField {
                    name: named("normalized"),
                    ty: ParseAsType::String,
                    optional: true,
                    sensitive: false,
                },
            ],
        }));
        let program = bind_ingestor_route_for_test(
            &named::<ModelName>("logic_ingestor"),
            IngestorMetadataDeclaration::NONE,
            true,
            &construction("INHERIT tenant SET normalized = lower(input.raw)"),
            RuntimeVmSchemaPair {
                input: input_schema.arrow_schema(),
                input_sensitivity: VmSchemaSensitivity::default(),
                output: output_schema.arrow_schema(),
                output_sensitivity: VmSchemaSensitivity::default(),
            },
            RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &HashMap::default(),
                available_lookups: &HashMap::default(),
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        )
        .expect("filter-map must compile");

        let output = execute_filter_map_for_test(
            &program,
            test_runtime_row([(
                "tenant".to_string(),
                RuntimeValue::String("acme".to_string()),
            )]),
            None,
            None,
            Timestamp::from_unix_nanos(1),
        )
        .await
        .expect("filter-map must execute")
        .expect("record must not be filtered out");

        assert_eq!(
            row_value(&output, "tenant"),
            Some(RuntimeValue::String("acme".to_string()))
        );
        assert!(row_value(&output, "raw").is_none());
        assert!(row_value(&output, "normalized").is_none());
    }

    #[nervix_primitives::test]
    async fn finalized_output_filter_reads_constructed_output_values() {
        let output_schema =
            test_schema(&[("tenant", ParseAsType::String), ("total", ParseAsType::I64)]);
        let program = compile_finalized_output_filter_program(
            &named("aggregate_route"),
            Some(&expression("output.total >= 100 AND tenant = \"acme\"")),
            output_schema.arrow_schema(),
            VmSchemaSensitivity::default(),
            RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &HashMap::default(),
                available_lookups: &HashMap::default(),
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        )
        .expect("finalized output filter must compile")
        .expect("program must exist");

        let selected = test_runtime_row([
            (
                "tenant".to_string(),
                RuntimeValue::String("acme".to_string()),
            ),
            ("total".to_string(), RuntimeValue::I64(130)),
        ]);
        assert!(
            execute_filter_map_for_test(
                &program,
                selected,
                None,
                None,
                Timestamp::from_unix_nanos(1),
            )
            .await
            .expect("finalized output filter must execute")
            .is_some()
        );

        let rejected = test_runtime_row([
            (
                "tenant".to_string(),
                RuntimeValue::String("acme".to_string()),
            ),
            ("total".to_string(), RuntimeValue::I64(99)),
        ]);
        assert!(
            execute_filter_map_for_test(
                &program,
                rejected,
                None,
                None,
                Timestamp::from_unix_nanos(1),
            )
            .await
            .expect("finalized output filter must execute")
            .is_none()
        );

        let unavailable_input = compile_finalized_output_filter_program(
            &named("aggregate_route"),
            Some(&expression("input.total >= 100")),
            output_schema.arrow_schema(),
            VmSchemaSensitivity::default(),
            RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &HashMap::default(),
                available_lookups: &HashMap::default(),
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        )
        .expect_err("input must be unavailable after set-only output finalization");
        let rendered = format!("{unavailable_input:#}");
        assert!(
            rendered.contains("input is unavailable after set-only output finalization"),
            "unexpected finalized-output scope error: {rendered}"
        );
    }

    #[test]
    fn a_wasm_output_route_cannot_invoke_a_header_writer() {
        let schema = test_schema(&[("value", ParseAsType::I64)]);
        let available_materialized_streams = HashMap::default();
        let available_lookups = HashMap::default();
        let parametrization = ResolvedParametrization::unparametrized();
        let error = compile_wasm_output_filter_map_program(
            &named("enrich"),
            &construction("SET value = 1 INVOKE write_header('tenant', 'acme')"),
            schema.arrow_schema(),
            VmSchemaSensitivity::default(),
            RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &available_materialized_streams,
                available_lookups: &available_lookups,
                current_parametrization: &parametrization,
                udfs: None,
            },
        )
        .expect_err("a WASM output route has no header to write");
        assert!(matches!(
            error.current_context(),
            RuntimeVmCompileError::InvalidWasmOutputConstruction { node } if node.as_str() == "enrich"
        ));
        let rendered = format!("{error:#}");
        assert!(
            rendered.starts_with("WASM output construction for 'enrich' is invalid: "),
            "{rendered}"
        );
        assert!(
            rendered.contains("INVOKE is not valid for internal generated routes"),
            "the frontend's refusal must stay beneath the construction: {rendered}"
        );
    }

    #[test]
    fn a_route_that_sets_a_field_its_relay_lacks_is_an_invalid_construction() {
        let schema = test_schema(&[("value", ParseAsType::I64)]).arrow_schema();
        let available_materialized_streams = HashMap::default();
        let available_lookups = HashMap::default();
        let parametrization = ResolvedParametrization::unparametrized();

        let error = compile_processor_output_filter_map_program(
            &named("enrich"),
            &[named("source")],
            &named("mapped"),
            &construction("SET missing = 1"),
            RuntimeVmSchemaPair {
                input: schema.clone(),
                input_sensitivity: VmSchemaSensitivity::default(),
                output: schema,
                output_sensitivity: VmSchemaSensitivity::default(),
            },
            None,
            RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &available_materialized_streams,
                available_lookups: &available_lookups,
                current_parametrization: &parametrization,
                udfs: None,
            },
        )
        .expect_err("a route cannot set a field its relay does not have");

        assert!(matches!(
            error.current_context(),
            RuntimeVmCompileError::InvalidOutputConstruction { node } if node.as_str() == "enrich"
        ));
        let rendered = format!("{error:#}");
        assert!(
            rendered.starts_with("output construction for 'enrich' is invalid: "),
            "{rendered}"
        );
        assert!(
            rendered.contains("SET targets unknown output field 'missing'"),
            "the frontend's refusal must stay beneath the construction: {rendered}"
        );
    }
}
