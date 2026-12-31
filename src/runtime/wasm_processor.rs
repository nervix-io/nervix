//! Branch-local WASM processor execution.
//!
//! Layer: data plane.
//! - **Owns.** WASM invocation, guest output routing, branch-local timeout handling, and the
//!   lifecycle stage and diagnostic identity of every WASM processor failure.
//! - **Depends on.** Compiled WASM processors, Arrow batches and explicit execution contexts.
//! - **Must not know.** Plexus parsing, placement policy or external connector clients.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "WASM task installation and reset bind retained guest-state and callback owners"
    )
)]

use error_stack::{Report, ResultExt as _};
use nervix_wasm::WasmGuestReportExt as _;

use super::{state_replication::StateReplicationError, *};

/// Why a WASM processor module's `nervix_state_tables` declaration is refused before commit.
#[derive(Debug, thiserror::Error)]
pub(crate) enum WasmStateTableDeclarationError {
    #[error("the module declared {count} state tables, exceeding the limit of {limit}")]
    TooManyTables { count: usize, limit: usize },
    #[error("state table {index} has a name that is not a valid name")]
    TableName { index: usize },
    #[error("state table name 'header' is reserved for the built-in metadata table")]
    ReservedTableName,
    #[error("state table '{table}' is declared more than once")]
    RepeatedTable { table: FieldName },
    #[error("state table '{table}' declares no columns")]
    TableWithoutColumns { table: FieldName },
    #[error("state table '{table}' declares {count} columns, exceeding the limit of {limit}")]
    TooManyColumns {
        table: FieldName,
        count: usize,
        limit: usize,
    },
    #[error("state table '{table}' column {index} has a name that is not a valid name")]
    ColumnName { table: FieldName, index: usize },
    #[error("state table '{table}' declares column '{column}' more than once")]
    RepeatedColumn { table: FieldName, column: FieldName },
    #[error("state table '{table}' column '{column}' declares a type that names no Nervix type")]
    ColumnType { table: FieldName, column: FieldName },
    #[error("the node's data-path semaphore did not run state table validation")]
    Execution,
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    #[error("state table validation could not start its scheduler behind the data-path semaphore")]
    Scheduler,
    #[error("state table validation could not reserve scratch guest memory")]
    Admission,
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    #[error("state table validation was cancelled")]
    Cancelled,
}

/// Validates a module's `nervix_state_tables` declaration against Nervix's naming, uniqueness,
/// type and count bounds.
pub(crate) fn validate_wasm_state_tables_declaration(
    declaration: nervix_wasm::WasmStateTablesDeclaration,
) -> error_stack::Result<Vec<nervix_models::WasmStateTableSchema>, WasmStateTableDeclarationError> {
    if declaration.tables.len() > nervix_wasm::MAX_STATE_TABLES {
        return Err(Report::new(WasmStateTableDeclarationError::TooManyTables {
            count: declaration.tables.len(),
            limit: nervix_wasm::MAX_STATE_TABLES,
        }));
    }
    let mut tables = Vec::with_capacity(declaration.tables.len());
    let mut table_names = std::collections::BTreeSet::new();
    for (index, table) in declaration.tables.into_iter().enumerate() {
        let name = FieldName::parse(&table.schema.name)
            .change_context(WasmStateTableDeclarationError::TableName { index })?;
        if name
            .as_str()
            .eq_ignore_ascii_case(nervix_models::ProcessorStateSection::Header.name())
        {
            return Err(Report::new(
                WasmStateTableDeclarationError::ReservedTableName,
            ));
        }
        if !table_names.insert(name.clone()) {
            return Err(Report::new(WasmStateTableDeclarationError::RepeatedTable {
                table: name,
            }));
        }
        if table.schema.fields.is_empty() {
            return Err(Report::new(
                WasmStateTableDeclarationError::TableWithoutColumns { table: name },
            ));
        }
        if table.schema.fields.len() > nervix_wasm::MAX_STATE_TABLE_COLUMNS {
            return Err(Report::new(
                WasmStateTableDeclarationError::TooManyColumns {
                    table: name,
                    count: table.schema.fields.len(),
                    limit: nervix_wasm::MAX_STATE_TABLE_COLUMNS,
                },
            ));
        }
        let mut columns = Vec::with_capacity(table.schema.fields.len());
        let mut column_names = std::collections::BTreeSet::new();
        for (col_index, field) in table.schema.fields.iter().enumerate() {
            let column_name = FieldName::parse(&field.name).change_context(
                WasmStateTableDeclarationError::ColumnName {
                    table: name.clone(),
                    index: col_index,
                },
            )?;
            if !column_names.insert(column_name.clone()) {
                return Err(Report::new(
                    WasmStateTableDeclarationError::RepeatedColumn {
                        table: name,
                        column: column_name,
                    },
                ));
            }
            let ty = ParseAsType::try_from(&field.ty).change_context(
                WasmStateTableDeclarationError::ColumnType {
                    table: name.clone(),
                    column: column_name.clone(),
                },
            )?;
            columns.push(nervix_models::SchemaField {
                name: column_name,
                ty,
                optional: field.optional,
                sensitive: field.sensitive,
            });
        }
        tables.push(nervix_models::WasmStateTableSchema {
            name,
            columns,
            allows_delete: table.allows_delete,
            allows_update: table.allows_update,
        });
    }
    Ok(tables)
}

/// Every way a WASM processor's module, or one of its branches, fails.
///
/// A module failure belongs to the processor. Every later failure belongs to one branch
/// and names the lifecycle stage it happened at, because the stage decides what the failure says
/// about the saved state: only a guest's rejection of the state it was asked to restore classifies
/// those bytes, and every other failure leaves them as usable as they were.
#[derive(Debug, thiserror::Error)]
pub(crate) enum WasmInstanceError {
    #[error("resource store is not attached")]
    ResourceStoreDetached,
    #[error(
        "failed to resolve wasm processor '{}' resource '{}@{version}' file '{file}'",
        .processor.as_str(),
        .resource.as_str()
    )]
    ResolveFile {
        processor: ModelName,
        resource: ResourceName,
        version: u64,
        file: String,
    },
    #[error(
        "failed to read wasm processor '{}' resource '{}@{version}' file '{}'",
        .processor.as_str(),
        .resource.as_str(),
        .path.display()
    )]
    ReadModule {
        processor: ModelName,
        resource: ResourceName,
        version: u64,
        path: std::path::PathBuf,
    },
    #[error(
        "wasm processor '{}' {} failed (resource '{}' version {version} file '{file}')",
        .processor.as_str(),
        WasmLifecycleStage::ModuleCompilation,
        .resource.as_str()
    )]
    CompileModule {
        processor: ModelName,
        resource: ResourceName,
        version: u64,
        file: String,
    },
    #[error(
        "wasm processor '{}' {stage} failed ({module}{}{})",
        .module.processor.as_str(),
        WasmGuestExportDetail(*.export),
        WasmSavedStateRevisionDetail(*.revision)
    )]
    Lifecycle {
        module: WasmBranchModule,
        stage: WasmLifecycleStage,
        export: Option<&'static str>,
        revision: Option<u64>,
    },
    #[error("failed to encode the wasm input batch")]
    EncodeInput,
    #[error(
        "wasm input row count {rows} does not match ack count {acks} and metadata count {metadata}"
    )]
    InputRowCount {
        rows: usize,
        acks: usize,
        metadata: usize,
    },
    #[error("failed to concatenate the pending input batches")]
    ConcatenateInput,
    #[error("the processor has no output destinations")]
    NoOutputs,
    #[error("the processor has no input relays")]
    NoInputs,
    #[error("the branch is unavailable")]
    InstanceUnavailable,
}

/// The stage of a WASM processor branch's lifecycle at which a failure happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(crate) enum WasmLifecycleStage {
    /// Resolving, reading, or compiling the pinned module file.
    #[strum(to_string = "module compilation")]
    ModuleCompilation,
    /// A guest operation that failed without a verdict on saved state.
    #[strum(to_string = "{0}")]
    Guest(nervix_wasm::WasmGuestOperation),
    /// The guest could not decode the snapshot envelope of the saved state and rejected it.
    #[strum(to_string = "snapshot envelope decoding")]
    SnapshotEnvelopeDecoding,
    /// The guest decoded the saved snapshot and rejected the application state it carries.
    #[strum(to_string = "application state restoration")]
    ApplicationStateRestoration,
    /// The host could not decode or validate what the guest emitted.
    #[strum(to_string = "output emission")]
    OutputEmission,
    /// This node no longer holds the state's lifetime or its ownership, so it neither saves the
    /// guest's state nor restores a guest from it.
    #[strum(to_string = "state authority check")]
    AuthorityRejection,
}

impl WasmLifecycleStage {
    /// The guest's verdict on the saved state it was handed, when this stage is one.
    ///
    /// Only a verdict classifies saved bytes as unusable. Compiling the module, initializing the
    /// guest, an exhausted limit and the state's authority all leave the saved state exactly as
    /// usable as it was, so none of them answers here.
    pub(super) const fn saved_state_rejection(self) -> Option<WasmSavedStateRejection> {
        match self {
            Self::SnapshotEnvelopeDecoding => Some(WasmSavedStateRejection::SnapshotEnvelope),
            Self::ApplicationStateRestoration => Some(WasmSavedStateRejection::ApplicationState),
            Self::ModuleCompilation
            | Self::Guest(_)
            | Self::OutputEmission
            | Self::AuthorityRejection => None,
        }
    }

    /// The stage a failed guest operation belongs to. A verdict on saved state and output the host
    /// cannot decode are stages of their own; every other failure belongs to its operation.
    pub(super) fn of_guest_failure(failure: &Report<nervix_wasm::WasmGuestError>) -> Self {
        match failure.current_context().saved_state_rejection() {
            Some(nervix_wasm::SavedStateRejection::SnapshotEnvelope) => {
                return Self::SnapshotEnvelopeDecoding;
            }
            Some(nervix_wasm::SavedStateRejection::ApplicationState) => {
                return Self::ApplicationStateRestoration;
            }
            None => {}
        }
        if failure.is_invalid_emission() {
            return Self::OutputEmission;
        }
        Self::Guest(failure.current_context().operation())
    }
}

impl WasmInstanceError {
    /// The guest's verdict on the saved state this failure was restoring, when it gave one.
    pub(super) const fn saved_state_rejection(&self) -> Option<WasmSavedStateRejection> {
        match self {
            Self::Lifecycle { stage, .. } => stage.saved_state_rejection(),
            Self::ResourceStoreDetached
            | Self::ResolveFile { .. }
            | Self::ReadModule { .. }
            | Self::CompileModule { .. }
            | Self::EncodeInput
            | Self::InputRowCount { .. }
            | Self::ConcatenateInput
            | Self::NoOutputs
            | Self::NoInputs
            | Self::InstanceUnavailable => None,
        }
    }
}

/// One WASM processor branch and the pinned module file it runs, as a diagnostic names
/// them. The pinned resource version carries the owning domain, which the node reporting the
/// failure already renders beside it.
#[derive(Debug, Clone)]
pub(crate) struct WasmBranchModule {
    pub(super) processor: ModelName,
    pub(super) branch: Option<BranchKey>,
    /// The lifetime of the branch the guest serves, which every save it makes names.
    pub(super) lifetime: nervix_branches::BranchLifetime,
    pub(super) resource: ResourceId,
    pub(super) file: String,
}

impl WasmBranchModule {
    /// Reports a failed guest operation on this instance under the stage it belongs to. `revision`
    /// is the saved state revision the operation was restoring, when it was restoring one.
    pub(super) fn guest_failure(
        &self,
        failure: Report<nervix_wasm::WasmGuestError>,
        revision: Option<u64>,
    ) -> Report<WasmInstanceError> {
        let stage = WasmLifecycleStage::of_guest_failure(&failure);
        let export = failure.export();
        failure.change_context(WasmInstanceError::Lifecycle {
            module: self.clone(),
            stage,
            export,
            revision,
        })
    }

    /// Reports guest state this node no longer holds the lifetime or the ownership of, which it
    /// was asked to save or to restore a guest from.
    pub(super) fn authority_failure(
        &self,
        failure: Report<StateReplicationError>,
    ) -> Report<WasmInstanceError> {
        failure.change_context(WasmInstanceError::Lifecycle {
            module: self.clone(),
            stage: WasmLifecycleStage::AuthorityRejection,
            export: None,
            revision: None,
        })
    }

    /// Reports a failure of a state inspection's scratch render of this instance during
    /// `operation`, before or after the guest ran it. `revision` is the revision of the save the
    /// render restores, when it restores one.
    pub(super) fn render_failure<C: error_stack::Context>(
        &self,
        failure: Report<C>,
        operation: nervix_wasm::WasmGuestOperation,
        revision: Option<u64>,
    ) -> Report<WasmInstanceError> {
        failure.change_context(WasmInstanceError::Lifecycle {
            module: self.clone(),
            stage: WasmLifecycleStage::Guest(operation),
            export: operation.entry_export(),
            revision,
        })
    }

    /// The branch configuration every guest instance of this branch is initialized with, live or a
    /// state inspection's scratch instance. A guest refuses saved state taken under another
    /// configuration, so every instance takes it from here.
    pub(super) fn branch_init(
        &self,
        input_relay: &RelayName,
        input_schema: &CompiledSchema,
        output_schemas: &[(RelayName, Arc<CompiledSchema>)],
    ) -> WasmBranchInit {
        WasmBranchInit {
            domain_name: self.resource.domain.as_str().to_string(),
            domain_type: "runtime".to_string(),
            branch_key: self
                .branch
                .as_ref()
                .map(|key| key.as_str().as_bytes().to_vec()),
            input_schema: input_schema.wasm_processor_schema(input_relay.as_str().to_string()),
            output_schemas: output_schemas
                .iter()
                .map(|(relay, schema)| schema.wasm_processor_schema(relay.as_str().to_string()))
                .collect(),
        }
    }

    /// Reports output the guest emitted that failed validation.
    pub(super) fn emission_failure<C: error_stack::Context>(
        &self,
        failure: Report<C>,
    ) -> Report<WasmInstanceError> {
        failure.change_context(WasmInstanceError::Lifecycle {
            module: self.clone(),
            stage: WasmLifecycleStage::OutputEmission,
            export: Some("nervix_read_emit"),
            revision: None,
        })
    }
}

impl std::fmt::Display for WasmBranchModule {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{}, resource '{}' version {} file '{}'",
            BranchScope::from(&self.branch),
            self.resource.identifier.as_str(),
            self.resource.version,
            self.file
        )
    }
}

/// What ran a live guest since the host last asked it to flush, which tells whether the guest can
/// hold anything a flush would release. Only the guest knows what it really holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GuestRunsSinceFlush {
    /// Nothing ran it, so a flush would find what the last one left.
    None,
    /// Only timeouts did. The guest can have kept output back.
    Timeouts,
    /// It took input in, and can have kept those rows.
    Input,
}

/// A branch's live guest instance, together with the pinned module it was instantiated from.
#[derive(Debug)]
pub(super) struct WasmLiveInstance {
    pub(super) module: WasmBranchModule,
    pub(super) guest: nervix_wasm::BranchWasmGuest,
    /// What ran the guest since it was last asked to flush, or since it started.
    runs_since_flush: GuestRunsSinceFlush,
    /// The figures of the guest's execution unit, which a branch's guest counts in while it lives;
    /// none for a guest Nervix creates only to discard it. Declared after the guest, which takes
    /// its share back first.
    pub(super) _unit_guests: Option<StdArc<SharedGuestTally>>,
}

impl WasmLiveInstance {
    /// Counts this branch's guest in `unit_guests`, its execution unit's figures, for as long as
    /// the guest lives.
    pub(super) fn counted_in(mut self, unit_guests: StdArc<SharedGuestTally>) -> Self {
        self.guest.join_tally(StdArc::clone(unit_guests.value()));
        self._unit_guests = Some(unit_guests);
        self
    }

    /// The guest is about to take input in.
    fn takes_input(&mut self) {
        self.runs_since_flush = GuestRunsSinceFlush::Input;
    }

    /// A timeout the guest requested is about to run it.
    pub(super) fn runs_a_timeout(&mut self) {
        match self.runs_since_flush {
            GuestRunsSinceFlush::None => self.runs_since_flush = GuestRunsSinceFlush::Timeouts,
            GuestRunsSinceFlush::Timeouts | GuestRunsSinceFlush::Input => {}
        }
    }

    /// The host asks the guest to release what it holds.
    pub(super) fn is_asked_to_flush(&mut self) {
        self.runs_since_flush = GuestRunsSinceFlush::None;
    }

    /// Whether the guest took input in since it was last asked to flush.
    pub(super) fn took_input_since_its_flush(&self) -> bool {
        match self.runs_since_flush {
            GuestRunsSinceFlush::Input => true,
            GuestRunsSinceFlush::None | GuestRunsSinceFlush::Timeouts => false,
        }
    }

    /// Whether input or a timeout ran the guest since it was last asked to flush.
    pub(super) fn ran_since_its_flush(&self) -> bool {
        match self.runs_since_flush {
            GuestRunsSinceFlush::Timeouts | GuestRunsSinceFlush::Input => true,
            GuestRunsSinceFlush::None => false,
        }
    }
}

/// One WASM processor unit whose guests this node counts together.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct WasmGuestUnit {
    pub(super) domain: DomainName,
    pub(super) processor: ModelName,
    pub(super) unit: Unit,
}

/// What the live guests of one unit hold, kept while one of them lives.
pub(super) type SharedGuestTally =
    crate::runtime::shared_loads::Shared<WasmGuestUnit, StdArc<nervix_wasm::GuestMemoryTally>>;

impl Runtime {
    /// The figures of `unit`'s guests on this node, which a new guest of the unit joins.
    pub(super) async fn wasm_guest_tally(&self, unit: WasmGuestUnit) -> StdArc<SharedGuestTally> {
        match self.inner.wasm_guests.acquire(&unit).await {
            crate::runtime::shared_loads::Acquired::Loaded(tally) => tally,
            crate::runtime::shared_loads::Acquired::Load(loading) => {
                loading.complete(StdArc::new(nervix_wasm::GuestMemoryTally::default()))
            }
        }
    }
}

impl WasmCompiledBranchProcessor {
    /// The bytes a fresh guest of this module holds before its first call: its memory's initial
    /// pages and its table's initial slots.
    pub(super) fn initial_guest_bytes(&self) -> u64 {
        self.compiled.initial_guest_bytes()
    }

    /// Instantiates and initializes one branch guest of this module, hands it `saved` when the
    /// branch has saved state, and reports a failure under the lifecycle stage it happened at.
    ///
    /// The guest's memory is charged to `executor` for as long as the guest lives, so the
    /// instantiation, and every later call that grows the guest, waits until there is room.
    pub(super) async fn instantiate_branch(
        &self,
        executor: &Executor,
        module: WasmBranchModule,
        limits: nervix_models::WasmProcessorLimits,
        init: WasmBranchInit,
        execution_now: Timestamp,
        saved: Option<RestorableGuestState<'_>>,
    ) -> error_stack::Result<WasmLiveInstance, WasmInstanceError> {
        let mut restored_bytes = None;
        let mut restored_timeouts = nervix_wasm::WasmScheduledTimeouts::default();
        let mut restored_revision = None;
        if let Some(saved) = saved {
            restored_bytes = saved.bytes;
            restored_timeouts = saved.timeouts;
            restored_revision = Some(saved.revision);
        }
        let instantiation = self
            .compiled
            .instantiate_branch_restored(
                executor,
                limits,
                init,
                nervix_wasm::WasmExecutionContext::new(execution_now),
                restored_bytes,
                restored_timeouts,
            )
            .await;
        match instantiation {
            Ok(guest) => Ok(WasmLiveInstance {
                module,
                guest,
                runs_since_flush: GuestRunsSinceFlush::None,
                _unit_guests: None,
            }),
            Err(error) => Err(module.guest_failure(error, restored_revision)),
        }
    }
}

/// The guest export a lifecycle failure names, rendered as a trailing diagnostic detail.
struct WasmGuestExportDetail(Option<&'static str>);

impl std::fmt::Display for WasmGuestExportDetail {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(export) => write!(formatter, ", export '{export}'"),
            None => Ok(()),
        }
    }
}

/// The saved state revision a lifecycle failure involves, rendered as a trailing diagnostic
/// detail.
struct WasmSavedStateRevisionDetail(Option<u64>);

impl std::fmt::Display for WasmSavedStateRevisionDetail {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(revision) => write!(formatter, ", saved state revision {revision}"),
            None => Ok(()),
        }
    }
}

/// Offers the failure of a guest instance that could not be created to the processor's own error
/// arms, once for each message of `forwarded`, with the message as the arms' `input`.
async fn fail_messages_without_instance<C: error_stack::Context>(
    branch: &BranchRuntime,
    node_kind: ModelKind,
    processor: &ModelName,
    forwarded: RelayRecordBatch,
    error: &Report<C>,
    execution_now: Timestamp,
) {
    let messages = match forwarded.try_into_messages() {
        Ok(messages) => messages,
        Err(failure) => {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                failure.preserved.acks.iter(),
                &failure.error,
            );
            return;
        }
    };
    let reason = format!("{error:#}");
    for message in messages {
        nervix_primitives::task::consume_budget().await;
        branch
            .runtime
            .handle_structured_message_error(MessageErrorHandling {
                executor: &branch.executor,
                routing: branch.routing_snapshot.as_deref(),
                domain: &branch.domain,
                node_kind,
                node: processor,
                arms: Some(ErrorArmsSite::Node),
                message,
                error: RaisedMessageError {
                    reference: nervix_primitives::time::uuid_v7(),
                    class: MessageErrorClass::INTERNAL,
                    message: reason.clone(),
                    operation: MessageErrorOperation::Wasm,
                    operation_index: None,
                    fields: SortedSet::new(),
                    occurred_at: execution_now,
                    external_code: None,
                    retry_after: None,
                },
                partial_output: None,
                materialized_state: HashMap::default(),
                ingest_metadata: None,
                execution_now,
            })
            .await;
    }
}

pub(super) async fn flush_branch_wasm_processor(
    context: WasmFlushContext<'_>,
    compiled: &mut Option<WasmCompiledBranchProcessor>,
    instance: &mut Option<Box<WasmLiveInstance>>,
    ack_map: &mut WasmAckMap,
    next_ack_token: &mut u64,
    pending: &mut Vec<RelayRecordBatch>,
    state_reset: &mut WasmGuestStateResetFence,
) {
    let WasmFlushContext {
        branch,
        node_kind,
        processor,
        input_relays,
        output_routes,
        resource,
        resource_version,
        file,
        limits,
        rejected_state_policy,
        replicated_state,
        lifetime,
        result_roots,
        execution_now,
    } = context;
    if pending.is_empty() {
        return;
    }
    // A branch whose guest asked for a new state lifetime runs nothing more in the one it has.
    // Instantiating the guest again here would restore exactly the save the reset is replacing,
    // so the input waits for its source to redeliver it into the new lifetime.
    if let Some(refusal) = state_reset.refusal(processor) {
        refuse_fenced_wasm_branch_input(
            WasmGuestStateResetContext {
                branch,
                processor,
                replicated_state,
            },
            &refusal,
            std::mem::take(pending),
        );
        return;
    }
    let grouped_batches = std::mem::take(pending);
    let forwarded = match RelayRecordBatch::concat(grouped_batches.clone()) {
        Ok(forwarded) => forwarded,
        Err(error) => {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                grouped_batches.iter().flat_map(|batch| batch.acks.iter()),
                &error.change_context(WasmInstanceError::ConcatenateInput),
            );
            return;
        }
    };

    if output_routes.routes.is_empty() {
        branch.runtime.handle_internal_processor_error_for_acks(
            &branch.domain,
            node_kind,
            processor,
            forwarded.acks.iter(),
            &Report::new(WasmInstanceError::NoOutputs),
        );
        return;
    }
    let Some(primary_input_relay) = input_relays.first() else {
        branch.runtime.handle_internal_processor_error_for_acks(
            &branch.domain,
            node_kind,
            processor,
            forwarded.acks.iter(),
            &Report::new(WasmInstanceError::NoInputs),
        );
        return;
    };
    let input_schema = match branch.relay_schema(primary_input_relay) {
        Ok(schema) => schema,
        Err(error) => {
            branch.runtime.handle_internal_processor_error_for_acks(
                &branch.domain,
                node_kind,
                processor,
                forwarded.acks.iter(),
                &error,
            );
            return;
        }
    };
    let mut output_schemas = Vec::with_capacity(output_routes.routes.len());
    for output in &output_routes.routes {
        match branch.relay_schema(&output.relay) {
            Ok(schema) => output_schemas.push((output.relay.clone(), schema)),
            Err(error) => {
                branch.runtime.handle_internal_processor_error_for_acks(
                    &branch.domain,
                    node_kind,
                    processor,
                    forwarded.acks.iter(),
                    &error,
                );
                return;
            }
        }
    }

    let ensured = ensure_wasm_processor_instance(
        WasmInstanceContext {
            branch,
            processor,
            resource,
            resource_version,
            file,
            limits,
            rejected_state_policy,
            guest_input_relay: primary_input_relay,
            input_schema: &input_schema,
            output_schemas: &output_schemas,
            replicated_state,
            lifetime,
            execution_now,
        },
        compiled,
        instance,
    )
    .await;
    if let Err(error) = ensured {
        // No guest exists to take the batch, so each of its messages fails on its own and the
        // processor's own error arms handle it.
        fail_messages_without_instance(
            branch,
            node_kind,
            processor,
            forwarded,
            &error,
            execution_now,
        )
        .await;
        return;
    }
    if instance.is_none() {
        branch.runtime.handle_internal_processor_error_for_acks(
            &branch.domain,
            node_kind,
            processor,
            forwarded.acks.iter(),
            &Report::new(WasmInstanceError::InstanceUnavailable),
        );
        return;
    }

    let WasmInput {
        envelope,
        ack_map: input_ack_map,
        charge: input_charge,
    } = match wasm_envelope_from_relay_batch(
        &branch.executor,
        &branch.remote_ack_timing,
        &forwarded,
        next_ack_token,
    )
    .await
    {
        Ok(envelope) => envelope,
        Err(error) => {
            branch.runtime.handle_batch_failure_for_acks(
                &branch.domain,
                &NodeRef::new(node_kind, processor),
                forwarded.acks.iter(),
                MessageErrorClass::INTERNAL,
                &error,
            );
            return;
        }
    };
    ack_map.extend(input_ack_map);
    let live = instance
        .as_mut()
        .verified("the is_none check above returned unless this branch holds an instance");
    live.takes_input();
    let process_result = live
        .guest
        .process_envelope_in_context(
            &envelope,
            nervix_wasm::WasmExecutionContext::new(execution_now),
        )
        .await;
    // The guest has its own copy of the input now. The host's copy and its reservation end here,
    // before the outputs wait for room to become the routes' batches, so that wait holds nothing
    // of the input.
    drop(envelope);
    drop(input_charge);
    // The request belongs to the callback that made it, whether or not the callback then failed,
    // so it is taken before the result decides anything.
    let requested_lifetime = live.guest.take_requested_state_reset();
    if requested_lifetime.is_reset_requested() {
        request_wasm_guest_state_reset(
            WasmGuestStateResetContext {
                branch,
                processor,
                replicated_state,
            },
            process_result,
            instance,
            ack_map,
            state_reset,
        );
        return;
    }
    WasmCallbackCompletion {
        branch,
        node_kind,
        processor,
        output_routes,
        input_schema: &input_schema,
        output_schemas: &output_schemas,
        replicated_state,
        callback: WasmCallbackOutput::Process,
        result_roots,
        origin: forwarded.acks.origin(),
        execution_now,
    }
    .complete(process_result, instance, ack_map)
    .await;
}

pub(super) struct WasmInstanceContext<'a> {
    pub(super) branch: &'a BranchRuntime,
    pub(super) processor: &'a ModelName,
    pub(super) resource: &'a ResourceName,
    pub(super) resource_version: u64,
    pub(super) file: &'a str,
    pub(super) limits: nervix_models::WasmProcessorLimits,
    pub(super) rejected_state_policy: WasmRejectedStatePolicy,
    pub(super) guest_input_relay: &'a RelayName,
    pub(super) input_schema: &'a Arc<CompiledSchema>,
    pub(super) output_schemas: &'a [(RelayName, Arc<CompiledSchema>)],
    pub(super) replicated_state: &'a ReplicatedWasmProcessorState,
    pub(super) lifetime: nervix_branches::BranchLifetime,
    pub(super) execution_now: Timestamp,
}

/// The module file a WASM processor pins: one file of one uploaded resource version.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct WasmModuleFile {
    resource: ResourceId,
    file: String,
}

impl Runtime {
    /// The compiled guest module of the resource version a WASM processor pins. The version is
    /// part of the processor's model, so compiling never consults the resource catalog.
    ///
    /// The cluster assigns every version number of a resource once, so the bytes a pinned version
    /// names never change. A node therefore compiles each module file once and keeps the module
    /// while the schedule assigns a processor that pins it to the node: validating the domain,
    /// starting the processor, preparing an ownership handoff and restoring guests during forced
    /// recovery all reuse it instead of waiting for a compilation the node already made.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs or retires the exact retained task or branch \
                      lifetime"
        )
    )]
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "typed name conversion and external Arrow access own their data effects"
        )
    )]
    pub(super) async fn compile_wasm_processor_module(
        &self,
        domain: &DomainName,
        processor: impl Into<ModelName>,
        resource: &ResourceName,
        resource_version: u64,
        file: &str,
    ) -> error_stack::Result<WasmCompiledBranchProcessor, WasmInstanceError> {
        let processor = processor.into();
        let id = ResourceId::new(domain.clone(), resource.clone(), resource_version);
        let module_file = WasmModuleFile {
            resource: id.clone(),
            file: file.to_string(),
        };
        if let Some(kept) = self.inner.compiled_wasm_modules.get(&module_file) {
            return Ok(kept.clone());
        }
        let Some(resource_store) = self.inner.resource_store.load_full() else {
            return Err(Report::new(WasmInstanceError::ResourceStoreDetached));
        };
        let module = resource_store
            .resolve_content_file(&id, file)
            .change_context_lazy(|| WasmInstanceError::ResolveFile {
                processor: processor.clone(),
                resource: resource.clone(),
                version: resource_version,
                file: file.to_string(),
            })?;
        let path = module.path().to_path_buf();
        let read_failure = || WasmInstanceError::ReadModule {
            processor: processor.clone(),
            resource: resource.clone(),
            version: resource_version,
            path: path.clone(),
        };
        // The executor's blocking call, not Tokio's file API, so that a simulated node finishes
        // the read in the step that awaits it.
        let executor = self.executor();
        let wasm = executor
            .run_blocking(
                executor.charge_nothing(nervix_execution::DataKind::Quiesce),
                move |_charge, _cancellation| module.read_all(),
            )
            .await
            .change_context_lazy(read_failure)?
            .change_context_lazy(read_failure)?;
        let compiled = self
            .inner
            .wasm_runtime
            .compile_processor(self.executor(), &wasm)
            .await
            .change_context_lazy(|| WasmInstanceError::CompileModule {
                processor: processor.clone(),
                resource: resource.clone(),
                version: resource_version,
                file: file.to_string(),
            })?;
        let compiled = WasmCompiledBranchProcessor {
            compiled: Arc::new(compiled),
        };
        self.inner
            .compiled_wasm_modules
            .insert(module_file, compiled.clone());
        Ok(compiled)
    }

    /// Compiles the pinned WASM module and validates its `nervix_state_tables` declaration on a
    /// freshly instantiated scratch instance before a statement referencing the module commits.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "pre-commit validation compiles the module and reads its fixed table schema"
        )
    )]
    pub(crate) async fn prepare_wasm_module_and_state_tables(
        &self,
        plan: &WasmModulePlan,
        limits: nervix_models::WasmProcessorLimits,
    ) -> error_stack::Result<Vec<nervix_models::WasmStateTableSchema>, WasmInstanceError> {
        let compiled = self
            .compile_wasm_processor_module(
                &plan.resource.domain,
                &plan.processor,
                &plan.resource.identifier,
                plan.resource.version,
                &plan.file,
            )
            .await?;
        let module = WasmBranchModule {
            processor: plan.processor.clone(),
            branch: None,
            lifetime: nervix_branches::BranchLifetime::new(None),
            resource: plan.resource.clone(),
            file: plan.file.clone(),
        };
        let executor = self.inspection_executor();
        let mut share = compiled.compiled.initial_guest_bytes().max(1);
        let declaration = loop {
            nervix_primitives::task::consume_budget().await;
            let allowance = executor
                .reserve_allowance(nervix_execution::MemoryClass::StateRead, share)
                .await
                .change_context(WasmStateTableDeclarationError::Admission)
                .map_err(|error| {
                    module.render_failure(
                        error,
                        nervix_wasm::WasmGuestOperation::StateTablesDeclaration,
                        None,
                    )
                })?;
            let reservation = allowance
                .reserve(nervix_execution::MemoryClass::StateRead, 1)
                .await
                .change_context(WasmStateTableDeclarationError::Admission)
                .map_err(|error| {
                    module.render_failure(
                        error,
                        nervix_wasm::WasmGuestOperation::StateTablesDeclaration,
                        None,
                    )
                })?;
            #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
            let result = {
                let compiled_for_job = compiled.compiled.clone();
                let allowance_for_job = allowance.clone();
                let module_for_job = module.clone();
                allowance
                    .run_behind(
                        nervix_execution::CpuSemaphore::DataPath,
                        reservation,
                        move |_reservation, cancellation| {
                            if cancellation.is_cancelled() {
                                return Err(module_for_job.render_failure(
                                    Report::new(WasmStateTableDeclarationError::Cancelled),
                                    nervix_wasm::WasmGuestOperation::StateTablesDeclaration,
                                    None,
                                ));
                            }
                            let scheduler =
                                nervix_primitives::runtime::Builder::new_current_thread()
                                    .enable_time()
                                    .build()
                                    .map_err(|error| {
                                        module_for_job.render_failure(
                                            Report::new(error).change_context(
                                                WasmStateTableDeclarationError::Scheduler,
                                            ),
                                            nervix_wasm::WasmGuestOperation::StateTablesDeclaration,
                                            None,
                                        )
                                    })?;
                            let context = nervix_wasm::WasmExecutionContext::new(
                                nervix_models::Timestamp::from_unix_nanos(0),
                            );
                            scheduler
                                .block_on(compiled_for_job.declare_state_tables(
                                    &allowance_for_job,
                                    limits,
                                    context,
                                ))
                                .map_err(|error| module_for_job.guest_failure(error, None))
                        },
                    )
                    .await
            };
            #[cfg(any(feature = "shuttle", feature = "turmoil"))]
            let result: Result<
                Result<nervix_wasm::WasmStateTablesDeclaration, Report<WasmInstanceError>>,
                Report<nervix_execution::ExecutionError>,
            > = {
                let _held_reservation = reservation;
                let context = nervix_wasm::WasmExecutionContext::new(
                    nervix_models::Timestamp::from_unix_nanos(0),
                );
                Ok(compiled
                    .compiled
                    .declare_state_tables(&allowance, limits, context)
                    .await
                    .map_err(|error| module.guest_failure(error, None)))
            };
            if let Some(needed) =
                allowance.allowance_shortfall(nervix_execution::MemoryClass::StateRead)
            {
                share = needed;
                continue;
            }
            let declared = result
                .change_context(WasmStateTableDeclarationError::Execution)
                .map_err(|error| {
                    module.render_failure(
                        error,
                        nervix_wasm::WasmGuestOperation::StateTablesDeclaration,
                        None,
                    )
                })?;
            break declared?;
        };
        validate_wasm_state_tables_declaration(declaration).map_err(|error| {
            module.render_failure(
                error,
                nervix_wasm::WasmGuestOperation::StateTablesDeclaration,
                None,
            )
        })
    }

    /// Compile the module a candidate WASM processor binds, before the batch that would activate
    /// it is published.
    ///
    /// A binding a node cannot compile is the one WASM failure that a whole batch has to be
    /// rejected for: activating it replaces the processor and starts a new guest-state lifetime,
    /// so a batch discovered to be unusable after publication has already invalidated the saved
    /// state of the binding it replaced. Compiling first keeps the previous model and its guest
    /// state the current ones, and the module this check compiles is the one activation installs.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "one resource binding prepares the retained module before guest execution"
        )
    )]
    pub(crate) async fn prepare_wasm_module(
        &self,
        plan: &WasmModulePlan,
    ) -> error_stack::Result<(), WasmInstanceError> {
        self.compile_wasm_processor_module(
            &plan.resource.domain,
            &plan.processor,
            &plan.resource.identifier,
            plan.resource.version,
            &plan.file,
        )
        .await?;
        Ok(())
    }

    /// Keep the compiled modules of the WASM processors the revision assigns to `local_node_id`, as
    /// their owner or as a replica that may have to restore their guests, and drop every other
    /// module this node compiled, such as those it only compiled to validate a domain.
    pub(super) fn retain_assigned_wasm_modules(
        &self,
        local_node_id: &ClusterNodeName,
        revision_plan: &PlannedClusterRevision,
    ) {
        let mut assigned = HashSet::default();
        for change in revision_plan.domains.values() {
            for wasm in change.revision.resources.wasm.values() {
                if wasm.assignment.is_assigned_to(local_node_id) {
                    assigned.insert(WasmModuleFile {
                        resource: wasm.module.resource.clone(),
                        file: wasm.module.file.clone(),
                    });
                }
            }
        }
        self.inner
            .compiled_wasm_modules
            .retain(|module_file, _| assigned.contains(module_file));
    }
}

/// Makes sure the branch has a guest instance, from the compiled module of the resource version the
/// processor pins.
pub(super) async fn ensure_wasm_processor_instance(
    context: WasmInstanceContext<'_>,
    compiled: &mut Option<WasmCompiledBranchProcessor>,
    instance: &mut Option<Box<WasmLiveInstance>>,
) -> error_stack::Result<(), WasmInstanceError> {
    let WasmInstanceContext {
        branch,
        processor,
        resource,
        resource_version,
        file,
        limits,
        rejected_state_policy,
        guest_input_relay,
        input_schema,
        output_schemas,
        replicated_state,
        lifetime,
        execution_now,
    } = context;
    let compiled_module = match compiled.as_ref() {
        Some(compiled_module) => compiled_module.clone(),
        None => {
            let prepared = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "the admitted module-preparation job installs one resource binding before guest \
                 callbacks",
                branch.runtime.compile_wasm_processor_module(
                    &branch.domain,
                    processor,
                    resource,
                    resource_version,
                    file,
                )
            )
            .await?;
            *compiled = Some(prepared.clone());
            *instance = None;
            prepared
        }
    };

    if instance.is_none() {
        let module = WasmBranchModule {
            processor: processor.clone(),
            branch: branch.key.clone(),
            lifetime,
            resource: ResourceId::new(branch.domain.clone(), resource.clone(), resource_version),
            file: file.to_string(),
        };
        let init = module.branch_init(guest_input_relay, input_schema, output_schemas);
        let saved = match replicated_state.newest_save() {
            Ok(saved) => saved,
            Err(error) => return Err(module.authority_failure(error)),
        };
        // A guest continues only from a save its own branch lifetime made. A save of an ended
        // lifetime, which a copy kept after its branch was removed, or of a later one, is not this
        // branch's, so the guest starts empty and its first save replaces it.
        let restorable = match &saved {
            Some(saved) => saved.restorable(lifetime.opening(saved.lifetime())),
            None => None,
        };
        let unit_guests = branch
            .runtime
            .wasm_guest_tally(WasmGuestUnit {
                domain: branch.domain.clone(),
                processor: processor.clone(),
                unit: replicated_state.placement().unit,
            })
            .await;
        let instantiation = compiled_module
            .instantiate_branch(
                &branch.executor,
                module,
                limits,
                init,
                execution_now,
                restorable,
            )
            .await;
        let live = match instantiation {
            Ok(live) => live.counted_in(unit_guests),
            Err(failure) => {
                let rejection = failure.current_context().saved_state_rejection();
                if let Some(rejection) = rejection
                    && rejected_state_policy == WasmRejectedStatePolicy::Reset
                {
                    branch
                        .runtime
                        .raise_wasm_state_recovery(replicated_state, lifetime, rejection);
                }
                return Err(failure);
            }
        };
        *instance = Some(Box::new(live));
    }
    Ok(())
}

/// A guest's input built from one relay batch: the envelope a guest call reads, what each of its
/// acknowledgement tokens stands for, and the charge for the envelope's encoded batch, which the
/// caller keeps until the guest call that reads it ends.
pub(super) struct WasmInput {
    pub(super) envelope: WasmEnvelope,
    pub(super) ack_map: WasmAckMap,
    pub(super) charge: nervix_execution::Reservation,
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "typed name conversion and external Arrow access own their data effects"
    )
)]
pub(super) async fn wasm_envelope_from_relay_batch(
    executor: &Executor,
    ack_timing: &SharedRemoteAckTiming,
    batch: &RelayRecordBatch,
    next_ack_token: &mut u64,
) -> error_stack::Result<WasmInput, WasmInstanceError> {
    // The guest's input is accepted work the node finishes: its encoding reserves as such, and
    // the encoded bytes become the envelope's own, still under that charge, rather than a copy no
    // charge covers.
    let encoded = ack_timing
        .keep_alive_while_pending(
            batch,
            batch
                .batch
                .encode_arrow_ipc_as(executor, nervix_execution::DataKind::Completion),
        )
        .await
        .change_context(WasmInstanceError::EncodeInput)?;
    let (arrow_ipc_batch, charge) = encoded
        .try_into_parts()
        .assured("a body encoded just above is the one handle on its whole allocation");
    let row_count = batch.batch.batch().num_rows();
    if row_count != batch.acks.len() || row_count != batch.metadata.len() {
        return Err(Report::new(WasmInstanceError::InputRowCount {
            rows: row_count,
            acks: batch.acks.len(),
            metadata: batch.metadata.len(),
        }));
    }
    let mut rows = Vec::with_capacity(batch.acks.len());
    let mut ack_map = HashMap::with_capacity(batch.acks.len());
    let input_batch = Arc::new(batch.batch.clone());
    // The guest decides each input by itself and at its own time, so each one is counted in its
    // branch for as long as the guest holds it.
    let input_acks = batch.acks.clone().into_rows();
    for (input_row, (metadata, acks)) in batch.metadata.rows().zip(input_acks).enumerate() {
        let token = *next_ack_token;
        *next_ack_token = next_ack_token
            .checked_add(1)
            .assured("a branch cannot issue 2^64 ACK tokens");
        rows.push(WasmOutputRow {
            tokens: vec![WasmAckToken(token)],
            source_token: Some(WasmAckToken(token)),
        });
        ack_map.insert(
            token,
            WasmAckContext {
                acks,
                metadata,
                input_batch: Arc::clone(&input_batch),
                input_row,
            },
        );
    }
    Ok(WasmInput {
        envelope: WasmEnvelope::input(
            arrow_ipc_batch,
            WasmAckSidecar {
                rows,
                acked: Vec::new(),
                nacked: Vec::new(),
                message_errors: Vec::new(),
            },
        ),
        ack_map,
        charge,
    })
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use arrow_array::{Array, Int32Array};
    use nervix_models::{ParseAsType, WasmStateGeneration};
    use nervix_primitives::sync::{Arc, StdArc};
    use nervix_wasm::{WasmAckToken, WasmEnvelope, WasmOutputColumnRef};
    use nonzero_ext::nonzero;
    use ordered_float::OrderedFloat;

    use super::*;
    use crate::runtime_schema::{RuntimeValue, test_runtime_row};

    fn tenant_branch(tenant: &str) -> Option<BranchKey> {
        let key = BranchKey::from_fields([(
            FieldName::parse("tenant").expect("valid identifier"),
            RuntimeValue::String(tenant.to_string()),
        )])
        .expect("test branch key must be non-empty");
        Some(key)
    }

    fn sessionizer_module(branch: Option<BranchKey>) -> WasmBranchModule {
        WasmBranchModule {
            processor: ModelName::parse("sessionizer").expect("valid identifier"),
            lifetime: nervix_branches::BranchLifetime::new(branch.as_ref().map(|_| 1)),
            branch,
            resource: ResourceId::new(
                DomainName::parse("events").expect("valid domain"),
                ResourceName::parse("sessionizer").expect("valid identifier"),
                3,
            ),
            file: "sessionizer.wasm".to_string(),
        }
    }

    #[test]
    fn a_rejected_saved_state_is_a_stage_of_its_own() {
        let envelope =
            Report::new(nervix_wasm::WasmGuestError::SnapshotEnvelopeRejected { reason: None });
        let application =
            Report::new(nervix_wasm::WasmGuestError::ApplicationStateRejected { reason: None });

        assert_eq!(
            WasmLifecycleStage::of_guest_failure(&envelope),
            WasmLifecycleStage::SnapshotEnvelopeDecoding
        );
        assert_eq!(
            WasmLifecycleStage::of_guest_failure(&application),
            WasmLifecycleStage::ApplicationStateRestoration
        );
    }

    #[test]
    fn a_failed_restore_without_a_verdict_stays_with_its_operation() {
        let exhausted = Report::new(nervix_wasm::WasmGuestCallError::FuelExhausted {
            limit: nonzero!(1_000u64),
            export: Some("nervix_load_state"),
        })
        .change_context(nervix_wasm::WasmGuestError::Failed {
            operation: nervix_wasm::WasmGuestOperation::StateRestore,
        });
        let refused_init = Report::new(nervix_wasm::WasmGuestCallError::GlobalError {
            reason: "unsupported schema".to_string(),
        })
        .change_context(nervix_wasm::WasmGuestError::Failed {
            operation: nervix_wasm::WasmGuestOperation::Initialization,
        });

        assert_eq!(
            WasmLifecycleStage::of_guest_failure(&exhausted),
            WasmLifecycleStage::Guest(nervix_wasm::WasmGuestOperation::StateRestore)
        );
        assert_eq!(
            WasmLifecycleStage::of_guest_failure(&refused_init),
            WasmLifecycleStage::Guest(nervix_wasm::WasmGuestOperation::Initialization)
        );
    }

    #[test]
    fn output_the_host_cannot_decode_is_an_emission_failure() {
        let decode_failure =
            WasmEnvelope::decode(&[0xa0]).expect_err("a single byte is not an envelope");
        let emission = decode_failure
            .change_context(nervix_wasm::WasmGuestCallError::InvalidEmission)
            .change_context(nervix_wasm::WasmGuestError::Failed {
                operation: nervix_wasm::WasmGuestOperation::BatchProcessing,
            });

        assert_eq!(
            WasmLifecycleStage::of_guest_failure(&emission),
            WasmLifecycleStage::OutputEmission
        );
        assert_eq!(emission.export(), Some("nervix_read_emit"));
    }

    #[test]
    fn a_guest_state_this_node_no_longer_holds_is_refused_by_its_authority() {
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: DomainName::parse("events").expect("valid domain"),
            state: RuntimeState::WasmProcessor {
                schema: SchemaFingerprint::from_digest([7; 32]),
                generation: WasmStateGeneration::FIRST,
            },
            kind: ModelKind::WasmProcessor,
            identifier: ModelName::parse("sessionizer").expect("valid identifier"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: tenant_branch("alpha"),
        };
        let superseded = Report::new(StateReplicationError::Superseded { placement });

        let failure = sessionizer_module(tenant_branch("alpha")).authority_failure(superseded);

        let WasmInstanceError::Lifecycle {
            stage, revision, ..
        } = failure.current_context()
        else {
            panic!("an authority failure is a lifecycle failure: {failure:#}");
        };
        assert_eq!(*stage, WasmLifecycleStage::AuthorityRejection);
        assert_eq!(*revision, None);
        assert_eq!(failure.current_context().saved_state_rejection(), None);
        assert!(
            format!("{failure:#}")
                .starts_with("wasm processor 'sessionizer' state authority check failed (branch "),
            "{failure:#}"
        );
    }

    #[test]
    fn a_rejected_saved_state_diagnostic_names_the_branch_module_export_and_revision() {
        let rejection = Report::new(nervix_wasm::WasmGuestError::ApplicationStateRejected {
            reason: Some("counters header is truncated".to_string()),
        });

        let failure = sessionizer_module(tenant_branch("alpha")).guest_failure(rejection, Some(12));

        assert_eq!(
            format!("{failure:#}"),
            "wasm processor 'sessionizer' application state restoration failed (branch \
             40238306d5ebf339fe640ae723e4705c5bb1743e39d0ec207ed8de19fead54b1, resource \
             'sessionizer' version 3 file 'sessionizer.wasm', export 'nervix_load_state', saved \
             state revision 12): wasm guest rejected the application state in its saved snapshot: \
             counters header is truncated"
        );
    }

    #[test]
    fn an_unparametrized_guest_failure_diagnostic_renders_every_cause_once() {
        let exhausted = Report::new(nervix_wasm::WasmGuestCallError::FuelExhausted {
            limit: nonzero!(1_000u64),
            export: Some("nervix_process_batch"),
        })
        .change_context(nervix_wasm::WasmGuestError::Failed {
            operation: nervix_wasm::WasmGuestOperation::BatchProcessing,
        });

        let failure = sessionizer_module(None).guest_failure(exhausted, None);

        assert_eq!(
            format!("{failure:#}"),
            "wasm processor 'sessionizer' batch processing failed (unparametrized, resource \
             'sessionizer' version 3 file 'sessionizer.wasm', export 'nervix_process_batch'): \
             wasm guest batch processing failed: wasm guest exhausted MAX FUEL 1000"
        );
    }

    #[nervix_primitives::test]
    async fn wasm_input_envelope_retains_one_shared_source_batch_and_source_tokens() {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (envelope, ack_map) = wasm_input_for_values(&schema, &[10, 20, 30]).await;
        let WasmEnvelope::Input {
            arrow_ipc_batch,
            acks,
        } = envelope
        else {
            panic!("host must construct an input envelope");
        };

        assert!(!arrow_ipc_batch.is_empty());
        assert_eq!(acks.rows.len(), 3);
        for (row, expected_token) in acks.rows.iter().zip(1_u64..) {
            assert_eq!(row.tokens, vec![WasmAckToken(expected_token)]);
            assert_eq!(row.source_token, Some(WasmAckToken(expected_token)));
        }
        let first = ack_map.get(&1).expect("first token must exist");
        for (input_row, token) in (1_u64..=3).enumerate() {
            let context = ack_map.get(&token).expect("token context must exist");
            assert!(Arc::ptr_eq(&first.input_batch, &context.input_batch));
            assert_eq!(context.input_row, input_row);
        }
    }

    #[nervix_primitives::test]
    async fn wasm_identity_input_reference_reuses_exact_source_array() {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (input, ack_map) = wasm_input_for_values(&schema, &[10, 20, 30]).await;
        let source = ack_map[&1].input_batch.batch().column(0).clone();
        let outputs = validate_wasm_test_outputs(
            &schema,
            &schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                wasm_input_acks(&input).rows.clone(),
            )],
        )
        .expect("identity reference must materialize");

        assert!(StdArc::ptr_eq(&source, outputs[0].batch.batch().column(0)));
    }

    #[nervix_primitives::test]
    async fn wasm_contiguous_input_reference_shares_source_buffers() {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (input, ack_map) = wasm_input_for_values(&schema, &[10, 20, 30, 40]).await;
        let rows = wasm_input_acks(&input).rows[1..3].to_vec();
        let outputs = validate_wasm_test_outputs(
            &schema,
            &schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                rows,
            )],
        )
        .expect("contiguous reference must materialize");
        let source_data = ack_map[&1].input_batch.batch().column(0).to_data();
        let output_data = outputs[0].batch.batch().column(0).to_data();

        // The offset pointer is only compared, never read, so `wrapping_add` is the defined way to
        // compute it without claiming the provenance that `add` requires.
        assert_eq!(
            output_data.buffers()[0].as_ptr(),
            source_data.buffers()[0]
                .as_ptr()
                .wrapping_add(std::mem::size_of::<i32>())
        );
        let values = outputs[0]
            .batch
            .batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("output must be I32");
        assert_eq!(values.values().as_ref(), &[20, 30]);
    }

    #[nervix_primitives::test]
    async fn wasm_general_input_selection_filters_reorders_and_duplicates_rows() {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (input, ack_map) = wasm_input_for_values(&schema, &[10, 20, 30, 40]).await;
        let input_rows = wasm_input_acks(&input).rows.clone();
        let rows = vec![
            input_rows[3].clone(),
            input_rows[1].clone(),
            input_rows[1].clone(),
        ];
        let outputs = validate_wasm_test_outputs(
            &schema,
            &schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                rows,
            )],
        )
        .expect("general selection must materialize");
        let values = outputs[0]
            .batch
            .batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("output must be I32");

        assert_eq!(values.values().as_ref(), &[40, 20, 20]);
    }

    #[nervix_primitives::test]
    async fn wasm_input_references_materialize_rows_from_multiple_retained_batches() {
        let schema = test_schema(&[("value", ParseAsType::I32)]);
        let (first_input, mut ack_map) = wasm_input_for_values(&schema, &[10]).await;
        let (second_input, mut second_ack_map) = wasm_input_for_values(&schema, &[20]).await;
        let second_context = second_ack_map.remove(&1).expect("second token must exist");
        ack_map.insert(2, second_context);
        let mut rows = wasm_input_acks(&first_input).rows.clone();
        let mut second_row = wasm_input_acks(&second_input).rows.clone().remove(0);
        second_row.tokens = vec![WasmAckToken(2)];
        second_row.source_token = Some(WasmAckToken(2));
        rows.push(second_row);

        let outputs = validate_wasm_test_outputs(
            &schema,
            &schema,
            &ack_map,
            vec![wasm_test_output(
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                rows,
            )],
        )
        .expect("live sources retained across batches must materialize");
        let values = outputs[0]
            .batch
            .batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("output must be I32");

        assert_eq!(values.values().as_ref(), &[10, 20]);
    }

    #[nervix_primitives::test]
    async fn wasm_identity_references_support_every_internal_arrow_field_kind() {
        let schema = test_schema(&[
            ("u8", ParseAsType::U8),
            ("i8", ParseAsType::I8),
            ("u16", ParseAsType::U16),
            ("i16", ParseAsType::I16),
            ("u32", ParseAsType::U32),
            ("i32", ParseAsType::I32),
            ("u64", ParseAsType::U64),
            ("i64", ParseAsType::I64),
            ("bool", ParseAsType::Bool),
            ("string", ParseAsType::String),
            ("datetime", ParseAsType::Datetime),
            ("duration", ParseAsType::Duration),
            ("f32", ParseAsType::F32),
            ("f64", ParseAsType::F64),
            (
                "array",
                ParseAsType::Array {
                    element: Box::new(ParseAsType::I32),
                    len: nonzero!(2u32),
                },
            ),
            (
                "vec",
                ParseAsType::Vec {
                    element: Box::new(ParseAsType::String),
                },
            ),
        ]);
        let record = test_runtime_row([
            ("u8".to_string(), RuntimeValue::U8(1)),
            ("i8".to_string(), RuntimeValue::I8(-2)),
            ("u16".to_string(), RuntimeValue::U16(3)),
            ("i16".to_string(), RuntimeValue::I16(-4)),
            ("u32".to_string(), RuntimeValue::U32(5)),
            ("i32".to_string(), RuntimeValue::I32(-6)),
            ("u64".to_string(), RuntimeValue::U64(7)),
            ("i64".to_string(), RuntimeValue::I64(-8)),
            ("bool".to_string(), RuntimeValue::Bool(true)),
            (
                "string".to_string(),
                RuntimeValue::String("value".to_string()),
            ),
            (
                "datetime".to_string(),
                RuntimeValue::Datetime(
                    chrono::DateTime::parse_from_rfc3339("2026-07-13T12:34:56Z")
                        .expect("timestamp must parse"),
                ),
            ),
            (
                "duration".to_string(),
                RuntimeValue::Duration(nervix_models::DurationValue::from_nanoseconds(
                    -1_500_000_000,
                )),
            ),
            ("f32".to_string(), RuntimeValue::F32(OrderedFloat(1.5))),
            ("f64".to_string(), RuntimeValue::F64(OrderedFloat(2.5))),
            (
                "array".to_string(),
                RuntimeValue::Array(vec![RuntimeValue::I32(9), RuntimeValue::I32(10)]),
            ),
            (
                "vec".to_string(),
                RuntimeValue::Vec(vec![
                    RuntimeValue::String("a".to_string()),
                    RuntimeValue::String("b".to_string()),
                ]),
            ),
        ]);
        let (input, ack_map) = wasm_input_for_records(&schema, vec![record]).await;
        let source_columns = ack_map[&1].input_batch.batch().columns().to_vec();
        let outputs = validate_wasm_test_outputs(
            &schema,
            &schema,
            &ack_map,
            vec![wasm_test_output(
                (0..schema.arrow_schema().fields().len())
                    .map(|column_index| WasmOutputColumnRef::Input {
                        column_index: u32::try_from(column_index)
                            .assured("the test schema has fewer than u32::MAX fields"),
                    })
                    .collect(),
                wasm_input_acks(&input).rows.clone(),
            )],
        )
        .expect("all internal field kinds must materialize");

        for (source, output) in source_columns
            .iter()
            .zip(outputs[0].batch.batch().columns())
        {
            assert!(StdArc::ptr_eq(source, output));
        }
    }

    /// A node compiles the module a processor pins once, keeps it while the schedule assigns a
    /// processor that pins it to the node, and drops it once no such processor is left.
    #[nervix_primitives::test]
    async fn a_pinned_module_is_compiled_once_and_kept_while_assigned() {
        let domain = DomainName::parse("events").expect("valid domain");
        let resource = ResourceName::parse("sessionizer").expect("valid identifier");
        let processor = ModelName::parse("sessionizer").expect("valid identifier");
        let local_node = ClusterNodeName::parse("node-1").expect("valid node name");
        let source = tempfile::tempdir().expect("module source directory");
        // The smallest valid module: the magic number and version 1, and no sections.
        std::fs::write(source.path().join("sessionizer.wasm"), b"\0asm\x01\0\0\0")
            .expect("the module file is written");
        let store_root = tempfile::tempdir().expect("resource store directory");
        let store = crate::resource::ResourceStore::open(store_root.path(), Executor::default())
            .expect("the resource store opens");
        store
            .install_from_directory(
                ResourceId::new(domain.clone(), resource.clone(), 3),
                source.path(),
                local_node.clone(),
                Timestamp::from_unix_nanos(0),
            )
            .await
            .expect("the resource version installs");
        let runtime = Runtime::new();
        runtime.attach_resource_store(StdArc::new(store));
        let compile = || {
            runtime.compile_wasm_processor_module(
                &domain,
                processor.clone(),
                &resource,
                3,
                "sessionizer.wasm",
            )
        };

        let first = compile().await.expect("the module compiles");
        let again = compile().await.expect("the kept module is handed out");
        assert!(
            Arc::ptr_eq(&first.compiled, &again.compiled),
            "a module the node already compiled must not be compiled again"
        );

        let scheduled = NodeSchedule::new(
            nervix_models::Model::WasmProcessor(nervix_models::CreateWasmProcessor {
                labels: Default::default(),
                memory_request: None,
                name: nervix_models::WasmProcessorName::parse("sessionizer")
                    .expect("valid identifier"),
                from: nervix_models::ProcessorInputs::single(
                    RelayName::parse("events").expect("valid identifier"),
                ),
                output_routes: nervix_models::ProcessorOutputs::single(
                    RelayName::parse("sessions").expect("valid identifier"),
                ),
                parametrized_by: nervix_models::NodeParametrization::unparametrized(),
                resource: resource.clone(),
                resource_version: 3,
                file: "sessionizer.wasm".to_string(),
                limits: nervix_models::WasmProcessorLimits {
                    max_fuel: nonzero!(1_000_000_000u64),
                    max_memory_bytes: nonzero!(67_108_864u64),
                    max_table_elements: 4_096,
                },
                error_arms: nervix_models::ErrorArms::NONE,
                rejected_state_policy: Default::default(),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
            }),
            SchemaFingerprint::from_digest([7; 32]),
        )
        .placed_on(Some(local_node.clone()), vec![local_node.clone()]);
        let schema = nervix_models::SchemaName::parse("session_event").expect("valid schema name");
        let schema_node =
            scheduled_model(nervix_models::Model::Schema(nervix_models::CreateSchema {
                labels: Default::default(),
                name: schema.clone(),
                fields: vec![nervix_models::SchemaField {
                    name: FieldName::parse("value").expect("valid field name"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            }));
        let relay_node = |name: &str| {
            scheduled_model(nervix_models::Model::Relay(nervix_models::CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: RelayName::parse(name).expect("valid relay name"),
                schema: schema.clone(),
                buffer: nonzero!(2usize),
                parametrization: nervix_models::RelayParametrization::unparametrized(),
                materialized_state: None,
            }))
        };
        let mut assigned = ClusterSchedule::default();
        assigned.domains.insert(
            domain.clone(),
            ScheduledDomain::new(
                domain.clone(),
                [
                    schema_node,
                    relay_node("events"),
                    relay_node("sessions"),
                    scheduled,
                ],
                Vec::new(),
            ),
        );
        let assigned_revision = PlannedClusterRevision::of(&assigned)
            .assured("the WASM fixture has a complete assigned revision");
        runtime.retain_assigned_wasm_modules(&local_node, &assigned_revision);
        let kept = compile().await.expect("the kept module is handed out");
        assert!(
            Arc::ptr_eq(&first.compiled, &kept.compiled),
            "the module of a processor assigned to the node must be kept"
        );

        let empty_revision = PlannedClusterRevision::of(&ClusterSchedule::default())
            .assured("an empty cluster schedule has a complete revision");
        runtime.retain_assigned_wasm_modules(&local_node, &empty_revision);
        let recompiled = compile().await.expect("the module compiles again");
        assert!(
            !Arc::ptr_eq(&first.compiled, &recompiled.compiled),
            "the module of a processor no longer assigned to the node must be dropped"
        );
    }

    /// A processor's own failures to bring input to its guest say nothing about the saved state
    /// its guest would restore, so none of them is a verdict on that state.
    #[test]
    fn a_processor_failure_outside_its_guest_is_no_verdict_on_saved_state() {
        let failures = [
            WasmInstanceError::EncodeInput,
            WasmInstanceError::ConcatenateInput,
            WasmInstanceError::NoOutputs,
            WasmInstanceError::NoInputs,
            WasmInstanceError::InstanceUnavailable,
        ];
        for failure in failures {
            assert_eq!(failure.saved_state_rejection(), None, "{failure}");
        }
    }
}
