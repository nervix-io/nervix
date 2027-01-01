//! Completion candidates for `SHOW … STATE <table> [WHERE …]` table names, branch fields, state
//! columns and the fields of a reorderer's ordering key.
//!
//! Layer: edges.
//!
//! - **Owns.** Deriving the state-table names, branch key fields, state columns and ordering key
//!   fields offered during session completion from the current Model snapshot.
//! - **Depends on.** The Model vocabulary, the window expression frontend for window snapshot
//!   argument columns, and the session completion snapshot.
//! - **Must not know.** How completion suggestions are paged, framed or sent to a client, or how
//!   state tables are read at runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use nervix_models::{
    FieldName, Model, ModelKind, NodeRef, ProcessorStateSection, SchemaField,
    StateInspectedProcessor, StateTableTarget,
};

use super::CompletionSnapshot;

impl CompletionSnapshot<'_> {
    /// Branch key fields for a `SHOW … STATE … WHERE branch.<field>` target.
    pub(super) fn state_table_branch_field_candidates(
        &self,
        target: &StateTableTarget,
        prefix: &str,
    ) -> Vec<String> {
        let Some(parametrizer_name) = self.state_table_parametrizer(target) else {
            return Vec::new();
        };
        let node = NodeRef::new(ModelKind::Parametrizer, parametrizer_name);
        let Some(Model::Parametrizer(parametrizer)) = self.models.get(&node) else {
            return Vec::new();
        };
        let Some(fields) = self.schema_fields(&parametrizer.schema) else {
            return Vec::new();
        };
        fields
            .iter()
            .filter(|field| field.name.as_str().starts_with(prefix))
            .map(|field| field.name.to_string())
            .collect()
    }

    fn state_table_parametrizer(
        &self,
        target: &StateTableTarget,
    ) -> Option<&nervix_models::ParametrizerName> {
        match target {
            StateTableTarget::MaterializedRelay(name) => {
                self.models.relay(name)?.parametrization.parametrizer()
            }
            StateTableTarget::Processor(StateInspectedProcessor::Deduplicator(name)) => {
                match self
                    .models
                    .get(&NodeRef::new(ModelKind::Deduplicator, name))?
                {
                    Model::Deduplicator(node) => node.parametrized_by.parametrizer(),
                    _ => None,
                }
            }
            StateTableTarget::Processor(StateInspectedProcessor::Reorderer(name)) => {
                match self.models.get(&NodeRef::new(ModelKind::Reorderer, name))? {
                    Model::Reorderer(node) => node.parametrized_by.parametrizer(),
                    _ => None,
                }
            }
            StateTableTarget::Processor(StateInspectedProcessor::Correlator(name)) => {
                match self
                    .models
                    .get(&NodeRef::new(ModelKind::Correlator, name))?
                {
                    Model::Correlator(node) => node.parametrized_by.parametrizer(),
                    _ => None,
                }
            }
            StateTableTarget::Processor(StateInspectedProcessor::WindowProcessor(name)) => {
                match self
                    .models
                    .get(&NodeRef::new(ModelKind::WindowProcessor, name))?
                {
                    Model::WindowProcessor(node) => node.parametrized_by.parametrizer(),
                    _ => None,
                }
            }
            StateTableTarget::Processor(StateInspectedProcessor::Inferencer(name)) => {
                match self
                    .models
                    .get(&NodeRef::new(ModelKind::Inferencer, name))?
                {
                    Model::Inferencer(node) => node.parametrized_by.parametrizer(),
                    _ => None,
                }
            }
            StateTableTarget::Processor(StateInspectedProcessor::WasmProcessor(name)) => match self
                .models
                .get(&NodeRef::new(ModelKind::WasmProcessor, name))?
            {
                Model::WasmProcessor(node) => node.parametrized_by.parametrizer(),
                _ => None,
            },
        }
    }

    /// Guest-declared state table names for `SHOW|DELETE|UPDATE WASM PROCESSOR <name> STATE <cursor>`.
    pub(super) fn wasm_state_table_candidates(
        &self,
        processor: &nervix_models::WasmProcessorName,
        operation: Option<nervix_models::StateChangeOperation>,
        prefix: &str,
    ) -> Vec<String> {
        let Some(scheduled) = self.scheduled else {
            return Vec::new();
        };
        let node_ref = NodeRef::new(ModelKind::WasmProcessor, processor);
        let Some(node) = scheduled.node(&node_ref) else {
            return Vec::new();
        };
        node.node
            .wasm_state_tables
            .iter()
            .filter(|table| match operation {
                None => true,
                Some(nervix_models::StateChangeOperation::Delete) => table.allows_delete,
                Some(nervix_models::StateChangeOperation::Update) => table.allows_update,
            })
            .filter(|table| table.name.as_str().starts_with(prefix))
            .map(|table| table.name.to_string())
            .collect()
    }

    /// State columns for a `SHOW … STATE <table> WHERE state.<column>` target.
    pub(super) fn state_table_column_candidates(
        &self,
        target: &StateTableTarget,
        table: &FieldName,
        prefix: &str,
    ) -> Vec<String> {
        let Some(columns) = self.state_table_column_names(target, table) else {
            return Vec::new();
        };
        columns
            .into_iter()
            .filter(|name| name.starts_with(prefix))
            .collect()
    }

    fn state_table_column_names(
        &self,
        target: &StateTableTarget,
        table: &FieldName,
    ) -> Option<Vec<String>> {
        match target {
            StateTableTarget::MaterializedRelay(name) => {
                self.materialized_relay_column_names(name, table)
            }
            StateTableTarget::Processor(StateInspectedProcessor::Deduplicator(name)) => {
                self.deduplicator_column_names(name, table)
            }
            StateTableTarget::Processor(StateInspectedProcessor::Reorderer(name)) => {
                self.reorderer_column_names(name, table)
            }
            StateTableTarget::Processor(StateInspectedProcessor::Correlator(name)) => {
                self.correlator_column_names(name, table)
            }
            StateTableTarget::Processor(StateInspectedProcessor::WindowProcessor(name)) => {
                self.window_column_names(name, table)
            }
            StateTableTarget::Processor(StateInspectedProcessor::Inferencer(name)) => {
                self.inferencer_column_names(name, table)
            }
            StateTableTarget::Processor(StateInspectedProcessor::WasmProcessor(name)) => {
                self.wasm_processor_column_names(name, table)
            }
        }
    }

    fn materialized_relay_column_names(
        &self,
        name: &nervix_models::RelayName,
        table: &FieldName,
    ) -> Option<Vec<String>> {
        ModelKind::Relay.state_table(table.as_str())?;
        let relay = self.models.relay(name)?;
        relay.materialized_state.as_ref()?;
        let mut names = field_name_strings(self.schema_fields(&relay.schema)?);
        push_distinct_column_name(&mut names, "ingested_at_low_watermark");
        push_distinct_column_name(&mut names, "ingested_at_high_watermark");
        Some(names)
    }

    fn deduplicator_column_names(
        &self,
        name: &nervix_models::DeduplicatorName,
        table: &FieldName,
    ) -> Option<Vec<String>> {
        let ProcessorStateSection::Keys =
            ProcessorStateSection::from_table_name(ModelKind::Deduplicator, table.as_str())?
        else {
            return None;
        };
        let Model::Deduplicator(dedup) = self
            .models
            .get(&NodeRef::new(ModelKind::Deduplicator, name))?
        else {
            return None;
        };
        let mut names = field_name_strings(self.schema_fields(&dedup.deduplicate_on.schema)?);
        push_distinct_column_name(&mut names, nervix_backup::DEDUPLICATOR_SEEN_AT_COLUMN);
        Some(names)
    }

    fn reorderer_column_names(
        &self,
        name: &nervix_models::ReordererName,
        table: &FieldName,
    ) -> Option<Vec<String>> {
        let ProcessorStateSection::Pending =
            ProcessorStateSection::from_table_name(ModelKind::Reorderer, table.as_str())?
        else {
            return None;
        };
        let Model::Reorderer(reorderer) =
            self.models.get(&NodeRef::new(ModelKind::Reorderer, name))?
        else {
            return None;
        };
        let mut names =
            field_name_strings(self.relay_schema_fields(reorderer.from.relays().first()?)?);
        push_distinct_column_name(&mut names, "output");
        push_distinct_column_name(&mut names, "received_at");
        push_distinct_column_name(&mut names, "release_at");
        Some(names)
    }

    /// The fields of the key a reorderer orders its held rows by, for a `SHOW REORDERER … STATE
    /// pending WHERE ordering_key.<field>` target, in the key schema's order.
    pub(super) fn state_table_ordering_key_candidates(
        &self,
        name: &nervix_models::ReordererName,
        prefix: &str,
    ) -> Vec<String> {
        let Some(Model::Reorderer(reorderer)) =
            self.models.get(&NodeRef::new(ModelKind::Reorderer, name))
        else {
            return Vec::new();
        };
        let Some(fields) = self.schema_fields(&reorderer.order_by.schema) else {
            return Vec::new();
        };
        fields
            .iter()
            .filter(|field| field.name.as_str().starts_with(prefix))
            .map(|field| field.name.to_string())
            .collect()
    }

    /// The fields of the key a correlator's records wait under, for a `SHOW CORRELATOR … STATE
    /// left|right WHERE correlation_key.<field>` target, in the key schema's order.
    pub(super) fn state_table_correlation_key_candidates(
        &self,
        name: &nervix_models::CorrelatorName,
        prefix: &str,
    ) -> Vec<String> {
        let Some(Model::Correlator(correlator)) =
            self.models.get(&NodeRef::new(ModelKind::Correlator, name))
        else {
            return Vec::new();
        };
        let Some(fields) = self.schema_fields(&correlator.correlate_by.schema) else {
            return Vec::new();
        };
        fields
            .iter()
            .filter(|field| field.name.as_str().starts_with(prefix))
            .map(|field| field.name.to_string())
            .collect()
    }

    fn correlator_column_names(
        &self,
        name: &nervix_models::CorrelatorName,
        table: &FieldName,
    ) -> Option<Vec<String>> {
        let section =
            ProcessorStateSection::from_table_name(ModelKind::Correlator, table.as_str())?;
        let Model::Correlator(correlator) = self
            .models
            .get(&NodeRef::new(ModelKind::Correlator, name))?
        else {
            return None;
        };
        let relays = match section {
            ProcessorStateSection::Left => correlator.left.relays(),
            ProcessorStateSection::Right => correlator.right.relays(),
            _ => return None,
        };
        let mut names = field_name_strings(self.relay_schema_fields(relays.first()?)?);
        push_distinct_column_name(&mut names, "received_at");
        push_distinct_column_name(&mut names, "timeout_at");
        Some(names)
    }

    fn window_column_names(
        &self,
        name: &nervix_models::WindowProcessorName,
        table: &FieldName,
    ) -> Option<Vec<String>> {
        let section =
            ProcessorStateSection::from_table_name(ModelKind::WindowProcessor, table.as_str())?;
        let Model::WindowProcessor(window) = self
            .models
            .get(&NodeRef::new(ModelKind::WindowProcessor, name))?
        else {
            return None;
        };
        match section {
            ProcessorStateSection::Rows => {
                let mut names =
                    field_name_strings(self.relay_schema_fields(window.from.relays().first()?)?);
                push_distinct_column_name(&mut names, "sequence");
                push_distinct_column_name(&mut names, "received_at");
                for index in 0..self.window_aggregate_argument_count(window) {
                    push_distinct_column_name(
                        &mut names,
                        &nervix_vm::window::argument_snapshot_column(index),
                    );
                }
                Some(names)
            }
            ProcessorStateSection::Header | ProcessorStateSection::Accumulators => {
                Some(field_name_strings(&section.metadata_fields()))
            }
            _ => None,
        }
    }

    fn inferencer_column_names(
        &self,
        name: &nervix_models::InferencerName,
        table: &FieldName,
    ) -> Option<Vec<String>> {
        let Model::Inferencer(inferencer) = self
            .models
            .get(&NodeRef::new(ModelKind::Inferencer, name))?
        else {
            return None;
        };
        match ProcessorStateSection::from_table_name(ModelKind::Inferencer, table.as_str())? {
            ProcessorStateSection::Header => Some(field_name_strings(
                &ProcessorStateSection::Header.inferencer_fields(&[], false),
            )),
            ProcessorStateSection::State => {
                let declaration = inferencer.state.as_ref()?;
                Some(field_name_strings(self.schema_fields(&declaration.schema)?))
            }
            _ => None,
        }
    }

    fn wasm_processor_column_names(
        &self,
        name: &nervix_models::WasmProcessorName,
        table: &FieldName,
    ) -> Option<Vec<String>> {
        if table.as_str() == ProcessorStateSection::Header.name() {
            return Some(field_name_strings(
                &ProcessorStateSection::wasm_header_fields(),
            ));
        }
        let node_ref = NodeRef::new(ModelKind::WasmProcessor, name);
        let node = self.scheduled?.node(&node_ref)?;
        let declared = node
            .node
            .wasm_state_tables
            .iter()
            .find(|candidate| candidate.name == *table)?;
        Some(field_name_strings(&declared.columns))
    }

    fn window_aggregate_argument_count(
        &self,
        window: &nervix_models::CreateWindowProcessor,
    ) -> usize {
        let mut count = 0usize;
        for output in window.output_routes.outputs() {
            let Some(fields) = self.relay_schema_fields(&output.relay) else {
                continue;
            };
            let output_schema = SchemaField::arrow_schema(fields);
            if let Ok(program) =
                nervix_vm::window::lower_window_assignments(&output.construction, &output_schema)
            {
                for demand in program.inner.demands() {
                    let Some(next) = count.checked_add(demand.arguments.iter().count()) else {
                        return usize::MAX;
                    };
                    count = next;
                }
            }
        }
        count
    }
}

fn field_name_strings(fields: &[SchemaField]) -> Vec<String> {
    fields.iter().map(|field| field.name.to_string()).collect()
}

fn push_distinct_column_name(existing: &mut Vec<String>, base: &str) {
    for suffix in 0..=existing.len() {
        let candidate = if suffix == 0 {
            base.to_string()
        } else {
            format!("{base}_{suffix}")
        };
        if !existing.iter().any(|name| name == &candidate) {
            existing.push(candidate);
            return;
        }
    }
}
