//! Revisioned transaction-impact reports stored as bounded keyed records.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Report revision archives, topology deduplication, keyed persistence and assembly.
//! - **Depends on.** Transaction-impact vocabulary and consensus keyed records.
//! - **Must not know.** Parsing, planning, sessions, runtime execution or presentation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};

use error_stack::Report;
use fjall::Keyspace;
use nervix_models::{
    AffectedTopology, AttributedImpactNode, CanonicalImpactSet, DomainName,
    ExecutionStepImpactReport, ExecutionStepOutcome, ImpactDiagnostic, ImpactDiagnosticKind,
    ImpactReportCompleteness, ImpactTopology, ImpactTopologyEdge, OperationImpactReport,
    TransactionImpactReport, TransactionOperationNumber, TransactionPreviewIdentity,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    durable_batch::{DurableBatch, StorageFailure},
    records::Records,
};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "stored transaction impact report headers sit under this record-family tag byte \
                  in the persisted consensus state keyspace"
    )
)]
const REPORT_HEADER_TAG: u8 = b'h';
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "stored operation impact reports sit under this record-family tag byte in the \
                  persisted consensus state keyspace"
    )
)]
const REPORT_OPERATION_TAG: u8 = b'i';
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "stored execution step impact reports sit under this record-family tag byte in \
                  the persisted consensus state keyspace"
    )
)]
const REPORT_STEP_TAG: u8 = b'j';
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the stored impact report revision index sits under this record-family tag byte \
                  in the persisted consensus state keyspace"
    )
)]
const REPORT_REVISION_INDEX_TAG: u8 = b'y';
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "stored impact topology headers sit under this record-family tag byte in the \
                  persisted consensus state keyspace"
    )
)]
const TOPOLOGY_HEADER_TAG: u8 = b'k';
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "stored impact topology nodes sit under this record-family tag byte in the \
                  persisted consensus state keyspace"
    )
)]
const TOPOLOGY_NODE_TAG: u8 = b'l';
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "stored impact topology edges sit under this record-family tag byte in the \
                  persisted consensus state keyspace"
    )
)]
const TOPOLOGY_EDGE_TAG: u8 = b'q';

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct ImpactTopologyId([u8; 32]);

impl ImpactTopologyId {
    /// Non-security BLAKE3: deduplicates trusted control-plane topology content.
    fn for_topology(
        topology: &ImpactTopology,
    ) -> Result<Self, Report<TransactionReportArchiveError>> {
        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(topology).map_err(|error| {
            Report::new(TransactionReportArchiveError::EncodeTopology).attach(error)
        })?;
        Ok(Self(*blake3::hash(&encoded).as_bytes()))
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
struct StoredAffectedTopology {
    before: ImpactTopologyId,
    after: ImpactTopologyId,
}

impl StoredAffectedTopology {
    fn archive(
        topology: AffectedTopology,
        graphs: &mut BTreeMap<ImpactTopologyId, ImpactTopology>,
    ) -> Result<Self, Report<TransactionReportArchiveError>> {
        let before = Self::archive_graph(topology.before, graphs)?;
        let after = Self::archive_graph(topology.after, graphs)?;
        Ok(Self { before, after })
    }

    fn archive_graph(
        topology: ImpactTopology,
        graphs: &mut BTreeMap<ImpactTopologyId, ImpactTopology>,
    ) -> Result<ImpactTopologyId, Report<TransactionReportArchiveError>> {
        let id = ImpactTopologyId::for_topology(&topology)?;
        if let Some(existing) = graphs.get(&id) {
            if existing != &topology {
                return Err(Report::new(
                    TransactionReportArchiveError::TopologyHashCollision,
                ));
            }
        } else {
            graphs.insert(id, topology);
        }
        Ok(id)
    }

    fn graph_ids(&self) -> [ImpactTopologyId; 2] {
        [self.before, self.after]
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
struct StoredOperationImpactReport {
    report: OperationImpactReport,
    topology: StoredAffectedTopology,
}

impl StoredOperationImpactReport {
    fn archive(
        mut report: OperationImpactReport,
        graphs: &mut BTreeMap<ImpactTopologyId, ImpactTopology>,
    ) -> Result<Self, Report<TransactionReportArchiveError>> {
        let topology = StoredAffectedTopology::archive(
            std::mem::take(&mut report.contribution.topology),
            graphs,
        )?;
        Ok(Self { report, topology })
    }

    fn restore(
        &self,
        records: &TransactionReportRecords,
    ) -> error_stack::Result<OperationImpactReport, TransactionReportReadError> {
        let mut report = self.report.clone();
        report.contribution.topology = records.restore_topology(&self.topology)?;
        Ok(report)
    }

    fn graph_ids(&self) -> [ImpactTopologyId; 2] {
        self.topology.graph_ids()
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
struct StoredExecutionStepImpactReport {
    report: ExecutionStepImpactReport,
    planned_topology: StoredAffectedTopology,
    actual_topology: StoredAffectedTopology,
}

impl StoredExecutionStepImpactReport {
    fn archive(
        report: ExecutionStepImpactReport,
        graphs: &mut BTreeMap<ImpactTopologyId, ImpactTopology>,
    ) -> Result<Self, Report<TransactionReportArchiveError>> {
        let mut planned = report.planned().clone();
        let planned_topology =
            StoredAffectedTopology::archive(std::mem::take(&mut planned.effects.topology), graphs)?;
        let mut actual = report.actual().clone();
        let actual_topology =
            StoredAffectedTopology::archive(std::mem::take(&mut actual.effects.topology), graphs)?;
        let report = ExecutionStepImpactReport::new(report.operations(), planned, actual)
            .with_memory(report.memory().cloned());
        Ok(Self {
            report,
            planned_topology,
            actual_topology,
        })
    }

    fn restore(
        &self,
        records: &TransactionReportRecords,
    ) -> error_stack::Result<ExecutionStepImpactReport, TransactionReportReadError> {
        let mut planned = self.report.planned().clone();
        planned.effects.topology = records.restore_topology(&self.planned_topology)?;
        let mut actual = self.report.actual().clone();
        actual.effects.topology = records.restore_topology(&self.actual_topology)?;
        let report = ExecutionStepImpactReport::new(self.report.operations(), planned, actual);
        Ok(report.with_memory(self.report.memory().cloned()))
    }

    /// Whether both are the same step of one planning basis. What the step adds to the memory of
    /// the servers is assessed by the room they had when it was planned, which the basis does not
    /// identify, so a later plan of the basis repeats everything but that.
    fn repeats(&self, other: &Self) -> bool {
        self.report.operations() == other.report.operations()
            && self.report.planned() == other.report.planned()
            && self.report.actual() == other.report.actual()
            && self.planned_topology == other.planned_topology
            && self.actual_topology == other.actual_topology
    }

    fn graph_ids(&self) -> [ImpactTopologyId; 4] {
        let planned = self.planned_topology.graph_ids();
        let actual = self.actual_topology.graph_ids();
        [planned[0], planned[1], actual[0], actual[1]]
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
struct TransactionReportHeader {
    identity: TransactionPreviewIdentity,
    domain: DomainName,
    completeness: ImpactReportCompleteness,
    #[rkyv(with = nervix_models::CountAsU64)]
    operation_count: usize,
    #[rkyv(with = nervix_models::CountAsU64)]
    execution_step_count: usize,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
struct ArchivedImpactTopology {
    id: ImpactTopologyId,
    topology: ImpactTopology,
}

/// One report revision prepared for a replicated mutation.
///
/// The archive removes before/after topology from operation and step records, and carries each
/// unique topology once. The state machine persists those graphs as individual node and edge
/// records before it links the report revision from a transaction.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct TransactionReportArchive {
    header: TransactionReportHeader,
    operations: Vec<StoredOperationImpactReport>,
    execution_steps: Vec<StoredExecutionStepImpactReport>,
    graphs: Vec<ArchivedImpactTopology>,
}

impl TransactionReportArchive {
    pub fn new(
        transaction_id: String,
        report: TransactionImpactReport,
    ) -> Result<Self, Report<TransactionReportArchiveError>> {
        let identity = TransactionPreviewIdentity {
            transaction_id,
            position: report.position(),
            planning_basis: report.planning_basis(),
        };
        let header = TransactionReportHeader {
            identity,
            domain: report.domain().clone(),
            completeness: report.completeness().clone(),
            operation_count: report.operations().len(),
            execution_step_count: report.execution_steps().len(),
        };
        let mut graphs = BTreeMap::new();
        let mut operations = Vec::with_capacity(report.operations().len());
        for operation in report.operations().iter().cloned() {
            operations.push(StoredOperationImpactReport::archive(
                operation,
                &mut graphs,
            )?);
        }
        let mut execution_steps = Vec::with_capacity(report.execution_steps().len());
        for step in report.execution_steps().iter().cloned() {
            execution_steps.push(StoredExecutionStepImpactReport::archive(step, &mut graphs)?);
        }
        let graphs = graphs
            .into_iter()
            .map(|(id, topology)| ArchivedImpactTopology { id, topology })
            .collect();
        Ok(Self {
            header,
            operations,
            execution_steps,
            graphs,
        })
    }

    pub fn identity(&self) -> &TransactionPreviewIdentity {
        &self.header.identity
    }

    pub fn domain(&self) -> &DomainName {
        &self.header.domain
    }

    pub fn is_complete(&self) -> bool {
        self.header.completeness.is_complete()
    }

    pub(crate) fn incomplete_failure_step(
        &self,
        operation: TransactionOperationNumber,
    ) -> Option<usize> {
        if self.is_complete()
            || !self
                .header
                .completeness
                .diagnostics()
                .iter()
                .any(|diagnostic| {
                    diagnostic.operation.is_none() || diagnostic.operation == Some(operation)
                })
        {
            return None;
        }
        self.execution_steps
            .iter()
            .find(|step| step.report.operations().contains(operation))
            .map(|step| step.report.operations().first_index())
    }

    pub fn matches_commit_plan(&self, plan: &crate::TransactionCommitPlan) -> bool {
        self.header.execution_step_count == plan.steps.len()
            && self
                .execution_steps
                .iter()
                .zip(&plan.steps)
                .all(|(report, step)| {
                    let mut graphs = BTreeMap::new();
                    let Ok(planned) =
                        StoredExecutionStepImpactReport::archive(step.impact.clone(), &mut graphs)
                    else {
                        return false;
                    };
                    report == &planned
                })
    }
}

#[derive(Debug, Error)]
pub enum TransactionReportArchiveError {
    #[error("failed to encode transaction impact topology")]
    EncodeTopology,
    #[error("two distinct transaction impact topologies have the same content identity")]
    TopologyHashCollision,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct TransactionReportItemKey {
    identity: TransactionPreviewIdentity,
    index: usize,
}

impl TransactionReportItemKey {
    fn new(identity: &TransactionPreviewIdentity, index: usize) -> Self {
        Self {
            identity: identity.clone(),
            index,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct ImpactTopologyItemKey {
    topology: ImpactTopologyId,
    index: usize,
}

impl ImpactTopologyItemKey {
    fn new(topology: ImpactTopologyId, index: usize) -> Self {
        Self { topology, index }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
struct ImpactTopologyHeader {
    #[rkyv(with = nervix_models::CountAsU64)]
    node_count: usize,
    #[rkyv(with = nervix_models::CountAsU64)]
    edge_count: usize,
}

#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
struct TransactionReportRevisionIndex {
    /// Terminal cleanup uses this bounded transaction-local list instead of scanning every report.
    identities: Vec<TransactionPreviewIdentity>,
}

impl crate::records::StoredUnder<TransactionPreviewIdentity> for TransactionReportHeader {
    fn is_stored_under(&self, identity: &TransactionPreviewIdentity) -> bool {
        self.identity == *identity
    }
}

/// Declares report records whose values name no key of their own. The revision index is checked
/// against the report headers once every family is loaded.
macro_rules! report_records_under_any_key {
    ($($key:ty => $value:ty),+ $(,)?) => {
        $(impl crate::records::StoredUnder<$key> for $value {
            fn is_stored_under(&self, _: &$key) -> bool {
                true
            }
        })+
    };
}

report_records_under_any_key!(
    TransactionReportItemKey => StoredOperationImpactReport,
    TransactionReportItemKey => StoredExecutionStepImpactReport,
    String => TransactionReportRevisionIndex,
    ImpactTopologyId => ImpactTopologyHeader,
    ImpactTopologyItemKey => AttributedImpactNode,
    ImpactTopologyItemKey => ImpactTopologyEdge,
);

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TransactionReportRecords {
    headers: Records<TransactionPreviewIdentity, TransactionReportHeader>,
    operations: Records<TransactionReportItemKey, StoredOperationImpactReport>,
    execution_steps: Records<TransactionReportItemKey, StoredExecutionStepImpactReport>,
    revisions: Records<String, TransactionReportRevisionIndex>,
    topology_headers: Records<ImpactTopologyId, ImpactTopologyHeader>,
    topology_nodes: Records<ImpactTopologyItemKey, AttributedImpactNode>,
    topology_edges: Records<ImpactTopologyItemKey, ImpactTopologyEdge>,
}

impl TransactionReportRecords {
    pub(crate) fn load(
        keyspace: &Keyspace,
        failures: &nervix_models::LocalDatabaseFailures,
    ) -> io::Result<Self> {
        let records = Self {
            headers: Records::load(REPORT_HEADER_TAG, keyspace, failures)?,
            operations: Records::load(REPORT_OPERATION_TAG, keyspace, failures)?,
            execution_steps: Records::load(REPORT_STEP_TAG, keyspace, failures)?,
            revisions: Records::load(REPORT_REVISION_INDEX_TAG, keyspace, failures)?,
            topology_headers: Records::load(TOPOLOGY_HEADER_TAG, keyspace, failures)?,
            topology_nodes: Records::load(TOPOLOGY_NODE_TAG, keyspace, failures)?,
            topology_edges: Records::load(TOPOLOGY_EDGE_TAG, keyspace, failures)?,
        };
        if !records.has_consistent_revision_index() {
            return Err(io::Error::other(StorageFailure::InvalidState));
        }
        Ok(records)
    }

    /// How many keyed records the reports and their topologies store.
    pub(crate) fn stored_records(&self) -> Option<usize> {
        let families = [
            self.headers.len(),
            self.operations.len(),
            self.execution_steps.len(),
            self.revisions.len(),
            self.topology_headers.len(),
            self.topology_nodes.len(),
            self.topology_edges.len(),
        ];
        let mut records = 0_usize;
        for family in families {
            records = records.checked_add(family)?;
        }
        Some(records)
    }

    fn has_consistent_revision_index(&self) -> bool {
        let indexes_match_headers = self.revisions.iter().all(|(transaction_id, revisions)| {
            let mut unique = BTreeSet::new();
            !revisions.identities.is_empty()
                && revisions.identities.iter().all(|identity| {
                    identity.transaction_id.as_str() == transaction_id.as_str()
                        && unique.insert(identity)
                        && self.headers.contains_key(identity)
                })
        });
        indexes_match_headers
            && self.headers.keys().all(|identity| {
                self.revisions
                    .get(&identity.transaction_id)
                    .is_some_and(|revisions| revisions.identities.contains(identity))
            })
    }

    pub(crate) fn write_changes(
        &self,
        preceding: &Self,
        batch: &mut DurableBatch<'_>,
        keyspace: &Keyspace,
    ) -> io::Result<()> {
        self.headers
            .write_changes(&preceding.headers, REPORT_HEADER_TAG, batch, keyspace)?;
        self.operations.write_changes(
            &preceding.operations,
            REPORT_OPERATION_TAG,
            batch,
            keyspace,
        )?;
        self.execution_steps.write_changes(
            &preceding.execution_steps,
            REPORT_STEP_TAG,
            batch,
            keyspace,
        )?;
        self.revisions.write_changes(
            &preceding.revisions,
            REPORT_REVISION_INDEX_TAG,
            batch,
            keyspace,
        )?;
        self.topology_headers.write_changes(
            &preceding.topology_headers,
            TOPOLOGY_HEADER_TAG,
            batch,
            keyspace,
        )?;
        self.topology_nodes.write_changes(
            &preceding.topology_nodes,
            TOPOLOGY_NODE_TAG,
            batch,
            keyspace,
        )?;
        self.topology_edges.write_changes(
            &preceding.topology_edges,
            TOPOLOGY_EDGE_TAG,
            batch,
            keyspace,
        )
    }

    /// Retains `archive`. One that repeats a retained revision replaces what that revision assessed
    /// of the servers' memory with its own, newer assessment.
    pub(crate) fn insert(
        &mut self,
        archive: TransactionReportArchive,
    ) -> error_stack::Result<(), TransactionReportStoreError> {
        self.validate_archive(&archive)?;
        let mut candidate = self.clone();
        candidate.insert_graphs(archive.graphs)?;
        let identity = archive.header.identity.clone();
        for (index, operation) in archive.operations.into_iter().enumerate() {
            candidate
                .operations
                .insert(TransactionReportItemKey::new(&identity, index), operation);
        }
        for (index, step) in archive.execution_steps.into_iter().enumerate() {
            candidate
                .execution_steps
                .insert(TransactionReportItemKey::new(&identity, index), step);
        }
        candidate.headers.insert(identity.clone(), archive.header);
        let transaction_id = identity.transaction_id.clone();
        match candidate.revisions.get_mut(&transaction_id) {
            Some(revisions) if !revisions.identities.contains(&identity) => {
                revisions.identities.push(identity.clone());
            }
            Some(_) => {}
            None => candidate.revisions.insert(
                transaction_id,
                TransactionReportRevisionIndex {
                    identities: vec![identity.clone()],
                },
            ),
        }
        candidate
            .report(&identity)
            .map_err(|cause| cause.change_context(TransactionReportStoreError::InvalidArchive))?;
        *self = candidate;
        Ok(())
    }

    /// Whether `archive` plans what the retained revision of its identity plans. The outcomes the
    /// commit recorded since and the memory each of the two plans assessed are left out.
    pub(crate) fn matches_admitted_archive(&self, archive: &TransactionReportArchive) -> bool {
        let identity = &archive.header.identity;
        if archive.header.operation_count != archive.operations.len()
            || archive.header.execution_step_count != archive.execution_steps.len()
            || self.headers.get(identity) != Some(&archive.header)
        {
            return false;
        }
        let operations_match = archive
            .operations
            .iter()
            .enumerate()
            .all(|(index, operation)| {
                self.operations
                    .get(&TransactionReportItemKey::new(identity, index))
                    == Some(operation)
            });
        if !operations_match {
            return false;
        }
        archive
            .execution_steps
            .iter()
            .enumerate()
            .all(|(index, incoming)| {
                let Some(retained) = self
                    .execution_steps
                    .get(&TransactionReportItemKey::new(identity, index))
                else {
                    return false;
                };
                retained.report.operations() == incoming.report.operations()
                    && retained.report.planned() == incoming.report.planned()
                    && retained.planned_topology == incoming.planned_topology
            })
    }

    fn insert_graphs(
        &mut self,
        graphs: Vec<ArchivedImpactTopology>,
    ) -> error_stack::Result<(), TransactionReportStoreError> {
        for graph in graphs {
            if self.topology_headers.contains_key(&graph.id) {
                continue;
            }
            let header = ImpactTopologyHeader {
                node_count: graph.topology.nodes.len(),
                edge_count: graph.topology.edges.len(),
            };
            for (index, node) in graph.topology.nodes.into_iter().enumerate() {
                self.topology_nodes
                    .insert(ImpactTopologyItemKey::new(graph.id, index), node);
            }
            for (index, edge) in graph.topology.edges.into_iter().enumerate() {
                self.topology_edges
                    .insert(ImpactTopologyItemKey::new(graph.id, index), edge);
            }
            self.topology_headers.insert(graph.id, header);
        }
        Ok(())
    }

    pub(crate) fn replace_execution_step(
        &mut self,
        identity: &TransactionPreviewIdentity,
        impact: ExecutionStepImpactReport,
    ) -> error_stack::Result<(), TransactionReportStoreError> {
        let header = self
            .headers
            .get(identity)
            .ok_or_else(|| Report::new(TransactionReportStoreError::UnknownRevision))?;
        let step_index = (0..header.execution_step_count)
            .find(|index| {
                self.execution_steps
                    .get(&TransactionReportItemKey::new(identity, *index))
                    .is_some_and(|step| step.report.operations() == impact.operations())
            })
            .ok_or_else(|| Report::new(TransactionReportStoreError::StepMismatch))?;
        let mut graphs = BTreeMap::new();
        let stored = StoredExecutionStepImpactReport::archive(impact, &mut graphs)
            .map_err(|cause| cause.change_context(TransactionReportStoreError::InvalidArchive))?;
        let graphs = graphs
            .into_iter()
            .map(|(id, topology)| ArchivedImpactTopology { id, topology })
            .collect();
        let mut candidate = self.clone();
        candidate.insert_graphs(graphs)?;
        candidate
            .execution_steps
            .insert(TransactionReportItemKey::new(identity, step_index), stored);
        candidate
            .report(identity)
            .map_err(|cause| cause.change_context(TransactionReportStoreError::InvalidArchive))?;
        *self = candidate;
        Ok(())
    }

    pub(crate) fn fail_execution_step(
        &mut self,
        identity: &TransactionPreviewIdentity,
        operation: TransactionOperationNumber,
        error: &str,
    ) -> error_stack::Result<usize, TransactionReportStoreError> {
        let report = self
            .report(identity)
            .map_err(|cause| cause.change_context(TransactionReportStoreError::InvalidArchive))?;
        if !report
            .completeness()
            .diagnostics()
            .iter()
            .any(|diagnostic| {
                diagnostic.operation.is_none() || diagnostic.operation == Some(operation)
            })
        {
            return Err(Report::new(TransactionReportStoreError::StepMismatch));
        }
        let mut failed = report
            .execution_steps()
            .iter()
            .find(|step| step.operations().contains(operation))
            .cloned()
            .ok_or_else(|| Report::new(TransactionReportStoreError::StepMismatch))?;
        let failing_step = failed.operations().first_index();
        let diagnostic = ImpactDiagnostic {
            kind: ImpactDiagnosticKind::Planning,
            operation: Some(operation),
            message: error.to_string(),
        };
        match &failed.actual().outcome {
            ExecutionStepOutcome::Unattempted => {
                failed.actual_mut().outcome = ExecutionStepOutcome::Failed { diagnostic };
            }
            ExecutionStepOutcome::Failed {
                diagnostic: retained,
            } if retained == &diagnostic => return Ok(failing_step),
            ExecutionStepOutcome::Applying
            | ExecutionStepOutcome::Applied
            | ExecutionStepOutcome::Failed { .. } => {
                return Err(Report::new(TransactionReportStoreError::StepMismatch));
            }
        }
        self.replace_execution_step(identity, failed)?;
        Ok(failing_step)
    }

    fn validate_archive(
        &self,
        archive: &TransactionReportArchive,
    ) -> error_stack::Result<(), TransactionReportStoreError> {
        if archive.header.operation_count != archive.operations.len()
            || archive.header.execution_step_count != archive.execution_steps.len()
        {
            return Err(Report::new(TransactionReportStoreError::InvalidArchive));
        }
        let mut supplied_graphs = BTreeMap::new();
        for graph in &archive.graphs {
            let id = ImpactTopologyId::for_topology(&graph.topology).map_err(|cause| {
                cause.change_context(TransactionReportStoreError::InvalidArchive)
            })?;
            if id != graph.id {
                return Err(Report::new(TransactionReportStoreError::InvalidArchive));
            }
            if let Some(supplied) = supplied_graphs.insert(id, &graph.topology)
                && supplied != &graph.topology
            {
                return Err(Report::new(TransactionReportStoreError::ConflictingArchive));
            }
            if self.topology_headers.contains_key(&id) {
                let retained = self.restore_graph(id).map_err(|cause| {
                    cause.change_context(TransactionReportStoreError::InvalidArchive)
                })?;
                if retained != graph.topology {
                    return Err(Report::new(TransactionReportStoreError::ConflictingArchive));
                }
            }
        }
        let graph_available = |id: ImpactTopologyId| {
            supplied_graphs.contains_key(&id) || self.topology_headers.contains_key(&id)
        };
        let every_graph_available = archive
            .operations
            .iter()
            .flat_map(StoredOperationImpactReport::graph_ids)
            .chain(
                archive
                    .execution_steps
                    .iter()
                    .flat_map(StoredExecutionStepImpactReport::graph_ids),
            )
            .all(graph_available);
        if !every_graph_available {
            return Err(Report::new(TransactionReportStoreError::InvalidArchive));
        }
        if let Some(existing) = self.headers.get(&archive.header.identity) {
            if existing != &archive.header {
                return Err(Report::new(TransactionReportStoreError::ConflictingArchive));
            }
            for (index, operation) in archive.operations.iter().enumerate() {
                let key = TransactionReportItemKey::new(&archive.header.identity, index);
                if self.operations.get(&key) != Some(operation) {
                    return Err(Report::new(TransactionReportStoreError::ConflictingArchive));
                }
            }
            for (index, step) in archive.execution_steps.iter().enumerate() {
                let key = TransactionReportItemKey::new(&archive.header.identity, index);
                let retained = self.execution_steps.get(&key);
                if !retained.is_some_and(|retained| retained.repeats(step)) {
                    return Err(Report::new(TransactionReportStoreError::ConflictingArchive));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn report(
        &self,
        identity: &TransactionPreviewIdentity,
    ) -> error_stack::Result<TransactionImpactReport, TransactionReportReadError> {
        let header = self
            .headers
            .get(identity)
            .ok_or_else(|| Report::new(TransactionReportReadError::UnknownRevision))?;
        let mut operations = Vec::with_capacity(header.operation_count);
        for index in 0..header.operation_count {
            let key = TransactionReportItemKey::new(identity, index);
            let operation = self.operations.get(&key).ok_or_else(|| {
                Report::new(TransactionReportReadError::MissingOperation { index })
            })?;
            operations.push(operation.restore(self)?);
        }
        let mut execution_steps = Vec::with_capacity(header.execution_step_count);
        for index in 0..header.execution_step_count {
            let key = TransactionReportItemKey::new(identity, index);
            let step = self.execution_steps.get(&key).ok_or_else(|| {
                Report::new(TransactionReportReadError::MissingExecutionStep { index })
            })?;
            execution_steps.push(step.restore(self)?);
        }
        TransactionImpactReport::new(
            header.domain.clone(),
            identity.position,
            identity.planning_basis,
            header.completeness.clone(),
            operations,
            execution_steps,
        )
        .map_err(|cause| cause.change_context(TransactionReportReadError::InvalidReport))
    }

    fn restore_topology(
        &self,
        topology: &StoredAffectedTopology,
    ) -> error_stack::Result<AffectedTopology, TransactionReportReadError> {
        Ok(AffectedTopology {
            before: self.restore_graph(topology.before)?,
            after: self.restore_graph(topology.after)?,
        })
    }

    fn restore_graph(
        &self,
        id: ImpactTopologyId,
    ) -> error_stack::Result<ImpactTopology, TransactionReportReadError> {
        let header = self
            .topology_headers
            .get(&id)
            .ok_or_else(|| Report::new(TransactionReportReadError::MissingTopology))?;
        let mut nodes = Vec::with_capacity(header.node_count);
        for index in 0..header.node_count {
            let key = ImpactTopologyItemKey::new(id, index);
            let node = self
                .topology_nodes
                .get(&key)
                .ok_or_else(|| Report::new(TransactionReportReadError::MissingTopology))?;
            nodes.push(node.clone());
        }
        let mut edges = Vec::with_capacity(header.edge_count);
        for index in 0..header.edge_count {
            let key = ImpactTopologyItemKey::new(id, index);
            let edge = self
                .topology_edges
                .get(&key)
                .ok_or_else(|| Report::new(TransactionReportReadError::MissingTopology))?;
            edges.push(edge.clone());
        }
        Ok(ImpactTopology {
            nodes: CanonicalImpactSet::new(nodes),
            edges: CanonicalImpactSet::new(edges),
        })
    }

    pub(crate) fn remove_transactions(&mut self, transaction_ids: &[String]) {
        let mut removed_report = false;
        for transaction_id in transaction_ids {
            let Some(revisions) = self.revisions.get(transaction_id).cloned() else {
                continue;
            };
            for identity in revisions.identities {
                removed_report |= self.remove_revision(&identity);
            }
            self.revisions.remove(transaction_id);
        }
        if removed_report {
            self.collect_unreferenced_topologies();
        }
    }

    pub(crate) fn retain_revision(&mut self, retained: &TransactionPreviewIdentity) {
        let Some(revisions) = self.revisions.get(&retained.transaction_id).cloned() else {
            return;
        };
        if !revisions.identities.contains(retained) {
            return;
        }
        if revisions.identities.len() == 1 && revisions.identities.first() == Some(retained) {
            return;
        }
        let mut removed_report = false;
        for identity in revisions
            .identities
            .into_iter()
            .filter(|identity| identity != retained)
        {
            removed_report |= self.remove_revision(&identity);
        }
        self.revisions.insert(
            retained.transaction_id.clone(),
            TransactionReportRevisionIndex {
                identities: vec![retained.clone()],
            },
        );
        if removed_report {
            self.collect_unreferenced_topologies();
        }
    }

    fn remove_revision(&mut self, identity: &TransactionPreviewIdentity) -> bool {
        let Some(header) = self.headers.get(identity).cloned() else {
            return false;
        };
        self.headers.remove(identity);
        for index in 0..header.operation_count {
            self.operations
                .remove(&TransactionReportItemKey::new(identity, index));
        }
        for index in 0..header.execution_step_count {
            self.execution_steps
                .remove(&TransactionReportItemKey::new(identity, index));
        }
        true
    }

    fn collect_unreferenced_topologies(&mut self) {
        let referenced = self
            .operations
            .values()
            .flat_map(StoredOperationImpactReport::graph_ids)
            .chain(
                self.execution_steps
                    .values()
                    .flat_map(StoredExecutionStepImpactReport::graph_ids),
            )
            .collect::<BTreeSet<_>>();
        self.topology_headers
            .retain(|id, _| referenced.contains(id));
        self.topology_nodes
            .retain(|key, _| referenced.contains(&key.topology));
        self.topology_edges
            .retain(|key, _| referenced.contains(&key.topology));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TransactionReportStoreError {
    #[error("transaction report archive is incomplete or internally inconsistent")]
    InvalidArchive,
    #[error("transaction report archive conflicts with retained content at the same identity")]
    ConflictingArchive,
    #[error("transaction report revision is unknown")]
    UnknownRevision,
    #[error("transaction report execution step does not match the frozen plan")]
    StepMismatch,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TransactionReportReadError {
    #[error("transaction report revision is unknown")]
    UnknownRevision,
    #[error("transaction report is missing operation record {index}")]
    MissingOperation { index: usize },
    #[error("transaction report is missing execution-step record {index}")]
    MissingExecutionStep { index: usize },
    #[error("transaction report is missing retained topology content")]
    MissingTopology,
    #[error("retained transaction report does not satisfy report invariants")]
    InvalidReport,
}

#[cfg(test)]
pub(crate) fn test_report(domain: &DomainName, operation_count: usize) -> TransactionImpactReport {
    test_report_with_completeness(
        domain,
        operation_count,
        nervix_models::ImpactPlanningBasis::new([1; 32]),
        ImpactReportCompleteness::Complete,
    )
}

#[cfg(test)]
fn test_report_with_completeness(
    domain: &DomainName,
    operation_count: usize,
    planning_basis: nervix_models::ImpactPlanningBasis,
    completeness: ImpactReportCompleteness,
) -> TransactionImpactReport {
    use meticulous::ResultExt as _;
    use nervix_models::{
        ActualExecutionStepImpact, AffectedTopology, AttributedImpactNode, BranchCoverage,
        CanonicalImpactSet, ImpactAttribution, ImpactEffects, ImpactNodeCoverage, ImpactTopology,
        ModelKind, ModelName, NodeRef, OperationImpactReport, PauseRequirement,
        PlannedExecutionStepImpact, TransactionOperation, TransactionOperationNumber,
        TransactionOperationRange, TransactionPosition,
    };

    let mut operations = Vec::with_capacity(operation_count);
    let mut steps = Vec::with_capacity(operation_count);
    for index in 0..operation_count {
        let number = TransactionOperationNumber::from_index(index)
            .assured("test report indexes are addressable operation numbers");
        let range = TransactionOperationRange::from_index_and_count(index, 1)
            .assured("each test report step contains one operation");
        let topology = ImpactTopology {
            nodes: CanonicalImpactSet::new([AttributedImpactNode {
                coverage: ImpactNodeCoverage::execution(
                    NodeRef::new(
                        ModelKind::Relay,
                        ModelName::parse("retained_report_relay")
                            .assured("the test relay is an identifier-shaped literal"),
                    ),
                    BranchCoverage::Unparametrized,
                ),
                attribution: ImpactAttribution::single(number),
            }]),
            edges: CanonicalImpactSet::default(),
        };
        let effects = ImpactEffects {
            topology: AffectedTopology {
                before: topology.clone(),
                after: topology,
            },
            ..ImpactEffects::default()
        };
        // The test commit plan creates one resource per operation, named by its index.
        let resource = nervix_models::ResourceName::parse(&format!("resource_{index}"))
            .assured("the bounded test index produces an identifier-shaped resource");
        operations.push(OperationImpactReport {
            number,
            operation: TransactionOperation::CreateResource {
                domain: domain.clone(),
                resource,
            },
            execution_step: range,
            completeness: ImpactReportCompleteness::Complete,
            reasons: Vec::new(),
            contribution: effects.clone(),
        });
        steps.push(ExecutionStepImpactReport::new(
            range,
            PlannedExecutionStepImpact {
                completeness: ImpactReportCompleteness::Complete,
                pause: PauseRequirement::NoPause,
                effects,
            },
            ActualExecutionStepImpact::unattempted(),
        ));
    }
    TransactionImpactReport::new(
        domain.clone(),
        TransactionPosition::new(operation_count),
        planning_basis,
        completeness,
        operations,
        steps,
    )
    .assured("the test report uses consecutive operations and matching steps")
}

#[cfg(test)]
pub(crate) fn test_report_archive(
    transaction_id: &str,
    domain: &DomainName,
    operation_count: usize,
) -> TransactionReportArchive {
    test_report_archive_with_basis(
        transaction_id,
        domain,
        operation_count,
        nervix_models::ImpactPlanningBasis::new([1; 32]),
    )
}

#[cfg(test)]
pub(crate) fn test_report_archive_with_basis(
    transaction_id: &str,
    domain: &DomainName,
    operation_count: usize,
    planning_basis: nervix_models::ImpactPlanningBasis,
) -> TransactionReportArchive {
    use meticulous::ResultExt as _;

    TransactionReportArchive::new(
        transaction_id.to_string(),
        test_report_with_completeness(
            domain,
            operation_count,
            planning_basis,
            ImpactReportCompleteness::Complete,
        ),
    )
    .assured("the test report topology can be archived")
}

#[cfg(test)]
pub(crate) fn test_incomplete_report_archive(
    transaction_id: &str,
    domain: &DomainName,
    operation_count: usize,
) -> TransactionReportArchive {
    test_incomplete_report_archive_with_basis(
        transaction_id,
        domain,
        operation_count,
        nervix_models::ImpactPlanningBasis::new([1; 32]),
    )
}

#[cfg(test)]
pub(crate) fn test_incomplete_report_archive_with_basis(
    transaction_id: &str,
    domain: &DomainName,
    operation_count: usize,
    planning_basis: nervix_models::ImpactPlanningBasis,
) -> TransactionReportArchive {
    use meticulous::ResultExt as _;
    use nervix_models::{ImpactDiagnostic, ImpactDiagnosticKind, TransactionOperationNumber};

    let completeness = ImpactReportCompleteness::incomplete(vec![ImpactDiagnostic {
        kind: ImpactDiagnosticKind::Planning,
        operation: (operation_count > 0).then(|| {
            TransactionOperationNumber::from_index(0)
                .assured("the first test operation is addressable")
        }),
        message: "test planning input is incomplete".to_string(),
    }])
    .assured("the incomplete test report supplies a diagnostic");
    TransactionReportArchive::new(
        transaction_id.to_string(),
        test_report_with_completeness(domain, operation_count, planning_basis, completeness),
    )
    .assured("the incomplete test report topology can be archived")
}

#[cfg(test)]
pub(crate) fn assert_count_archives(count: usize) {
    use meticulous::ResultExt as _;

    use crate::archive_count_tests::assert_round_trip;

    let domain = DomainName::parse("tenant").assured("the literal follows the name rule");
    let mut header = test_report_archive("count-transaction", &domain, 1).header;
    header.operation_count = count;
    header.execution_step_count = 0;
    assert_round_trip(&header);
    header.operation_count = 0;
    header.execution_step_count = count;
    assert_round_trip(&header);
    assert_round_trip(&ImpactTopologyHeader {
        node_count: count,
        edge_count: 0,
    });
    assert_round_trip(&ImpactTopologyHeader {
        node_count: 0,
        edge_count: count,
    });
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        ActualExecutionStepImpact, DomainName, ExecutionStepOutcome, ImpactEffects,
        PauseRequirement,
    };

    use super::*;

    fn domain(name: &str) -> DomainName {
        DomainName::parse(name).assured("the test domain is an identifier-shaped literal")
    }

    #[test]
    fn reports_round_trip_update_steps_and_deduplicate_topology() {
        let domain = domain("tenant");
        let expected = test_report(&domain, 2);
        let archive = TransactionReportArchive::new("tx".to_string(), expected.clone())
            .assured("the test report topology can be archived");
        let identity = archive.identity().clone();
        let mut records = TransactionReportRecords::default();

        records
            .insert(archive)
            .assured("a valid report revision can be retained");

        assert_eq!(
            records
                .report(&identity)
                .assured("the retained report can be assembled"),
            expected
        );
        assert_eq!(records.headers.len(), 1);
        assert_eq!(records.operations.len(), 2);
        assert_eq!(records.execution_steps.len(), 2);
        assert_eq!(records.topology_headers.len(), 3);

        let mut applied = records
            .report(&identity)
            .assured("the retained report can be assembled")
            .execution_steps()[0]
            .clone();
        *applied.actual_mut() = ActualExecutionStepImpact {
            outcome: ExecutionStepOutcome::Applied,
            quiescence: Vec::new(),
            effects: ImpactEffects::default(),
        };
        records
            .replace_execution_step(&identity, applied)
            .assured("the matching frozen step can record its actual outcome");
        assert!(matches!(
            records
                .report(&identity)
                .assured("the updated report can be assembled")
                .execution_steps()[0]
                .actual()
                .outcome,
            ExecutionStepOutcome::Applied
        ));
        assert_eq!(records.topology_headers.len(), 3);
    }

    #[test]
    fn commit_plan_must_match_the_complete_planned_step() {
        let domain = domain("tenant");
        let archive = test_report_archive("tx", &domain, 1);
        let plan = crate::transaction::test_commit_plan("tx", 1);
        assert!(archive.matches_commit_plan(&plan));

        let mut changed = plan;
        let impact = &changed.steps[0].impact;
        let mut planned = impact.planned().clone();
        planned.pause = PauseRequirement::Domain { domain };
        changed.steps[0].impact =
            ExecutionStepImpactReport::new(impact.operations(), planned, impact.actual().clone());
        assert!(!archive.matches_commit_plan(&changed));
    }

    #[test]
    fn revisions_are_retained_exactly_until_transaction_cleanup() {
        let domain = domain("tenant");
        let first = test_report_archive("tx", &domain, 1);
        let current = test_report_archive("tx", &domain, 2);
        let first_identity = first.identity().clone();
        let current_identity = current.identity().clone();
        let mut records = TransactionReportRecords::default();

        records
            .insert(first)
            .assured("the first report revision can be retained");
        records
            .insert(current)
            .assured("the current report revision can be retained");
        assert_eq!(records.headers.len(), 2);
        assert!(records.has_consistent_revision_index());

        records.retain_revision(&current_identity);
        let Err(error) = records.report(&first_identity) else {
            panic!("retaining the current revision removes the prior revision");
        };
        assert_eq!(
            error.current_context(),
            &TransactionReportReadError::UnknownRevision
        );
        assert!(records.report(&current_identity).is_ok());
        assert_eq!(records.headers.len(), 1);
        assert_eq!(records.topology_headers.len(), 3);
        assert!(records.has_consistent_revision_index());

        records.remove_transactions(&["tx".to_string()]);
        let Err(error) = records.report(&current_identity) else {
            panic!("removing the transaction removes its retained report");
        };
        assert_eq!(
            error.current_context(),
            &TransactionReportReadError::UnknownRevision
        );
        assert_eq!(records.headers.len(), 0);
        assert_eq!(records.operations.len(), 0);
        assert_eq!(records.execution_steps.len(), 0);
        assert_eq!(records.topology_headers.len(), 0);
        assert!(records.has_consistent_revision_index());
    }

    #[test]
    fn revision_index_is_required_for_retained_reports() {
        let domain = domain("tenant");
        let archive = test_report_archive("tx", &domain, 1);
        let mut records = TransactionReportRecords::default();
        records
            .insert(archive)
            .assured("the report revision can be retained");
        assert!(records.has_consistent_revision_index());

        records.revisions = Records::default();
        assert!(!records.has_consistent_revision_index());
    }

    #[test]
    fn conflicting_revision_does_not_change_retained_records() {
        let tenant = domain("tenant");
        let archive = test_report_archive("tx", &tenant, 1);
        let mut conflicting = archive.clone();
        conflicting.header.domain = domain("other");
        let mut records = TransactionReportRecords::default();
        records
            .insert(archive)
            .assured("the first report revision can be retained");
        let preceding = records.clone();

        let Err(error) = records.insert(conflicting) else {
            panic!("a conflicting report revision must be rejected");
        };
        assert_eq!(
            error.current_context(),
            &TransactionReportStoreError::ConflictingArchive
        );
        assert_eq!(records, preceding);
    }

    #[test]
    fn archives_reject_topology_content_under_another_identity() {
        let domain = domain("tenant");
        let mut archive = test_report_archive("tx", &domain, 1);
        let graph = archive
            .graphs
            .first_mut()
            .assured("every report archives its empty topology");
        graph.id = ImpactTopologyId([9; 32]);

        let Err(error) = TransactionReportRecords::default().insert(archive) else {
            panic!("a topology stored under another content identity must be rejected");
        };
        assert_eq!(
            error.current_context(),
            &TransactionReportStoreError::InvalidArchive
        );
    }
}
