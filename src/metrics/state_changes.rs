//! Layer: engines and infrastructure.
//! Owns: `nervix_state_rows_changed_total`, the rows statements changed in the state each graph
//! node keeps, by table, operation and how the statement ended; its collector and its `DESCRIBE`
//! lines.
//! Depends on: the state table vocabulary, node references, Prometheus and the primitive
//! synchronization boundary.
//! Must not know: how a statement finds or changes rows, or what it answers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "records supplied state change observations")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    ChangedStateTable, ClusterNodeName, DomainName, DomainNodeRef, FieldName, NodeRef,
    StateChangeOperation, StateTable,
};
use nervix_primitives::{
    collections::{DashMap, dash_map::Entry},
    sync::{
        Arc, StdArc, StdWeak,
        atomic::{AtomicU64, Ordering},
        blocking::Mutex,
    },
};
use prometheus::{
    Registry,
    core::{Collector, Desc},
    proto::{MetricFamily, MetricType},
};
use strum::{AsRefStr, EnumIter, IntoEnumIterator as _};

use super::{RuntimeMetrics, message_errors::counter_series};

const STATE_ROWS_CHANGED_TOTAL: &str = "nervix_state_rows_changed_total";
const STATE_ROWS_CHANGED_HELP: &str = "Total rows statements changed in the state a graph node \
                                       keeps, by the state table, the operation and how the \
                                       statement ended where it changed them.";
/// The family's labels, sorted by name as the registry renders the labels of every family.
const LABEL_NAMES: [&str; 6] = [
    "domain",
    "node",
    "node_kind",
    "operation",
    "outcome",
    "table",
];

/// How the statement that changed rows ended where it changed them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, AsRefStr, EnumIter)]
#[strum(serialize_all = "snake_case")]
pub(crate) enum ChangedRowsOutcome {
    /// It was done with every branch it reached there.
    Applied,
    /// It ended before it reached every branch: it was called off, or its target was redefined.
    Cancelled,
    /// At least one branch could not be changed. The rows counted are those of the others.
    Failed,
}

/// Rows a statement changed in one state table of a graph node.
#[derive(Debug, Clone)]
pub(crate) struct ChangedRows {
    pub(crate) table: ChangedStateTable,
    pub(crate) operation: StateChangeOperation,
    pub(crate) outcome: ChangedRowsOutcome,
    pub(crate) rows: u64,
}

/// Every graph node's counters, which a domain resolves when its revision is installed and an
/// observer reads.
#[derive(Debug)]
pub(crate) struct StateChangeMetrics {
    /// Only the handles an installed revision retains keep a node's counters alive.
    nodes: DashMap<DomainNodeRef, StdWeak<NodeCells>>,
    descriptor: Desc,
}

impl StateChangeMetrics {
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "registers the family's collector once per node")
    )]
    pub(super) fn register(registry: &Registry) -> Arc<Self> {
        let descriptor = Desc::new(
            STATE_ROWS_CHANGED_TOTAL.to_owned(),
            STATE_ROWS_CHANGED_HELP.to_owned(),
            LABEL_NAMES.map(str::to_owned).to_vec(),
            Default::default(),
        )
        .assured("the state change family's name, help and label names are fixed identifiers");
        let metrics = Arc::new(Self {
            nodes: DashMap::default(),
            descriptor,
        });
        registry
            .register(Box::new(StateChangeCollector {
                metrics: metrics.clone(),
            }))
            .assured("the state change family registers once per node");
        metrics
    }

    /// The counters of `node`, shared by every holder that resolves them while one is alive.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "binds a node's retained counters once")
    )]
    fn node(metrics: &Arc<Self>, node: DomainNodeRef) -> NodeStateChanges {
        match metrics.nodes.entry(node.clone()) {
            Entry::Occupied(mut entry) => {
                if let Some(cells) = entry.get().upgrade() {
                    return NodeStateChanges(cells);
                }
                let cells = NodeCells::new(metrics.clone(), node);
                entry.insert(StdArc::downgrade(&cells));
                NodeStateChanges(cells)
            }
            Entry::Vacant(entry) => {
                let cells = NodeCells::new(metrics.clone(), node);
                entry.insert(StdArc::downgrade(&cells));
                NodeStateChanges(cells)
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "withdraws the exact final node recorder")
    )]
    fn retire(&self, node: &DomainNodeRef, identity: *const NodeCells) {
        if let Entry::Occupied(entry) = self.nodes.entry(node.clone())
            && std::ptr::eq(entry.get().as_ptr(), identity)
        {
            entry.remove();
        }
    }

    /// Every counter that counted a row, as the family's series.
    #[cfg_attr(
        nervix_lint,
        nervix::context(observer, reason = "renders retained counters at a scrape")
    )]
    fn family(&self) -> MetricFamily {
        let mut family = MetricFamily::default();
        family.set_name(self.descriptor.fq_name.clone());
        family.set_help(self.descriptor.help.clone());
        family.set_field_type(MetricType::COUNTER);
        // The live nodes are taken out of the map before anything is rendered: a node whose last
        // other holder drops meanwhile retires through the map, which must not still be locked by
        // this iteration then.
        let mut live = Vec::new();
        for entry in self.nodes.iter() {
            if let Some(cells) = entry.value().upgrade() {
                live.push(cells);
            }
        }
        let mut metrics = Vec::new();
        for cells in &live {
            let node = &cells.node.node;
            for counted in cells.counted() {
                // In `LABEL_NAMES` order, sorted by name as every family of the registry renders.
                let labels = [
                    ("domain", cells.node.domain.as_str()),
                    ("node", node.identifier.as_str()),
                    ("node_kind", node.kind.as_str()),
                    ("operation", counted.operation.as_str()),
                    ("outcome", counted.outcome.as_ref()),
                    ("table", counted.table.name()),
                ];
                metrics.push(counter_series(labels, counted.rows));
            }
        }
        drop(live);
        family.set_metric(metrics);
        family
    }
}

/// One graph node's counters, which the installed revision that declares the node holds. It is a
/// standard `Arc` because the family's map keeps only a weak reference to the cells, so that the
/// node's series leave with its last holder.
#[derive(Debug, Clone)]
pub(crate) struct NodeStateChanges(StdArc<NodeCells>);

impl NodeStateChanges {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "the guest state-table change counters of one WASM processor",
            bound = "at most MAX_STATE_TABLES * 2 declared guest tables and operations, no await",
            reason = "guest-declared tables are bounded per module version and counted in memory"
        )
    )]
    pub(crate) fn count(&self, changed: ChangedRows) {
        if changed.rows == 0 {
            return;
        }
        match changed.table {
            ChangedStateTable::Builtin(table) => {
                // The changes the tables of one kind of graph node accept bound the search.
                let cell = self
                    .0
                    .cells
                    .iter()
                    .find(|cell| cell.table == table && cell.operation == changed.operation)
                    .verified("rows change only as the table's declaration accepts");
                // A standalone counter: it orders nothing else, and an observer reads whatever
                // total it finds.
                cell.rows(changed.outcome)
                    .fetch_add(changed.rows, Ordering::Relaxed);
            }
            ChangedStateTable::Guest(table) => {
                let mut guest_cells = self.0.guest_cells.lock();
                let cell = if let Some(existing) = guest_cells
                    .iter()
                    .find(|cell| cell.table == table && cell.operation == changed.operation)
                {
                    existing
                } else {
                    guest_cells.push(GuestChangeCell {
                        table,
                        operation: changed.operation,
                        applied: AtomicU64::new(0),
                        cancelled: AtomicU64::new(0),
                        failed: AtomicU64::new(0),
                    });
                    guest_cells
                        .last()
                        .verified("pushed a guest change cell right above")
                };
                cell.rows(changed.outcome)
                    .fetch_add(changed.rows, Ordering::Relaxed);
            }
        }
    }

    /// The `DESCRIBE` lines of the rows statements changed on `physical_node`, or nothing when they
    /// changed none.
    pub(crate) fn describe_lines(&self, physical_node: Option<&ClusterNodeName>) -> Vec<String> {
        let mut lines = Vec::new();
        for counted in self.0.counted() {
            if lines.is_empty() {
                lines.push("state_changes:".to_string());
            }
            lines.push(format!(
                "  state_rows_changed_total table={} operation={} outcome={} physical_node={} \
                 total={}",
                counted.table.name(),
                counted.operation.as_str(),
                counted.outcome.as_ref(),
                super::physical_node_label(physical_node),
                counted.rows
            ));
        }
        lines
    }
}

#[derive(Debug)]
struct NodeCells {
    metrics: Arc<StateChangeMetrics>,
    node: DomainNodeRef,
    /// One cell for each change a table of the node's kind accepts.
    cells: Vec<ChangeCell>,
    /// One cell for each guest-declared table and operation of a WASM processor.
    guest_cells: Mutex<Vec<GuestChangeCell>>,
}

/// The rows one operation changed in one built-in table.
#[derive(Debug)]
struct ChangeCell {
    table: StateTable,
    operation: StateChangeOperation,
    applied: AtomicU64,
    cancelled: AtomicU64,
    failed: AtomicU64,
}

/// The rows one operation changed in one guest-declared WASM table.
#[derive(Debug)]
struct GuestChangeCell {
    table: FieldName,
    operation: StateChangeOperation,
    applied: AtomicU64,
    cancelled: AtomicU64,
    failed: AtomicU64,
}

impl GuestChangeCell {
    fn rows(&self, outcome: ChangedRowsOutcome) -> &AtomicU64 {
        match outcome {
            ChangedRowsOutcome::Applied => &self.applied,
            ChangedRowsOutcome::Cancelled => &self.cancelled,
            ChangedRowsOutcome::Failed => &self.failed,
        }
    }
}

impl NodeCells {
    fn new(metrics: Arc<StateChangeMetrics>, node: DomainNodeRef) -> StdArc<Self> {
        let mut cells = Vec::new();
        for table in node.node.kind.state_tables() {
            for &operation in table.accepted_changes() {
                cells.push(ChangeCell {
                    table,
                    operation,
                    applied: AtomicU64::new(0),
                    cancelled: AtomicU64::new(0),
                    failed: AtomicU64::new(0),
                });
            }
        }
        StdArc::new(Self {
            metrics,
            node,
            cells,
            guest_cells: Mutex::new(Vec::new()),
        })
    }

    /// Every counter that counted a row, with its total.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            key = "the guest state-table change counters of one WASM processor",
            bound = "at most MAX_STATE_TABLES * 2 declared guest tables and operations, no await",
            reason = "scraping copies the bounded guest-table totals without awaiting"
        )
    )]
    fn counted(&self) -> Vec<ChangedRows> {
        let mut counted = Vec::new();
        for cell in &self.cells {
            for outcome in ChangedRowsOutcome::iter() {
                let rows = cell.rows(outcome).load(Ordering::Relaxed);
                if rows > 0 {
                    counted.push(ChangedRows {
                        table: ChangedStateTable::Builtin(cell.table),
                        operation: cell.operation,
                        outcome,
                        rows,
                    });
                }
            }
        }
        let guest_cells = self.guest_cells.lock();
        for cell in guest_cells.iter() {
            for outcome in ChangedRowsOutcome::iter() {
                let rows = cell.rows(outcome).load(Ordering::Relaxed);
                if rows > 0 {
                    counted.push(ChangedRows {
                        table: ChangedStateTable::Guest(cell.table.clone()),
                        operation: cell.operation,
                        outcome,
                        rows,
                    });
                }
            }
        }
        counted
    }
}

impl Drop for NodeCells {
    fn drop(&mut self) {
        self.metrics.retire(&self.node, std::ptr::from_ref(self));
    }
}

impl ChangeCell {
    fn rows(&self, outcome: ChangedRowsOutcome) -> &AtomicU64 {
        match outcome {
            ChangedRowsOutcome::Applied => &self.applied,
            ChangedRowsOutcome::Cancelled => &self.cancelled,
            ChangedRowsOutcome::Failed => &self.failed,
        }
    }
}

#[derive(Debug)]
struct StateChangeCollector {
    metrics: Arc<StateChangeMetrics>,
}

impl Collector for StateChangeCollector {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.metrics.descriptor]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        vec![self.metrics.family()]
    }
}

impl RuntimeMetrics {
    /// The counters of the rows statements change in the state `node` of `domain` keeps, which an
    /// installed revision resolves once and retains.
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "binds a node's retained counters once")
    )]
    pub(crate) fn node_state_changes(
        &self,
        domain: &DomainName,
        node: &NodeRef,
    ) -> NodeStateChanges {
        StateChangeMetrics::node(
            &self.series.state_changes,
            DomainNodeRef::new(domain.clone(), node.clone()),
        )
    }
}

#[cfg(test)]
#[path = "state_changes_tests.rs"]
mod tests;
