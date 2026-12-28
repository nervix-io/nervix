//! What one unit of a materialized relay holds: its complete counts, and its keys while the
//! relay's partitions move.
//!
//! Layer: data plane.
//! - **Owns.** Walking one unit's installed or stored records for an operator's count, and the
//!   memory a listing of their keys takes.
//! - **Depends on.** Typed placements, the relay's published state, the stored copy of one unit's
//!   state and bounded execution.
//! - **Must not know.** Models, Plexus, sessions, how a table's rows are read or how counts are
//!   presented.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "operator inspections walk published rows on explicit request"
    )
)]

use std::collections::BTreeMap;

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_execution::{Cancellation, CpuForm, CpuSemaphore, Executor, MemoryClass, Reservation};
use nervix_interconnect::MaterializedPartitionFilter;
use nervix_models::{
    BranchKeyFingerprint, DomainName, ModelKind, NodeRef, ParametrizerName,
    ParametrizerPartitionEpoch, RelayName, ResolvedParametrization, StateInspectionCounts,
    StateInspectionKeyCatalog, StatePartitioning, Unit,
};
use nervix_primitives::sync::{Arc, StdArc};

use super::{
    BranchKey, DomainRoutingSnapshot, Runtime, RuntimeStateKind, RuntimeStatePlacement,
    processor_state_inspection::held_row_bytes, state_count::StateCount,
};
use crate::runtime_schema::RuntimeRow;

#[cfg(test)]
#[path = "state_inspection_read_tests.rs"]
mod tests;

#[derive(Debug, thiserror::Error)]
pub(crate) enum StateCountError {
    #[error("the materialized state assignment is not ready")]
    NotReady,
    #[error("the count could not obtain bounded execution or memory")]
    Admission,
    #[error("the stored generation could not be read")]
    Stored,
    #[error("the keys of the unit take more memory than their reader keeps for them")]
    KeysTooLarge,
    #[error("the keys of the unit changed since their reader learned of them")]
    KeysChanged,
}

type CountResult<T> = Result<T, Report<StateCountError>>;

impl Runtime {
    pub(crate) fn inspection_executor(&self) -> &Executor {
        &self.inner.executor
    }

    pub(crate) fn state_inspection_settings(&self) -> super::StateInspectionSettings {
        self.inner.inspection_settings
    }

    /// Counts every record `unit` of `relay` holds on this node and what they take, except the
    /// copies `filter` leaves to another unit while the relay's partitions move.
    ///
    /// The count copies nothing and holds up no work on the state: it reads the one publication of
    /// the unit's branches it finds, and each branch's row as it stands when its turn comes.
    pub(crate) async fn count_materialized_state(
        &self,
        executor: &Executor,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        filter: Option<MaterializedPartitionFilter>,
    ) -> CountResult<StateInspectionCounts> {
        let count = RecordCount::new(filter);
        let count = self
            .visit_unit_records(executor, domain, relay, unit, count)
            .await?;
        count.finish()
    }

    /// Names the key of every record `unit` of `relay` holds on this node, within `max_bytes` of
    /// memory. The caller runs it within an allowance of the bulk class: the catalog's charge draws
    /// from a share the caller waited for while it held nothing.
    pub(crate) async fn materialized_key_catalog(
        &self,
        executor: &Executor,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        max_bytes: u64,
    ) -> CountResult<StateInspectionKeyCatalog> {
        let form = self.key_catalog_form(domain, relay)?;
        let charge = executor
            .reserve(MemoryClass::Commands, 1)
            .await
            .change_context(StateCountError::Admission)?;
        let listing = KeyListing {
            form,
            catalog: form.catalog(),
            expected: 0,
            max_bytes,
            charge,
        };
        let listing = self
            .visit_unit_records(executor, domain, relay, unit, listing)
            .await?;
        Ok(listing.catalog)
    }

    /// The form that holds every key a unit of `relay` can have on this node.
    fn key_catalog_form(
        &self,
        domain: &DomainName,
        relay: &RelayName,
    ) -> CountResult<KeyCatalogForm> {
        let not_ready = || Report::new(StateCountError::NotReady);
        let execution = self.inner.executions.get(domain).ok_or_else(not_ready)?;
        let revision = &execution.revision;
        let relay = NodeRef::new(ModelKind::Relay, relay.clone());
        let installed = revision.nodes.get(&relay).ok_or_else(not_ready)?;
        Ok(KeyCatalogForm::of(
            installed.resolved_parametrization.as_ref(),
            &revision.partition_epochs,
        ))
    }

    /// Shows `visitor` every record this node holds for `unit` of `relay`: those of the states
    /// installed for the unit or, when the domain is stopped, those this node last stored.
    async fn visit_unit_records<V: RecordVisitor>(
        &self,
        executor: &Executor,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        visitor: V,
    ) -> CountResult<V> {
        let placement = self
            .owner_state_placement_for_unit(
                domain,
                RuntimeStateKind::MaterializedRelay,
                ModelKind::Relay,
                relay,
                unit,
                None,
            )
            .change_context(StateCountError::NotReady)?;
        let routing = self
            .domain_routing(domain)
            .ok_or_else(|| Report::new(StateCountError::NotReady))?
            .load_full();
        let visible = VisibleRecords {
            runtime: self.clone(),
            routing,
            placement,
        };
        let relay = relay.clone();
        let (visible, visitor, installed) = run_count(executor, move |cancellation| {
            let mut visitor = visitor;
            let installed = visible.visit_installed(&relay, unit, &mut visitor, cancellation)?;
            Ok((visible, visitor, installed))
        })
        .await?;
        if installed {
            return Ok(visitor);
        }
        // The copy a running domain's node stored can be from before the unit was here last.
        if !self.has_stopped_execution(domain) {
            return Err(Report::new(StateCountError::NotReady));
        }
        let stored = self
            .open_stored_materialized_snapshot(executor, None, &visible.placement)
            .await
            .change_context(StateCountError::Stored)?;
        let Some(stored) = stored else {
            return Ok(visitor);
        };
        run_count(executor, move |cancellation| {
            let mut visitor = visitor;
            visitor.expect(stored.records.len())?;
            for record in &stored.records {
                visible.visit(
                    &record.branch,
                    &record.row,
                    Holding::Stored,
                    &mut visitor,
                    cancellation,
                )?;
            }
            Ok(visitor)
        })
        .await
    }
}

/// Runs one walk over a unit's records as a job of its own, which holds nothing but its place.
async fn run_count<T: Send + 'static>(
    executor: &Executor,
    walk: impl FnOnce(&Cancellation) -> CountResult<T> + Send + 'static,
) -> CountResult<T> {
    let job = executor
        .reserve(MemoryClass::Commands, 1)
        .await
        .change_context(StateCountError::Admission)?;
    executor
        .run(
            CpuForm::Behind(CpuSemaphore::Control),
            job,
            move |_job, cancellation| walk(cancellation),
        )
        .await
        .change_context(StateCountError::Admission)?
}

/// Where a unit's records stand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Holding {
    /// In a state installed on this node, which keeps them in memory.
    Installed,
    /// In the copy this node last stored.
    Stored,
}

/// What a walk over one unit's records takes from them.
trait RecordVisitor: Send + 'static {
    /// Learns, before the records of one state are shown, the most that state holds.
    fn expect(&mut self, records: usize) -> CountResult<()>;

    /// Takes one record that the unit's placement sees.
    fn visit(
        &mut self,
        branch: &Option<BranchKey>,
        row: &RuntimeRow,
        holding: Holding,
    ) -> CountResult<()>;
}

/// The records of one unit that its placement sees.
struct VisibleRecords {
    runtime: Runtime,
    routing: StdArc<DomainRoutingSnapshot>,
    placement: RuntimeStatePlacement,
}

impl VisibleRecords {
    /// Shows `visitor` the records of every state installed for `unit` and tells whether there is
    /// one.
    fn visit_installed(
        &self,
        relay: &RelayName,
        unit: Unit,
        visitor: &mut impl RecordVisitor,
        cancellation: &Cancellation,
    ) -> CountResult<bool> {
        let reads = self
            .routing
            .materialized_stream_reads
            .get(relay)
            .ok_or_else(|| Report::new(StateCountError::NotReady))?;
        let mut installed = false;
        reads.visit_unit_states(unit, |_branch, state| {
            installed = true;
            state.with_rows(|most, rows| {
                visitor.expect(most)?;
                for (branch, row) in rows {
                    self.visit(branch, &row, Holding::Installed, visitor, cancellation)?;
                }
                Ok::<_, Report<StateCountError>>(())
            })
        })?;
        Ok(installed)
    }

    fn visit(
        &self,
        branch: &Option<BranchKey>,
        row: &RuntimeRow,
        holding: Holding,
        visitor: &mut impl RecordVisitor,
        cancellation: &Cancellation,
    ) -> CountResult<()> {
        cancellation
            .check()
            .change_context(StateCountError::Admission)?;
        let visible = self.runtime.materialized_stream_key_is_visible(
            Some(&self.routing),
            &self.placement,
            branch,
        );
        if visible {
            visitor.visit(branch, row, holding)?;
        }
        Ok(())
    }
}

/// The complete counts of one unit, as its records are shown to it.
struct RecordCount {
    count: StateCount,
    /// The batches measured so far. The rows of one batch share its columns, which count once.
    batches: ahash::HashSet<usize>,
    choice: Option<CopyChoice>,
}

impl RecordCount {
    fn new(filter: Option<MaterializedPartitionFilter>) -> Self {
        Self {
            count: StateCount::default(),
            batches: ahash::HashSet::default(),
            choice: filter.map(|filter| CopyChoice { filter, shown: 0 }),
        }
    }

    fn finish(self) -> CountResult<StateInspectionCounts> {
        if let Some(choice) = &self.choice
            && !choice.saw_every_key()
        {
            return Err(Report::new(StateCountError::KeysChanged));
        }
        Ok(self.count.finish())
    }
}

impl RecordVisitor for RecordCount {
    fn expect(&mut self, _records: usize) -> CountResult<()> {
        Ok(())
    }

    fn visit(
        &mut self,
        branch: &Option<BranchKey>,
        row: &RuntimeRow,
        holding: Holding,
    ) -> CountResult<()> {
        if let Some(choice) = &mut self.choice
            && let Some(key) = branch
            && !choice.counts(key)?
        {
            return Ok(());
        }
        if holding == Holding::Installed {
            let memory = &mut self.count.memory;
            memory.add_private(super::materialized_state::materialized_identity_bytes(
                branch,
            ));
            memory.add_private(super::state_memory::slots::<RuntimeRow>(1));
            let batch = row.batch();
            if self.batches.insert(Arc::as_ptr(batch).addr()) {
                memory.include_input(batch);
            }
        }
        self.count.add_branch(branch);
        self.count.add_rows(1, held_row_bytes(row));
        Ok(())
    }
}

/// Which copies of its keys a unit counts while the relay's partitions move.
struct CopyChoice {
    filter: MaterializedPartitionFilter,
    /// How many keys the unit has shown so far.
    shown: usize,
}

impl CopyChoice {
    /// Whether this unit's copy of `key` is the one to count. A key the unit did not name when its
    /// reader chose between the copies ends the count: another unit may hold a newer copy of it.
    fn counts(&mut self, key: &BranchKey) -> CountResult<bool> {
        let fingerprint = key.fingerprint();
        if !self
            .filter
            .catalog
            .names(&fingerprint, key.inherited_origin())
        {
            return Err(Report::new(StateCountError::KeysChanged));
        }
        self.shown = self
            .shown
            .checked_add(1)
            .assured("a unit's records lie in this node's address space");
        Ok(!self.filter.excluded.contains(&fingerprint))
    }

    /// Whether the unit still holds every key it named.
    fn saw_every_key(&self) -> bool {
        self.shown == self.filter.catalog.len()
    }
}

/// The catalog of one unit's keys, as its records are shown to it.
struct KeyListing {
    form: KeyCatalogForm,
    catalog: StateInspectionKeyCatalog,
    /// The most keys the states shown so far hold, which the charge has room for.
    expected: usize,
    max_bytes: u64,
    charge: Reservation,
}

impl RecordVisitor for KeyListing {
    fn expect(&mut self, records: usize) -> CountResult<()> {
        let too_large = || Report::new(StateCountError::KeysTooLarge);
        self.expected = self.expected.checked_add(records).ok_or_else(too_large)?;
        let bytes = self.form.bytes(self.expected).ok_or_else(too_large)?;
        if bytes > self.max_bytes {
            return Err(too_large());
        }
        self.charge
            .grow_to(bytes.max(1))
            .change_context(StateCountError::Admission)
    }

    fn visit(
        &mut self,
        branch: &Option<BranchKey>,
        _row: &RuntimeRow,
        _holding: Holding,
    ) -> CountResult<()> {
        let Some(key) = branch else {
            return Ok(());
        };
        let origin = key.inherited_origin();
        if origin.is_some() && self.form == KeyCatalogForm::Direct {
            // The relay's partitions became those of an external system after the listing chose its
            // form, and the catalog's charge covers no origins.
            return Err(Report::new(StateCountError::KeysChanged));
        }
        self.catalog.insert(key.fingerprint(), origin);
        Ok(())
    }
}

/// Which of its two representations a relay's key catalog takes
/// ([`StateInspectionKeyCatalog`]). A key carries the origin it was admitted under when an external
/// system decided its partition, and none when its own values did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum KeyCatalogForm {
    /// The ordered set of the fingerprints of keys without an origin.
    Direct,
    /// The boxed ordered map of the keys' fingerprints to the origins of those that have one.
    Inherited,
}

impl KeyCatalogForm {
    /// The form the catalog of a relay with `parametrization` takes while the parametrizers of its
    /// domain are in `epochs`. When a change of the partitions also changes who decides them, a
    /// unit holds keys of both kinds until all of them have moved.
    fn of(
        parametrization: Option<&ResolvedParametrization>,
        epochs: &BTreeMap<ParametrizerName, ParametrizerPartitionEpoch>,
    ) -> Self {
        let partitioning = StatePartitioning::of(parametrization, epochs);
        if let StatePartitioning::Partitions { count, .. } = partitioning
            && count.is_inherited()
        {
            return Self::Inherited;
        }
        if let Some(parametrization) = parametrization
            && let Some(parametrizer) = parametrization.parametrizer()
            && let Some(epoch) = epochs.get(parametrizer)
            && let Some(transition) = &epoch.transition
            && transition.previous.is_inherited()
        {
            return Self::Inherited;
        }
        Self::Direct
    }

    /// An empty catalog of this form. It keeps the form, whichever keys it takes.
    fn catalog(self) -> StateInspectionKeyCatalog {
        match self {
            Self::Direct => StateInspectionKeyCatalog::default(),
            Self::Inherited => StateInspectionKeyCatalog::Inherited(Box::default()),
        }
    }

    /// The most a catalog of this form holds for `keys` keys, by its representation, or nothing
    /// when that does not fit a `u64`.
    pub(in crate::runtime) fn bytes(self, keys: usize) -> Option<u64> {
        type Origin = Option<nervix_models::InheritedPartitionOrigin>;
        match self {
            Self::Direct => {
                crate::std_collection_memory::btree_map_bytes::<BranchKeyFingerprint, ()>(keys)
            }
            Self::Inherited => {
                let map = crate::std_collection_memory::btree_map_bytes::<
                    BranchKeyFingerprint,
                    Origin,
                >(keys)?;
                let boxed = u64::try_from(std::mem::size_of::<
                    std::collections::BTreeMap<BranchKeyFingerprint, Origin>,
                >())
                .ok()?;
                map.checked_add(boxed)
            }
        }
    }
}
