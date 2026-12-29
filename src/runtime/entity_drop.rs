//! Destroying, at once, the entities a committed revision drops from a running domain on this
//! node, and the report of what each destruction discarded.
//!
//! Layer: data plane.
//!
//! - **Owns.** Finding the entities this node's installed execution runs that the desired revision
//!   no longer declares; disconnecting each from the relays it reads before destroying it; the
//!   release, as done, of every message share a destroyed entity held, counted by kind; and the
//!   drop ledger this node keeps until the change's coordinator collects it.
//! - **Depends on.** The installed domain execution, its relay boundary services, each entity's
//!   task owner and the acknowledgement tree.
//! - **Must not know.** Consensus, the statement that dropped an entity, or how an answer presents
//!   what was discarded.
//!
//! A drop waits for nothing a dropped entity holds. The entity's share of each message it held is
//! released as done, so a source whose message the relay's other consumers delivered hears it
//! acknowledged, and no error record is written. The entities that stay keep running.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a node destroys each dropped entity once, as it applies the revision that \
                  dropped it, and records the drop in its ledger then"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use nervix_interconnect::entity_drop::{DropReportAnswer, DroppedRelayMessages, NodeDropReport};
use nervix_models::{DiscardedWork, DiscardedWorkKind, NodeRef};

use super::{relay_repartition::InstalledRegistrations, scheduled_node::PlacementTasks, *};
use crate::emitter_execution_plan::EmitterInputUnits;

/// What one dropped entity's runtime on this node released as done when it was destroyed,
/// counted by kind. A kind it held nothing of is absent.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct DiscardedWorkCounts {
    counts: BTreeMap<DiscardedWorkKind, u64>,
}

impl DiscardedWorkCounts {
    /// Counts `items` more of `kind`. Nothing is recorded for none.
    pub(super) fn add(&mut self, kind: DiscardedWorkKind, items: u64) {
        if items == 0 {
            return;
        }
        let total = self.counts.entry(kind).or_default();
        *total = total
            .checked_add(items)
            .assured("the messages one entity holds on one node are fewer than u64::MAX");
    }

    /// Releases every row of `batch` as done and counts the rows as `kind`.
    pub(super) fn release_batch(&mut self, kind: DiscardedWorkKind, batch: RelayRecordBatch) {
        let rows: u64 = batch.acks.len().arch_into();
        for acks in &batch.acks {
            acks.ack_success();
        }
        self.add(kind, rows);
    }

    /// Adds everything `other` counted.
    pub(super) fn merge(&mut self, other: Self) {
        for (kind, items) in other.counts {
            self.add(kind, items);
        }
    }

    /// The counts as the report entries of `entity`, in kind order.
    pub(super) fn into_discarded(self, entity: &NodeRef) -> Vec<DiscardedWork> {
        let mut discarded = Vec::with_capacity(self.counts.len());
        for (kind, items) in self.counts {
            discarded.push(DiscardedWork {
                entity_kind: entity.kind,
                entity: entity.identifier.clone(),
                kind,
                items,
            });
        }
        discarded
    }
}

/// What this node discarded for one domain in the runtime revision whose application dropped
/// entities of it.
#[derive(Debug, Clone)]
struct DropLedgerEntry {
    revision: u64,
    discarded: NodeDropReport,
    /// Whether a coordinator collected this entry. A collected entry stays for the coordinator's
    /// retries until the domain's next drop replaces it.
    collected: bool,
}

/// The drops this node applied to one domain, until their coordinators collect them.
#[derive(Debug, Clone, Default)]
pub(crate) struct DomainDropLedger {
    entries: Vec<DropLedgerEntry>,
    /// The newest report that gave way to a later drop. A range at or before this point may be
    /// missing work, so this run cannot vouch for its total.
    forgotten_through: Option<u64>,
}

impl DomainDropLedger {
    fn record(&mut self, revision: u64, discarded: NodeDropReport) {
        let mut forgotten_through = self.forgotten_through;
        self.entries.retain(|entry| {
            if !entry.collected {
                return true;
            }
            forgotten_through = Some(match forgotten_through {
                Some(previous) => previous.max(entry.revision),
                None => entry.revision,
            });
            false
        });
        self.forgotten_through = forgotten_through;
        self.entries.push(DropLedgerEntry {
            revision,
            discarded,
            collected: false,
        });
    }
}

/// The runtime revisions this run of the node applied: the first tells a report for an earlier
/// revision, whose discards an earlier run made, from one this run made.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct AppliedRuntimeRevisions {
    first: Option<u64>,
    latest: Option<u64>,
    /// Each domain that still runs something the latest revision drops, so as to answer a hostname
    /// until its next owner does, with the newest revision this run applied to it in full.
    holding: BTreeMap<DomainName, Option<u64>>,
    /// The revision of the last application that failed in this run.
    failed: Option<u64>,
    /// How many applications ended in this run. One that failed counts as well: it can have
    /// installed part of its revision, so whoever holds what the node ran before resolves it
    /// again.
    applications: u64,
}

impl AppliedRuntimeRevisions {
    /// The newest revision this run applied, if it applied any.
    pub(super) fn latest(&self) -> Option<u64> {
        self.latest
    }

    /// The newest revision whose every change to `domain` this run applied, if there is one.
    pub(super) fn latest_of(&self, domain: &DomainName) -> Option<u64> {
        match self.holding.get(domain) {
            Some(applied) => *applied,
            None => self.latest,
        }
    }

    /// Whether this run may still be bringing `domain` what `revision` gives it: no application of
    /// that revision or of a later one has ended yet, neither with all of it in place nor in a
    /// failure. A revision that failed is applied again, and nothing says when that succeeds.
    pub(super) fn may_still_bring(&self, domain: &DomainName, revision: u64) -> bool {
        let awaited = Some(revision);
        self.latest_of(domain) < awaited && self.failed < awaited
    }

    /// How many applications ended in this run, failed ones included.
    pub(super) fn applications(&self) -> u64 {
        self.applications
    }

    /// Records that this run applied `revision`, all of it but what the domains `holding` names
    /// still run of what it drops.
    fn apply<'a>(&mut self, revision: u64, holding: impl IntoIterator<Item = &'a DomainName>) {
        let mut applied = BTreeMap::new();
        for domain in holding {
            applied.insert(domain.clone(), self.latest_of(domain));
        }
        self.holding = applied;
        if self.first.is_none() {
            self.first = Some(revision);
        }
        self.latest = Some(revision);
        self.end_application();
    }

    /// Records that an application of `revision` failed.
    fn fail(&mut self, revision: u64) {
        self.failed = Some(revision);
        self.end_application();
    }

    /// Records that one more application ended.
    fn end_application(&mut self) {
        self.applications = self.applications.checked_add(1).assured(
            "each application takes far longer than a nanosecond, so no run of a node ends 2^64",
        );
    }
}

impl Runtime {
    /// Records that this run of the node applied every domain change of `revision`, but for what
    /// the domains `holding` names go on running until a hostname passes to its next owner.
    pub(in crate::runtime) fn record_applied_runtime_revision<'a>(
        &self,
        revision: u64,
        holding: impl IntoIterator<Item = &'a DomainName>,
    ) {
        self.inner
            .applied_runtime_revisions
            .send_modify(|applied| applied.apply(revision, holding));
    }

    /// Records that an application of `revision` ended without applying it to every domain. What it
    /// installed before it failed runs, so every wait registered with what ran before looks again,
    /// and a wait for something the revision brings learns that nothing says when it comes.
    pub(crate) fn record_failed_runtime_application(&self, revision: u64) {
        self.inner
            .applied_runtime_revisions
            .send_modify(|applied| applied.fail(revision));
    }

    /// Records that this run of the node has nothing to change for `revision`, because it runs no
    /// graph and refused that revision's graphs. A question that waits for this node to apply the
    /// revision then learns that nothing of its domain runs here.
    pub(crate) fn pass_over_runtime_revision(&self, revision: u64) {
        self.record_applied_runtime_revision(revision, []);
    }

    /// Records what applying `revision` discarded for `domain`. Collected entries of the domain's
    /// earlier drops give way to it; an entry no coordinator collected yet stays.
    pub(in crate::runtime) fn record_drop(
        &self,
        domain: &DomainName,
        revision: u64,
        discarded: NodeDropReport,
    ) {
        let mut ledger = self.inner.drop_ledgers.entry(domain.clone()).or_default();
        ledger.record(revision, discarded);
    }

    /// What this node discarded for `domain` from `revision` through the optional end, answered
    /// once this run applied every change `revision` makes to the domain, and unknown when the
    /// requested history no longer belongs to the retained ledger.
    pub(crate) async fn drop_report_once_applied(
        &self,
        domain: &DomainName,
        revision: u64,
        through_revision: Option<u64>,
    ) -> DropReportAnswer {
        self.wait_until_applied(domain, revision).await;
        self.drop_report(domain, revision, through_revision)
            .verified("the node applied the revision the report waited for")
    }

    /// What this node discarded for `domain` from `revision` through the optional end, or nothing
    /// while this run has not applied every change `revision` makes to the domain.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "the drop's coordinator collects what this node discarded"
        )
    )]
    fn drop_report(
        &self,
        domain: &DomainName,
        revision: u64,
        through_revision: Option<u64>,
    ) -> Option<DropReportAnswer> {
        let (first, latest) = {
            let applied = self.inner.applied_runtime_revisions.borrow();
            (applied.first, applied.latest_of(domain))
        };
        let (Some(first), Some(latest)) = (first, latest) else {
            return None;
        };
        if latest < revision {
            return None;
        }
        if revision < first {
            return Some(DropReportAnswer::Unknown);
        }
        let mut discarded = NodeDropReport::default();
        if let Some(mut ledger) = self.inner.drop_ledgers.get_mut(domain) {
            if let Some(forgotten) = ledger.forgotten_through
                && forgotten >= revision
            {
                return Some(DropReportAnswer::Unknown);
            }
            for entry in &mut ledger.entries {
                if entry.revision < revision {
                    continue;
                }
                if let Some(through) = through_revision
                    && entry.revision > through
                {
                    continue;
                }
                entry.collected = true;
                discarded
                    .counts
                    .extend(entry.discarded.counts.iter().cloned());
                discarded
                    .relay_messages
                    .extend(entry.discarded.relay_messages.iter().cloned());
            }
        }
        Some(DropReportAnswer::Reported(discarded))
    }

    /// Forgets the drops of `domain` once its execution ends on this node.
    pub(in crate::runtime) fn forget_drop_ledger(&self, domain: &DomainName) {
        self.inner.drop_ledgers.remove(domain);
    }
}

impl Runtime {
    /// Destroys at once every entity this node's running execution of `domain` runs that
    /// `desired` no longer declares, and records what each discarded under `revision`.
    ///
    /// Each entity leaves the relays it reads before it is destroyed, so no publication counts it
    /// any more, and its share of every message it held, or that reaches it until it has left, is
    /// released as done. A dropped relay goes last: the registry drops every producer and consumer
    /// of a relay with it. The entities that stay keep running; nothing here pauses, drains or
    /// flushes them.
    pub(in crate::runtime) async fn destroy_dropped_entities(
        &self,
        domain: &DomainName,
        desired: &ExecutionRevision,
        revision: Option<u64>,
    ) -> error_stack::Result<(), RuntimeError> {
        let installed = {
            let Some(execution) = self.inner.executions.get(domain) else {
                return Ok(());
            };
            if execution.passive_only {
                return Ok(());
            }
            execution.revision.clone()
        };
        let mut dropped = Vec::new();
        for entity in installed.nodes.keys() {
            if !desired.nodes.contains_key(entity) {
                dropped.push(entity.clone());
            }
        }
        if dropped.is_empty() {
            return Ok(());
        }
        dropped.sort_by_key(|entity| entity.kind == ModelKind::Relay);
        for entity in &dropped {
            if entity.kind == ModelKind::Relay {
                let key = DomainNodeRef::new(domain.clone(), entity.clone());
                if let Some(fanout) = self.inner.relay_boundary_fanouts.get(&key) {
                    fanout.held_messages().capture_departures();
                }
            }
        }
        info!(
            domain = domain.as_str(),
            entities = dropped.len(),
            "destroying the entities a revision dropped"
        );
        let unchanged = BTreeSet::new();
        let registrations = InstalledRegistrations::new(Some(installed.as_ref()), &unchanged);
        let mut discarded = NodeDropReport::default();
        for entity in &dropped {
            nervix_primitives::task::consume_budget().await;
            let released = match entity.kind {
                ModelKind::Emitter => {
                    self.destroy_dropped_emitter(domain, &installed, entity, &registrations)
                        .await
                }
                ModelKind::Ingestor => self.destroy_dropped_ingestor(domain, desired, entity).await,
                ModelKind::Reingestor => {
                    self.destroy_dropped_reingestor(domain, &installed, entity, &registrations)
                        .await
                }
                ModelKind::Generator => self.destroy_dropped_generator(domain, entity).await,
                ModelKind::Relay => {
                    let spans = self.destroy_dropped_relay(domain, entity).await;
                    if !spans.is_empty() {
                        discarded.relay_messages.push(DroppedRelayMessages {
                            relay: entity.identifier.clone(),
                            spans,
                        });
                    }
                    DiscardedWorkCounts::default()
                }
                ModelKind::Lookup => self.destroy_dropped_lookup(domain, entity),
                _ => {
                    self.destroy_dropped_processor(domain, &installed, entity, &registrations)
                        .await
                }
            };
            discarded.counts.extend(released.into_discarded(entity));
            self.stop_message_error_routes_of_node(domain, entity).await;
            self.forget_dropped_entity(domain, entity);
        }
        self.withdraw_dropped_destinations(domain, &installed, &dropped);
        if let Some(revision) = revision {
            self.record_drop(domain, revision, discarded);
        }
        Ok(())
    }

    /// Takes every placement task of `entity` out of the execution.
    fn take_placement_tasks(
        execution: &mut DomainExecution,
        entity: &NodeRef,
    ) -> Vec<PlacementTasks> {
        let mut owners = Vec::new();
        for owner in execution.placement_tasks.keys() {
            if owner.node == *entity {
                owners.push(owner.clone());
            }
        }
        let mut tasks = Vec::with_capacity(owners.len());
        for owner in owners {
            if let Some(placement) = execution.placement_tasks.remove(&owner) {
                tasks.push(placement);
            }
        }
        tasks
    }

    async fn destroy_dropped_processor(
        &self,
        domain: &DomainName,
        installed: &ExecutionRevision,
        entity: &NodeRef,
        registrations: &InstalledRegistrations<'_>,
    ) -> DiscardedWorkCounts {
        let mut released = DiscardedWorkCounts::default();
        let spec = installed
            .processors
            .processor(entity.kind, &entity.identifier)
            .cloned();
        let (tasks, placements) = {
            let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                return released;
            };
            let mut owners = Vec::new();
            for owner in execution.node_tasks.keys() {
                if owner.node == *entity {
                    owners.push(owner.clone());
                }
            }
            let mut tasks = Vec::with_capacity(owners.len());
            for owner in owners {
                // The unit leaves its relays' counts before its task leaves their fan-outs.
                if let Some(spec) = &spec {
                    for relay in &spec.spec.input_relays {
                        let Some(services) = execution.relay_services.get(relay) else {
                            continue;
                        };
                        if registrations.counts(relay, entity, Some(owner.unit)) {
                            services
                                .remove_dropped_unit_runtime_consumer(spec.spec.mode, owner.unit);
                        }
                    }
                }
                if let Some(task) = execution.node_tasks.remove(&owner) {
                    tasks.push(task);
                }
            }
            (tasks, Self::take_placement_tasks(&mut execution, entity))
        };
        for task in tasks {
            match task.discard().await {
                Ok(unit_released) => released.merge(unit_released),
                Err(error) => warn!(
                    domain = domain.as_str(),
                    processor = entity.identifier.as_str(),
                    error = %format_args!("{error:#}"),
                    "a dropped processor unit ended without reporting what it released"
                ),
            }
        }
        for placement in placements {
            placement.abort().await;
        }
        released
    }

    async fn destroy_dropped_emitter(
        &self,
        domain: &DomainName,
        installed: &ExecutionRevision,
        entity: &NodeRef,
        registrations: &InstalledRegistrations<'_>,
    ) -> DiscardedWorkCounts {
        let mut released = DiscardedWorkCounts::default();
        let plan = installed
            .emitters
            .emitter(&EmitterName::from(&entity.identifier))
            .cloned();
        let tasks = {
            let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                return released;
            };
            let mut owners = Vec::new();
            for owner in execution.emitter_tasks.keys() {
                if owner.node == *entity {
                    owners.push(owner.clone());
                }
            }
            let mut tasks = Vec::with_capacity(owners.len());
            for owner in owners {
                // The unit leaves its relays' counts before its task leaves their fan-outs.
                if let Some(plan) = &plan {
                    for input in &plan.inputs {
                        let Some(services) = execution.relay_services.get(&input.relay) else {
                            continue;
                        };
                        if !registrations.counts(&input.relay, entity, None) {
                            continue;
                        }
                        match plan.input_units(owner.unit, input) {
                            EmitterInputUnits::WholeRelay => services
                                .remove_dropped_unit_runtime_consumer(plan.mode, Unit::SINGLE),
                            EmitterInputUnits::Units(relay_units) => {
                                for relay_unit in relay_units {
                                    services.remove_dropped_unit_runtime_consumer(
                                        plan.mode, relay_unit,
                                    );
                                }
                            }
                        }
                    }
                }
                if let Some(task) = execution.emitter_tasks.remove(&owner) {
                    tasks.push(task);
                }
            }
            tasks
        };
        for task in tasks {
            match task.discard(self.graceful_task_stop()).await {
                Some(unit_released) => released.merge(unit_released),
                None => warn!(
                    domain = domain.as_str(),
                    emitter = entity.identifier.as_str(),
                    "a dropped emitter unit ended without reporting what it released"
                ),
            }
        }
        released
    }

    async fn destroy_dropped_reingestor(
        &self,
        domain: &DomainName,
        installed: &ExecutionRevision,
        entity: &NodeRef,
        registrations: &InstalledRegistrations<'_>,
    ) -> DiscardedWorkCounts {
        let plan = installed
            .entrypoints
            .reingestor(&ReingestorName::from(&entity.identifier))
            .cloned();
        let (tasks, routes) = {
            let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                return DiscardedWorkCounts::default();
            };
            // The reingestor's tasks leave their relays' counts before they leave the fan-outs.
            let tasks = execution.reingestor_tasks.remove(entity);
            if tasks.is_some()
                && let Some(plan) = &plan
            {
                for input in &plan.inputs {
                    let Some(services) = execution.relay_services.get(&input.relay) else {
                        continue;
                    };
                    if registrations.counts(&input.relay, entity, None) {
                        services.remove_dropped_unit_runtime_consumer(plan.mode, Unit::SINGLE);
                    }
                }
            }
            (
                tasks,
                execution
                    .parametrized_entrypoints
                    .remove(&entity.identifier),
            )
        };
        let tasks = tasks.unwrap_or_default();
        let routes = routes.unwrap_or_default();
        // A route that waits for the owner of a branch's partition holds up the task that feeds it,
        // so each route learns of its stop first.
        for route in &routes {
            route.begin_stop(RouteStop::Finish);
        }
        let released = self
            .discard_reingestor_tasks(domain, entity, tasks, self.graceful_task_stop())
            .await;
        // The reingestor's routes publish what they already built, as an entry point's routes do
        // when it ends, with no limit of their own.
        for route in routes {
            route.stop(RouteStop::Finish).await;
        }
        self.clear_carried_route_items_for_entity(
            domain,
            entity,
            branch_runtime::UNNAMED_BRANCH_AT_ROUTE_STOP,
        );
        released
    }

    async fn destroy_dropped_generator(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
    ) -> DiscardedWorkCounts {
        let tasks = {
            let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                return DiscardedWorkCounts::default();
            };
            let mut owners = Vec::new();
            for owner in execution.generator_tasks.keys() {
                if owner.node == *entity {
                    owners.push(owner.clone());
                }
            }
            let mut tasks = Vec::with_capacity(owners.len());
            for owner in owners {
                if let Some(task) = execution.generator_tasks.remove(&owner) {
                    tasks.push(task);
                }
            }
            tasks
        };
        // A generator's records come from no source, so ending it leaves no share to release.
        for task in tasks {
            nervix_primitives::task::consume_budget().await;
            let task = task.into_task();
            task.abort();
            task.join_after_shutdown("dropped generator").await;
        }
        DiscardedWorkCounts::default()
    }

    async fn destroy_dropped_ingestor(
        &self,
        domain: &DomainName,
        desired: &ExecutionRevision,
        entity: &NodeRef,
    ) -> DiscardedWorkCounts {
        let ingestor = IngestorName::from(&entity.identifier);
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let local_node_id = dispatcher.as_deref().map(RemoteDispatcher::local_node_id);
        // What the ingestor keeps at its broker for this node, such as a subscription it owns, is
        // read from the installed plan before its units stop, and given up once they have.
        let retirement = self
            .retiring_ingestor_inputs(domain, Some(desired), local_node_id)
            .remove(&ingestor);
        let released = self.end_dropped_ingestor(domain, &ingestor).await;
        if let Some(retirement) = retirement {
            Box::pin(self.retire_ingestor_input(retirement)).await;
        }
        released
    }

    /// Stops every unit of the dropped `ingestor` on this node, and returns what they released as
    /// done.
    pub(super) async fn end_dropped_ingestor(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
    ) -> DiscardedWorkCounts {
        let dropped = DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone());
        // An endpoint it read gives its requests to the endpoint's other ingestors from here on.
        self.inner.endpoint_intake_routes.retire(&dropped);
        // A unit can have a quiesce here, and payloads in it, while no copy of the unit runs.
        let mut units = BTreeSet::from_iter(self.running_ingestor_units(domain, ingestor));
        for quiesced in self.quiescent_ingestor_units(domain) {
            if quiesced.entity == dropped {
                units.insert(quiesced.unit);
            }
        }
        let mut released = DiscardedWorkCounts::default();
        for unit in units {
            nervix_primitives::task::consume_budget().await;
            let key = DomainNodeUnitRef::new(dropped.clone(), unit);
            // The quiesce leaves the registry first, so the end of the pause gives nothing back
            // that the unit retained.
            let quiesce = self.inner.ingestor_quiescence.remove(&key);
            // What the unit already admitted travels on: its routes finish with no limit of their
            // own.
            if self.inner.ingestors.contains_key(&key)
                && let Err(error) = self
                    .stop_dropped_ingestor_unit(domain, ingestor, unit, RouteStop::Finish)
                    .await
            {
                warn!(
                    domain = domain.as_str(),
                    ingestor = ingestor.as_str(),
                    unit = ?unit,
                    error = %format_args!("{error:#}"),
                    "a dropped ingestor unit did not stop"
                );
            }
            // What the unit retained without admitting it ends with it, and each sender that still
            // waits there for its answer is refused.
            if let Some((_, control)) = quiesce {
                if control.listener_replacement.retains_listener() {
                    self.inner.ingestor_statuses.remove(&key);
                }
                let (discarded, close) =
                    control.terminate_and_take_listener(IngestorQuiesceEnd::InputRetired);
                close.await;
                released.add(DiscardedWorkKind::RetainedPayloads, discarded.arch_into());
            }
        }
        self.clear_carried_route_items_for_entity(
            domain,
            &dropped.node,
            branch_runtime::UNNAMED_BRANCH_AT_ROUTE_STOP,
        );
        released
    }

    async fn destroy_dropped_relay(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
    ) -> Vec<RelayMessageSpan> {
        let relay = RelayName::from(&entity.identifier);
        let fanout = DomainNodeRef::new(domain.clone(), entity.clone());
        let discarded = if let Some((_, fanout)) = self.inner.relay_boundary_fanouts.remove(&fanout)
        {
            let spans = fanout.held_messages().discard();
            // The relay no longer exists, so its session subscriptions end here, as they end
            // when a rebuild finds a relay no longer declared.
            fanout.subscriptions().withdraw();
            spans
        } else {
            Vec::new()
        };
        let (owner_tasks, state_tasks, placements, services) = {
            let Some(mut execution) = self.inner.executions.get_mut(domain) else {
                return discarded;
            };
            let owner_tasks = execution.take_relay_owner_tasks(&relay);
            let state_tasks = execution.take_relay_state_tasks(&relay);
            let placements = Self::take_placement_tasks(&mut execution, entity);
            // The services stay registered, marked dropped, until the execution is rebuilt: a batch
            // another node sent before it applied the drop finds them and counts as done.
            let services = execution.routing.relay_services.get(&relay).cloned();
            if let Some(services) = &services {
                services.mark_dropped();
            }
            execution.routing.materialized_stream_specs.remove(&relay);
            execution.routing.materialized_stream_reads.remove(&relay);
            execution
                .routing
                .materialized_stream_owner_nodes
                .remove(&relay);
            execution.routing.relay_transitions.remove(&relay);
            (owner_tasks, state_tasks, placements, services)
        };
        // A drop is a hard operation: everything the relay held is already discarded and counted
        // above, its services count a late batch as done, and its consumers left its fan-outs
        // with their own drop, so its owner and state tasks hold nothing the drop waits for. They
        // end at once, wherever they are, as an enforced stop ends them.
        for task in owner_tasks {
            nervix_primitives::task::consume_budget().await;
            if let Err(error) = task.stop(TaskStopWait::Now).await {
                warn!(
                    domain = domain.as_str(),
                    relay = relay.as_str(),
                    error = %format_args!("{error:#}"),
                    "a dropped relay's owner task did not stop cleanly"
                );
            }
        }
        for task in state_tasks {
            nervix_primitives::task::consume_budget().await;
            if let Err(error) = task.stop(TaskStopWait::Now).await {
                warn!(
                    domain = domain.as_str(),
                    relay = relay.as_str(),
                    error = %format_args!("{error:#}"),
                    "a dropped relay's state task did not stop cleanly"
                );
            }
        }
        for placement in placements {
            placement.abort().await;
        }
        if let Some(services) = services {
            services.retire_channels();
        }
        discarded
    }

    fn destroy_dropped_lookup(&self, domain: &DomainName, entity: &NodeRef) -> DiscardedWorkCounts {
        if let Some(mut execution) = self.inner.executions.get_mut(domain) {
            execution
                .routing
                .lookups
                .remove(&LookupName::from(&entity.identifier));
        }
        DiscardedWorkCounts::default()
    }

    /// Forgets the per-unit bookkeeping this node kept for `entity`, which nothing reads once it
    /// is destroyed.
    fn forget_dropped_entity(&self, domain: &DomainName, entity: &NodeRef) {
        self.inner
            .node_quiesce_counters
            .retain(|key, _| !(&key.entity.domain == domain && key.entity.node == *entity));
        self.inner
            .emitter_buffers
            .retain(|key, _| !(&key.entity.domain == domain && key.entity.node == *entity));
    }

    /// Withdraws, from every relay this node owns, the remote consumers `dropped` names, so an
    /// owner here stops routing to consumers a drop destroyed on another node. What it still
    /// routes to is computed from the `installed` revision, so nothing else of the revision that
    /// drops them is installed early: a unit it moves, or a consumer it adds or alters, waits for
    /// the schedule application that installs it behind its dispatch fence. Owner routes stay as
    /// they are for the same reason.
    fn withdraw_dropped_destinations(
        &self,
        domain: &DomainName,
        installed: &ExecutionRevision,
        dropped: &[NodeRef],
    ) {
        let dispatcher = self.inner.remote_dispatcher.load_full();
        let Some(local_node_id) = dispatcher.as_deref().map(RemoteDispatcher::local_node_id) else {
            return;
        };
        let left_out = dropped.iter().cloned().collect::<HashSet<_>>();
        let remaining =
            Self::remote_runtime_consumers_leaving_out(installed, local_node_id, &left_out);
        let remaining_unplaced =
            Self::unplaced_runtime_consumers_leaving_out(installed, local_node_id, &left_out);
        let Some(execution) = self.inner.executions.get(domain) else {
            return;
        };
        for (relay, services) in &execution.relay_services {
            let relay_remaining = match remaining.get(relay) {
                Some(consumers) => consumers.clone(),
                None => Vec::new(),
            };
            services.withdraw_dropped_remote_runtime_consumers(relay_remaining);
            let relay_unplaced = match remaining_unplaced.get(relay) {
                Some(unplaced) => unplaced.clone(),
                None => UnplacedRuntimeConsumers::default(),
            };
            services.withdraw_dropped_unplaced_runtime_consumers(relay_unplaced);
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{ModelKind, ModelName};

    use super::*;

    fn named(name: &str) -> ModelName {
        ModelName::parse(name).assured("the test entity name is valid")
    }

    fn report_with(work: DiscardedWork) -> NodeDropReport {
        NodeDropReport {
            counts: vec![work],
            ..NodeDropReport::default()
        }
    }

    #[test]
    fn counts_merge_by_kind_and_skip_kinds_that_held_nothing() {
        let mut counts = DiscardedWorkCounts::default();
        counts.add(DiscardedWorkKind::HeldRows, 3);
        counts.add(DiscardedWorkKind::WaitingMessages, 0);
        let mut more = DiscardedWorkCounts::default();
        more.add(DiscardedWorkKind::HeldRows, 1);
        more.add(DiscardedWorkKind::UnprocessedMessages, 2);
        counts.merge(more);

        let entity = NodeRef::new(ModelKind::Reorderer, named("order_rows"));
        assert_eq!(
            counts.into_discarded(&entity),
            vec![
                DiscardedWork {
                    entity_kind: ModelKind::Reorderer,
                    entity: named("order_rows"),
                    kind: DiscardedWorkKind::HeldRows,
                    items: 4,
                },
                DiscardedWork {
                    entity_kind: ModelKind::Reorderer,
                    entity: named("order_rows"),
                    kind: DiscardedWorkKind::UnprocessedMessages,
                    items: 2,
                },
            ]
        );
    }

    #[nervix_primitives::test]
    async fn a_drop_report_waits_for_its_revision_and_knows_only_this_run() {
        let runtime = Runtime::default();
        let domain = DomainName::parse("dropping").assured("the test domain name is valid");
        let held = DiscardedWork {
            entity_kind: ModelKind::Emitter,
            entity: named("published"),
            kind: DiscardedWorkKind::UndeliveredRecords,
            items: 2,
        };
        assert_eq!(runtime.drop_report(&domain, 3, None), None);

        runtime.record_applied_runtime_revision(3, []);
        assert_eq!(
            runtime.drop_report(&domain, 3, None),
            Some(DropReportAnswer::Reported(NodeDropReport::default())),
            "a node that ran none of the dropped entities discarded nothing"
        );
        assert_eq!(
            runtime.drop_report(&domain, 2, None),
            Some(DropReportAnswer::Unknown),
            "an earlier run of the node applied that revision"
        );
        assert_eq!(runtime.drop_report(&domain, 4, None), None);

        runtime.record_drop(&domain, 4, report_with(held.clone()));
        runtime.record_applied_runtime_revision(4, []);
        assert_eq!(
            runtime.drop_report(&domain, 4, None),
            Some(DropReportAnswer::Reported(report_with(held.clone())))
        );
        assert_eq!(
            runtime.drop_report(&domain, 4, None),
            Some(DropReportAnswer::Reported(report_with(held))),
            "a coordinator's retry reads the same report"
        );

        // The domain's next drop replaces the collected report.
        runtime.record_drop(&domain, 5, NodeDropReport::default());
        runtime.record_applied_runtime_revision(5, []);
        assert_eq!(
            runtime.drop_report(&domain, 4, None),
            Some(DropReportAnswer::Unknown),
            "a collected and superseded report cannot confirm that nothing was dropped"
        );
        runtime.forget_drop_ledger(&domain);
        assert_eq!(
            runtime.drop_report(&domain, 5, None),
            Some(DropReportAnswer::Reported(NodeDropReport::default()))
        );
    }

    #[nervix_primitives::test]
    async fn a_held_drop_report_answers_once_the_node_applies_its_revision() {
        let runtime = Runtime::default();
        let domain = DomainName::parse("dropping").assured("the test domain name is valid");
        let held = DiscardedWork {
            entity_kind: ModelKind::Emitter,
            entity: named("published"),
            kind: DiscardedWorkKind::UndeliveredRecords,
            items: 3,
        };
        runtime.record_applied_runtime_revision(3, []);
        let asking = runtime.clone();
        let asked = domain.clone();
        let mut answer = nervix_primitives::task::spawn(async move {
            asking.drop_report_once_applied(&asked, 4, None).await
        });
        assert!(
            nervix_primitives::time::timeout(Duration::from_millis(50), &mut answer)
                .await
                .is_err(),
            "a node that has not applied the drop holds its answer"
        );
        runtime.record_drop(&domain, 4, report_with(held.clone()));
        runtime.record_applied_runtime_revision(4, []);
        assert_eq!(
            answer.await.assured("the held report's task returns"),
            DropReportAnswer::Reported(report_with(held))
        );
    }

    #[nervix_primitives::test]
    async fn a_drop_report_excludes_work_discarded_by_a_subsequent_drop() {
        let runtime = Runtime::default();
        let domain = DomainName::parse("dropping").assured("the test domain name is valid");
        let first = DiscardedWork {
            entity_kind: ModelKind::Emitter,
            entity: named("published"),
            kind: DiscardedWorkKind::UndeliveredRecords,
            items: 2,
        };
        let later = DiscardedWork {
            items: 5,
            ..first.clone()
        };
        runtime.record_applied_runtime_revision(3, []);
        // This node installed the first drop at 5, one revision after the transaction published it.
        runtime.record_drop(&domain, 5, report_with(first.clone()));
        runtime.record_drop(&domain, 8, report_with(later.clone()));
        runtime.record_applied_runtime_revision(8, []);
        assert_eq!(
            runtime.drop_report(&domain, 4, Some(6)),
            Some(DropReportAnswer::Reported(report_with(first))),
        );
        assert_eq!(
            runtime.drop_report(&domain, 8, Some(9)),
            Some(DropReportAnswer::Reported(report_with(later))),
        );
    }

    #[test]
    fn applied_revisions_keep_the_first_revision_of_the_run() {
        let mut applied = AppliedRuntimeRevisions::default();
        applied.apply(7, []);
        applied.apply(9, []);
        assert_eq!(
            applied,
            AppliedRuntimeRevisions {
                first: Some(7),
                latest: Some(9),
                holding: BTreeMap::new(),
                failed: None,
                applications: 2,
            }
        );
    }

    #[test]
    fn a_failed_application_counts_and_applies_no_revision() {
        let mut applied = AppliedRuntimeRevisions::default();
        applied.apply(7, []);
        applied.fail(8);
        assert_eq!(
            applied,
            AppliedRuntimeRevisions {
                first: Some(7),
                latest: Some(7),
                holding: BTreeMap::new(),
                failed: Some(8),
                applications: 2,
            }
        );
    }

    /// A node may bring a domain what a revision gives it until an application of that revision or
    /// of a later one has ended. A domain that has yet to drop something is still on its way there.
    #[test]
    fn a_revision_may_still_come_until_an_application_of_it_ended() {
        let holding = DomainName::parse("orders").assured("the test domain name is valid");
        let other = DomainName::parse("billing").assured("the test domain name is valid");
        let mut applied = AppliedRuntimeRevisions::default();
        assert!(
            applied.may_still_bring(&other, 1),
            "a node that has just started has applied nothing"
        );

        applied.apply(7, [&holding]);
        assert!(!applied.may_still_bring(&other, 7));
        assert!(applied.may_still_bring(&other, 8));
        assert!(applied.may_still_bring(&holding, 7));

        applied.fail(8);
        for domain in [&holding, &other] {
            assert!(!applied.may_still_bring(domain, 7));
            assert!(!applied.may_still_bring(domain, 8));
            assert!(
                applied.may_still_bring(domain, 9),
                "the next revision has yet to be applied"
            );
        }
    }

    /// A domain that goes on running what a revision drops has applied that revision only once it
    /// no longer does, however many revisions the node installs meanwhile.
    #[test]
    fn a_domain_that_runs_what_a_revision_drops_stays_at_the_one_it_applied_in_full() {
        let holding = DomainName::parse("orders").assured("the test domain name is valid");
        let other = DomainName::parse("billing").assured("the test domain name is valid");
        let mut applied = AppliedRuntimeRevisions::default();
        applied.apply(7, []);

        applied.apply(8, [&holding]);
        assert_eq!(applied.latest(), Some(8));
        assert_eq!(applied.latest_of(&other), Some(8));
        assert_eq!(applied.latest_of(&holding), Some(7));

        applied.apply(9, [&holding]);
        assert_eq!(applied.latest_of(&holding), Some(7));

        // The same revision again, whose second pass dropped the rest.
        applied.apply(9, []);
        assert_eq!(applied.latest_of(&holding), Some(9));
    }

    /// The report of a drop waits until the dropped ingestor no longer answers for its hostname,
    /// and then holds what it discarded, while the domains beside it report at once.
    #[nervix_primitives::test]
    async fn a_drop_report_waits_until_a_held_hostname_switched() {
        let runtime = Runtime::default();
        let holding = DomainName::parse("orders").assured("the test domain name is valid");
        let other = DomainName::parse("billing").assured("the test domain name is valid");
        let released = DiscardedWork {
            entity_kind: ModelKind::Ingestor,
            entity: named("intake"),
            kind: DiscardedWorkKind::HeldRows,
            items: 1,
        };
        runtime.record_applied_runtime_revision(3, []);

        runtime.record_applied_runtime_revision(4, [&holding]);
        assert_eq!(runtime.drop_report(&holding, 4, None), None);
        assert_eq!(
            runtime.drop_report(&other, 4, None),
            Some(DropReportAnswer::Reported(NodeDropReport::default()))
        );

        runtime.record_drop(&holding, 4, report_with(released.clone()));
        runtime.record_applied_runtime_revision(4, []);
        assert_eq!(
            runtime.drop_report(&holding, 4, None),
            Some(DropReportAnswer::Reported(report_with(released)))
        );
    }
}
