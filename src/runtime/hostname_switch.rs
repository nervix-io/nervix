//! Publishing the endpoint routes of an installed revision, and handing the hostnames it moves
//! between domains to their next owners.
//!
//! Layer: data plane.
//! - **Owns.** Collecting what every domain execution of this node declares for one publication of
//!   its routes, telling the planner what those routes serve, switching a held hostname once its
//!   next owners answer it, and ending what a domain runs on only for such a hostname when a
//!   statement rewires the domain.
//! - **Depends on.** Installed domain executions, the endpoint route table, ingestor starts, the
//!   drop of an ingestor, the hostname transfers of the installed plan and what a failed pass
//!   leaves as it is.
//! - **Must not know.** Which hostnames pass between domains and why, request transport,
//!   certificates, how a statement's gates are ordered or cluster progress.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a revision's installation publishes its routes once and its activation switches \
                  the hostnames it held"
    )
)]

use error_stack::ResultExt as _;
use nervix_interconnect::entity_drop::NodeDropReport;
use nervix_revision_installation::Outstanding;

use super::{
    endpoint_route_table::{DomainRoutes, RevisionRoutes, RouteVisibility},
    ingestor_start::{IngestorStartScope, ScheduledIngestorStart},
    *,
};
use crate::registry::{HostnameTransfers, ServedHostnames, UnfinishedPass, UnfinishedPassQuestion};

/// Where the hostnames that a revision moves between domains stand on this node.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HostnameSwitch {
    /// None is left to switch, and the node runs everything the revision holds.
    Settled,
    /// These just passed to their next owners, so what the previous ones kept running for them can
    /// go.
    Switched(BTreeSet<String>),
    /// The revision places next owners on other nodes only. The one that places them here switches
    /// their hostnames.
    Waiting,
    /// The last pass of the revision failed, so nothing passes before another one succeeds.
    Unfinished,
}

impl Runtime {
    /// What this node serves now, which the plan of the next revision compares with the revision.
    pub(crate) fn served_hostnames(&self) -> ServedHostnames {
        let mut running = BTreeMap::new();
        for execution in self.inner.executions.iter() {
            if !execution.passive_only {
                running.insert(execution.key().clone(), execution.start_version);
            }
        }
        ServedHostnames {
            ingestors: self.inner.endpoint_intake_routes.serving_ingestors(),
            running,
        }
    }

    /// The hostnames that this node still answers with the routes of the domains that give them up.
    pub(crate) fn held_hostnames(&self) -> BTreeSet<String> {
        self.inner.endpoint_intake_routes.held_hosts()
    }

    /// Publishes the routes of every domain execution this node runs, in one step, so a request
    /// never resolves the routes one revision gave one domain beside those another revision gave
    /// another. A hostname of `transfers` keeps its previous owners until
    /// [`Self::switch_held_hostnames`].
    pub(super) fn publish_installed_routes(&self, transfers: &HostnameTransfers) {
        self.publish_routes(transfers, None);
    }

    /// Publishes the routes of this node after a pass of `revision_plan` that failed. `behind` names
    /// the domains whose executions do not run the revision, whose routes all stay as they are.
    /// What the revision changes in the other domains shows, but for each hostname that passes to
    /// or from a domain that is behind, which waits whole for the pass that finishes the revision.
    pub(super) fn publish_unfinished_routes(
        &self,
        revision_plan: &PlannedClusterRevision,
        behind: BTreeSet<DomainName>,
    ) {
        let mut statuses = BTreeMap::new();
        for state in self.inner.domains.iter() {
            statuses.insert(state.key().clone(), state.status.clone());
        }
        let unfinished = UnfinishedPassQuestion {
            plan: revision_plan,
            statuses: &statuses,
            published: &self.inner.endpoint_intake_routes.publishing_domains(),
            behind,
        }
        .decide();
        self.publish_routes(&revision_plan.transfers, Some(unfinished));
    }

    fn publish_routes(&self, transfers: &HostnameTransfers, unfinished: Option<UnfinishedPass>) {
        let mut domains = BTreeMap::new();
        let mut released = BTreeSet::new();
        for execution in self.inner.executions.iter() {
            // A stopped domain publishes nothing.
            if execution.passive_only {
                continue;
            }
            released.extend(execution.revision.released_ingestors.iter().cloned());
            let giver = transfers.givers.get(execution.key());
            let mut definitions = HashMap::new();
            for (endpoint, route) in &execution.endpoint_routes {
                // What the revision dropped goes on only where the hostname itself is held.
                if giver.is_some_and(|giver| giver.released_endpoints.contains(endpoint)) {
                    continue;
                }
                definitions.extend(route.published());
            }
            domains.insert(
                execution.key().clone(),
                DomainRoutes {
                    visibility: RouteVisibility::Published,
                    definitions,
                },
            );
        }
        // A request that arrives once a stop's intake holds finds no route, while one admitted
        // before finishes through the intake it borrowed. A stop that is called off publishes what
        // the revision that calls it off declares.
        for (domain, routes) in &mut domains {
            if let Some(state) = self.inner.domains.get(domain)
                && let nervix_models::DomainStatus::Stopping = state.status
            {
                routes.visibility = RouteVisibility::Withheld;
            }
        }
        self.inner
            .endpoint_intake_routes
            .install_revision(&RevisionRoutes {
                domains,
                held: transfers.hostnames.clone(),
                released,
                unfinished,
            });
    }

    /// Hands every held hostname whose next owners this node runs over to them, once the last pass
    /// that began prepared it for `revision`, and answers what the node has left to do for the
    /// revision. The next owners start here and answer from the publication that takes the previous
    /// ones off the hostname.
    ///
    /// A hostname whose next owners the revision does not place on this node keeps waiting for the
    /// revision that does. The caller plans no revision meanwhile, since a plan compares it with
    /// what the node serves.
    pub(crate) async fn switch_held_hostnames(
        &self,
        revision: u64,
    ) -> error_stack::Result<HostnameSwitch, RuntimeError> {
        let installation = self.inner.schedule_application.lock().await;
        match installation.outstanding(revision) {
            Outstanding::Nothing => return Ok(HostnameSwitch::Settled),
            Outstanding::Installation => return Ok(HostnameSwitch::Unfinished),
            Outstanding::Switch => {}
        }
        let awaited = self.inner.endpoint_intake_routes.awaited_ingestors();
        let next_owners = IngestorStartScope::Ingestors(&awaited);
        while let ScheduledIngestorStart::Plan(plan) =
            self.next_scheduled_ingestor_start_plan(next_owners)
        {
            nervix_primitives::task::consume_budget().await;
            self.start_ingestor(&plan)
                .await
                .change_context(RuntimeError::StartIngestors { revision })?;
        }
        let switched = self.inner.endpoint_intake_routes.switch();
        if switched.is_empty() {
            return Ok(HostnameSwitch::Waiting);
        }
        info!(
            revision,
            hostnames = ?switched,
            "endpoint requests for these hostnames now go to the domains that took them over"
        );
        Ok(HostnameSwitch::Switched(switched))
    }

    /// Ends every ingestor that `domain` runs on this node only until the hostnames it answers pass
    /// to their next owners.
    ///
    /// A statement that rewires the domain needs this before any node closes a relay for it. It
    /// orders its gates by the committed schedule, which no longer names such an ingestor, and the
    /// revision it commits may end the ingestor, whose rows would then wait at those very gates.
    /// Ended first, it delivers what it admitted into relays that are still open. Its hostnames are
    /// answered as unavailable from then on, until their next owners answer them.
    pub(super) async fn end_released_ingestors(&self, domain: &DomainName) {
        if self.released_ingestors(domain).is_empty() {
            return;
        }
        // A pass that is under way may end them itself, or leave others.
        let _installation = self.inner.schedule_application.lock().await;
        let mut discarded = NodeDropReport::default();
        for ingestor in self.released_ingestors(domain) {
            nervix_primitives::task::consume_budget().await;
            let name = IngestorName::from(ingestor.identifier());
            if self.running_ingestor_units(domain, &name).is_empty() {
                continue;
            }
            info!(
                domain = domain.as_str(),
                ingestor = name.as_str(),
                "a statement that alters the domain ends a dropped ingestor before its hostnames \
                 passed to their next owners"
            );
            let released = self.end_dropped_ingestor(domain, &name).await;
            // No later copy of the ingestor delivers what a stand-in would take.
            self.inner.endpoint_intake_routes.end_stand_ins(&ingestor);
            discarded
                .counts
                .extend(released.into_discarded(&ingestor.node));
        }
        if !discarded.counts.is_empty()
            && let Some(revision) = self.latest_applied_runtime_revision()
        {
            self.record_drop(domain, revision, discarded);
        }
    }

    /// The ingestors of `domain` that its execution runs although the committed revision dropped
    /// them.
    fn released_ingestors(&self, domain: &DomainName) -> BTreeSet<DomainNodeRef> {
        match self.inner.executions.get(domain) {
            Some(execution) => execution.revision.released_ingestors.clone(),
            None => BTreeSet::new(),
        }
    }

    /// Whether `node` is one of the ingestors that the execution of `domain` runs although the
    /// committed revision dropped them.
    pub(super) fn is_released_ingestor(&self, domain: &DomainName, node: &NodeRef) -> bool {
        match self.inner.executions.get(domain) {
            Some(execution) => execution
                .revision
                .released_ingestors
                .contains(&node.in_domain(domain)),
            None => false,
        }
    }
}

#[cfg(test)]
#[path = "hostname_switch_tests.rs"]
mod tests;
