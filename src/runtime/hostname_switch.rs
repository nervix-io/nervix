//! Publishing the endpoint routes of an installed revision, and handing the hostnames it moves
//! between domains to their next owners.
//!
//! Layer: data plane.
//! - **Owns.** Collecting what every domain execution of this node declares for one publication of
//!   its routes, telling the planner what those routes serve, and switching a held hostname once
//!   its next owners answer it.
//! - **Depends on.** Installed domain executions, the endpoint route table, ingestor starts, the
//!   hostname transfers of the installed plan and what a failed pass leaves as it is.
//! - **Must not know.** Which hostnames pass between domains and why, request transport,
//!   certificates or cluster progress.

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
        for execution in self.inner.executions.iter() {
            // A stopped domain publishes nothing.
            if execution.passive_only {
                continue;
            }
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
        let mut released = BTreeSet::new();
        for (domain, giver) in &transfers.givers {
            // A domain that is behind still runs its ingestors as the previous revision has them.
            if let Some(unfinished) = &unfinished
                && unfinished.behind.contains(domain)
            {
                continue;
            }
            released.extend(giver.released_ingestors.iter().cloned());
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
}

#[cfg(test)]
#[path = "hostname_switch_tests.rs"]
mod tests;
