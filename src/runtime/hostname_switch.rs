//! Publishing the endpoint routes of an installed revision, and handing the hostnames it moves
//! between domains to their next owners.
//!
//! Layer: data plane.
//! - **Owns.** Collecting what every domain execution of this node declares for one publication of
//!   its routes, telling the planner what those routes serve, and switching a held hostname once
//!   its next owners answer it.
//! - **Depends on.** Installed domain executions, the endpoint route table, ingestor starts and the
//!   hostname transfers of the installed plan.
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

use super::{
    endpoint_route_table::{DomainRoutes, RevisionRoutes, RouteVisibility},
    ingestor_start::{IngestorStartScope, ScheduledIngestorStart},
    *,
};
use crate::registry::{HostnameTransfers, ServedHostnames};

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

    /// The hostnames that this node still answers with the routes of the domains that gave them up.
    pub(crate) fn held_hostnames(&self) -> BTreeSet<String> {
        self.inner.endpoint_intake_routes.held_hosts()
    }

    /// Publishes the routes of every domain execution this node runs, in one step, so a request
    /// never resolves the routes one revision gave one domain beside those another revision gave
    /// another. A hostname of `transfers` keeps its previous owners until
    /// [`Self::switch_held_hostnames`].
    pub(super) fn publish_installed_routes(&self, transfers: &HostnameTransfers) {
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
        for giver in transfers.givers.values() {
            released.extend(giver.released_ingestors.iter().cloned());
        }
        self.inner
            .endpoint_intake_routes
            .install_revision(&RevisionRoutes {
                domains,
                held: transfers.hostnames.clone(),
                released,
            });
    }

    /// Hands every held hostname whose next owners this node runs over to them, once the pass that
    /// prepared it installed `revision`, and returns those hostnames. The next owners start here
    /// and answer from the publication that takes the previous ones off the hostname.
    ///
    /// A hostname whose next owners the revision does not place on this node keeps waiting for the
    /// revision that does. The caller plans no revision meanwhile, since a plan compares it with
    /// what the node serves.
    pub(crate) async fn switch_held_hostnames(
        &self,
        revision: u64,
    ) -> error_stack::Result<BTreeSet<String>, RuntimeError> {
        let installation = self.inner.schedule_application.lock().await;
        if !installation.switches(revision) {
            return Ok(BTreeSet::new());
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
        if !switched.is_empty() {
            info!(
                revision,
                hostnames = ?switched,
                "endpoint requests for these hostnames now go to the domains that took them over"
            );
        }
        Ok(switched)
    }
}

#[cfg(test)]
#[path = "hostname_switch_tests.rs"]
mod tests;
