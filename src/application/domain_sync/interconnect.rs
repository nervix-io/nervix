//! The questions of a `SYNC` between servers: having the server that runs a unit save it, and having
//! each of the unit's replicas copy what was saved.
//!
//! Layer: control plane.
//! - **Owns.** Keeping one standing question with a server, whatever interrupts it, and answering
//!   both questions of a sync on this server: saving a unit it runs and judging how many replicas
//!   hold the unit, and following a copy it keeps.
//! - **Depends on.** The runtime, which saves a unit, follows a copy and names a unit's replicas, and
//!   the drain exchange, which carries every question to one server on one stream.
//! - **Must not know.** The statement a question belongs to, or what the statement concludes from an
//!   answer.
//!
//! Both questions stand until the asking server withdraws them, by dropping the future that asks.
//! No wait here has a limit: a slow server costs time only, and a server that is gone is asked again
//! once it returns.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{collections::BTreeSet, convert::Infallible};

use error_stack::Report;
use futures_util::{StreamExt as _, future::BoxFuture, stream::FuturesUnordered};
use meticulous::ResultExt as _;
use nervix_interconnect::{
    RemoteOperationFailure, RemoteOperationSubject,
    domain_sync::{UnitCopyRequest, UnitCopyStatus, UnitSyncRequest, UnitSyncStatus},
};
use nervix_models::{
    CheckpointLineage, ClusterNodeName, CoordinationIdentity, DomainName, NodeUnitRef,
    PartitionSyncLevel, SyncWait,
};
use nervix_primitives::sync::watch;
use tracing::{debug, warn};

use crate::{
    application::{
        entity_gate::{AskAgain, AskedDrain, UnansweredDrain},
        session_service::SessionServiceImpl,
    },
    runtime::{SavedUnit, UnitSave, UnitSaveError},
};

/// A unit its server is asked to bring to a level.
#[derive(Debug, Clone, Copy)]
pub(super) struct AskedUnit<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) unit: &'a NodeUnitRef,
    /// The history the server owns the unit under.
    pub(super) lineage: CheckpointLineage,
    pub(super) level: PartitionSyncLevel,
}

/// The readings a server announces of one unit, each only when it differs from the one before.
struct Readings<Announce> {
    latest: Option<UnitSyncStatus>,
    announce: Announce,
}

impl<Announce: FnMut(UnitSyncStatus)> Readings<Announce> {
    fn announce(&mut self, reading: UnitSyncStatus) {
        if self.latest.as_ref() == Some(&reading) {
            return;
        }
        self.latest = Some(reading.clone());
        (self.announce)(reading);
    }
}

/// How far a unit that its owner saved is, once `holders` of its `replicas` hold what was saved.
fn copies_reading(
    level: PartitionSyncLevel,
    replicas: &BTreeSet<ClusterNodeName>,
    holders: &BTreeSet<ClusterNodeName>,
) -> UnitSyncStatus {
    let count = |servers: &BTreeSet<ClusterNodeName>| {
        u32::try_from(servers.len()).assured("a cluster has fewer than 2^32 servers")
    };
    let confirmed = count(holders);
    let asked = level.replicas();
    if confirmed >= asked {
        return UnitSyncStatus::Reached { confirmed };
    }
    let assigned = count(replicas);
    let waiting_for = if assigned < asked {
        SyncWait::Servers { assigned }
    } else {
        SyncWait::Replicas {
            nodes: replicas.difference(holders).cloned().collect(),
        }
    };
    UnitSyncStatus::Waiting {
        confirmed,
        waiting_for,
    }
}

impl SessionServiceImpl {
    /// Keeps one standing question with `peer`, asking it again whenever the question ended and the
    /// peer can answer it, until an answer settles it. `observe` gets every reading the peer
    /// announces, and nothing each time a question ended, because none of its readings stands then.
    pub(super) async fn keep_asking<Asked: AskedDrain, Settled>(
        &self,
        peer: &ClusterNodeName,
        question: impl Fn(CoordinationIdentity) -> Asked,
        mut observe: impl FnMut(Option<Asked::Status>),
        settle: impl Fn(&Asked::Status) -> Option<Settled>,
    ) -> Settled {
        let mut ask_again = AskAgain::Now;
        loop {
            nervix_primitives::task::consume_budget().await;
            ask_again.wait(&self.inner.interconnect, peer).await;
            let asked = self
                .ask_peer_drain(peer, &question, |status| observe(Some(status)))
                .await;
            let unanswered = match asked.answer {
                Ok(status) => {
                    if let Some(settled) = settle(&status) {
                        return settled;
                    }
                    UnansweredDrain::answered_standing(peer, asked.run)
                }
                Err(unanswered) => unanswered,
            };
            observe(None);
            debug!(
                %peer,
                kind = Asked::KIND,
                error = %format_args!("{:#}", unanswered.report),
                "a question of a sync ended; it is asked again once its server can answer"
            );
            ask_again = unanswered.ask_again;
        }
    }

    /// Brings a unit this server runs to the asked level and keeps announcing how far it is. It
    /// returns only when the unit could not be saved.
    pub(super) async fn sync_unit(
        &self,
        asked: AskedUnit<'_>,
        announce: impl FnMut(UnitSyncStatus),
    ) {
        let readings = Readings {
            latest: None,
            announce,
        };
        match self.save_and_copy_unit(asked, readings).await {
            Ok(never) => match never {},
            Err(error) => warn!(
                domain = asked.domain.as_str(),
                kind = asked.unit.node.kind.as_str(),
                name = asked.unit.node.identifier.as_str(),
                unit = ?asked.unit.unit,
                error = %format_args!("{error:#}"),
                "a sync could not save a unit this server runs"
            ),
        }
    }

    async fn save_and_copy_unit(
        &self,
        asked: AskedUnit<'_>,
        mut readings: Readings<impl FnMut(UnitSyncStatus)>,
    ) -> error_stack::Result<Infallible, UnitSaveError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let save = UnitSave {
                server: self.inner.consensus.local_node_id(),
                domain: asked.domain,
                unit: asked.unit,
                lineage: asked.lineage,
                durable: asked.level.is_durable(),
            };
            let saved = self
                .inner
                .runtime
                .save_unit(save, |waiting_for| {
                    readings.announce(UnitSyncStatus::Waiting {
                        confirmed: 0,
                        waiting_for,
                    });
                })
                .await?;
            // What was saved stands until the unit starts anew from something else, and then it is
            // saved again.
            self.follow_replicas(asked, &saved, &mut readings).await;
        }
    }

    /// Has every replica of a unit copy what its owner saved, for as long as that stands for the
    /// unit, whichever servers keep its copies meanwhile.
    async fn follow_replicas(
        &self,
        asked: AskedUnit<'_>,
        saved: &SavedUnit,
        readings: &mut Readings<impl FnMut(UnitSyncStatus)>,
    ) {
        let runtime = &self.inner.runtime;
        let mut known = runtime.replicas_of_saved(saved, None).await;
        while let Some(replicas) = known {
            nervix_primitives::task::consume_budget().await;
            known = nervix_primitives::select! {
                biased;
                changed = runtime.replicas_of_saved(saved, Some(&replicas)) => changed,
                never = self.follow_copies(asked, saved, &replicas, readings) => match never {},
            };
        }
    }

    /// Asks each of `replicas` to copy the unit, and announces how far the unit is each time one of
    /// them holds it or no longer does.
    async fn follow_copies(
        &self,
        asked: AskedUnit<'_>,
        saved: &SavedUnit,
        replicas: &BTreeSet<ClusterNodeName>,
        readings: &mut Readings<impl FnMut(UnitSyncStatus)>,
    ) -> Infallible {
        let holders = watch::Sender::new(BTreeSet::new());
        let mut changes = holders.subscribe();
        let mut questions = FuturesUnordered::new();
        // A level that asks for no copy leaves the replicas to their regular schedule.
        if asked.level.replicas() > 0 {
            for replica in replicas {
                questions.push(self.follow_copy(asked, saved, replica, &holders));
            }
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            let reading = copies_reading(asked.level, replicas, &changes.borrow_and_update());
            readings.announce(reading);
            nervix_primitives::select! {
                biased;
                changed = changes.changed() => {
                    changed.assured("this very function holds the sender");
                }
                Some(never) = questions.next() => match never {},
            }
        }
    }

    /// Keeps `replica` asked for its copy of the unit, and keeps it among `holders` for as long as
    /// it answers that it holds what was saved.
    fn follow_copy<'a>(
        &'a self,
        asked: AskedUnit<'a>,
        saved: &'a SavedUnit,
        replica: &'a ClusterNodeName,
        holders: &'a watch::Sender<BTreeSet<ClusterNodeName>>,
    ) -> BoxFuture<'a, Infallible> {
        let question = move |coordination| UnitCopyRequest {
            coordination,
            domain: asked.domain.clone(),
            unit: asked.unit.clone(),
            durable: asked.level.is_durable(),
            marks: saved.marks().clone(),
        };
        let observe = |status| {
            let holds = match status {
                Some(UnitCopyStatus::Held) => true,
                Some(UnitCopyStatus::Behind) | None => false,
            };
            holders.send_if_modified(|holders| {
                if holds {
                    holders.insert(replica.clone())
                } else {
                    holders.remove(replica)
                }
            });
        };
        // A replica announces each change and settles nothing: its copy can still be given up.
        let settle = |_: &UnitCopyStatus| None::<Infallible>;
        Box::pin(self.keep_asking(replica, question, observe, settle))
    }

    /// Answers a coordinator that asked this server to bring a unit it runs to a level: each reading
    /// goes to `progress`, and the question is settled only when the unit could not be saved.
    pub(in crate::application) async fn answer_unit_sync(
        &self,
        request: UnitSyncRequest,
        progress: impl FnMut(UnitSyncStatus),
    ) -> UnitSyncStatus {
        let asked = AskedUnit {
            domain: &request.domain,
            unit: &request.unit,
            lineage: request.lineage,
            level: request.level,
        };
        self.sync_unit(asked, progress).await;
        UnitSyncStatus::SaveFailed
    }

    /// Answers the owner of a unit that asked this server for its copy: each reading goes to
    /// `progress`. The question ends only when this server can keep no copy any more.
    pub(in crate::application) async fn answer_unit_copy(
        &self,
        request: UnitCopyRequest,
        progress: impl FnMut(UnitCopyStatus),
    ) -> Result<Infallible, RemoteOperationFailure> {
        let server = self.inner.consensus.local_node_id();
        let followed = self
            .inner
            .runtime
            .follow_unit_copy(server, &request, progress);
        followed.await.map_err(|error: Report<_>| {
            warn!(
                domain = request.domain.as_str(),
                kind = request.unit.node.kind.as_str(),
                name = request.unit.node.identifier.as_str(),
                unit = ?request.unit.unit,
                error = %format_args!("{error:#}"),
                "a sync could not bring this server's copy of a unit up to date"
            );
            RemoteOperationFailure::failed(
                RemoteOperationSubject::domain(&request.domain),
                format!("{error:#}"),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use meticulous::OptionExt as _;

    use super::*;

    fn servers(names: &[&str]) -> BTreeSet<ClusterNodeName> {
        let mut servers = BTreeSet::new();
        for name in names {
            let name =
                ClusterNodeName::parse(name).assured("the test node name is a valid literal");
            servers.insert(name);
        }
        servers
    }

    fn copies(replicas: u32) -> PartitionSyncLevel {
        PartitionSyncLevel::InMemory {
            replicas: NonZeroU32::new(replicas).assured("the test counts are literals above zero"),
        }
    }

    #[test]
    fn a_unit_that_needs_no_copy_is_done_once_its_owner_saved_it() {
        let level = PartitionSyncLevel::Durable { replicas: 0 };
        let reading = copies_reading(level, &servers(&["b", "c"]), &servers(&[]));
        assert_eq!(reading, UnitSyncStatus::Reached { confirmed: 0 });
    }

    #[test]
    fn too_few_servers_are_waited_for_before_the_replicas_that_exist() {
        let reading = copies_reading(copies(2), &servers(&["b"]), &servers(&["b"]));
        let waiting_for = SyncWait::Servers { assigned: 1 };
        assert_eq!(
            reading,
            UnitSyncStatus::Waiting {
                confirmed: 1,
                waiting_for
            }
        );
    }

    #[test]
    fn the_replicas_that_have_not_confirmed_yet_are_named() {
        let replicas = servers(&["b", "c", "d"]);
        let reading = copies_reading(copies(2), &replicas, &servers(&["c"]));
        let waiting_for = SyncWait::Replicas {
            nodes: servers(&["b", "d"]),
        };
        assert_eq!(
            reading,
            UnitSyncStatus::Waiting {
                confirmed: 1,
                waiting_for
            }
        );
        let reading = copies_reading(copies(2), &replicas, &servers(&["c", "d"]));
        assert_eq!(reading, UnitSyncStatus::Reached { confirmed: 2 });
    }

    #[test]
    fn a_reading_that_repeats_is_not_announced_again() {
        let mut announced = Vec::new();
        let mut readings = Readings {
            latest: None,
            announce: |reading| announced.push(reading),
        };
        let reached = UnitSyncStatus::Reached { confirmed: 1 };
        let waiting = UnitSyncStatus::Waiting {
            confirmed: 0,
            waiting_for: SyncWait::Owner,
        };
        for reading in [&waiting, &waiting, &reached, &reached, &waiting] {
            readings.announce(reading.clone());
        }
        assert_eq!(announced, vec![waiting.clone(), reached, waiting]);
    }
}
