//! Clock attachment fencing, registration and wakeups through the production attachment owner.
//!
//! Layer: test harness.
//! - **Owns.** Revision, incarnation, receiver run, registration, replacement and stop invariants.
//! - **Depends on.** The production attachment owner and selected execution primitives.
//! - **Must not know.** Sockets, gossip keys, graph installation or elapsed-time scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests the production clock attachment owner")
)]

use std::collections::{BTreeMap, BTreeSet};

use ahash::{HashMap, HashMapExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::{DomainClockAttachReceipt, DomainClockAttachRequest};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, DomainClockAuthorityRevision,
    DomainClockPeriod, DomainClockState, DomainName, DomainTimeRate, Timestamp,
};

use super::{
    DomainClockAttachmentInstaller, DomainClockAttachmentObservation,
    DomainClockAttachmentObserver, DomainClockAttachmentTarget, DomainClockAttachments,
};
use crate::application::domain_clock::DomainClockTaskSpec;

/// The process epoch of the receiver run the fixture's requests come from.
const RUN: u64 = 11;
/// The process epoch of a later run of the receiver's node.
const LATER_RUN: u64 = 12;

struct Fixture {
    attachments: DomainClockAttachments,
    installation: DomainClockAttachmentInstaller,
    domain: DomainName,
    spec: DomainClockTaskSpec,
    request: DomainClockAttachRequest,
    /// The receiver runs the interconnect's connections bound, by node.
    runs: BTreeMap<ClusterNodeName, u64>,
    members: BTreeSet<ClusterNodeName>,
}

impl Fixture {
    fn new() -> Self {
        let authority = Self::identity("authority", 1);
        let target = Self::identity("receiver", 2);
        let domain = DomainName::parse("clock").assured("the fixture domain is valid");
        let period = DomainClockPeriod::try_from(std::time::Duration::from_millis(100))
            .assured("the fixture period is positive");
        let spec = DomainClockTaskSpec {
            clock: DomainClockState::new(
                Timestamp::from_unix_nanos(0),
                Timestamp::from_unix_nanos(0),
                DomainTimeRate::ONE,
            ),
            period,
            generation: 1,
            authority_revision: DomainClockAuthorityRevision::INITIAL,
            authority: authority.clone(),
        };
        let request = DomainClockAttachRequest {
            domain_id: domain.clone(),
            target: target.clone(),
            installed_revision: 7,
            generation: spec.generation,
            authority_revision: spec.authority_revision,
            authority,
        };
        let (attachments, mut installation) = DomainClockAttachments::new(spec.authority.clone());
        installation.install(
            &Self::desired([(domain.clone(), spec.clone())]),
            &HashMap::new(),
            7,
        );
        Self {
            attachments,
            installation,
            domain,
            spec,
            runs: BTreeMap::from([(target.node_id().clone(), RUN)]),
            members: BTreeSet::from([target.node_id().clone()]),
            request,
        }
    }

    fn identity(name: &str, incarnation: u64) -> ClusterNodeIdentity {
        ClusterNodeIdentity::new(
            ClusterNodeName::parse(name).assured("fixture node names are valid"),
            ClusterNodeIncarnation::new(incarnation),
        )
    }

    fn desired(
        clocks: impl IntoIterator<Item = (DomainName, DomainClockTaskSpec)>,
    ) -> HashMap<DomainName, DomainClockTaskSpec> {
        let mut desired = HashMap::new();
        for (domain, spec) in clocks {
            desired.insert(domain, spec);
        }
        desired
    }

    fn observer(&self) -> DomainClockAttachmentObserver {
        self.attachments
            .observer(&self.domain, &self.spec)
            .assured("the fixture installed this exact authority before observing it")
    }

    fn attach(&self, request: &DomainClockAttachRequest) -> DomainClockAttachReceipt {
        self.attachments
            .attach(request.target.node_id(), RUN, request)
    }
}

impl DomainClockAttachmentObserver {
    /// These fixed fixture views are already known before any competing participant starts.
    fn observe_current(
        &mut self,
        members: &BTreeSet<ClusterNodeName>,
        runs: &BTreeMap<ClusterNodeName, u64>,
    ) -> Option<BTreeMap<ClusterNodeIdentity, DomainClockAttachmentTarget>> {
        self.prepare_observation();
        match self.observe(members, |node| runs.get(node).copied()) {
            DomainClockAttachmentObservation::Current(targets) => Some(targets),
            DomainClockAttachmentObservation::Superseded => None,
            DomainClockAttachmentObservation::Refresh => {
                panic!("an uncontended fixture observation changed")
            }
        }
    }
}

#[cfg(not(feature = "shuttle"))]
mod ordinary {
    use super::*;

    impl Fixture {
        /// Attaches `request` as the receiver run with process epoch `run` sent it.
        fn attach_from(
            &self,
            run: u64,
            request: &DomainClockAttachRequest,
        ) -> DomainClockAttachReceipt {
            self.attachments
                .attach(request.target.node_id(), run, request)
        }
    }

    #[test]
    fn a_duplicate_acceptance_invalidates_one_snapshot_without_replacing_its_lifetime() {
        let fixture = Fixture::new();
        let mut observer = fixture.observer();
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::Accepted
        );
        let initial = observer
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the authority is installed");
        let lifetime = initial[&fixture.request.target].lifetime.clone();
        let mut notifications = observer.changes.clone();
        observer.prepare_observation();
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::Accepted
        );
        assert!(
            notifications
                .has_changed()
                .assured("the fixture retains its sender")
        );
        drop(notifications.borrow_and_update());
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::Accepted
        );
        assert!(
            !notifications
                .has_changed()
                .assured("one invalidation already wakes this read")
        );
        assert!(matches!(
            observer.observe(&BTreeSet::new(), |_| None),
            DomainClockAttachmentObservation::Refresh
        ));
        let current = observer
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the accepted target survives the preceding empty view");
        assert_eq!(current.len(), 1);
        assert_eq!(
            current[&fixture.request.target].revision,
            fixture.request.installed_revision
        );
        assert_eq!(current[&fixture.request.target].peer_process_epoch, RUN);
        assert!(!lifetime.is_cancelled());
        assert!(!current[&fixture.request.target].lifetime.is_cancelled());
        current[&fixture.request.target].lifetime.cancel();
        assert!(
            lifetime.is_cancelled(),
            "the duplicate retains the same cancellation lifetime"
        );
    }

    #[test]
    fn a_membership_snapshot_cannot_discard_an_attachment_accepted_after_it() {
        for receiver_in_snapshot in [true, false] {
            let fixture = Fixture::new();
            let mut observer = fixture.observer();
            observer.prepare_observation();
            let (preceding_members, preceding_runs) = if receiver_in_snapshot {
                (fixture.members.clone(), fixture.runs.clone())
            } else {
                (BTreeSet::new(), BTreeMap::new())
            };
            let mut request = fixture.request.clone();
            request.target = Fixture::identity("receiver", 3);
            let current_runs = BTreeMap::from([(request.target.node_id().clone(), LATER_RUN)]);
            assert_eq!(
                fixture.attach_from(LATER_RUN, &request),
                DomainClockAttachReceipt::Accepted
            );
            assert!(matches!(
                observer.observe(&preceding_members, |node| preceding_runs.get(node).copied()),
                DomainClockAttachmentObservation::Refresh
            ));
            let targets = observer
                .observe_current(&fixture.members, &current_runs)
                .assured("the accepted receiver remains attached");
            assert_eq!(
                targets.keys().cloned().collect::<Vec<_>>(),
                vec![request.target],
                "a stale membership snapshot must not remove an accepted attachment",
            );
        }
    }

    #[test]
    fn a_delayed_attachment_cannot_replace_a_newer_receiver_incarnation() {
        let fixture = Fixture::new();
        let mut observer = fixture.observer();
        let mut request = fixture.request.clone();
        request.target = Fixture::identity("receiver", 3);
        let runs = BTreeMap::from([(request.target.node_id().clone(), LATER_RUN)]);
        assert_eq!(
            fixture.attach_from(LATER_RUN, &request),
            DomainClockAttachReceipt::Accepted
        );
        let targets = observer
            .observe_current(&fixture.members, &runs)
            .assured("the authority remains installed");
        let current = &targets[&request.target];
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::SupersededTarget,
            "a delayed request of a preceding run cannot replace a newer receiver",
        );
        assert!(!current.lifetime.is_cancelled());
        let after = observer
            .observe_current(&fixture.members, &runs)
            .assured("the accepted incarnation remains installed");
        assert_eq!(
            after.keys().cloned().collect::<Vec<_>>(),
            vec![request.target]
        );
    }

    #[test]
    fn a_newer_attachment_ends_its_predecessor_and_a_late_one_cannot_replace_it() {
        let fixture = Fixture::new();
        let mut observer = fixture.observer();
        let mut request = fixture.request.clone();
        request.installed_revision = 6;
        assert_eq!(
            fixture.attach(&request),
            DomainClockAttachReceipt::StaleRevision
        );
        request.installed_revision = 7;
        assert_eq!(fixture.attach(&request), DomainClockAttachReceipt::Accepted);
        let targets = observer
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the fixture authority remains installed");
        let first = targets[&request.target].clone();
        assert!(!first.lifetime.is_cancelled());

        request.installed_revision = 8;
        assert_eq!(fixture.attach(&request), DomainClockAttachReceipt::Accepted);
        assert!(first.lifetime.is_cancelled());
        let targets = observer
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the fixture authority remains installed");
        let current = targets[&request.target].clone();
        assert_eq!(current.revision, 8);
        assert!(!current.lifetime.is_cancelled());

        request.installed_revision = 7;
        assert_eq!(
            fixture.attach(&request),
            DomainClockAttachReceipt::StaleRevision
        );
        assert!(!current.lifetime.is_cancelled());
        request.installed_revision = 8;
        assert_eq!(fixture.attach(&request), DomainClockAttachReceipt::Accepted);
        assert!(!current.lifetime.is_cancelled());
        assert!(
            !observer
                .changes
                .has_changed()
                .assured("the fixture retains its owner")
        );
    }

    #[test]
    fn changing_the_authenticated_transport_process_ends_the_preceding_delivery() {
        let fixture = Fixture::new();
        let mut observer = fixture.observer();
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::Accepted
        );
        let preceding = observer
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the fixture authority remains installed");
        let lifetime = preceding[&fixture.request.target].lifetime.clone();
        assert_eq!(
            fixture.attach_from(LATER_RUN, &fixture.request),
            DomainClockAttachReceipt::Accepted
        );
        assert!(lifetime.is_cancelled());
        let runs = BTreeMap::from([(fixture.request.target.node_id().clone(), LATER_RUN)]);
        let current = observer
            .observe_current(&fixture.members, &runs)
            .assured("the fixture authority remains installed");
        assert_eq!(
            current[&fixture.request.target].peer_process_epoch,
            LATER_RUN
        );
    }

    #[test]
    fn attaching_one_domain_does_not_wake_another_domains_producer() {
        let mut fixture = Fixture::new();
        let other = DomainName::parse("another_clock").assured("the fixture name is valid");
        fixture.installation.install(
            &Fixture::desired([
                (fixture.domain.clone(), fixture.spec.clone()),
                (other.clone(), fixture.spec.clone()),
            ]),
            &HashMap::new(),
            7,
        );
        let first = fixture.observer();
        let second = fixture
            .attachments
            .observer(&other, &fixture.spec)
            .assured("the fixture installed the second authority");
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::Accepted
        );
        assert!(
            first
                .changes
                .has_changed()
                .assured("the fixture retains the first slot")
        );
        assert!(
            !second
                .changes
                .has_changed()
                .assured("the fixture retains the second slot")
        );
    }

    #[test]
    fn a_member_keeps_its_attachment_while_no_run_of_it_is_connected_until_another_run_connects() {
        let fixture = Fixture::new();
        let mut observer = fixture.observer();
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::Accepted
        );
        let targets = observer
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the fixture authority remains installed");
        let lifetime = targets[&fixture.request.target].lifetime.clone();
        assert_eq!(
            observer
                .observe_current(&fixture.members, &BTreeMap::new())
                .assured("a disconnected member does not change authority")
                .len(),
            1,
            "a member whose run is not connected keeps its attachment for that run's return"
        );
        assert!(!lifetime.is_cancelled());

        let replacement = Fixture::identity("receiver", 3);
        let runs = BTreeMap::from([(replacement.node_id().clone(), LATER_RUN)]);
        assert!(
            observer
                .observe_current(&fixture.members, &runs)
                .assured("the authority remains installed")
                .is_empty()
        );
        assert!(
            lifetime.is_cancelled(),
            "another run of the node ends the preceding run's attachment"
        );
        let mut request = fixture.request.clone();
        request.target = replacement;
        assert_eq!(
            fixture.attach_from(LATER_RUN, &request),
            DomainClockAttachReceipt::Accepted
        );
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::SupersededTarget
        );
        let targets = observer
            .observe_current(&fixture.members, &runs)
            .assured("the replacement attached to the current authority");
        assert_eq!(
            targets.keys().cloned().collect::<Vec<_>>(),
            vec![request.target]
        );
    }

    #[test]
    fn a_connected_joiner_keeps_its_attachment_before_membership_lists_it() {
        let fixture = Fixture::new();
        let mut observer = fixture.observer();
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::Accepted
        );
        assert_eq!(
            observer
                .observe_current(&BTreeSet::new(), &fixture.runs)
                .assured("the fixture authority remains installed")
                .len(),
            1,
            "the run the request came over keeps an attachment membership does not list yet"
        );
    }

    #[test]
    fn a_new_incarnation_does_not_inherit_its_predecessors_installed_revision() {
        let fixture = Fixture::new();
        let mut observer = fixture.observer();
        let mut preceding = fixture.request.clone();
        preceding.installed_revision = 8;
        assert_eq!(
            fixture.attach(&preceding),
            DomainClockAttachReceipt::Accepted
        );
        let targets = observer
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the fixture authority remains installed");
        let lifetime = targets[&preceding.target].lifetime.clone();
        let mut request = fixture.request.clone();
        request.target = Fixture::identity("receiver", 3);
        assert_eq!(
            fixture.attach_from(LATER_RUN, &request),
            DomainClockAttachReceipt::Accepted
        );
        assert!(lifetime.is_cancelled());
        let runs = BTreeMap::from([(request.target.node_id().clone(), LATER_RUN)]);
        let current = observer
            .observe_current(&fixture.members, &runs)
            .assured("the replacement attaches before a producer reconciles its run");
        assert_eq!(current[&request.target].revision, 7);
    }

    #[test]
    fn a_departed_nonmember_releases_its_attachment_metadata_and_lifetime() {
        let fixture = Fixture::new();
        let mut observer = fixture.observer();
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::Accepted
        );
        let targets = observer
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the fixture authority remains installed");
        let lifetime = targets[&fixture.request.target].lifetime.clone();
        assert!(
            observer
                .observe_current(&BTreeSet::new(), &BTreeMap::new())
                .assured("membership removal does not change authority")
                .is_empty()
        );
        assert!(lifetime.is_cancelled());
        assert!(
            observer
                .observe_current(&fixture.members, &fixture.runs)
                .assured("the returned peer must attach again")
                .is_empty()
        );
    }

    #[test]
    fn changing_the_authority_fence_ends_every_preceding_attachment() {
        let mut fixture = Fixture::new();
        let mut observer = fixture.observer();
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::Accepted
        );
        let targets = observer
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the fixture authority remains installed");
        let lifetime = targets[&fixture.request.target].lifetime.clone();
        let mut spec = fixture.spec.clone();
        spec.authority_revision = spec
            .authority_revision
            .checked_next()
            .assured("the fixture starts at revision zero");
        fixture.installation.install(
            &Fixture::desired([(fixture.domain.clone(), spec.clone())]),
            &HashMap::new(),
            8,
        );
        assert!(lifetime.is_cancelled());
        assert!(
            observer
                .observe_current(&fixture.members, &fixture.runs)
                .is_none()
        );
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::SupersededAuthority,
            "a request for a fence the installed revision moved past is answered for good"
        );
        let mut replacement = fixture
            .attachments
            .observer(&fixture.domain, &spec)
            .assured("the fixture installed the replacement authority");
        assert!(
            replacement
                .observe_current(&fixture.members, &fixture.runs)
                .assured("the new authority is installed")
                .is_empty()
        );
    }

    #[test]
    fn a_request_can_only_attach_its_authenticated_node_to_its_authority() {
        let fixture = Fixture::new();
        let foreign = Fixture::identity("other", 4);
        assert_eq!(
            fixture
                .attachments
                .attach(foreign.node_id(), RUN, &fixture.request),
            DomainClockAttachReceipt::ForeignTarget
        );
        let mut request = fixture.request.clone();
        request.authority = Fixture::identity("authority", 2);
        request.installed_revision = u64::MAX;
        assert_eq!(
            fixture.attach(&request),
            DomainClockAttachReceipt::SupersededAuthority,
            "a request addressed to another authority is answered for good"
        );

        request = fixture.request.clone();
        request.generation = request
            .generation
            .checked_add(1)
            .assured("the fixture starts at generation one");
        assert_eq!(
            fixture.attach(&request),
            DomainClockAttachReceipt::SupersededAuthority,
            "an installed revision that holds another generation answers for good"
        );
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::Accepted
        );
    }

    #[test]
    fn a_request_for_a_revision_not_installed_yet_is_registered_and_accepted_on_its_installation() {
        let mut fixture = Fixture::new();
        let later = DomainName::parse("later_clock").assured("the fixture name is valid");
        let mut request = fixture.request.clone();
        request.domain_id = later.clone();
        request.installed_revision = 9;
        assert_eq!(
            fixture.attach(&request),
            DomainClockAttachReceipt::Registered
        );
        let desired = Fixture::desired([
            (fixture.domain.clone(), fixture.spec.clone()),
            (later.clone(), fixture.spec.clone()),
        ]);
        fixture.installation.install(&desired, &HashMap::new(), 8);
        let mut observer = fixture
            .attachments
            .observer(&later, &fixture.spec)
            .assured("the fixture installed the later clock");
        assert!(
            observer
                .observe_current(&fixture.members, &fixture.runs)
                .assured("the later clock is installed")
                .is_empty(),
            "a request names a revision the installation has not reached"
        );
        fixture.installation.install(&desired, &HashMap::new(), 9);
        let targets = observer
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the later clock is installed");
        assert_eq!(
            targets.keys().cloned().collect::<Vec<_>>(),
            vec![request.target.clone()]
        );
        assert_eq!(targets[&request.target].revision, 9);
        assert_eq!(targets[&request.target].peer_process_epoch, RUN);
        assert_eq!(
            fixture.attach(&request),
            DomainClockAttachReceipt::Accepted,
            "the registered request repeated is the accepted attachment"
        );
    }

    #[test]
    fn a_registration_the_installation_moves_past_is_dropped() {
        let mut fixture = Fixture::new();
        let mut request = fixture.request.clone();
        request.installed_revision = 9;
        request.generation = 2;
        assert_eq!(
            fixture.attach(&request),
            DomainClockAttachReceipt::Registered
        );
        let mut spec = fixture.spec.clone();
        spec.generation = 3;
        fixture.installation.install(
            &Fixture::desired([(fixture.domain.clone(), spec.clone())]),
            &HashMap::new(),
            10,
        );
        let mut observer = fixture
            .attachments
            .observer(&fixture.domain, &spec)
            .assured("the fixture installed generation three");
        assert!(
            observer
                .observe_current(&fixture.members, &fixture.runs)
                .assured("generation three is installed")
                .is_empty(),
            "a request for a generation the installation skipped is dropped"
        );
        request.generation = 3;
        request.installed_revision = 10;
        assert_eq!(fixture.attach(&request), DomainClockAttachReceipt::Accepted);
    }

    #[test]
    fn a_newer_request_replaces_a_registration_and_an_older_one_cannot() {
        let mut fixture = Fixture::new();
        let later = DomainName::parse("later_clock").assured("the fixture name is valid");
        let mut registered = fixture.request.clone();
        registered.domain_id = later.clone();
        registered.installed_revision = 9;
        assert_eq!(
            fixture.attach(&registered),
            DomainClockAttachReceipt::Registered
        );
        let mut older = registered.clone();
        older.installed_revision = 8;
        assert_eq!(
            fixture.attach(&older),
            DomainClockAttachReceipt::StaleRevision
        );
        older.installed_revision = 9;
        older.target = Fixture::identity("receiver", 1);
        assert_eq!(
            fixture.attach(&older),
            DomainClockAttachReceipt::SupersededTarget
        );
        let mut newer = registered.clone();
        newer.target = Fixture::identity("receiver", 3);
        assert_eq!(
            fixture.attach_from(LATER_RUN, &newer),
            DomainClockAttachReceipt::Registered
        );
        assert_eq!(
            fixture.attach(&registered),
            DomainClockAttachReceipt::SupersededTarget,
            "the preceding run's request cannot take its place back"
        );
        assert_eq!(
            fixture.attach_from(LATER_RUN, &newer),
            DomainClockAttachReceipt::Registered,
            "a repeated registration keeps one request"
        );
        let desired = Fixture::desired([
            (fixture.domain.clone(), fixture.spec.clone()),
            (later.clone(), fixture.spec.clone()),
        ]);
        fixture.installation.install(&desired, &HashMap::new(), 9);
        let runs = BTreeMap::from([(newer.target.node_id().clone(), LATER_RUN)]);
        let targets = fixture
            .attachments
            .observer(&later, &fixture.spec)
            .assured("the fixture installed the later clock")
            .observe_current(&fixture.members, &runs)
            .assured("the later clock is installed");
        assert_eq!(
            targets.keys().cloned().collect::<Vec<_>>(),
            vec![newer.target.clone()]
        );
        assert_eq!(targets[&newer.target].peer_process_epoch, LATER_RUN);
    }

    #[test]
    fn clearing_the_installation_drops_every_registration() {
        let mut fixture = Fixture::new();
        let later = DomainName::parse("later_clock").assured("the fixture name is valid");
        let mut request = fixture.request.clone();
        request.domain_id = later.clone();
        request.installed_revision = 9;
        assert_eq!(
            fixture.attach(&request),
            DomainClockAttachReceipt::Registered
        );
        fixture.installation.clear();
        fixture.installation.install(
            &Fixture::desired([(later.clone(), fixture.spec.clone())]),
            &HashMap::new(),
            9,
        );
        assert!(
            fixture
                .attachments
                .observer(&later, &fixture.spec)
                .assured("the fixture installed the later clock")
                .observe_current(&fixture.members, &fixture.runs)
                .assured("the later clock is installed")
                .is_empty(),
            "a request kept before the installation was cleared is not accepted by the next one"
        );
    }

    #[test]
    fn replacing_one_receivers_registration_keeps_another_receivers_registration() {
        let mut fixture = Fixture::new();
        let later = DomainName::parse("later_clock").assured("the fixture name is valid");
        let mut first = fixture.request.clone();
        first.domain_id = later.clone();
        first.installed_revision = 9;
        let mut second = first.clone();
        second.target = Fixture::identity("other_receiver", 4);
        assert_eq!(fixture.attach(&first), DomainClockAttachReceipt::Registered);
        assert_eq!(
            fixture.attach(&second),
            DomainClockAttachReceipt::Registered
        );
        let mut replacement = first.clone();
        replacement.target = Fixture::identity("receiver", 3);
        assert_eq!(
            fixture.attach_from(LATER_RUN, &replacement),
            DomainClockAttachReceipt::Registered
        );
        fixture.installation.install(
            &Fixture::desired([(later.clone(), fixture.spec.clone())]),
            &HashMap::new(),
            9,
        );
        let runs = BTreeMap::from([
            (replacement.target.node_id().clone(), LATER_RUN),
            (second.target.node_id().clone(), RUN),
        ]);
        let targets = fixture
            .attachments
            .observer(&later, &fixture.spec)
            .assured("the fixture installed the later clock")
            .observe_current(&fixture.members, &runs)
            .assured("the later clock is installed");
        assert_eq!(
            targets.keys().cloned().collect::<BTreeSet<_>>(),
            BTreeSet::from([replacement.target.clone(), second.target.clone()]),
            "a node's newer request replaces only that node's registration"
        );
    }

    #[test]
    fn a_registration_for_a_clock_the_installation_does_not_hold_is_dropped_for_good() {
        let mut fixture = Fixture::new();
        let later = DomainName::parse("later_clock").assured("the fixture name is valid");
        let mut request = fixture.request.clone();
        request.domain_id = later.clone();
        request.installed_revision = 9;
        assert_eq!(
            fixture.attach(&request),
            DomainClockAttachReceipt::Registered
        );
        fixture.installation.install(
            &Fixture::desired([(fixture.domain.clone(), fixture.spec.clone())]),
            &HashMap::new(),
            9,
        );
        assert!(
            fixture
                .attachments
                .observer(&later, &fixture.spec)
                .is_none(),
            "the installation the request waited for holds no clock for its domain"
        );
        assert_eq!(
            fixture.attach(&request),
            DomainClockAttachReceipt::SupersededAuthority,
            "the authority installed the named revision without the addressed clock"
        );
    }

    #[test]
    fn a_request_for_a_clock_its_authority_waits_to_run_is_kept_until_the_clock_runs() {
        let mut fixture = Fixture::new();
        let later = DomainName::parse("later_clock").assured("the fixture name is valid");
        let waiting = Fixture::desired([(later.clone(), fixture.spec.clone())]);
        fixture.installation.install(&HashMap::new(), &waiting, 9);
        let mut request = fixture.request.clone();
        request.domain_id = later.clone();
        request.installed_revision = 9;
        let mut other_generation = request.clone();
        other_generation.generation = 2;
        assert_eq!(
            fixture.attach(&other_generation),
            DomainClockAttachReceipt::SupersededAuthority,
            "a clock the authority waits to run keeps only the requests that address it"
        );
        assert_eq!(
            fixture.attach(&request),
            DomainClockAttachReceipt::Registered,
            "the authority installed the named revision but does not run the addressed clock yet"
        );
        fixture.installation.install(&HashMap::new(), &waiting, 9);
        fixture.installation.install(&waiting, &HashMap::new(), 9);
        let targets = fixture
            .attachments
            .observer(&later, &fixture.spec)
            .assured("the authority runs the later clock")
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the later clock is installed");
        assert_eq!(
            targets.keys().cloned().collect::<Vec<_>>(),
            vec![request.target.clone()],
            "the kept request is accepted once its clock runs"
        );
    }

    #[test]
    fn a_request_kept_for_a_clock_its_authority_stops_waiting_for_is_dropped() {
        let mut fixture = Fixture::new();
        let later = DomainName::parse("later_clock").assured("the fixture name is valid");
        let clocks = Fixture::desired([(later.clone(), fixture.spec.clone())]);
        fixture.installation.install(&HashMap::new(), &clocks, 9);
        let mut request = fixture.request.clone();
        request.domain_id = later.clone();
        request.installed_revision = 9;
        assert_eq!(
            fixture.attach(&request),
            DomainClockAttachReceipt::Registered
        );
        fixture
            .installation
            .install(&HashMap::new(), &HashMap::new(), 9);
        fixture.installation.install(&clocks, &HashMap::new(), 9);
        assert!(
            fixture
                .attachments
                .observer(&later, &fixture.spec)
                .assured("the authority runs the later clock")
                .observe_current(&fixture.members, &fixture.runs)
                .assured("the later clock is installed")
                .is_empty(),
            "a request kept for a clock the authority stopped waiting for is dropped"
        );
    }

    #[test]
    fn an_authority_that_installed_nothing_registers_its_requests() {
        let fixture = Fixture::new();
        let (attachments, mut installation) =
            DomainClockAttachments::new(fixture.spec.authority.clone());
        assert_eq!(
            attachments.attach(fixture.request.target.node_id(), RUN, &fixture.request),
            DomainClockAttachReceipt::Registered
        );
        installation.install(
            &Fixture::desired([(fixture.domain.clone(), fixture.spec.clone())]),
            &HashMap::new(),
            7,
        );
        let targets = attachments
            .observer(&fixture.domain, &fixture.spec)
            .assured("the authority installed the clock")
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the clock is installed");
        assert_eq!(
            targets.keys().cloned().collect::<Vec<_>>(),
            vec![fixture.request.target.clone()]
        );
    }
}

#[cfg(feature = "shuttle")]
mod modeled {
    use nervix_model_harness::shuttle::check_dfs;
    use nervix_primitives::{sync::CancellationToken, thread};
    use shuttle::future::block_on;

    use super::*;

    fn attach_replace_and_stop() {
        let mut fixture = Fixture::new();
        let mut observer = fixture.observer();
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::Accepted
        );
        let first = observer
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the initial authority is installed");
        let initial_lifetime = first[&fixture.request.target].lifetime.clone();
        let runs = fixture.runs.clone();
        let members = fixture.members.clone();
        let waiting = thread::spawn(move || {
            block_on(async move {
                let mut held: Vec<CancellationToken> = Vec::new();
                loop {
                    nervix_primitives::task::consume_budget().await;
                    observer.prepare_observation();
                    let targets = match observer.observe(&members, |node| runs.get(node).copied()) {
                        DomainClockAttachmentObservation::Current(targets) => targets,
                        DomainClockAttachmentObservation::Refresh => continue,
                        DomainClockAttachmentObservation::Superseded => {
                            for lifetime in held {
                                assert!(lifetime.is_cancelled());
                            }
                            return;
                        }
                    };
                    for target in targets.into_values() {
                        held.push(target.lifetime);
                    }
                    observer.changed().await;
                }
            });
        });
        let mut request = fixture.request.clone();
        request.installed_revision = 8;
        let attachments = fixture.attachments.clone();
        let replacing = thread::spawn(move || {
            let receipt = attachments.attach(request.target.node_id(), RUN, &request);
            assert!(matches!(
                receipt,
                DomainClockAttachReceipt::Accepted
                    | DomainClockAttachReceipt::SupersededAuthority
                    | DomainClockAttachReceipt::Registered
            ));
        });
        fixture.installation.clear();
        assert!(initial_lifetime.is_cancelled());
        replacing
            .join()
            .assured("Shuttle propagates a replacement participant's panic");
        waiting
            .join()
            .assured("Shuttle fails the execution if its observer panics");
    }

    #[test]
    fn shuttle_attachment_replacement_and_stop_wake_the_exact_delivery_lifetime() {
        // Replacement races authority stop and the producer's observe-before-wait protocol.
        // A lost wake leaves no runnable thread, which Shuttle reports as a deadlock.
        check_dfs(attach_replace_and_stop, Some(1_000));
    }

    fn attach_during_membership_observation(duplicate: bool) {
        let fixture = Fixture::new();
        let mut observer = fixture.observer();
        assert_eq!(
            fixture.attach(&fixture.request),
            DomainClockAttachReceipt::Accepted
        );
        let first = observer
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the initial authority is installed");
        let initial_lifetime = first[&fixture.request.target].lifetime.clone();
        observer.prepare_observation();
        let (preceding_members, preceding_runs) = if duplicate {
            (BTreeSet::new(), BTreeMap::new())
        } else {
            (fixture.members.clone(), fixture.runs.clone())
        };

        let mut request = fixture.request.clone();
        let process_epoch = if duplicate {
            RUN
        } else {
            request.target = Fixture::identity("receiver", 3);
            LATER_RUN
        };
        let target = request.target.clone();
        let current_runs = BTreeMap::from([(target.node_id().clone(), process_epoch)]);
        let attachments = fixture.attachments.clone();
        let replacing = thread::spawn(move || {
            assert_eq!(
                attachments.attach(request.target.node_id(), process_epoch, &request),
                DomainClockAttachReceipt::Accepted
            );
        });
        let attachments = fixture.attachments.clone();
        let request = fixture.request.clone();
        let delayed = thread::spawn(move || {
            let receipt = attachments.attach(request.target.node_id(), RUN, &request);
            assert!(matches!(
                receipt,
                DomainClockAttachReceipt::Accepted | DomainClockAttachReceipt::SupersededTarget
            ));
        });
        assert!(!matches!(
            observer.observe(&preceding_members, |node| preceding_runs.get(node).copied()),
            DomainClockAttachmentObservation::Superseded
        ));
        replacing
            .join()
            .assured("the replacement participant must complete");
        delayed
            .join()
            .assured("the delayed participant must complete");
        let targets = observer
            .observe_current(&fixture.members, &current_runs)
            .assured("the authority remains installed after both handlers finish");
        assert_eq!(
            targets.keys().cloned().collect::<Vec<_>>(),
            vec![target.clone()]
        );
        assert!(!targets[&target].lifetime.is_cancelled());
        assert_eq!(targets[&target].peer_process_epoch, process_epoch);
        assert_eq!(
            targets[&target].revision,
            fixture.request.installed_revision
        );
        if !duplicate {
            assert!(initial_lifetime.is_cancelled());
        }
    }

    #[test]
    fn shuttle_an_attachment_survives_a_preceding_membership_snapshot() {
        check_dfs(|| attach_during_membership_observation(false), Some(1_000));
    }

    #[test]
    fn shuttle_a_duplicate_attachment_survives_a_preceding_membership_snapshot() {
        check_dfs(|| attach_during_membership_observation(true), Some(1_000));
    }

    /// A request that names a revision the authority is installing at that moment, sent twice,
    /// races the installation: whichever runs first, the request ends as the one attachment of its
    /// node and is never left registered with no installation to settle it.
    fn register_during_installation() {
        let fixture = Fixture::new();
        let (attachments, mut installation) =
            DomainClockAttachments::new(fixture.spec.authority.clone());
        let mut handlers = Vec::new();
        for _ in 0..2 {
            let attachments = attachments.clone();
            let request = fixture.request.clone();
            handlers.push(thread::spawn(move || {
                let receipt = attachments.attach(request.target.node_id(), RUN, &request);
                assert!(matches!(
                    receipt,
                    DomainClockAttachReceipt::Accepted | DomainClockAttachReceipt::Registered
                ));
            }));
        }
        installation.install(
            &Fixture::desired([(fixture.domain.clone(), fixture.spec.clone())]),
            &HashMap::new(),
            fixture.request.installed_revision,
        );
        for handler in handlers {
            handler
                .join()
                .assured("Shuttle propagates a handler's panic");
        }
        let targets = attachments
            .observer(&fixture.domain, &fixture.spec)
            .assured("the authority installed the clock")
            .observe_current(&fixture.members, &fixture.runs)
            .assured("the clock is installed");
        assert_eq!(
            targets.keys().cloned().collect::<Vec<_>>(),
            vec![fixture.request.target.clone()],
            "a registration raced by the installation was lost or doubled"
        );
    }

    #[test]
    fn shuttle_a_registration_racing_the_installation_is_never_lost() {
        check_dfs(register_during_installation, Some(1_000));
    }

    /// Two runs of one node register for the same clock while the authority installs it: only the
    /// newer run ends attached, and the preceding run's request leaves nothing behind.
    fn replace_a_registration_during_installation() {
        let fixture = Fixture::new();
        let (attachments, mut installation) =
            DomainClockAttachments::new(fixture.spec.authority.clone());
        let mut newer = fixture.request.clone();
        newer.target = Fixture::identity("receiver", 3);
        let older = fixture.request.clone();
        let replaced = {
            let attachments = attachments.clone();
            thread::spawn(move || {
                attachments.attach(older.target.node_id(), RUN, &older);
            })
        };
        let replacing = {
            let attachments = attachments.clone();
            let newer = newer.clone();
            thread::spawn(move || {
                let receipt = attachments.attach(newer.target.node_id(), LATER_RUN, &newer);
                assert!(matches!(
                    receipt,
                    DomainClockAttachReceipt::Accepted | DomainClockAttachReceipt::Registered
                ));
            })
        };
        installation.install(
            &Fixture::desired([(fixture.domain.clone(), fixture.spec.clone())]),
            &HashMap::new(),
            fixture.request.installed_revision,
        );
        replaced
            .join()
            .assured("Shuttle propagates a handler's panic");
        replacing
            .join()
            .assured("Shuttle propagates a handler's panic");
        let runs = BTreeMap::from([(newer.target.node_id().clone(), LATER_RUN)]);
        let targets = attachments
            .observer(&fixture.domain, &fixture.spec)
            .assured("the authority installed the clock")
            .observe_current(&fixture.members, &runs)
            .assured("the clock is installed");
        assert_eq!(
            targets.keys().cloned().collect::<Vec<_>>(),
            vec![newer.target.clone()]
        );
        assert_eq!(targets[&newer.target].peer_process_epoch, LATER_RUN);
    }

    #[test]
    fn shuttle_a_replaced_registration_leaves_nothing_behind() {
        check_dfs(replace_a_registration_during_installation, Some(1_000));
    }
}
