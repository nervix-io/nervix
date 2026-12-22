//! Whole revisions, switches and intake lifetimes over the production endpoint table.
//!
//! Layer: test harness.
//! - **Owns.** The reference that derives from scratch, after every generated change, what a request
//!   finds on each route, and what a held hostname must keep.
//! - **Depends on.** The production endpoint table and typed domain identities.
//! - **Must not know.** HTTP transport, decoding, or how a plan chooses the hostnames it holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{IngestorName, ModelKind};
use nervix_primitives::sync::Arc;

use super::*;

const DOMAINS: u8 = 3;
const HOSTS: u8 = 2;
const PATHS: u8 = 2;
/// The ingestors of every domain together, two of each.
const INGESTORS: u8 = 2 * DOMAINS;
/// How many routes the check goes on holding, as a request or a connection does.
const RETAINED_ROUTES: usize = 32;

/// One generated change of the table.
#[derive(Debug, bolero::TypeGenerator)]
enum TableChange {
    Install(GeneratedRevision),
    Bind { ingestor: u8, routes: u8 },
    Unbind { lifetime: u8 },
    HandOver { lifetime: u8 },
    EndStandIns { ingestor: u8 },
    EndSources { domain: u8 },
    EndDomain { domain: u8 },
    WithdrawDomain { domain: u8 },
    Switch,
    Clear,
}

#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedRevision {
    /// What each of the domains declares.
    domains: [GeneratedRoutes; 3],
    /// For each hostname, how the revision holds it, if it does.
    holds: [Option<GeneratedHold>; 2],
    /// The ingestors that go on only for the held hostnames, by bit.
    released: u8,
}

#[derive(Debug, bolero::TypeGenerator)]
enum GeneratedRoutes {
    /// The revision has no such domain.
    Absent,
    Published(GeneratedEndpoints),
    /// The domain is stopping.
    Withheld(GeneratedEndpoints),
}

/// The endpoints a domain declares, one bit for each route.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedEndpoints {
    declared: u8,
    /// Which of them are WebSocket endpoints.
    websockets: u8,
}

/// How a revision holds a hostname. Each set is one bit for each domain or ingestor.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedHold {
    parties: u8,
    serving: u8,
    awaited: u8,
}

fn chosen(bits: u8, index: u8) -> bool {
    bits & (1 << index) != 0
}

fn domain(index: u8) -> DomainName {
    DomainName::parse(&format!("domain_{}", index % DOMAINS))
        .assured("the property uses valid domain names")
}

fn ingestor(index: u8) -> DomainNodeRef {
    let index = index % INGESTORS;
    DomainNodeRef::node_in(
        domain(index / 2),
        ModelKind::Ingestor,
        IngestorName::parse(&format!("source_{}", index % 2))
            .assured("the property uses valid ingestor names"),
    )
}

fn chosen_ingestors(bits: u8) -> BTreeSet<DomainNodeRef> {
    let mut ingestors = BTreeSet::new();
    for index in 0..INGESTORS {
        if chosen(bits, index) {
            ingestors.insert(ingestor(index));
        }
    }
    ingestors
}

fn host(index: u8) -> String {
    format!("host{index}.example.com")
}

fn key(host_index: u8, path: u8) -> HttpRouteKey {
    HttpRouteKey {
        host: host(host_index),
        path: format!("/path{path}"),
    }
}

/// Every route a domain may declare, in the order of the generated bits.
fn every_key() -> Vec<HttpRouteKey> {
    let mut keys = Vec::new();
    for host in 0..HOSTS {
        for path in 0..PATHS {
            keys.push(key(host, path));
        }
    }
    keys
}

fn chosen_keys(bits: u8) -> Vec<HttpRouteKey> {
    let mut keys = Vec::new();
    for (index, key) in (0..).zip(every_key()) {
        if chosen(bits, index) {
            keys.push(key);
        }
    }
    keys
}

fn definition(endpoint_type: EndpointType) -> RoutedEndpoint {
    let kind = match endpoint_type {
        EndpointType::Http => nervix_models::EndpointKind::Http,
        EndpointType::Websockets => nervix_models::EndpointKind::Websockets {
            signaling_protocol: None,
        },
    };
    RoutedEndpoint { kind }
}

/// The endpoints one domain has on one route's place, by domain.
type Definitions = BTreeMap<DomainName, EndpointType>;

/// What the reference knows of one domain in the installed revision.
#[derive(Clone)]
struct ReferenceDomain {
    published: bool,
    endpoints: HashMap<HttpRouteKey, EndpointType>,
}

impl ReferenceDomain {
    fn as_routes(&self) -> DomainRoutes {
        let visibility = if self.published {
            RouteVisibility::Published
        } else {
            RouteVisibility::Withheld
        };
        let mut definitions = HashMap::new();
        for (key, endpoint_type) in &self.endpoints {
            definitions.insert(key.clone(), definition(*endpoint_type));
        }
        DomainRoutes {
            visibility,
            definitions,
        }
    }
}

/// What the reference knows of one held hostname.
#[derive(Clone)]
struct ReferenceHold {
    parties: BTreeSet<DomainName>,
    serving: BTreeSet<DomainNodeRef>,
    awaited: BTreeSet<DomainNodeRef>,
    /// What the parties had on each route of the hostname before the revision.
    kept: HashMap<HttpRouteKey, Definitions>,
}

struct ReferenceLifetime {
    ingestor: DomainNodeRef,
    keys: Vec<HttpRouteKey>,
    handle: EndpointBinding<usize>,
    /// Whether its own intake admits requests.
    live: bool,
    /// Whether the table knows it.
    known: bool,
    stands_in: bool,
    /// The stand-in this source handed over to.
    successor: Option<usize>,
}

/// What some of the domains answer on one route.
#[derive(Debug, PartialEq, Eq)]
struct Answered {
    definitions: Definitions,
    /// The lifetimes of these domains that a request reaches.
    lifetimes: Vec<usize>,
}

/// What a request finds on one route.
#[derive(Debug, PartialEq, Eq)]
struct Found {
    endpoint_type: EndpointType,
    /// The intakes it reaches, in the order the table created them.
    intakes: Vec<usize>,
}

/// A table that keeps only facts, and derives every route from them each time it is asked.
#[derive(Default)]
struct Reference {
    installed: bool,
    domains: BTreeMap<DomainName, ReferenceDomain>,
    released: BTreeSet<DomainNodeRef>,
    held: BTreeMap<String, ReferenceHold>,
    /// Every lifetime ever created, by the value its intake holds.
    lifetimes: BTreeMap<usize, ReferenceLifetime>,
}

impl Reference {
    fn definitions(&self, key: &HttpRouteKey) -> Definitions {
        let hold = self.held.get(&key.host);
        let mut definitions = Definitions::new();
        for (domain, declared) in &self.domains {
            if !declared.published || hold.is_some_and(|hold| hold.parties.contains(domain)) {
                continue;
            }
            if let Some(endpoint_type) = declared.endpoints.get(key) {
                definitions.insert(domain.clone(), *endpoint_type);
            }
        }
        if let Some(kept) = hold.and_then(|hold| hold.kept.get(key)) {
            definitions.extend(kept.clone());
        }
        definitions
    }

    /// Whether a route of `host` may reach `ingestor`.
    fn admits(&self, host: &str, ingestor: &DomainNodeRef) -> bool {
        match self.held.get(host) {
            Some(hold) if hold.parties.contains(&ingestor.domain) => {
                hold.serving.contains(ingestor)
            }
            Some(_) | None => !self.released.contains(ingestor),
        }
    }

    fn reached(&self, key: &HttpRouteKey) -> Vec<usize> {
        let definitions = self.definitions(key);
        let mut reached = Vec::new();
        for (id, lifetime) in &self.lifetimes {
            if lifetime.known
                && lifetime.keys.contains(key)
                && definitions.contains_key(&lifetime.ingestor.domain)
                && self.admits(&key.host, &lifetime.ingestor)
            {
                reached.push(*id);
            }
        }
        reached
    }

    fn found(&self, key: &HttpRouteKey) -> Option<Found> {
        let definitions = self.definitions(key);
        if definitions.is_empty() {
            return None;
        }
        let endpoint_type = if definitions
            .values()
            .any(|endpoint_type| *endpoint_type == EndpointType::Websockets)
        {
            EndpointType::Websockets
        } else {
            EndpointType::Http
        };
        Some(Found {
            endpoint_type,
            intakes: self.reached(key),
        })
    }

    /// What `lifetime` admits through now: its own intake, or else the one of the stand-in it
    /// handed over to.
    fn admits_through(&self, id: usize) -> Option<usize> {
        let lifetime = &self.lifetimes[&id];
        if lifetime.live {
            return Some(id);
        }
        lifetime
            .successor
            .filter(|successor| self.lifetimes[successor].live)
    }

    /// The hostnames whose next owners all have a source on them.
    fn ready(&self) -> BTreeSet<String> {
        let mut ready = BTreeSet::new();
        for (host, hold) in &self.held {
            let answered = hold.awaited.iter().all(|awaited| {
                self.lifetimes.values().any(|lifetime| {
                    lifetime.known
                        && !lifetime.stands_in
                        && &lifetime.ingestor == awaited
                        && lifetime.keys.iter().any(|key| &key.host == host)
                })
            });
            if answered {
                ready.insert(host.clone());
            }
        }
        ready
    }

    fn end_each(&mut self, ending: impl Fn(&ReferenceLifetime) -> bool) {
        for lifetime in self.lifetimes.values_mut() {
            if lifetime.known && ending(lifetime) {
                lifetime.live = false;
                lifetime.known = false;
            }
        }
    }
}

/// The production table beside its reference.
#[derive(Default)]
struct TableCheck {
    table: EndpointIntakeRoutes<usize>,
    reference: Reference,
    /// Routes that requests and connections still hold, with the lifetimes each lists.
    retained: VecDeque<Retained>,
}

struct Retained {
    route: Arc<EndpointIntakeRoute<usize>>,
    lifetimes: Vec<usize>,
}

impl TableCheck {
    fn apply(&mut self, step: usize, change: &TableChange) {
        match change {
            TableChange::Install(revision) => self.install(revision),
            TableChange::Bind { ingestor, routes } => {
                self.bind(step, self::ingestor(*ingestor), chosen_keys(*routes));
            }
            TableChange::Unbind { lifetime } => {
                if let Some(id) = self.selected(*lifetime) {
                    let lifetime = &mut self.reference.lifetimes.get_mut(&id).assured(
                        "the identifier was just selected among the lifetimes the reference holds",
                    );
                    self.table.unbind(&lifetime.handle);
                    lifetime.live = false;
                    lifetime.known = false;
                }
            }
            TableChange::HandOver { lifetime } => {
                if let Some(id) = self.selected(*lifetime) {
                    self.hand_over(step, id);
                }
            }
            TableChange::EndStandIns { ingestor } => {
                let ingestor = self::ingestor(*ingestor);
                self.table.end_stand_ins(&ingestor);
                self.reference
                    .end_each(|lifetime| lifetime.stands_in && lifetime.ingestor == ingestor);
            }
            TableChange::EndSources { domain } => {
                let domain = self::domain(*domain);
                self.table.end_sources(&domain);
                self.reference
                    .end_each(|lifetime| !lifetime.stands_in && lifetime.ingestor.domain == domain);
            }
            TableChange::EndDomain { domain } => {
                let domain = self::domain(*domain);
                self.table.end_domain(&domain);
                self.reference
                    .end_each(|lifetime| lifetime.ingestor.domain == domain);
            }
            TableChange::WithdrawDomain { domain } => {
                let domain = self::domain(*domain);
                self.table.withdraw_domain(&domain);
                self.reference
                    .end_each(|lifetime| lifetime.ingestor.domain == domain);
                self.reference.domains.remove(&domain);
                for hold in self.reference.held.values_mut() {
                    for kept in hold.kept.values_mut() {
                        kept.remove(&domain);
                    }
                }
            }
            TableChange::Switch => self.switch(),
            TableChange::Clear => {
                self.table.clear();
                self.reference.end_each(|_| true);
                self.reference = Reference {
                    lifetimes: std::mem::take(&mut self.reference.lifetimes),
                    ..Reference::default()
                };
            }
        }
    }

    /// One of the lifetimes created so far.
    fn selected(&self, choice: u8) -> Option<usize> {
        let lifetimes = self.reference.lifetimes.len();
        if lifetimes == 0 {
            return None;
        }
        self.reference
            .lifetimes
            .keys()
            .nth(usize::from(choice) % lifetimes)
            .copied()
    }

    fn install(&mut self, generated: &GeneratedRevision) {
        let mut domains = BTreeMap::new();
        for (index, routes) in (0..).zip(&generated.domains) {
            let (published, endpoints) = match routes {
                GeneratedRoutes::Absent => continue,
                GeneratedRoutes::Published(endpoints) => (true, endpoints),
                GeneratedRoutes::Withheld(endpoints) => (false, endpoints),
            };
            let websockets = chosen_keys(endpoints.websockets);
            let mut declared = HashMap::new();
            for key in chosen_keys(endpoints.declared) {
                let endpoint_type = if websockets.contains(&key) {
                    EndpointType::Websockets
                } else {
                    EndpointType::Http
                };
                declared.insert(key, endpoint_type);
            }
            domains.insert(
                domain(index),
                ReferenceDomain {
                    published,
                    endpoints: declared,
                },
            );
        }
        let mut held = BTreeMap::new();
        for (index, hold) in (0..).zip(&generated.holds) {
            let Some(hold) = hold else {
                continue;
            };
            let mut parties = BTreeSet::new();
            for index in 0..DOMAINS {
                if chosen(hold.parties, index) {
                    parties.insert(domain(index));
                }
            }
            held.insert(
                host(index),
                HeldHostname {
                    parties,
                    serving: chosen_ingestors(hold.serving),
                    awaited: chosen_ingestors(hold.awaited),
                },
            );
        }
        let released = chosen_ingestors(generated.released);
        let mut revision = RevisionRoutes {
            domains: BTreeMap::new(),
            held: held.clone(),
            released: released.clone(),
        };
        for (domain, declared) in &domains {
            revision
                .domains
                .insert(domain.clone(), declared.as_routes());
        }
        self.table.install_revision(&revision);

        // What each party answers on a hostname that waits is what it answered before, route by
        // route and source by source.
        let mut answered = HashMap::new();
        for (host, hostname) in &held {
            for key in every_key() {
                if &key.host == host {
                    answered.insert(key.clone(), self.answered_by(&key, &hostname.parties));
                }
            }
        }
        let mut holds = BTreeMap::new();
        for (host, hostname) in &held {
            let mut serving = hostname.serving.clone();
            let mut kept = HashMap::new();
            for key in every_key() {
                if &key.host != host {
                    continue;
                }
                for id in self.reference.reached(&key) {
                    serving.insert(self.reference.lifetimes[&id].ingestor.clone());
                }
                let mut definitions = self.reference.definitions(&key);
                definitions.retain(|domain, _| hostname.parties.contains(domain));
                kept.insert(key, definitions);
            }
            holds.insert(
                host.clone(),
                ReferenceHold {
                    parties: hostname.parties.clone(),
                    serving,
                    awaited: hostname.awaited.clone(),
                    kept,
                },
            );
        }
        self.reference.installed = true;
        self.reference.domains = domains;
        self.reference.released = released;
        self.reference.held = holds;
        // A stand-in ends once its domain declares none of its routes, shown or not.
        let mut ending = BTreeSet::new();
        for (id, lifetime) in &self.reference.lifetimes {
            if !lifetime.known || !lifetime.stands_in {
                continue;
            }
            let domain = &lifetime.ingestor.domain;
            let declared = lifetime.keys.iter().any(|key| {
                self.reference.definitions(key).contains_key(domain)
                    || self
                        .reference
                        .domains
                        .get(domain)
                        .is_some_and(|declared| declared.endpoints.contains_key(key))
            });
            if !declared {
                ending.insert(*id);
            }
        }
        for id in ending {
            if let Some(lifetime) = self.reference.lifetimes.get_mut(&id) {
                lifetime.live = false;
                lifetime.known = false;
            }
        }
        for (key, before) in answered {
            let parties = &held[&key.host].parties;
            assert_eq!(
                self.answered_by(&key, parties),
                before,
                "the previous owners go on answering {key:?} as they did"
            );
        }
    }

    /// What `parties` answer on `key` in the reference.
    fn answered_by(&self, key: &HttpRouteKey, parties: &BTreeSet<DomainName>) -> Answered {
        let mut definitions = self.reference.definitions(key);
        definitions.retain(|domain, _| parties.contains(domain));
        let mut lifetimes = self.reference.reached(key);
        lifetimes.retain(|id| parties.contains(&self.reference.lifetimes[id].ingestor.domain));
        Answered {
            definitions,
            lifetimes,
        }
    }

    fn bind(&mut self, step: usize, ingestor: DomainNodeRef, keys: Vec<HttpRouteKey>) {
        let handle = self.table.bind(ingestor.clone(), step, &keys);
        // The source replaces every stand-in of its ingestor without ending it.
        for lifetime in self.reference.lifetimes.values_mut() {
            if lifetime.stands_in && lifetime.ingestor == ingestor {
                lifetime.known = false;
            }
        }
        self.reference.lifetimes.insert(
            step,
            ReferenceLifetime {
                ingestor,
                keys,
                handle,
                live: true,
                known: true,
                stands_in: false,
                successor: None,
            },
        );
    }

    /// A running source stops while its ingestor's quiesce is engaged.
    fn hand_over(&mut self, step: usize, id: usize) {
        let source = &self.reference.lifetimes[&id];
        if !source.known || source.stands_in {
            return;
        }
        let handle = self.table.hand_over(&source.handle, step);
        let ingestor = source.ingestor.clone();
        let mut keys = source.keys.clone();
        // Another source of the ingestor keeps the routes it reads to itself.
        keys.retain(|key| {
            !self.reference.lifetimes.iter().any(|(other, lifetime)| {
                *other != id
                    && lifetime.known
                    && !lifetime.stands_in
                    && lifetime.ingestor == ingestor
                    && lifetime.keys.contains(key)
            })
        });
        let source = self
            .reference
            .lifetimes
            .get_mut(&id)
            .assured("the source was just read");
        source.live = false;
        source.known = false;
        source.successor = Some(step);
        self.reference.lifetimes.insert(
            step,
            ReferenceLifetime {
                ingestor,
                known: !keys.is_empty(),
                keys,
                handle,
                live: true,
                stands_in: true,
                successor: None,
            },
        );
    }

    fn switch(&mut self) {
        let mut waiting = Vec::new();
        for key in every_key() {
            waiting.push((key.clone(), self.table.resolve(&key.host, &key.path)));
        }
        let ready = self.reference.ready();
        assert_eq!(self.table.switch(), ready);
        for host in &ready {
            self.reference.held.remove(host);
        }
        // Every hostname that did not switch keeps the very routes it had.
        for (key, before) in waiting {
            if ready.contains(&key.host) {
                continue;
            }
            let after = self.table.resolve(&key.host, &key.path);
            match (before.into_route(), after.into_route()) {
                (Some(before), Some(after)) => assert!(Arc::ptr_eq(&before, &after)),
                (None, None) => {}
                (before, after) => panic!(
                    "the switch of another hostname changed {key:?}: {} then {}",
                    before.is_some(),
                    after.is_some()
                ),
            }
        }
    }

    /// Everything a request, a held route and the installation can observe agrees with the
    /// reference.
    fn check(&mut self) {
        for (id, lifetime) in &self.reference.lifetimes {
            assert_eq!(
                lifetime.handle.intake().as_deref().copied(),
                self.reference.admits_through(*id)
            );
        }
        let mut serving = BTreeMap::<String, BTreeSet<DomainNodeRef>>::new();
        for key in every_key() {
            let expected = self.reference.found(&key);
            let route = match self.table.resolve(&key.host, &key.path) {
                EndpointResolution::Routed(route) => route,
                EndpointResolution::Unrouted => {
                    assert!(self.reference.installed);
                    assert_eq!(expected, None, "{key:?}");
                    continue;
                }
                EndpointResolution::Uninstalled => {
                    assert!(!self.reference.installed);
                    assert_eq!(expected, None, "{key:?}");
                    continue;
                }
            };
            let mut listed = Vec::new();
            for binding in route.bindings() {
                listed.push(
                    *binding
                        .intake()
                        .as_deref()
                        .assured("a published route lists only lifetimes that still admit"),
                );
            }
            assert_eq!(
                Some(Found {
                    endpoint_type: route.endpoint_type(),
                    intakes: listed.clone(),
                }),
                expected,
                "{key:?}"
            );
            for id in &listed {
                let lifetime = &self.reference.lifetimes[id];
                if !lifetime.stands_in {
                    serving
                        .entry(key.host.clone())
                        .or_default()
                        .insert(lifetime.ingestor.clone());
                }
            }
            let held_already = self
                .retained
                .iter()
                .any(|retained| Arc::ptr_eq(&retained.route, &route));
            if !held_already {
                if self.retained.len() == RETAINED_ROUTES {
                    self.retained.pop_front();
                }
                self.retained.push_back(Retained {
                    route,
                    lifetimes: listed,
                });
            }
        }
        assert_eq!(self.table.serving_ingestors(), serving);
        assert_eq!(
            self.table.held_hosts(),
            self.reference.held.keys().cloned().collect()
        );
        let mut awaited = BTreeSet::new();
        for hold in self.reference.held.values() {
            awaited.extend(hold.awaited.iter().cloned());
        }
        assert_eq!(self.table.awaited_ingestors(), awaited);
        for retained in &self.retained {
            // A route that a request still holds admits through each lifetime it lists as that
            // lifetime does now, never through another owner's.
            let mut admitted = Vec::new();
            for binding in retained.route.bindings() {
                admitted.push(binding.intake().as_deref().copied());
            }
            let mut expected = Vec::new();
            for id in &retained.lifetimes {
                expected.push(self.reference.admits_through(*id));
            }
            assert_eq!(admitted, expected);
        }
    }
}

/// Any sequence of whole revisions, switches, source starts and source ends leaves each route with
/// exactly the endpoints and intakes the reference derives: the revision's, or on a held hostname
/// what its previous owners answered. A held hostname switches only once every next owner has a
/// source on it, and nothing changes on the others when it does.
#[test]
fn bolero_revisions_and_switches_publish_whole_route_sets_and_exact_intake_lifetimes() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .with_type::<Vec<TableChange>>()
        .for_each(|changes| {
            let mut check = TableCheck::default();
            check.check();
            for (step, change) in changes.iter().enumerate() {
                check.apply(step, change);
                check.check();
            }
        });
}
