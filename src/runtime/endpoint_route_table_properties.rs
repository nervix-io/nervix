//! Whole revisions, switches and intake lifetimes over the production endpoint table.
//!
//! Layer: test harness.
//! - **Owns.** The reference that derives from scratch, after every generated change, what a request
//!   finds on each route, and what a hostname must keep while it waits for its next owners or for a
//!   domain that does not run the revision.
//! - **Depends on.** The production endpoint table and typed domain identities.
//! - **Must not know.** HTTP transport, decoding, how a plan chooses the hostnames it holds, or why
//!   a pass failed.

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
    /// What stays as it is because the pass over the domains failed, if it did.
    unfinished: Option<GeneratedUnfinished>,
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

/// What a pass that failed leaves as it is. Each set is one bit for each domain.
#[derive(Debug, bolero::TypeGenerator)]
struct GeneratedUnfinished {
    behind: u8,
    /// For each hostname, the domains it passes between, if it does.
    passing: [Option<u8>; 2],
}

impl GeneratedUnfinished {
    fn as_pass(&self) -> UnfinishedPass {
        let mut passing = BTreeMap::new();
        for (index, parties) in (0..).zip(&self.passing) {
            if let Some(parties) = parties {
                passing.insert(host(index), chosen_domains(*parties));
            }
        }
        UnfinishedPass {
            behind: chosen_domains(self.behind),
            passing,
        }
    }
}

fn chosen(bits: u8, index: u8) -> bool {
    bits & (1 << index) != 0
}

fn domain(index: u8) -> DomainName {
    DomainName::parse(&format!("domain_{}", index % DOMAINS))
        .assured("the property uses valid domain names")
}

fn chosen_domains(bits: u8) -> BTreeSet<DomainName> {
    let mut domains = BTreeSet::new();
    for index in 0..DOMAINS {
        if chosen(bits, index) {
            domains.insert(domain(index));
        }
    }
    domains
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

/// What a hostname that did not pass on yet waits for.
enum ReferenceHold {
    /// A source of each of these ingestors.
    NextOwners(BTreeSet<DomainNodeRef>),
    /// A pass that brings every domain to the revision.
    Pass,
}

/// The routes of one hostname that the installed revision left as they were.
struct ReferenceStay {
    /// The domains whose routes stay.
    domains: BTreeSet<DomainName>,
    /// What these domains had on each route of the hostname.
    definitions: HashMap<HttpRouteKey, Definitions>,
    /// Every ingestor that the routes of these domains do not reach.
    barred: BTreeSet<DomainNodeRef>,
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
    /// What stayed on each hostname.
    stays: BTreeMap<String, ReferenceStay>,
    /// Every lifetime ever created, by the value its intake holds.
    lifetimes: BTreeMap<usize, ReferenceLifetime>,
}

impl Reference {
    fn definitions(&self, key: &HttpRouteKey) -> Definitions {
        let stay = self.stays.get(&key.host);
        let mut definitions = Definitions::new();
        for (domain, declared) in &self.domains {
            if !declared.published || stay.is_some_and(|stay| stay.domains.contains(domain)) {
                continue;
            }
            if let Some(endpoint_type) = declared.endpoints.get(key) {
                definitions.insert(domain.clone(), *endpoint_type);
            }
        }
        if let Some(stayed) = stay.and_then(|stay| stay.definitions.get(key)) {
            definitions.extend(stayed.clone());
        }
        definitions
    }

    /// Whether a route of `host` may reach `ingestor`.
    fn admits(&self, host: &str, ingestor: &DomainNodeRef) -> bool {
        match self.stays.get(host) {
            Some(stay) if stay.domains.contains(&ingestor.domain) => {
                !stay.barred.contains(ingestor)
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

    /// The domains with a route on each hostname that has one.
    fn publishing(&self) -> BTreeMap<String, BTreeSet<DomainName>> {
        let mut publishing = BTreeMap::<String, BTreeSet<DomainName>>::new();
        for key in every_key() {
            for domain in self.definitions(&key).into_keys() {
                publishing
                    .entry(key.host.clone())
                    .or_default()
                    .insert(domain);
            }
        }
        publishing
    }

    /// The hostnames whose next owners all have a source on them.
    fn ready(&self) -> BTreeSet<String> {
        let mut ready = BTreeSet::new();
        for (host, hold) in &self.held {
            let ReferenceHold::NextOwners(next_owners) = hold else {
                continue;
            };
            let answered = next_owners.iter().all(|awaited| {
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
                for stay in self.reference.stays.values_mut() {
                    for stayed in stay.definitions.values_mut() {
                        stayed.remove(&domain);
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
            held.insert(
                host(index),
                HeldHostname {
                    parties: chosen_domains(hold.parties),
                    serving: chosen_ingestors(hold.serving),
                    awaited: chosen_ingestors(hold.awaited),
                },
            );
        }
        let released = chosen_ingestors(generated.released);
        let unfinished = generated
            .unfinished
            .as_ref()
            .map(GeneratedUnfinished::as_pass);
        let mut revision = RevisionRoutes {
            domains: BTreeMap::new(),
            held: held.clone(),
            released: released.clone(),
            unfinished: unfinished.clone(),
        };
        for (domain, declared) in &domains {
            revision
                .domains
                .insert(domain.clone(), declared.as_routes());
        }
        self.table.install_revision(&revision);

        let mut behind = BTreeSet::new();
        let mut holds = BTreeMap::new();
        if let Some(unfinished) = &unfinished {
            behind.extend(unfinished.behind.iter().cloned());
            for host in unfinished.passing.keys().chain(held.keys()) {
                holds.insert(host.clone(), ReferenceHold::Pass);
            }
        } else {
            for (host, hostname) in &held {
                holds.insert(
                    host.clone(),
                    ReferenceHold::NextOwners(hostname.awaited.clone()),
                );
            }
        }
        let mut stays = BTreeMap::new();
        for index in 0..HOSTS {
            let host = host(index);
            let mut staying = behind.clone();
            if let Some(unfinished) = &unfinished
                && let Some(parties) = unfinished.passing.get(&host)
            {
                staying.extend(parties.iter().cloned());
            }
            let hostname = held.get(&host);
            if let Some(hostname) = hostname {
                staying.extend(hostname.parties.iter().cloned());
            }
            stays.insert(host.clone(), self.stay(&host, staying, hostname));
        }
        // What each domain whose routes stay on a hostname answers there is what it answered
        // before, route by route and source by source.
        let mut answered = HashMap::new();
        for key in every_key() {
            let staying = &stays[&key.host].domains;
            answered.insert(key.clone(), self.answered_by(&key, staying));
        }
        // A pass that failed leaves open whether a missing route is one its revision brings.
        if unfinished.is_none() {
            self.reference.installed = true;
        }
        self.reference.domains = domains;
        self.reference.released = released;
        self.reference.held = holds;
        self.reference.stays = stays;
        // A stand-in ends once its domain runs the revision and declares none of its routes, shown
        // or not.
        let mut ending = BTreeSet::new();
        for (id, lifetime) in &self.reference.lifetimes {
            if !lifetime.known || !lifetime.stands_in {
                continue;
            }
            let domain = &lifetime.ingestor.domain;
            if behind.contains(domain) {
                continue;
            }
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
            let staying = &self.reference.stays[&key.host].domains;
            assert_eq!(
                self.answered_by(&key, staying),
                before,
                "the domains whose routes stay go on answering {key:?} as they did"
            );
        }
    }

    /// What stays of `host` for the domains `staying`, before a revision that plans `hostname`
    /// there, if it holds it.
    fn stay(
        &self,
        host: &str,
        staying: BTreeSet<DomainName>,
        hostname: Option<&HeldHostname>,
    ) -> ReferenceStay {
        let mut definitions = HashMap::new();
        let mut answering = BTreeSet::new();
        for key in every_key() {
            if key.host != host {
                continue;
            }
            for id in self.reference.reached(&key) {
                answering.insert(self.reference.lifetimes[&id].ingestor.clone());
            }
            let mut stayed = self.reference.definitions(&key);
            stayed.retain(|domain, _| staying.contains(domain));
            definitions.insert(key, stayed);
        }
        // An ingestor that answered nothing there before is barred where the revision brings it to
        // the hostname, and so is every one that the routes did not reach.
        let mut barred = BTreeSet::new();
        for index in 0..INGESTORS {
            let ingestor = ingestor(index);
            let arrives = match hostname {
                Some(hostname) => {
                    hostname.awaited.contains(&ingestor)
                        && !hostname.serving.contains(&ingestor)
                        && !answering.contains(&ingestor)
                }
                None => false,
            };
            if arrives || !self.reference.admits(host, &ingestor) {
                barred.insert(ingestor);
            }
        }
        ReferenceStay {
            domains: staying,
            definitions,
            barred,
        }
    }

    /// What `domains` answer on `key` in the reference.
    fn answered_by(&self, key: &HttpRouteKey, domains: &BTreeSet<DomainName>) -> Answered {
        let mut definitions = self.reference.definitions(key);
        definitions.retain(|domain, _| domains.contains(domain));
        let mut lifetimes = self.reference.reached(key);
        lifetimes.retain(|id| domains.contains(&self.reference.lifetimes[id].ingestor.domain));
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
            self.reference.stays.remove(host);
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
        let publishing = self.reference.publishing();
        let mut held = BTreeSet::new();
        let mut awaited = BTreeSet::new();
        for (host, hold) in &self.reference.held {
            if publishing.contains_key(host) {
                held.insert(host.clone());
            }
            if let ReferenceHold::NextOwners(next_owners) = hold {
                awaited.extend(next_owners.iter().cloned());
            }
        }
        assert_eq!(self.table.held_hosts(), held);
        assert_eq!(self.table.awaited_ingestors(), awaited);
        assert_eq!(self.table.publishing_domains(), publishing);
        for index in 0..DOMAINS {
            let domain = domain(index);
            let mut released = self.reference.released.clone();
            released.retain(|ingestor| ingestor.domain == domain);
            assert_eq!(self.table.released_ingestors(&domain), released);
        }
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

/// Any sequence of whole revisions, passes that failed, switches, source starts and source ends
/// leaves each route with exactly the endpoints and intakes the reference derives: the revision's,
/// or what was there before, on a held hostname for the domains that pass it on and after a failed
/// pass for each domain that does not run the revision. A held hostname switches only once every
/// next owner has a source on it, never after a failed pass, and nothing changes on the others when
/// it does.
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
