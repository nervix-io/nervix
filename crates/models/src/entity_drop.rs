//! What dropping an entity discarded: the work a node released as done when it destroyed an entity
//! a change removed.
//!
//! Layer: vocabulary.
//! - **Owns.** The kinds of work a dropped entity can hold when it is destroyed, one node's count of
//!   one kind for one entity, the report of what a change's nodes discarded for every entity it
//!   dropped, and the words a statement's answer names each kind with.
//! - **Depends on.** Model kinds and names, node references and names, and serialization.
//! - **Must not know.** How a node tears an entity down, how its report travels, or how an answer
//!   is assembled.

use std::collections::{BTreeMap, BTreeSet};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::IntoStaticStr;

use crate::{ClusterNodeName, ModelKind, ModelName, NodeRef};

/// What a dropped entity held when its node destroyed it, by kind. The entity's share of every
/// message of each kind is released as done: a source whose message the other consumers delivered
/// hears it acknowledged.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    IntoStaticStr,
)]
#[rkyv(derive(PartialEq, Eq, PartialOrd, Ord))]
#[strum(serialize_all = "snake_case")]
pub enum DiscardedWorkKind {
    /// Records an emitter had not delivered: buffered, waiting for a retry, staged for a commit,
    /// or carried by an attempt the drop cut off.
    UndeliveredRecords,
    /// Rows a reorderer held until their release time.
    HeldRows,
    /// Rows resting in a window, whose acknowledgements waited for the window to fill.
    WindowRows,
    /// Records a correlator held until their partner arrived.
    WaitingRecords,
    /// Messages a `REQUIRED WAIT` retained until their materialized state was present.
    WaitingMessages,
    /// Payloads an ingestor retained without admitting them: its pause buffer and the message an
    /// entry point held at the limit of branches.
    RetainedPayloads,
    /// Messages a relay held for its consumers.
    RelayMessages,
    /// Messages a node had taken in and not passed on: collected input, input in hand and output
    /// waiting in a route's buffer.
    UnprocessedMessages,
}

impl DiscardedWorkKind {
    pub fn as_str(self) -> &'static str {
        self.into()
    }

    /// The kind as a statement's answer names it.
    pub fn describe(self) -> &'static str {
        match self {
            Self::UndeliveredRecords => "undelivered records",
            Self::HeldRows => "held rows",
            Self::WindowRows => "rows resting in a window",
            Self::WaitingRecords => "waiting records",
            Self::WaitingMessages => "waiting messages",
            Self::RetainedPayloads => "retained payloads",
            Self::RelayMessages => "messages the relay held",
            Self::UnprocessedMessages => "unprocessed messages",
        }
    }
}

/// One dropped entity's discarded work of one kind on one node.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct DiscardedWork {
    pub entity_kind: ModelKind,
    pub entity: ModelName,
    pub kind: DiscardedWorkKind,
    /// Records, rows, messages or payloads, as the kind counts them.
    pub items: u64,
}

/// What the nodes discarded for the entities one change dropped, as the change's answer reports
/// it: every dropped entity that runs on nodes, whatever was discarded for it, and the nodes whose
/// discards are not known.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct DropReport {
    /// Each dropped entity with the work discarded for it, by kind, summed over the nodes that
    /// reported. A kind nothing was discarded of is absent.
    #[rkyv(with = rkyv::with::AsVec)]
    pub entities: BTreeMap<NodeRef, BTreeMap<DiscardedWorkKind, u64>>,
    /// The nodes that did not report: they left, did not answer in time, or restarted after
    /// applying the change.
    pub unreported: BTreeSet<ClusterNodeName>,
}

impl DropReport {
    /// The report of a change that dropped `dropped`, before any node reported.
    pub fn of(dropped: impl IntoIterator<Item = NodeRef>) -> Self {
        Self {
            entities: dropped
                .into_iter()
                .map(|entity| (entity, BTreeMap::new()))
                .collect(),
            unreported: BTreeSet::new(),
        }
    }

    /// Adds work one node discarded. Work of an entity this change did not drop belongs to another
    /// change's report.
    pub fn add(&mut self, work: DiscardedWork) {
        let entity = NodeRef::new(work.entity_kind, work.entity);
        let Some(discarded) = self.entities.get_mut(&entity) else {
            return;
        };
        add_items(discarded, work.kind, work.items);
    }

    /// Adds everything `other` reports: its entities with what was discarded for them, and the
    /// nodes that did not report them.
    pub fn merge(&mut self, other: &Self) {
        for (entity, discarded) in &other.entities {
            let merged = self.entities.entry(entity.clone()).or_default();
            for (kind, items) in discarded {
                add_items(merged, *kind, *items);
            }
        }
        self.unreported.extend(other.unreported.iter().cloned());
    }
}

/// Counts `items` more of `kind`.
pub(crate) fn add_items<Kind: Ord>(counts: &mut BTreeMap<Kind, u64>, kind: Kind, items: u64) {
    let total = counts.entry(kind).or_default();
    *total = nervix_primitives::expect_lint!(
        nervix::clamped_arithmetic,
        "an operator reads the sum of the counts a report collects, and a sum past u64::MAX reads \
         as the most the answer can say",
        total.saturating_add(items)
    );
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use meticulous::ResultExt as _;

    use super::{DiscardedWork, DiscardedWorkKind, DropReport};
    use crate::{ClusterNodeName, ModelKind, ModelName, NodeRef};

    const KINDS: [DiscardedWorkKind; 8] = [
        DiscardedWorkKind::UndeliveredRecords,
        DiscardedWorkKind::HeldRows,
        DiscardedWorkKind::WindowRows,
        DiscardedWorkKind::WaitingRecords,
        DiscardedWorkKind::WaitingMessages,
        DiscardedWorkKind::RetainedPayloads,
        DiscardedWorkKind::RelayMessages,
        DiscardedWorkKind::UnprocessedMessages,
    ];

    #[test]
    fn every_kind_has_its_own_name_and_answer_text() {
        let names = KINDS
            .iter()
            .map(|kind| kind.as_str())
            .collect::<BTreeSet<_>>();
        let texts = KINDS
            .iter()
            .map(|kind| kind.describe())
            .collect::<BTreeSet<_>>();
        assert_eq!(names.len(), KINDS.len());
        assert_eq!(texts.len(), KINDS.len());
        assert_eq!(
            DiscardedWorkKind::UndeliveredRecords.as_str(),
            "undelivered_records"
        );
        assert_eq!(
            DiscardedWorkKind::WindowRows.describe(),
            "rows resting in a window"
        );
    }

    fn named(name: &str) -> ModelName {
        ModelName::parse(name).assured("the test entity name is valid")
    }

    fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).assured("the test node name is valid")
    }

    fn discarded(entity: &str, kind: DiscardedWorkKind, items: u64) -> DiscardedWork {
        DiscardedWork {
            entity_kind: ModelKind::Emitter,
            entity: named(entity),
            kind,
            items,
        }
    }

    #[test]
    fn a_report_lists_every_dropped_entity_and_sums_each_kind_over_the_nodes() {
        let published = NodeRef::new(ModelKind::Emitter, named("published"));
        let archived = NodeRef::new(ModelKind::Emitter, named("archived"));
        let mut report = DropReport::of([published.clone(), archived.clone(), published.clone()]);
        report.add(discarded(
            "published",
            DiscardedWorkKind::UndeliveredRecords,
            2,
        ));
        report.add(discarded(
            "published",
            DiscardedWorkKind::UndeliveredRecords,
            3,
        ));
        report.add(discarded("published", DiscardedWorkKind::RelayMessages, 1));
        // Another change of the domain dropped this one, so its work is not this report's.
        report.add(discarded("other", DiscardedWorkKind::HeldRows, 7));
        report.add(discarded("archived", DiscardedWorkKind::HeldRows, u64::MAX));
        report.add(discarded("archived", DiscardedWorkKind::HeldRows, 1));
        report.unreported.insert(node("node-3"));

        assert_eq!(
            report,
            DropReport {
                entities: BTreeMap::from([
                    (
                        published,
                        BTreeMap::from([
                            (DiscardedWorkKind::UndeliveredRecords, 5),
                            (DiscardedWorkKind::RelayMessages, 1),
                        ]),
                    ),
                    (
                        archived,
                        BTreeMap::from([(DiscardedWorkKind::HeldRows, u64::MAX)]),
                    ),
                ]),
                unreported: BTreeSet::from([node("node-3")]),
            }
        );
    }

    #[test]
    fn merged_reports_list_every_entity_kind_and_unreported_node_of_both() {
        let published = NodeRef::new(ModelKind::Emitter, named("published"));
        let archived = NodeRef::new(ModelKind::Emitter, named("archived"));
        let mut first = DropReport::of([published.clone()]);
        first.add(discarded("published", DiscardedWorkKind::HeldRows, 2));
        first.unreported.insert(node("node-2"));
        let mut second = DropReport::of([published.clone(), archived.clone()]);
        second.add(discarded("published", DiscardedWorkKind::HeldRows, 3));
        second.add(discarded("archived", DiscardedWorkKind::RelayMessages, 1));
        second.unreported.insert(node("node-3"));

        first.merge(&second);

        assert_eq!(
            first,
            DropReport {
                entities: BTreeMap::from([
                    (
                        published,
                        BTreeMap::from([(DiscardedWorkKind::HeldRows, 5)]),
                    ),
                    (
                        archived,
                        BTreeMap::from([(DiscardedWorkKind::RelayMessages, 1)]),
                    ),
                ]),
                unreported: BTreeSet::from([node("node-2"), node("node-3")]),
            }
        );
    }
}
