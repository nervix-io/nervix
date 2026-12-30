//! Memory warnings compared with the view every binding reads them through.
//!
//! Layer: test harness.
//! - **Owns.** Comparing what a command was warned about with its view, member by member.
//! - **Depends on.** The production view and the vocabulary's test generators.
//! - **Must not know.** Any host language, or how the warnings travel.

use meticulous::OptionExt as _;
use nervix_arbitrary::{Arbitrary, Domain};

use super::command_reports::{completed, model_kind, model_name};
use crate::{
    MemoryRoom, MemoryRoomBound, MemoryWarnings, NodeShortfall, Outcome, PlanBasis, PlannedMemory,
    ServerShortfall,
};

pub(super) fn basis(basis: PlanBasis) -> nervix_models::PlanBasis {
    match basis {
        PlanBasis::Request => nervix_models::PlanBasis::Request,
        PlanBasis::Maximum => nervix_models::PlanBasis::Maximum,
    }
}

pub(super) fn planned(shown: PlannedMemory) -> nervix_models::PlannedMemory {
    if shown.at_least() {
        nervix_models::PlannedMemory::AtLeast(shown.bytes())
    } else {
        nervix_models::PlannedMemory::Exactly(shown.bytes())
    }
}

pub(super) fn node(kind: &str, name: &str) -> nervix_models::NodeRef {
    nervix_models::NodeRef::new(model_kind(kind), model_name(name))
}

pub(super) fn assert_room(shown: &MemoryRoom, room: &nervix_models::MemoryRoom) {
    assert_eq!(shown.bytes(), room.bytes);
    assert_eq!(shown.is_complete(), room.is_complete());
    match &room.bound {
        nervix_models::MemoryRoomBound::Data => {
            assert_eq!(shown.bound(), MemoryRoomBound::Data);
            assert_eq!(shown.control_group(), None);
        }
        nervix_models::MemoryRoomBound::AvailableRam => {
            assert_eq!(shown.bound(), MemoryRoomBound::AvailableRam);
            assert_eq!(shown.control_group(), None);
        }
        nervix_models::MemoryRoomBound::ControlGroup(group) => {
            assert_eq!(shown.bound(), MemoryRoomBound::ControlGroup);
            assert_eq!(shown.control_group(), Some(group.path.as_str()));
        }
    }
}

fn assert_node(shown: &NodeShortfall, shortfall: &nervix_models::NodeShortfall) {
    let nervix_models::NodeShortfall {
        node: added,
        units,
        planned: figure,
        basis: stands_on,
        elsewhere,
    } = shortfall;
    assert_eq!(&node(shown.entity_kind(), shown.entity()), added);
    assert_eq!(shown.units(), units.get());
    assert_eq!(planned(shown.planned()), *figure);
    assert_eq!(basis(shown.basis()), *stands_on);
    assert_eq!(
        shown.elsewhere(),
        elsewhere
            .as_ref()
            .map(nervix_models::ClusterNodeName::as_str)
    );
}

fn assert_shortfall(shown: &ServerShortfall, shortfall: &nervix_models::ServerShortfall) {
    let nervix_models::ServerShortfall {
        server,
        room,
        nodes,
    } = shortfall;
    assert_eq!(shown.server(), server.as_str());
    assert_room(shown.room(), room);
    assert_eq!(planned(shown.planned()), shortfall.planned());
    // A server with the room is short by nothing.
    let short_by = shortfall
        .short_by()
        .unwrap_or(nervix_models::PlannedMemory::NOTHING);
    assert_eq!(planned(shown.short_by()), short_by);
    assert_eq!(shown.nodes().len(), nodes.len());
    for (shown, node) in shown.nodes().iter().zip(nodes) {
        assert_node(shown, node);
    }
}

fn assert_shows(shown: &MemoryWarnings, warnings: &nervix_models::MemoryWarnings) {
    let nervix_models::MemoryWarnings {
        shortfalls,
        awaiting,
        crowded,
    } = warnings;
    assert_eq!(shown.shortfalls().len(), shortfalls.len());
    for (shown, shortfall) in shown.shortfalls().iter().zip(shortfalls) {
        assert_shortfall(shown, shortfall);
    }
    assert_eq!(shown.awaiting().len(), awaiting.len());
    for (shown, awaiting) in shown.awaiting().iter().zip(awaiting) {
        assert_eq!(node(shown.entity_kind(), shown.entity()), awaiting.node);
        assert_eq!(planned(shown.planned()), awaiting.planned);
        assert_eq!(basis(shown.basis()), awaiting.basis);
    }
    assert_eq!(shown.crowded().len(), crowded.len());
    for (shown, crowded) in shown.crowded().iter().zip(crowded) {
        assert_eq!(shown.parametrizer(), crowded.parametrizer.as_str());
        assert_eq!(shown.partitions(), u32::from(crowded.partitions.get()));
        assert_eq!(shown.max_branches(), crowded.max_branches.get());
    }
}

#[test]
fn an_outcome_without_memory_warnings_shows_none() {
    assert!(Outcome::new(completed()).memory_warnings().is_none());
}

#[test]
fn bolero_memory_warning_views_show_every_warning() {
    bolero::check!()
        .with_type::<[u8; 1024]>()
        .for_each(|input| {
            let warnings = Arbitrary::new(input, Domain::Vocabulary).memory_warnings();
            let mut command = completed();
            command.memory_warnings = Some(Box::new(warnings.clone()));
            let outcome = Outcome::new(command);
            let shown = outcome
                .memory_warnings()
                .assured("the outcome carries its warnings");
            // A view stays whole once its outcome is gone.
            drop(outcome);
            assert_shows(&shown, &warnings);
        });
}
