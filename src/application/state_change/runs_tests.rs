use std::collections::BTreeSet;

use futures_util::poll;
use meticulous::OptionExt as _;
use nervix_interconnect::state_change::{
    ConfirmedBranchTables, ConfirmedPartitions, StateChangeScope, UnitTaskId,
};
use nervix_models::{BranchKeyPosition, Unit};

use super::*;
use crate::application::{
    state_change::target::tests::{Shop, keys_of_seen_txns},
    test_fixtures::node_named,
};

fn new_run(start: RunStart) -> NewRun {
    match start {
        RunStart::New(run) => run,
        RunStart::Known | RunStart::Overtaken | RunStart::TurnsOff => {
            panic!("the request must start a run")
        }
    }
}

/// The decision of a node that runs its units.
fn start(asked: &mut AskedRuns, sequence: u64) -> RunStart {
    asked.start(sequence, &CancellationToken::new())
}

fn finished() -> StateChangeRunEnd {
    StateChangeRunEnd {
        counts: StateChangeCounts::of_branch(1, 0),
        failed: FailedBranchChanges::default(),
        confirmed: None,
        ending: StateChangeRunEnding::Finished,
    }
}

#[test]
fn a_run_starts_once_however_often_its_request_arrives() {
    let mut asked = AskedRuns::default();
    let run = new_run(start(&mut asked, 4));

    assert!(matches!(start(&mut asked, 4), RunStart::Known));
    assert!(!run.stop.is_cancelled());

    // The run stays known once it ended, until its asker lets it go.
    run.end.send_replace(Some(finished()));
    assert!(matches!(start(&mut asked, 4), RunStart::Known));
    let end = asked.end_of(4).assured("the asker has not let the run go");
    assert_eq!(end.borrow().as_ref(), Some(&finished()));
}

#[test]
fn a_run_its_asker_let_go_of_stops_and_never_starts_again() {
    let mut asked = AskedRuns::default();
    let run = new_run(start(&mut asked, 4));
    let other = new_run(start(&mut asked, 9));

    asked.release(4);

    assert!(run.stop.is_cancelled());
    assert!(asked.end_of(4).is_none());
    assert!(matches!(start(&mut asked, 4), RunStart::Overtaken));
    // A run the process asked for later is another run.
    assert!(!other.stop.is_cancelled());
    assert!(asked.end_of(9).is_some());
    assert!(matches!(start(&mut asked, 9), RunStart::Known));
}

#[test]
fn a_request_that_arrives_after_its_run_was_stopped_starts_nothing() {
    let mut asked = AskedRuns::default();

    asked.stop(7);

    assert!(asked.end_of(7).is_none());
    assert!(matches!(start(&mut asked, 7), RunStart::Overtaken));
    assert!(matches!(start(&mut asked, 6), RunStart::Overtaken));
    let later = new_run(start(&mut asked, 8));
    assert!(!later.stop.is_cancelled());
}

#[test]
fn a_stopped_run_is_kept_until_its_asker_has_its_end() {
    let mut asked = AskedRuns::default();
    let run = new_run(start(&mut asked, 2));

    asked.stop(2);

    assert!(run.stop.is_cancelled());
    assert!(asked.end_of(2).is_some());
    assert!(matches!(start(&mut asked, 2), RunStart::Known));
    // Stopping one run says nothing about an earlier one whose request is still on its way.
    let earlier = new_run(start(&mut asked, 1));
    assert!(!earlier.stop.is_cancelled());
}

#[test]
fn a_late_release_of_an_earlier_run_keeps_later_ones_barred() {
    let mut asked = AskedRuns::default();
    asked.release(12);
    asked.release(3);

    assert!(matches!(start(&mut asked, 11), RunStart::Overtaken));
    assert!(matches!(start(&mut asked, 12), RunStart::Overtaken));
    assert!(matches!(start(&mut asked, 13), RunStart::New(_)));
}

#[test]
fn an_asker_that_is_gone_stops_every_run_it_asked_for() {
    let mut asked = AskedRuns::default();
    let first = new_run(start(&mut asked, 1));
    let second = new_run(start(&mut asked, 2));

    asked.abandon();

    assert!(first.stop.is_cancelled());
    assert!(second.stop.is_cancelled());
}

/// No task of the unit runs in a stopped domain, so its run waits, and says where the change goes
/// on when its node turns off. It hands back the branch tables that an earlier run had confirmed.
#[nervix_primitives::test]
async fn a_run_without_a_unit_says_how_far_it_came_once_its_node_turns_off() {
    let shop = Shop::open().await;
    let runs = &shop.service.inner.state_change_runs;
    let change = shop.planned(keys_of_seen_txns()).await;
    let unit = Unit::partition(2);
    let after = Some(BranchKeyPosition::new(vec![7; 32]));
    let confirmed = Some(ConfirmedBranchTables {
        task: UnitTaskId::new([3; 16]),
        partitions: ConfirmedPartitions::Own,
    });
    let placed = StateChangeScope::Placed {
        after: after.clone(),
        through: None,
        visits: Vec::new(),
        confirmed,
    };
    let misplaced = StateChangeScope::Misplaced {
        after: after.clone(),
    };
    let ended = |confirmed, ending| StateChangeRunEnd {
        counts: StateChangeCounts::default(),
        failed: FailedBranchChanges::default(),
        confirmed,
        ending,
    };

    let stop = CancellationToken::new();
    {
        let stopped = shop
            .service
            .run_state_change(&change, unit, placed.clone(), &stop);
        tokio::pin!(stopped);
        assert!(poll!(stopped.as_mut()).is_pending());
        stop.cancel();
        assert_eq!(
            stopped.await,
            ended(confirmed, StateChangeRunEnding::Stopped)
        );
    }

    let wanted = CancellationToken::new();
    for (scope, confirmed) in [(placed, confirmed), (misplaced, None)] {
        let run = shop.service.run_state_change(&change, unit, scope, &wanted);
        tokio::pin!(run);
        if !runs.units_ended.is_cancelled() {
            assert!(poll!(run.as_mut()).is_pending());
            runs.units_ended.cancel();
        }
        // A run that is asked for this late begins nothing, and ends the same way.
        let turned_off = StateChangeRunEnding::NodeTurnsOff {
            after: after.clone(),
        };
        assert_eq!(run.await, ended(confirmed, turned_off));
    }

    shop.close().await;
}

/// A run that began before this node's units ended is told to its asker. One that began afterwards
/// might end after the last asker was waited for, so none begins.
#[test]
fn a_node_whose_units_ended_begins_no_run_and_keeps_the_ones_it_has() {
    let mut asked = AskedRuns::default();
    let units_ended = CancellationToken::new();
    let run = new_run(asked.start(4, &units_ended));

    units_ended.cancel();

    assert!(matches!(asked.start(4, &units_ended), RunStart::Known));
    assert!(matches!(asked.start(5, &units_ended), RunStart::TurnsOff));
    assert!(asked.end_of(5).is_none());
    assert!(!run.stop.is_cancelled());
    // The asker's word on a run counts before the node's.
    asked.release(4);
    assert!(matches!(asked.start(4, &units_ended), RunStart::Overtaken));
}

#[nervix_primitives::test]
async fn a_node_that_turns_off_waits_until_its_askers_let_go_of_every_run() {
    let shop = Shop::open().await;
    let runs = &shop.service.inner.state_change_runs;
    {
        let let_go = shop.service.asked_runs_let_go();
        tokio::pin!(let_go);
        assert!(
            poll!(let_go.as_mut()).is_ready(),
            "nobody asked for a run yet"
        );
    }

    let live = |peers: &[&str]| {
        let mut live = BTreeSet::from([shop.service.inner.consensus.local_node_id().clone()]);
        for peer in peers {
            live.insert(node_named(peer));
        }
        shop.service.inner.interconnect.replace_live_nodes(&live);
    };
    live(&["node-2", "node-3"]);
    let run = |node, sequence| CoordinationIdentity::new(node_named(node), 1, sequence);
    let mut started = Vec::new();
    for asked in [run("node-2", 4), run("node-2", 5), run("node-3", 4)] {
        let mut asker = runs.askers.entry(AskingProcess::of(&asked)).or_default();
        started.push(new_run(start(&mut asker, asked.sequence())));
    }
    {
        let let_go = shop.service.asked_runs_let_go();
        tokio::pin!(let_go);
        assert!(poll!(let_go.as_mut()).is_pending());

        // A run that ended is waited for until its asker has the end.
        for run in &started {
            run.end.send_replace(Some(finished()));
        }
        assert!(poll!(let_go.as_mut()).is_pending());
        let release = |run| StateChangeRunStepRequest {
            run,
            step: StateChangeRunStep::Release,
        };
        shop.service.step_asked_run(&release(run("node-2", 4)));
        shop.service.step_asked_run(&release(run("node-3", 4)));
        assert!(poll!(let_go.as_mut()).is_pending());

        // Nobody waits for an asker that is not live, and its runs are forgotten.
        live(&["node-3"]);
        let_go.await;
    }
    assert!(runs.end_of(&run("node-2", 5)).is_none());

    shop.close().await;
}
