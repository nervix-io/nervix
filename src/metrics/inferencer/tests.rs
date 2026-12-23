//! Layer: harness.
//! Owns: zero registration, branch accounting, warning cadence and exact series retirement evidence.
//! Depends on: the production inference metric owner.
//! Must not know: tensor execution, persistence or graph scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks inference metric lifetimes")
)]

use super::*;

fn recorder(metrics: &RuntimeMetrics) -> InferencerStateMetrics {
    let domain = "observations".parse().assured("the domain is valid");
    let name = "scoring".parse().assured("the inferencer is valid");
    let physical = "node-1".parse().assured("the node is valid");
    metrics.inferencer_state_metrics(&domain, &name, Unit::SINGLE, Some(&physical))
}

#[test]
fn units_register_all_families_at_zero_and_keep_state_bytes_per_session() {
    let metrics = RuntimeMetrics::default();
    let unit = recorder(&metrics);
    assert_eq!(unit.0.bytes.get(), 0.0);
    assert_eq!(unit.0.failures.get(), 0);
    assert_eq!(unit.0.restored.get(), 0);
    assert_eq!(unit.0.reset.get(), 0);
    assert_eq!(unit.0.sessions.get(), 0);
    assert_eq!(unit.0.session_bytes(), 0);
    assert_eq!(unit.0.run_bytes.get(), 0);
    let text = metrics.prometheus_text();
    for family in [
        STATE_BYTES,
        SESSIONS,
        SESSION_BYTES,
        RUN_BYTES,
        SNAPSHOT_FAILURES,
        RESTORED_BRANCHES,
        RESET_BRANCHES,
    ] {
        assert!(
            text.contains(&format!("nervix_{family}{{")),
            "{family}: {text}"
        );
    }
    assert!(text.contains("target_kind=\"INFERENCER\""));
    assert!(text.contains("direction=\"state\""));
    let first = unit.track_branch(8);
    unit.initialized(false);
    let second = unit.track_branch(8);
    unit.initialized(true);
    assert_eq!(unit.0.bytes.get(), 16.0);
    assert_eq!(unit.0.reset.get(), 1);
    assert_eq!(unit.0.restored.get(), 1);
    drop(first);
    assert_eq!(unit.0.bytes.get(), 8.0);
    drop(second);
    assert_eq!(unit.0.bytes.get(), 0.0);
}

/// A session counts once in a unit however many of its branches run it, with what it holds now,
/// until the last of them ends; another session counts beside it.
#[test]
fn a_unit_counts_each_session_its_branches_run_once_with_what_it_holds_now() {
    let metrics = RuntimeMetrics::default();
    let unit = recorder(&metrics);
    let totals = |sessions, bytes| InferencerSessionTotals {
        sessions,
        bytes,
        run_bytes: 0,
    };
    let model = StdArc::new(InferencerSessionCount::new(4096));
    let first = unit.use_session(&model);
    let second = unit.use_session(&model);
    assert_eq!(unit.session_totals(), totals(1, 4096));
    model.add(1024);
    assert_eq!(
        unit.session_totals(),
        totals(1, 5120),
        "the unit reads what the session holds now"
    );
    let rebound = StdArc::new(InferencerSessionCount::new(512));
    let third = unit.use_session(&rebound);
    assert_eq!(unit.session_totals(), totals(2, 5632));
    drop(first);
    assert_eq!(unit.session_totals(), totals(2, 5632));
    drop(second);
    assert_eq!(unit.session_totals(), totals(1, 512));
    drop(third);
    assert_eq!(unit.session_totals(), totals(0, 0));
    assert!(unit.0.sessions_in_use.is_empty());
}

/// Two units that run one session each count it, and each reads it grow with the other's runs.
#[test]
fn units_that_run_one_session_each_read_what_it_holds() {
    let metrics = RuntimeMetrics::default();
    let domain = "observations".parse().assured("the domain is valid");
    let physical = "node-1".parse().assured("the node is valid");
    let unit = |name: &str| {
        let name = name.parse().assured("the inferencer is valid");
        metrics.inferencer_state_metrics(&domain, &name, Unit::SINGLE, Some(&physical))
    };
    let (scoring, ranking) = (unit("scoring"), unit("ranking"));
    let session = StdArc::new(InferencerSessionCount::new(100));
    let scoring_use = scoring.use_session(&session);
    let ranking_use = ranking.use_session(&session);
    session.add(50);
    assert_eq!(scoring.session_totals().bytes, 150);
    assert_eq!(ranking.session_totals().bytes, 150);
    let text = metrics.prometheus_text();
    let samples = text
        .lines()
        .filter(|line| line.starts_with("nervix_inferencer_session_bytes{"))
        .collect::<Vec<_>>();
    assert_eq!(samples.len(), 2, "{text}");
    for sample in samples {
        assert!(sample.ends_with(" 150"), "{sample}");
    }
    drop(scoring_use);
    assert_eq!(scoring.session_totals().bytes, 0);
    assert_eq!(ranking.session_totals().bytes, 150);
    drop(ranking_use);
}

/// A description reads a unit that runs nothing on this node as one without sessions.
#[test]
fn reading_a_units_sessions_registers_nothing() {
    let metrics = RuntimeMetrics::default();
    let domain = "observations".parse().assured("the domain is valid");
    let name = "scoring".parse().assured("the inferencer is valid");
    let physical = "node-1".parse().assured("the node is valid");
    let read = || metrics.inferencer_session_totals(&domain, &name, Unit::SINGLE, Some(&physical));
    let totals = |sessions, bytes| InferencerSessionTotals {
        sessions,
        bytes,
        run_bytes: 0,
    };
    assert_eq!(read(), totals(0, 0));
    assert!(metrics.series.inferencer.children.is_empty());
    let unit = recorder(&metrics);
    let session = StdArc::new(InferencerSessionCount::new(64));
    let used = unit.use_session(&session);
    assert_eq!(read(), totals(1, 64));
    drop(unit);
    assert_eq!(read(), totals(1, 64));
    drop(used);
    assert_eq!(read(), totals(0, 0));
    assert!(metrics.series.inferencer.children.is_empty());
}

/// A run counts its working memory while it runs, beside every other run of the unit.
#[test]
fn a_unit_counts_the_working_memory_of_each_run_while_it_runs() {
    let metrics = RuntimeMetrics::default();
    let unit = recorder(&metrics);
    let run_bytes = |unit: &InferencerStateMetrics| unit.session_totals().run_bytes;
    let first = unit.track_run(300);
    let second = unit.track_run(200);
    assert_eq!(run_bytes(&unit), 500);
    drop(first);
    assert_eq!(run_bytes(&unit), 200);
    drop(second);
    assert_eq!(run_bytes(&unit), 0);
}

#[test]
fn retained_reporters_share_the_unit_and_last_drop_withdraws_its_series() {
    let metrics = RuntimeMetrics::default();
    let unit = recorder(&metrics);
    let writer = recorder(&metrics);
    let branch = unit.track_branch(8);
    drop(unit);
    drop(writer);
    assert!(
        metrics
            .prometheus_text()
            .contains("nervix_inferencer_state_bytes{")
    );
    drop(branch);
    assert!(
        !metrics
            .prometheus_text()
            .contains("nervix_inferencer_state_bytes{")
    );
    let replacement = recorder(&metrics);
    assert_eq!(replacement.0.reset.get(), 0);
    assert_eq!(replacement.0.bytes.get(), 0.0);
}

#[test]
fn a_retired_identity_cannot_withdraw_its_replacement() {
    let metrics = RuntimeMetrics::default();
    let previous = recorder(&metrics);
    let identity = previous.0.identity.clone();
    let key = previous.0.key.clone();
    drop(previous);
    let replacement = recorder(&metrics);
    metrics.series.inferencer.retire(&key, &identity);
    assert!(
        metrics
            .prometheus_text()
            .contains("nervix_inferencer_state_bytes{")
    );
    let branch = replacement.track_branch(4);
    assert_eq!(replacement.0.bytes.get(), 4.0);
    drop(branch);
}

#[test]
fn every_failure_counts_while_warnings_share_one_unit_cadence() {
    let metrics = RuntimeMetrics::default();
    let unit = recorder(&metrics);
    let other_branch = recorder(&metrics);
    let start = Instant::now();
    let cadence = Duration::from_secs(1);
    assert!(unit.snapshot_failed(start, cadence));
    assert!(!other_branch.snapshot_failed(start + Duration::from_millis(500), cadence));
    assert!(unit.snapshot_failed(start + cadence, cadence));
    assert!(!other_branch.snapshot_failed(start, cadence));
    assert_eq!(unit.0.failures.get(), 4);
}
