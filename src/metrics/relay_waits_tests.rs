//! Layer: verification harness.
//! Owns: how the waits of a relay unit's senders are counted, timed, exported, described and
//! withdrawn.
//! Depends on: the relay wait families and their registry.
//! Must not know: what a sender waits for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "verifies the relay wait figures")
)]

use std::time::Duration;

use prometheus::{Encoder as _, TextEncoder};

use super::*;

fn domain() -> DomainName {
    DomainName::parse("shop").expect("a valid domain")
}

fn orders() -> RelayName {
    RelayName::parse("orders").expect("a valid relay name")
}

fn node() -> ClusterNodeName {
    ClusterNodeName::parse("node-1").expect("a valid cluster node name")
}

/// The families of one node, and the series of relay units there.
struct Families {
    registry: Registry,
    metrics: Arc<RelayWaitMetrics>,
}

impl Families {
    fn new() -> Self {
        let registry = Registry::new();
        let metrics = RelayWaitMetrics::register(&registry);
        Self { registry, metrics }
    }

    fn waits(&self, unit: Unit) -> StdArc<RelayWaits> {
        let key = MetricKey::relay(
            &domain(),
            &orders(),
            unit,
            Some(&node()),
            RELAY_ITSELF,
            WAIT_SECONDS,
        );
        RelayWaitMetrics::resolve(&self.metrics, key)
    }

    /// The exported text, one line for each sample.
    fn text(&self) -> String {
        let mut encoded = Vec::new();
        TextEncoder::new()
            .encode(&self.registry.gather(), &mut encoded)
            .expect("the families encode");
        String::from_utf8(encoded).expect("the exposition format is UTF-8")
    }

    /// The exported samples whose line has each of `parts`, as their values.
    fn samples(&self, parts: &[&str]) -> Vec<String> {
        let mut values = Vec::new();
        for line in self.text().lines() {
            if !line.starts_with('#')
                && parts.iter().all(|part| line.contains(part))
                && let Some((_, value)) = line.rsplit_once(' ')
            {
                values.push(value.to_owned());
            }
        }
        values
    }
}

/// A sender that waits since `waited` before now.
fn waiting_for(waits: &StdArc<RelayWaits>, waited: Duration) -> SenderWait {
    let mut sender = RelayWaits::begin(waits.clone());
    sender.since = sender
        .since
        .checked_sub(waited)
        .expect("this machine has run for longer than the wait");
    sender
}

/// Records a wait that began and ended so many seconds after the series were opened.
fn waited(waits: &StdArc<RelayWaits>, began: u64, ended: u64) {
    let at = |seconds| waits.opened_at + Duration::from_secs(seconds);
    waits.waiting.fetch_add(1, Ordering::Relaxed);
    waits.end(at(began), at(ended));
}

fn reading_after(waits: &RelayWaits, seconds: u64) -> RelayUnitWaits {
    waits.reading_at(waits.opened_at + Duration::from_secs(seconds))
}

/// The median and the 99th percentile, rounded to whole seconds.
fn rounded(waited: Option<RelayWaitPercentiles>) -> Option<(f64, f64)> {
    waited.map(|waited| (waited.p50.round(), waited.p99.round()))
}

#[test]
fn a_free_send_counts_as_zero_and_a_wait_by_its_length() {
    let node = Families::new();
    let waits = node.waits(Unit::SINGLE);
    let now = Instant::now();
    for _ in 0..3 {
        waits.found_free(now);
    }
    drop(waiting_for(&waits, Duration::from_secs(2)));
    drop(waiting_for(&waits, Duration::from_secs(4_000)));
    let still_waiting = waiting_for(&waits, Duration::from_secs(700));

    const BUCKET: &str = "nervix_relay_wait_seconds_bucket";
    for (boundary, count) in [
        ("0", "3"),
        ("0.001", "3"),
        ("1", "3"),
        ("5", "4"),
        ("600", "4"),
        ("3600", "4"),
        ("+Inf", "5"),
    ] {
        let boundary = format!("le=\"{boundary}\"");
        assert_eq!(node.samples(&[BUCKET, &boundary]), [count], "{boundary}");
    }
    assert_eq!(node.samples(&["nervix_relay_wait_seconds_count"]), ["5"]);
    assert_eq!(node.samples(&["nervix_relay_waiting_senders"]), ["1"]);
    let sum = node.samples(&["nervix_relay_wait_seconds_sum"]);
    let sum = sum[0].parse::<f64>().expect("a sum is a number");
    assert!((4_002.0..4_060.0).contains(&sum), "{sum}");

    drop(still_waiting);
    assert_eq!(node.samples(&["nervix_relay_wait_seconds_count"]), ["6"]);
    assert_eq!(node.samples(&["nervix_relay_waiting_senders"]), ["0"]);
}

#[test]
fn both_families_have_the_labels_of_a_relay_and_no_branch() {
    let node = Families::new();
    let _whole = node.waits(Unit::SINGLE);
    let _second = node.waits(Unit::partition(1));
    for name in [
        "nervix_relay_waiting_senders",
        "nervix_relay_wait_seconds_count",
    ] {
        for partition in ["-", "1"] {
            let labels = format!(
                r#"{name}{{direction="concrete",domain="shop",instance="-",partition="{partition}",peer="-",peer_kind="-",physical_node_id="node-1",relay="orders",target="orders",target_kind="RELAY"}}"#
            );
            assert_eq!(node.samples(&[&labels]), ["0"], "{}", node.text());
        }
    }
}

#[test]
fn every_sender_counts_as_waiting_until_its_own_wait_is_over() {
    let node = Families::new();
    let waits = node.waits(Unit::SINGLE);
    let first = RelayWaits::begin(waits.clone());
    let second = RelayWaits::begin(waits.clone());
    assert_eq!(reading_after(&waits, 1).waiting, 2);
    drop(first);
    assert_eq!(reading_after(&waits, 1).waiting, 1);
    drop(second);
    assert_eq!(reading_after(&waits, 1).waiting, 0);
}

#[test]
fn a_reading_covers_the_last_minute_and_the_last_fifteen() {
    let node = Families::new();
    let waits = node.waits(Unit::SINGLE);
    let nothing = reading_after(&waits, 5);
    assert_eq!(rounded(nothing.last_minute), None);
    assert_eq!(rounded(nothing.last_fifteen_minutes), None);

    let at = |seconds| waits.opened_at + Duration::from_secs(seconds);
    for _ in 0..9 {
        waits.found_free(at(6));
    }
    waited(&waits, 0, 8);
    let busy = reading_after(&waits, 9);
    assert_eq!(rounded(busy.last_minute), Some((0.0, 8.0)));
    assert_eq!(rounded(busy.last_fifteen_minutes), Some((0.0, 8.0)));

    // The first step has left the minute, and a free send came since.
    waits.found_free(at(65));
    let later = reading_after(&waits, 65);
    assert_eq!(rounded(later.last_minute), Some((0.0, 0.0)));
    assert_eq!(rounded(later.last_fifteen_minutes), Some((0.0, 8.0)));

    let quiet = reading_after(&waits, 2_000);
    assert_eq!(rounded(quiet.last_minute), None);
    assert_eq!(rounded(quiet.last_fifteen_minutes), None);
}

/// Free sends reach the windows only when somebody looks or waits, which may be much later.
#[test]
fn free_sends_count_in_the_step_they_came_in() {
    let node = Families::new();
    let waits = node.waits(Unit::SINGLE);
    let at = |seconds| waits.opened_at + Duration::from_secs(seconds);
    waits.found_free(at(3));
    let after_a_while = reading_after(&waits, 300);
    assert_eq!(rounded(after_a_while.last_minute), None);
    assert_eq!(
        rounded(after_a_while.last_fifteen_minutes),
        Some((0.0, 0.0))
    );
}

/// Two senders read the clock in one order and reach the windows in the other.
#[test]
fn a_wait_that_is_recorded_late_is_not_lost() {
    let node = Families::new();
    let waits = node.waits(Unit::SINGLE);
    waited(&waits, 0, 25);
    waited(&waits, 0, 5);
    assert_eq!(
        rounded(reading_after(&waits, 26).last_minute),
        Some((5.0, 25.0))
    );
}

#[test]
fn what_one_unit_keeps_is_bounded_whatever_its_senders_waited() {
    const MAX_INTERNAL_BUCKET_BYTES: usize = 64 * 1024;

    let node = Families::new();
    let waits = node.waits(Unit::SINGLE);
    let recent = waits.recent.lock();
    let one_step = recent
        .config
        .new_histogram()
        .distinct_values()
        .checked_mul(size_of::<u64>())
        .expect("a histogram has few distinct values");
    assert!(one_step <= MAX_INTERNAL_BUCKET_BYTES, "{one_step} bytes");
    drop(recent);

    for ended in 1..4_000_u64 {
        // Lengths of every magnitude, so a step holds as many different ones as it can.
        waited(&waits, ended.saturating_sub(ended % 3_600), ended);
    }
    let recent = waits.recent.lock();
    assert!(recent.wall_1m.buckets.len() <= 6);
    assert!(recent.wall_15m.buckets.len() <= 15);
}

#[test]
fn series_stay_with_their_last_holder_and_start_at_zero_afterwards() {
    let node = Families::new();
    let ended_execution = node.waits(Unit::SINGLE);
    ended_execution.found_free(Instant::now());
    let late_sender = RelayWaits::begin(ended_execution.clone());
    drop(ended_execution);

    let next_execution = node.waits(Unit::SINGLE);
    assert!(StdArc::ptr_eq(&next_execution, &late_sender.waits));
    assert_eq!(node.samples(&["nervix_relay_waiting_senders"]), ["1"]);
    drop(late_sender);
    assert_eq!(node.samples(&["nervix_relay_waiting_senders"]), ["0"]);
    assert_eq!(node.samples(&["nervix_relay_wait_seconds_count"]), ["2"]);

    drop(next_execution);
    assert!(node.samples(&["nervix_relay_wait"]).is_empty());
    let _another = node.waits(Unit::SINGLE);
    assert_eq!(node.samples(&["nervix_relay_wait_seconds_count"]), ["0"]);
}

/// The last holder of a unit's series takes them off the list a moment after nobody can hold them
/// any more. An execution that starts in between gets series of its own, and they stay listed.
#[test]
fn a_unit_that_starts_while_its_last_holder_leaves_has_series_of_its_own() {
    let node = Families::new();
    let leaving = node.waits(Unit::SINGLE);
    leaving.found_free(Instant::now());
    node.metrics
        .units
        .insert(leaving.key.clone(), StdWeak::new());

    let next = node.waits(Unit::SINGLE);
    assert!(!StdArc::ptr_eq(&next, &leaving));
    drop(leaving);
    assert_eq!(node.samples(&["nervix_relay_wait_seconds_count"]), ["0"]);
    next.found_free(Instant::now());
    assert_eq!(node.samples(&["nervix_relay_wait_seconds_count"]), ["1"]);
}

#[test]
fn a_node_reads_every_unit_of_one_relay_in_order() {
    let metrics = RuntimeMetrics::default();
    let node = node();
    let resolve =
        |relay: &RelayName, unit| metrics.resolve_relay_waits(&domain(), relay, unit, Some(&node));
    let _second = RelayWaits::begin(resolve(&orders(), Unit::partition(1)));
    let _first = resolve(&orders(), Unit::partition(0));
    let invoices = RelayName::parse("invoices").expect("a valid relay name");
    let _other = resolve(&invoices, Unit::SINGLE);

    let mut waiting = Vec::new();
    for waits in metrics.relay_unit_waits(&domain(), &orders()) {
        waiting.push((waits.unit, waits.waiting));
    }
    assert_eq!(waiting, [(Unit::partition(0), 0), (Unit::partition(1), 1)]);
}

#[test]
fn a_description_tells_who_waits_and_how_long_senders_waited() {
    let waits = RelayUnitWaits {
        unit: Unit::partition(1),
        waiting: 2,
        last_minute: None,
        last_fifteen_minutes: Some(RelayWaitPercentiles {
            p50: 0.0,
            p90: 0.25,
            p99: 12.5,
        }),
    };
    assert_eq!(
        relay_wait_line(&orders(), &node(), &waits),
        "relay_wait_seconds concrete relay=orders partition=1 physical_node=node-1 \
         waiting_senders=2 p50_1m=- p90_1m=- p99_1m=- p50_15m=0.0 p90_15m=0.25 p99_15m=12.5"
    );
    let waits = RelayUnitWaits {
        unit: Unit::SINGLE,
        ..waits
    };
    assert!(
        relay_wait_line(&orders(), &node(), &waits)
            .starts_with("relay_wait_seconds concrete relay=orders physical_node=node-1 ")
    );
}
