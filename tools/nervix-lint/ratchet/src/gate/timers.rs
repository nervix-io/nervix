//! Repository tooling, outside the product layer order.
//! Owns: recording one durable identity per retained polling wait across compiler configurations.
//! Depends on: checked compiler reports and the previous accepted timer baseline.
//! Must not know: timer spelling, product behavior or repair decisions.

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use anyhow::{Result, bail, ensure};
use nervix_lint_report::{SiteId, TimerDisposition, TimerSite};

use super::{Site, branches::stable_identity};
use crate::evidence::MatrixReport;

pub(super) fn collect(report: &MatrixReport) -> Result<BTreeMap<String, Site>> {
    ensure!(
        report.complete && report.matrix_complete && report.diagnostics_checked,
        "timer expectations require a complete, checked compiler matrix"
    );
    let timer_sites = report
        .evidence
        .iter()
        .flat_map(|configuration| configuration.reports.values())
        .flat_map(|compilation| &compilation.timer_sites);
    collect_sites(timer_sites)
}

fn collect_sites<'a>(
    timer_sites: impl Iterator<Item = &'a TimerSite>,
) -> Result<BTreeMap<String, Site>> {
    let mut sites = BTreeMap::<String, (SiteId, Site)>::new();
    for timer in timer_sites {
        let TimerDisposition::Expected { reason } = &timer.disposition else {
            continue;
        };
        let identity = format!(
            "{} | {} | {} | {}",
            timer.span.site.path,
            stable_identity(&timer.owner),
            stable_identity(&timer.operation),
            reason,
        );
        let site = Site {
            path: timer.span.site.path.clone(),
            line: usize::try_from(timer.span.line)?,
            detail: format!("{} ({reason})", timer.operation),
        };
        match sites.entry(identity) {
            Entry::Vacant(entry) => {
                entry.insert((timer.span.site.clone(), site));
            }
            Entry::Occupied(entry) => {
                ensure!(
                    entry.get().0 == timer.span.site,
                    "two timer expectations have the same identity: {} and {}; name the purpose \
                     of each wait",
                    entry.get().1.render(),
                    site.render()
                );
            }
        }
    }
    Ok(sites
        .into_iter()
        .map(|(key, (_, site))| (key, site))
        .collect())
}

pub(super) fn verify(sites: &BTreeMap<String, Site>, pinned: &BTreeSet<String>) -> Result<()> {
    let added: Vec<_> = sites
        .iter()
        .filter(|(identity, _)| !pinned.contains(*identity))
        .map(|(_, site)| site.render())
        .collect();
    if !added.is_empty() {
        bail!(
            "new timer expectations are forbidden:\n{}",
            added.join("\n")
        );
    }
    Ok(())
}

pub(super) fn verify_accepted(
    current: &BTreeSet<String>,
    renames: &BTreeMap<String, String>,
    accepted: &serde_json::Value,
) -> Result<()> {
    // The introducing change is the only one without an accepted timer inventory.
    let Some(pins) = accepted.get("timer_expectation_sites") else {
        return Ok(());
    };
    let pins: BTreeSet<String> = serde_json::from_value(pins.clone())?;
    for (old, new) in renames {
        let old_parts: Vec<_> = old.split(" | ").collect();
        let new_parts: Vec<_> = new.split(" | ").collect();
        ensure!(
            old_parts.len() == 4
                && new_parts.len() == 4
                && old_parts[2] == new_parts[2]
                && keeps_purpose(old_parts[3], new_parts[3]),
            "a renamed timer expectation must keep its operation and reason, apart from the task \
             the reason names: {old} -> {new}"
        );
    }
    let pins = super::branches::renamed(&pins, current, renames)?;
    let added = super::branches::added(current, &pins)?;
    ensure!(
        added.is_empty(),
        "the debt baseline cannot add timer expectations:\n{}",
        added.into_iter().cloned().collect::<Vec<_>>().join("\n")
    );
    Ok(())
}

/// Whether a renamed expectation's reason states the same purpose as the reason it replaces.
///
/// An expectation passes to another repair task, with the approval of the human directing the
/// session, by changing only the ClickUp task its reason names; every other word stays.
fn keeps_purpose(old: &str, new: &str) -> bool {
    if old == new {
        return true;
    }
    let Some(old_words) = ReasonWords::of(old) else {
        return false;
    };
    let Some(new_words) = ReasonWords::of(new) else {
        return false;
    };
    old_words == new_words
}

/// The link that precedes the ClickUp task an expectation reason names.
const TASK_LINK: &str = "https://app.clickup.com/t/";

/// The words of an expectation reason before and after the ClickUp task it names.
#[derive(Debug, Eq, PartialEq)]
struct ReasonWords<'a> {
    before_task: &'a str,
    after_task: &'a str,
}

impl<'a> ReasonWords<'a> {
    fn of(reason: &'a str) -> Option<Self> {
        let task = nervix_lint_report::branch_repair_task(reason)?;
        let (before_task, linked) = reason.split_once(TASK_LINK)?;
        let after_task = linked.strip_prefix(task)?;
        Some(Self {
            before_task,
            after_task,
        })
    }
}

#[cfg(test)]
mod tests {
    use nervix_lint_report::SourceSpan;

    use super::*;

    #[test]
    fn the_same_authored_wait_counts_once_across_configurations() {
        let timer = TimerSite {
            owner: "example::{impl#1}::poll".into(),
            operation: "async::sleep".into(),
            span: SourceSpan {
                site: SiteId {
                    path: "src/lib.rs".into(),
                    start: 12,
                },
                end: 17,
                line: 7,
                column: 5,
                end_line: 7,
                end_column: 10,
                source: "sleep".into(),
            },
            disposition: TimerDisposition::Expected {
                reason: "Rechecks readiness. https://app.clickup.com/t/86bd9gp8d".into(),
            },
        };
        let mut other_mode = timer.clone();
        other_mode.owner = "example::{impl#4}::poll".into();
        let sites = collect_sites([&timer, &other_mode].into_iter()).unwrap();
        assert_eq!(sites.len(), 1);
        assert!(
            verify(&sites, &BTreeSet::new())
                .unwrap_err()
                .to_string()
                .contains("src/lib.rs:7")
        );

        other_mode.span.site.start = 30;
        other_mode.span.line = 11;
        let error = collect_sites([&timer, &other_mode].into_iter())
            .unwrap_err()
            .to_string();
        assert!(error.contains("src/lib.rs:7"));
        assert!(error.contains("src/lib.rs:11"));
    }

    #[test]
    fn replacing_a_retired_wait_cannot_keep_the_count_flat() {
        let accepted = serde_json::json!({"timer_expectation_sites": ["old poll"]});
        assert!(verify_accepted(&BTreeSet::new(), &BTreeMap::new(), &accepted).is_ok());
        let replacement = BTreeSet::from(["new poll".to_owned()]);
        let error = verify_accepted(&replacement, &BTreeMap::new(), &accepted).unwrap_err();
        assert!(error.to_string().contains("new poll"));
    }

    #[test]
    fn a_moved_wait_keeps_its_pin_only_with_the_same_operation_and_reason() {
        let old = "src/old.rs | runtime::old::run | runtime_wake::after | Retry failed claim";
        let new = "src/new.rs | runtime::new::run | runtime_wake::after | Retry failed claim";
        let accepted = serde_json::json!({"timer_expectation_sites": [old]});
        let current = BTreeSet::from([new.to_owned()]);
        let renames = BTreeMap::from([(old.to_owned(), new.to_owned())]);
        verify_accepted(&current, &renames, &accepted).unwrap();

        let changed = "src/new.rs | runtime::new::run | async::sleep | Retry failed claim";
        let changed_current = BTreeSet::from([changed.to_owned()]);
        let changed_renames = BTreeMap::from([(old.to_owned(), changed.to_owned())]);
        assert!(
            verify_accepted(&changed_current, &changed_renames, &accepted)
                .unwrap_err()
                .to_string()
                .contains("must keep its operation and reason")
        );
    }

    #[test]
    fn a_rename_cannot_keep_both_waits_or_cover_an_unrelated_new_wait() {
        let old = "src/old.rs | runtime::old::run | runtime_wake::after | Retry failed claim";
        let new = "src/new.rs | runtime::new::run | runtime_wake::after | Retry failed claim";
        let unrelated = "src/new.rs | runtime::new::other | async::sleep | New poll";
        let accepted = serde_json::json!({"timer_expectation_sites": [old]});
        let renames = BTreeMap::from([(old.to_owned(), new.to_owned())]);
        let both = BTreeSet::from([old.to_owned(), new.to_owned()]);
        assert!(
            verify_accepted(&both, &renames, &accepted)
                .unwrap_err()
                .to_string()
                .contains("still declares")
        );
        let current = BTreeSet::from([new.to_owned(), unrelated.to_owned()]);
        assert!(
            verify_accepted(&current, &renames, &accepted)
                .unwrap_err()
                .to_string()
                .contains("cannot add timer expectations")
        );
    }

    #[test]
    fn a_wait_handed_over_to_another_task_keeps_its_pin() {
        let old = "src/relay.rs | relay::{impl}::cancel | async::sleep_until | Asks again until \
                   the answer is terminal. https://app.clickup.com/t/86bd7cnbk";
        let handed_over = "src/relay.rs | relay::{impl}::cancel | async::sleep_until | Asks again \
                           until the answer is terminal. https://app.clickup.com/t/86bd8220c";
        let accepted = serde_json::json!({"timer_expectation_sites": [old]});
        let current = BTreeSet::from([handed_over.to_owned()]);
        let renames = BTreeMap::from([(old.to_owned(), handed_over.to_owned())]);
        verify_accepted(&current, &renames, &accepted).unwrap();

        let moved = "src/relay/cancel.rs | relay::cancel::{impl}::cancel | async::sleep_until | \
                     Asks again until the answer is terminal. https://app.clickup.com/t/86bd8220c";
        let current = BTreeSet::from([moved.to_owned()]);
        let renames = BTreeMap::from([(old.to_owned(), moved.to_owned())]);
        verify_accepted(&current, &renames, &accepted).unwrap();
    }

    #[test]
    fn a_hand_over_keeps_every_other_word_of_the_reason() {
        let old = "src/relay.rs | relay::{impl}::cancel | async::sleep_until | Asks again. \
                   https://app.clickup.com/t/86bd7cnbk";
        let accepted = serde_json::json!({"timer_expectation_sites": [old]});
        for changed in [
            "src/relay.rs | relay::{impl}::cancel | async::sleep_until | Asks once more. \
             https://app.clickup.com/t/86bd8220c",
            "src/relay.rs | relay::{impl}::cancel | async::sleep_until | Asks again. \
             https://app.clickup.com/t/86bd8220c until it is answered",
            "src/relay.rs | relay::{impl}::cancel | async::sleep_until | Asks again.",
            "src/relay.rs | relay::{impl}::cancel | async::sleep | Asks again. \
             https://app.clickup.com/t/86bd8220c",
        ] {
            let current = BTreeSet::from([changed.to_owned()]);
            let renames = BTreeMap::from([(old.to_owned(), changed.to_owned())]);
            let error = verify_accepted(&current, &renames, &accepted).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("must keep its operation and reason"),
                "{changed}: {error}"
            );
        }

        let unlinked = "src/relay.rs | relay::{impl}::cancel | async::sleep_until | Asks again.";
        let linked = "src/relay.rs | relay::{impl}::cancel | async::sleep_until | Asks again. \
                      https://app.clickup.com/t/86bd8220c";
        let accepted = serde_json::json!({"timer_expectation_sites": [unlinked]});
        let current = BTreeSet::from([linked.to_owned()]);
        let renames = BTreeMap::from([(unlinked.to_owned(), linked.to_owned())]);
        let error = verify_accepted(&current, &renames, &accepted).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("must keep its operation and reason"),
            "{error}"
        );
    }
}
