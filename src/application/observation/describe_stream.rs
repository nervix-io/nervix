//! A `DESCRIBE` whose summary asks every unit's owner at once and streams each answer as it comes.
//!
//! Layer: control plane.
//! - **Owns.** The order a summary's parts are written in (the description first, then each part
//!   as soon as it is ready), and the complete text, units in unit order, the final reply carries.
//! - **Depends on.** The command record output, the typed record shapes and each kind's own reads.
//! - **Must not know.** How an owner reads its state, the wire encoding or the session's lanes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "composes streamed DESCRIBE summaries")
)]

use std::{collections::BTreeMap, future::Future, pin::Pin};

use futures_util::{
    StreamExt as _,
    stream::{BoxStream, FuturesUnordered},
};
use meticulous::ResultExt as _;
use nervix_client_wire::{DescribeRecord, DescribeUnitResult};
use nervix_models::{ClusterNodeName, DomainNodeRef, Unit};

use super::ObservationError;
use crate::application::{
    command_result::{CommandRecord, CommandRecordOutput},
    describe_output::append_metrics_lines,
};

/// What one unit's owner reported, and the lines the description prints for it.
pub(super) struct UnitSummary {
    pub(super) unit: Unit,
    pub(super) owner: Option<ClusterNodeName>,
    pub(super) result: DescribeUnitResult,
    pub(super) lines: Vec<String>,
}

/// One part of a summary that is not ready yet.
pub(super) type PendingPart<'a> = Pin<Box<dyn Future<Output = SummaryPart> + Send + 'a>>;

/// A part of a summary as it becomes ready.
pub(super) enum SummaryPart {
    Unit(UnitSummary),
    /// The metrics lines the entity's owners reported, or the failure to read them, which ends
    /// the description.
    Metrics(error_stack::Result<Vec<String>, ObservationError>),
}

/// A description's head and every part it waits for.
pub(super) struct StreamedDescribe<'a> {
    pub(super) entity: DomainNodeRef,
    /// The description that needs no owner.
    pub(super) head: String,
    /// How many units report.
    pub(super) unit_count: usize,
    /// Every part, as it becomes ready. A unit reports again when its read had to start over, and
    /// its last report stands.
    pub(super) parts: BoxStream<'a, SummaryPart>,
}

/// The parts of `units` and `metrics`, each written as soon as it is ready, all asked at once.
pub(super) fn concurrent_parts<'a>(
    units: Vec<PendingPart<'a>>,
    metrics: Option<PendingPart<'a>>,
) -> BoxStream<'a, SummaryPart> {
    let pending = FuturesUnordered::new();
    for unit in units {
        pending.push(unit);
    }
    if let Some(metrics) = metrics {
        pending.push(metrics);
    }
    Box::pin(pending)
}

impl StreamedDescribe<'_> {
    /// Writes the head at once, asks for every part at the same time and writes each one as soon
    /// as it is ready, in that order. It waits for every part, with no limit of its own: a
    /// cancellation of the command is what ends it early. The returned text is the complete
    /// description, units in unit order, then the metrics, or the error a failed metrics read
    /// ends the description with.
    pub(super) async fn run(
        self,
        output: &mut CommandRecordOutput<'_>,
    ) -> error_stack::Result<String, ObservationError> {
        let unit_count = u64::try_from(self.unit_count).assured("a bounded unit count fits u64");
        let mut writer = RecordWriter { output, open: true };
        writer
            .write(DescribeRecord::Started {
                entity: self.entity,
                statement: 0,
                unit_count,
                lines: lines_of(&self.head),
            })
            .await;
        let mut parts = self.parts;
        let mut summaries = BTreeMap::new();
        let mut metrics = Vec::new();
        while let Some(part) = parts.next().await {
            nervix_primitives::task::consume_budget().await;
            match part {
                SummaryPart::Unit(summary) => {
                    writer
                        .write(DescribeRecord::Unit {
                            unit: summary.unit,
                            owner: summary.owner.clone(),
                            result: summary.result.clone(),
                            lines: summary.lines.clone(),
                        })
                        .await;
                    summaries.insert(summary.unit, summary.lines);
                }
                SummaryPart::Metrics(Ok(lines)) => {
                    writer
                        .write(DescribeRecord::Metrics {
                            lines: lines.clone(),
                        })
                        .await;
                    metrics = lines;
                }
                SummaryPart::Metrics(Err(failure)) => return Err(failure),
            }
        }
        let mut lines = Vec::new();
        for unit_lines in summaries.into_values() {
            lines.extend(unit_lines);
        }
        lines.extend(metrics);
        Ok(append_metrics_lines(self.head, lines))
    }
}

/// Writes records while the session takes them. Once the session refuses one, because it ended,
/// the description writes no more and still completes, so its final reply stays whole.
struct RecordWriter<'o, 'a> {
    output: &'o mut CommandRecordOutput<'a>,
    open: bool,
}

impl RecordWriter<'_, '_> {
    async fn write(&mut self, record: DescribeRecord) {
        if !self.open {
            return;
        }
        if (self.output)(CommandRecord::Describe(record), None)
            .await
            .is_err()
        {
            self.open = false;
        }
    }
}

fn lines_of(text: &str) -> Vec<String> {
    text.lines().map(str::to_owned).collect()
}
