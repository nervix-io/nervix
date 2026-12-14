//! Public metric aggregation across a node's independently labeled series.
//!
//! Outside the layer order: a scenario harness.
//! - **Owns.** Summing every matching public sample and distinguishing absent metric families, or
//!   reporting them as undeclared for a family a node declares only once it counts a series.
//! - **Depends on.** The cluster's HTTP metric reader and Prometheus sample parsing.
//! - **Must not know.** Product metric storage, runtime instances or placement implementation.

use super::{Cluster, io, line_starts_with_metric, parse_prometheus_sample_value};

impl Cluster {
    /// A known counter with no matching series contributes zero, including on a node without a
    /// matching scheduled instance. An unknown metric family remains an observation error.
    pub(crate) async fn sum_observability_metric(
        &self,
        node_id: &str,
        metric_name: &str,
        label_fragments: &[String],
    ) -> io::Result<f64> {
        match self
            .sum_declared_observability_metric(node_id, metric_name, label_fragments)
            .await?
        {
            Some(total) => Ok(total),
            None => Err(io::Error::other(format!(
                "node '{node_id}' exposed no metric family '{metric_name}'"
            ))),
        }
    }

    /// The total of every matching sample of `metric_name` on the node, or `None` when the node
    /// declares no such family, as a family whose series appear only once the node counts one
    /// leaves it undeclared on a node that has counted nothing.
    pub(crate) async fn sum_declared_observability_metric(
        &self,
        node_id: &str,
        metric_name: &str,
        label_fragments: &[String],
    ) -> io::Result<Option<f64>> {
        let response = self.observability_metric_text(node_id).await?;
        let declaration = format!("# TYPE {metric_name} ");
        let counter_declaration = metric_name
            .strip_suffix("_total")
            .map(|family| format!("# TYPE {family} counter"));
        let mut present = false;
        let mut total = 0.0;
        for line in response.lines() {
            if line.starts_with(&declaration)
                || counter_declaration
                    .as_ref()
                    .is_some_and(|prefix| line == prefix)
            {
                present = true;
            }
            if line.starts_with('#') || !line_starts_with_metric(line, metric_name) {
                continue;
            }
            present = true;
            if label_fragments
                .iter()
                .all(|fragment| line.contains(fragment))
                && let Some(value) = parse_prometheus_sample_value(line)
            {
                total += value;
            }
        }
        if present { Ok(Some(total)) } else { Ok(None) }
    }

    /// The samples of `metric_name` on the node that carry every one of `label_fragments`: how
    /// many series match, and their total.
    pub(crate) async fn matching_observability_samples(
        &self,
        node_id: &str,
        metric_name: &str,
        label_fragments: &[String],
    ) -> io::Result<MatchingSamples> {
        let response = self.observability_metric_text(node_id).await?;
        let mut matching = MatchingSamples::default();
        for line in response.lines() {
            if line.starts_with('#') || !line_starts_with_metric(line, metric_name) {
                continue;
            }
            if !label_fragments
                .iter()
                .all(|fragment| line.contains(fragment))
            {
                continue;
            }
            let Some(value) = parse_prometheus_sample_value(line) else {
                continue;
            };
            matching.series = matching.series.checked_add(1).ok_or_else(|| {
                io::Error::other("a node exposes fewer series than a usize counts")
            })?;
            matching.total += value;
        }
        Ok(matching)
    }
}

/// The samples of one metric family on one node that carry a scenario's labels.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct MatchingSamples {
    /// How many series carry every label.
    pub(crate) series: usize,
    /// Their values added together.
    pub(crate) total: f64,
}
