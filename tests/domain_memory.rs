//! What one scrape of a node says about the memory its domains hold.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** The series a step names, how it compares them, and waiting until a single scrape of a
//!   node meets every comparison of the step.
//! - **Depends on.** The scenario cluster's metrics endpoints.
//! - **Must not know.** Which graph node holds what, or how a server counts a buffer that several of
//!   them keep.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "reads the memory figures a scenario's nodes expose to Prometheus"
    )
)]

use std::{fmt, time::Duration};

use cucumber::{gherkin::Step, then};
use nervix_approx_into::ApproxInto as _;
use nervix_primitives::time::{Instant, sleep};

use crate::{ScenarioWorld, docstring, expand_placeholders};

/// How long a node may take to report what a step expects: the figures change as soon as a holder
/// takes or gives back memory, so this only covers the records reaching their holder.
const SETTLE: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(200);

/// The samples of one family whose labels hold everything the step names.
#[derive(Debug)]
struct Series {
    family: String,
    labels: Vec<String>,
}

impl Series {
    /// Reads `family` or `family{label="value",label="value"}`.
    fn read(text: &str) -> Self {
        let Some((family, labels)) = text.split_once('{') else {
            return Self {
                family: text.to_owned(),
                labels: Vec::new(),
            };
        };
        let labels = labels
            .strip_suffix('}')
            .unwrap_or_else(|| panic!("the labels of '{text}' do not end with a brace"));
        Self {
            family: family.to_owned(),
            labels: labels.split(',').map(str::to_owned).collect(),
        }
    }

    /// What the matching samples of `scrape` add up to, or `None` without any.
    fn total(&self, scrape: &str) -> Option<f64> {
        let samples = crate::common::cluster::observability_samples(
            scrape,
            &self.family,
            self.labels.as_slice(),
        );
        if samples.is_empty() {
            return None;
        }
        Some(samples.into_iter().sum())
    }
}

impl fmt::Display for Series {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}{{{}}}", self.family, self.labels.join(","))
    }
}

/// What a step names to be added up.
#[derive(Debug)]
enum Term {
    Series(Series),
    /// The memory of the channels' watermarks a server keeps for its peers, which belong to its
    /// connections and to no graph.
    RetainedWatermarks,
}

impl Term {
    const RETAINED_WATERMARKS: &str = "retained_channel_watermarks";

    fn read(word: &str) -> Self {
        if word == Self::RETAINED_WATERMARKS {
            return Self::RetainedWatermarks;
        }
        Self::Series(Series::read(word))
    }

    fn value(&self, scrape: &str) -> Result<f64, String> {
        match self {
            Self::Series(series) => series
                .total(scrape)
                .ok_or_else(|| format!("there is no sample of {series}")),
            Self::RetainedWatermarks => {
                let count = Series::read("nervix_interconnect_relay_channel_watermarks");
                let retained = count
                    .total(scrape)
                    .ok_or_else(|| format!("there is no sample of {count}"))?;
                let each: f64 = nervix_interconnect::relay_channel_watermark_bytes().approx_into();
                Ok(retained * each)
            }
        }
    }
}

/// One side of a comparison: a number, or terms that are added up.
#[derive(Debug)]
enum Figure {
    Number(f64),
    Sum(Vec<Term>),
}

impl Figure {
    /// Reads a number, or terms joined by ` + `.
    fn read(words: &[&str]) -> Self {
        if let [word] = words
            && let Ok(number) = word.parse::<f64>()
        {
            return Self::Number(number);
        }
        let mut terms = Vec::new();
        for part in words.split(|word| *word == "+") {
            let [part] = part else {
                panic!("a figure is a number or terms joined by ' + ', not {words:?}");
            };
            terms.push(Term::read(part));
        }
        Self::Sum(terms)
    }

    fn value(&self, scrape: &str) -> Result<f64, String> {
        match self {
            Self::Number(number) => Ok(*number),
            Self::Sum(terms) => {
                let mut sum = 0.0;
                for term in terms {
                    sum += term.value(scrape)?;
                }
                Ok(sum)
            }
        }
    }
}

/// What one line of a step expects of a scrape.
#[derive(Debug)]
enum Comparison {
    Absent(Series),
    Within { figure: Figure, low: f64, high: f64 },
    Equal { left: Figure, right: Figure },
    Below { left: Figure, right: Figure },
}

impl Comparison {
    /// Reads `<series> absent`, `<figure> in <low>..<high>`, `<figure> = <figure>` or
    /// `<figure> < <figure>`.
    fn read(line: &str) -> Self {
        let words = line.split_whitespace().collect::<Vec<_>>();
        if let [series, "absent"] = words.as_slice() {
            return Self::Absent(Series::read(series));
        }
        let place = words
            .iter()
            .position(|word| matches!(*word, "in" | "=" | "<"))
            .unwrap_or_else(|| panic!("'{line}' compares nothing"));
        let (left, rest) = words.split_at(place);
        let [operator, right @ ..] = rest else {
            panic!("'{line}' compares nothing");
        };
        let left = Figure::read(left);
        match *operator {
            "in" => {
                let [range] = right else {
                    panic!("'{line}' names no single range");
                };
                let (low, high) = range
                    .split_once("..")
                    .unwrap_or_else(|| panic!("the range of '{line}' must read 'low..high'"));
                let bound = |text: &str| {
                    text.parse::<f64>()
                        .unwrap_or_else(|error| panic!("'{text}' is not a number: {error}"))
                };
                Self::Within {
                    figure: left,
                    low: bound(low),
                    high: bound(high),
                }
            }
            "=" => Self::Equal {
                left,
                right: Figure::read(right),
            },
            _ => Self::Below {
                left,
                right: Figure::read(right),
            },
        }
    }

    /// Whether `scrape` meets the comparison, or what it says instead.
    fn check(&self, scrape: &str) -> Result<(), String> {
        match self {
            Self::Absent(series) => match series.total(scrape) {
                None => Ok(()),
                Some(total) => Err(format!("{series} is {total}")),
            },
            Self::Within { figure, low, high } => {
                let value = figure.value(scrape)?;
                if *low <= value && value <= *high {
                    return Ok(());
                }
                Err(format!("the figure is {value}"))
            }
            Self::Equal { left, right } => {
                let (left, right) = (left.value(scrape)?, right.value(scrape)?);
                if (left - right).abs() < f64::EPSILON {
                    return Ok(());
                }
                Err(format!("the left side is {left}, the right side {right}"))
            }
            Self::Below { left, right } => {
                let (left, right) = (left.value(scrape)?, right.value(scrape)?);
                if left < right {
                    return Ok(());
                }
                Err(format!("the left side is {left}, the right side {right}"))
            }
        }
    }
}

/// A line of a step with the comparison it reads as.
struct Expected {
    line: String,
    comparison: Comparison,
}

impl Expected {
    fn all_of(world: &ScenarioWorld, step: &Step) -> Vec<Self> {
        let mut expected = Vec::new();
        for line in expand_placeholders(world, docstring(step)).lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            expected.push(Self {
                line: line.to_owned(),
                comparison: Comparison::read(line),
            });
        }
        assert!(!expected.is_empty(), "the step compares something");
        expected
    }
}

/// Scrapes `node` until one scrape meets every comparison.
async fn until_scrape_meets(world: &ScenarioWorld, node: &str, expected: &[Expected]) {
    let deadline = Instant::now() + SETTLE;
    loop {
        nervix_primitives::task::consume_budget().await;
        let mut unmet = Vec::new();
        match world.cluster().observability_metrics_text(node).await {
            Ok(scrape) => {
                for Expected { line, comparison } in expected {
                    if let Err(found) = comparison.check(&scrape) {
                        unmet.push(format!("{line}: {found}"));
                    }
                }
            }
            Err(error) => unmet.push(format!("the scrape failed: {error}")),
        }
        if unmet.is_empty() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "no scrape of {node} met the step within {SETTLE:?}:\n{}",
            unmet.join("\n")
        );
        sleep(POLL).await;
    }
}

/// Every line has to hold in the same scrape. A line reads `<figure> = <figure>`,
/// `<figure> < <figure>`, `<figure> in <low>..<high>` or `<series> absent`. A figure is a number or
/// terms joined by ` + `. A series is a term and stands for all its samples with the labels it
/// names, added up; `retained_channel_watermarks` stands for the bytes of the watermarks the server
/// keeps for its peers' channels.
#[then(expr = "node {string} eventually samples in one scrape")]
async fn node_eventually_samples(world: &mut ScenarioWorld, node: String, #[step] step: &Step) {
    let node = expand_placeholders(world, &node);
    let expected = Expected::all_of(world, step);
    until_scrape_meets(world, &node, &expected).await;
}

/// The same of every node of the cluster, each in a scrape of its own.
#[then("every node eventually samples in one scrape")]
async fn every_node_eventually_samples(world: &mut ScenarioWorld, #[step] step: &Step) {
    let expected = Expected::all_of(world, step);
    for node in world.cluster().running_node_ids() {
        nervix_primitives::task::consume_budget().await;
        until_scrape_meets(world, &node, &expected).await;
    }
}
