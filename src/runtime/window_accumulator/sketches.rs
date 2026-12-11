//! Bounded mergeable sketches owned by one branch's epoch-aligned window panes.
//!
//! Layer: data plane.
//!
//! - **Owns.** HLL registers, bounded quantile centroids, and bounded frequency candidates for
//!   retained pane rows, and deterministic merges when a window emits.
//! - **Depends on.** Validated sketch plans and typed argument columns.
//! - **Must not know.** Relays, placement, or how a branch snapshot is stored.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{cmp::Ordering, collections::BTreeMap};

use arrow_array::{Float64Array, Int64Array};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use error_stack::ResultExt as _;
use nervix_simd_kernels::QuantileRank;
use ordered_float::OrderedFloat;
use sorted_vec::SortedVec;

use super::*;

#[derive(Debug, Clone)]
pub(in crate::runtime) struct PaneSketches {
    config: WindowSketchConfig,
    layout: WindowPaneLayout,
    panes: BTreeMap<i64, WindowSketch>,
    sketch_bytes: u64,
}

#[derive(Debug, Clone)]
enum WindowSketch {
    Distinct(HyperLogLog),
    Quantile(BoundedTDigest),
    TopK(FrequencyCandidates),
}

impl WindowSketch {
    fn private_heap_bytes(&self) -> u64 {
        use super::super::state_memory::slots;
        match self {
            Self::Distinct(hll) => slots::<u8>(hll.registers.capacity()),
            Self::Quantile(digest) => slots::<Centroid>(digest.centroids.capacity()),
            Self::TopK(top) => top.private_heap_bytes(),
        }
    }

    fn new(config: WindowSketchConfig) -> Self {
        match config {
            WindowSketchConfig::Distinct { precision } => {
                Self::Distinct(HyperLogLog::new(precision))
            }
            WindowSketchConfig::Quantile { capacity } => {
                Self::Quantile(BoundedTDigest::new(capacity.get()))
            }
            WindowSketchConfig::TopK { capacity, .. } => {
                Self::TopK(FrequencyCandidates::new(capacity.get()))
            }
        }
    }

    fn admit_key(&mut self, key: &[u8]) {
        match self {
            Self::Distinct(hll) => hll.admit(key),
            Self::TopK(top) => top.admit_borrowed(key),
            Self::Quantile(_) => None::<()>.verified("quantile receives numeric values"),
        }
    }

    fn admit_number(&mut self, value: f64) {
        match self {
            Self::Quantile(quantile) => quantile.admit(value),
            Self::Distinct(_) | Self::TopK(_) => {
                None::<()>.verified("key sketches receive typed keys")
            }
        }
    }

    fn merge(&mut self, other: &Self) {
        let merged = match (self, other) {
            (Self::Distinct(left), Self::Distinct(right)) => {
                left.merge(right);
                Some(())
            }
            (Self::Quantile(left), Self::Quantile(right)) => {
                left.merge(right);
                Some(())
            }
            (Self::TopK(left), Self::TopK(right)) => {
                left.merge(right);
                Some(())
            }
            _ => None,
        };
        merged.verified("a single demand has one validated sketch config");
    }
}

impl PaneSketches {
    pub(super) fn private_heap_bytes(&self) -> u64 {
        self.sketch_bytes
            + crate::std_collection_memory::btree_map_bytes::<i64, WindowSketch>(self.panes.len())
                .assured("the resident pane index fits memory")
    }

    pub(super) fn new(config: WindowSketchConfig, layout: WindowPaneLayout) -> Self {
        Self {
            config,
            layout,
            panes: BTreeMap::new(),
            sketch_bytes: 0,
        }
    }

    pub(super) fn clear(&mut self) {
        self.panes.clear();
        self.sketch_bytes = 0;
    }

    /// Measure only the pane that changed. Insertion creates a pane before the first row is added.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the input visitor updates one branch-owned pane sketch")
    )]
    fn update_pane(&mut self, pane: i64, update: impl FnOnce(&mut WindowSketch)) {
        use std::collections::btree_map::Entry;
        let (sketch, before) = match self.panes.entry(pane) {
            Entry::Occupied(entry) => {
                let sketch = entry.into_mut();
                let before = sketch.private_heap_bytes();
                (sketch, before)
            }
            Entry::Vacant(entry) => (entry.insert(WindowSketch::new(self.config)), 0),
        };
        update(sketch);
        self.sketch_bytes = self.sketch_bytes - before + sketch.private_heap_bytes();
    }

    #[cfg(feature = "benchmarks")]
    pub(super) fn pane_count(&self) -> usize {
        self.panes.len()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the branch-retained row and pane \
                                   visitors; local callback bodies remain analyzed")
    )]
    pub(super) fn admit<R: RetainedWindowRows>(
        &mut self,
        demand: usize,
        rows: &R,
        positions: Range<usize>,
    ) {
        for run in retained_runs(rows, positions) {
            let argument = run.arguments.demand(demand).first();
            match self.config {
                WindowSketchConfig::Distinct { .. } | WindowSketchConfig::TopK { .. } => {
                    argument.visit_sketch_keys(run.rows.clone(), |row, key| {
                        let position = run.first_position + row - run.rows.start;
                        let pane = self
                            .layout
                            .pane_of(rows.retained_row(position).timestamp.unix_nanos());
                        self.update_pane(pane, |sketch| sketch.admit_key(key));
                    });
                }
                WindowSketchConfig::Quantile { .. } => {
                    for row in run.rows.clone() {
                        let position = run.first_position + row - run.rows.start;
                        let retained = rows.retained_row(position);
                        if !argument.is_present(row) {
                            continue;
                        }
                        let pane = self.layout.pane_of(retained.timestamp.unix_nanos());
                        let value = argument
                            .number_at(row)
                            .verified("quantile accepts numeric arguments");
                        self.update_pane(pane, |sketch| sketch.admit_number(value));
                    }
                }
            }
        }
    }

    /// A sketch cannot subtract a row. Rebuild from survivors, which also discards expired panes.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the branch-retained row and pane \
                                   visitors; local callback bodies remain analyzed")
    )]
    pub(super) fn retain_after<R: RetainedWindowRows>(
        &mut self,
        demand: usize,
        rows: &R,
        removed: usize,
    ) {
        if removed == 0 {
            return;
        }
        self.clear();
        self.admit(demand, rows, removed..rows.retained());
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the branch-retained row and pane \
                                   visitors; local callback bodies remain analyzed")
    )]
    pub(super) fn evaluate<R: RetainedWindowRows>(
        &self,
        demand: usize,
        invocation: &WindowAggregateInvocation,
        output_type: &ArrowDataType,
        rows: &R,
    ) -> error_stack::Result<ArrayRef, WindowProcessorError> {
        let mut merged = WindowSketch::new(self.config);
        for pane in self.panes.values() {
            merged.merge(pane);
        }
        match merged {
            WindowSketch::Distinct(hll) => Ok(StdArc::new(Int64Array::from(vec![hll.estimate()?]))),
            WindowSketch::Quantile(centroids) => {
                let value = centroids.quantile(
                    invocation
                        .percentile
                        .verified("quantile invocations carry a percentage"),
                );
                if let Some(value) = value
                    && !value.is_finite()
                {
                    return Err(Report::new(WindowProcessorError::StatisticNotFinite {
                        function: WindowAggregateFunction::ApproxQuantile,
                    }));
                }
                Ok(StdArc::new(Float64Array::from(vec![value])))
            }
            WindowSketch::TopK(candidates) => {
                let k = match self.config {
                    WindowSketchConfig::TopK { k, .. } => Some(k),
                    _ => None,
                }
                .verified("a top-k sketch is built only from its top-k config");
                let mut ranked = candidates.counts.into_iter().collect::<Vec<_>>();
                ranked.sort_by(|(left_key, left_count), (right_key, right_count)| {
                    right_count
                        .cmp(left_count)
                        .then_with(|| left_key.cmp(right_key))
                });
                ranked.truncate(k.get());
                let mut pending = BTreeMap::new();
                for (index, (key, _)) in ranked.iter().enumerate() {
                    pending.insert(key.as_slice(), index);
                }
                let mut found = vec![None; ranked.len()];
                for position in 0..rows.retained() {
                    let retained = rows.retained_row(position);
                    let column = retained.arguments.demand(demand).first();
                    if let Some(key) = column.sketch_key(retained.row)
                        && let Some(index) = pending.remove(key.as_slice())
                    {
                        // Keep candidate values columnar by slicing their original Arrow column.
                        found[index] = Some(column.slice(retained.row));
                        if pending.is_empty() {
                            break;
                        }
                    }
                }
                let arrays = found
                    .into_iter()
                    .map(|array| {
                        array.verified(
                            "every frequency candidate came from a retained row of this demand",
                        )
                    })
                    .collect::<Vec<ArrayRef>>();
                let item = match output_type {
                    ArrowDataType::List(item) => Some(item),
                    _ => None,
                }
                .verified("top-k compiles to a list of its argument type");
                let values = if arrays.is_empty() {
                    new_empty_array(item.data_type())
                } else {
                    let refs = arrays
                        .iter()
                        .map(|array| array.as_ref())
                        .collect::<Vec<_>>();
                    concat_arrow_arrays(&refs)
                        .change_context(WindowProcessorError::BuildAggregateOutput)?
                };
                let length = i32::try_from(values.len()).assured("top-k capacity is at most 4096");
                Ok(StdArc::new(
                    ListArray::try_new(
                        item.clone(),
                        OffsetBuffer::new(ScalarBuffer::from(vec![0, length])),
                        values,
                        None,
                    )
                    .change_context(WindowProcessorError::BuildAggregateOutput)?,
                ))
            }
        }
    }
}

#[derive(Debug, Clone)]
struct HyperLogLog {
    precision: u8,
    registers: Vec<u8>,
}

impl HyperLogLog {
    fn new(precision: u8) -> Self {
        Self {
            precision,
            registers: vec![0; 1_usize << precision],
        }
    }
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the branch-retained row and pane \
                                   visitors; local callback bodies remain analyzed")
    )]
    /// Non-security BLAKE3: distributes sketch registers for approximate cardinality.
    fn admit(&mut self, key: &[u8]) {
        let digest = blake3::hash(key);
        let hash = u64::from_le_bytes(
            digest.as_bytes()[..8]
                .try_into()
                .assured("a BLAKE3 digest has eight initial bytes"),
        );
        let suffix_bits = 64_u8
            .checked_sub(self.precision)
            .assured("validated HLL precision is between 4 and 16");
        let index =
            usize::try_from(hash >> suffix_bits).assured("HLL precision is at most 16 bits");
        let remaining = hash << self.precision;
        let rank = (remaining.leading_zeros() + 1).min(u32::from(suffix_bits) + 1);
        self.registers[index] =
            self.registers[index].max(u8::try_from(rank).assured("HLL rank is at most 65"));
    }
    fn merge(&mut self, other: &Self) {
        for (left, right) in self.registers.iter_mut().zip(&other.registers) {
            *left = (*left).max(*right);
        }
    }
    fn estimate(&self) -> error_stack::Result<i64, WindowProcessorError> {
        let m: f64 = self.registers.len().approx_into();
        let zeros = self.registers.iter().filter(|rank| **rank == 0).count();
        let inverse_sum: f64 = self
            .registers
            .iter()
            .map(|rank| 2_f64.powi(-i32::from(*rank)))
            .sum();
        let alpha = 0.7213 / (1.0 + 1.079 / m);
        let raw = alpha * m * m / inverse_sum;
        let corrected = if raw <= 2.5 * m && zeros > 0 {
            let zero_count: f64 = zeros.approx_into();
            m * (m / zero_count).ln()
        } else {
            raw
        };
        corrected
            .round()
            .checked_approx_into()
            .ok_or_else(|| Report::new(WindowProcessorError::SketchEstimateOverflow))
    }
}

#[derive(Debug, Clone)]
struct BoundedTDigest {
    capacity: usize,
    centroids: SortedVec<Centroid>,
}

/// The centroids a digest holds beyond its capacity between an insertion and its compression.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "admit and merge insert one centroid at a time and compress after each, so a \
                  digest holds at most one centroid beyond its capacity"
    )
)]
const CENTROIDS_BEFORE_COMPRESSION: usize = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Centroid {
    mean: OrderedFloat<f64>,
    weight: u64,
}

impl BoundedTDigest {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            centroids: SortedVec::with_capacity(
                capacity
                    .checked_add(CENTROIDS_BEFORE_COMPRESSION)
                    .assured("validated centroid capacity is at most 4096"),
            ),
        }
    }
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies the branch-retained row and pane \
                                   visitors; local callback bodies remain analyzed")
    )]
    fn admit(&mut self, value: f64) {
        self.centroids.insert(Centroid {
            mean: OrderedFloat(value),
            weight: 1,
        });
        self.compress();
    }
    fn merge(&mut self, other: &Self) {
        for centroid in other.centroids.iter() {
            self.centroids.insert(*centroid);
            self.compress();
        }
    }
    fn compress(&mut self) {
        while self.centroids.len() > self.capacity {
            let total = self.centroids.iter().fold(0_u64, |count, centroid| {
                count
                    .checked_add(centroid.weight)
                    .assured("a branch cannot admit 2^64 rows")
            });
            let total: f64 = total.approx_into();
            let capacity: f64 = self.capacity.approx_into();
            let mut before = 0_u64;
            let mut best: Option<(usize, f64)> = None;
            for (index, pair) in self.centroids.windows(2).enumerate() {
                let combined = pair[0]
                    .weight
                    .checked_add(pair[1].weight)
                    .assured("a branch cannot admit 2^64 rows");
                let midpoint = before.approx_into::<f64>() + combined.approx_into::<f64>() / 2.0;
                let quantile = midpoint / total;
                // The t-digest scale permits larger centroids near the median and preserves
                // smaller ones at the tails. The capacity cap is enforced even for an adversarial
                // distribution by merging the least costly adjacent pair.
                let allowance = (4.0 * total * quantile * (1.0 - quantile) / capacity).max(1.0);
                let gap = (pair[1].mean.0 * 0.5 - pair[0].mean.0 * 0.5).abs();
                let pressure = (combined.approx_into::<f64>() / allowance).max(1.0);
                let cost = gap * pressure / allowance;
                if best
                    .as_ref()
                    .is_none_or(|(_, score)| cost.total_cmp(score) == Ordering::Less)
                {
                    best = Some((index, cost));
                }
                before = before
                    .checked_add(pair[0].weight)
                    .assured("a branch cannot admit 2^64 rows");
            }
            let pair = best
                .map(|(index, _)| index)
                .assured("more than one centroid exists above the minimum capacity of 32");
            let right = self.centroids.remove_index(pair + 1);
            let left = self.centroids.remove_index(pair);
            let weight = left
                .weight
                .checked_add(right.weight)
                .assured("a branch cannot admit 2^64 rows");
            let total_weight: f64 = weight.approx_into();
            let left_fraction: f64 = left.weight.approx_into::<f64>() / total_weight;
            let right_fraction: f64 = right.weight.approx_into::<f64>() / total_weight;
            self.centroids.insert(Centroid {
                mean: OrderedFloat(left.mean.0 * left_fraction + right.mean.0 * right_fraction),
                weight,
            });
        }
    }
    fn quantile(&self, percentage: f64) -> Option<f64> {
        let total = self.centroids.iter().fold(0_u64, |count, centroid| {
            count
                .checked_add(centroid.weight)
                .assured("a branch cannot admit 2^64 rows")
        });
        let rank = QuantileRank::new(percentage, total)?;
        let lower_rank = rank
            .lower()
            .checked_approx_into::<u64>()
            .verified("a retained window's percentile rank fits U64");
        let upper_rank = rank
            .upper()
            .checked_approx_into::<u64>()
            .verified("a retained window's percentile rank fits U64");
        let lower = self
            .value_at_rank(lower_rank)
            .verified("the lower percentile rank is inside the retained centroids");
        if lower_rank == upper_rank {
            return Some(lower);
        }
        let upper = self
            .value_at_rank(upper_rank)
            .verified("the upper percentile rank is inside the retained centroids");
        Some(rank.interpolate(lower, upper))
    }

    fn value_at_rank(&self, rank: u64) -> Option<f64> {
        let mut before = 0_u64;
        // The validated capacity bounds this ordered rank scan to at most 4096 centroids.
        for centroid in self.centroids.iter() {
            let after = before
                .checked_add(centroid.weight)
                .assured("a branch cannot admit 2^64 rows");
            if rank < after {
                return Some(centroid.mean.0);
            }
            before = after;
        }
        None
    }
}

#[derive(Debug, Clone)]
struct FrequencyCandidates {
    capacity: usize,
    counts: BTreeMap<Vec<u8>, u64>,
    key_bytes: u64,
}

impl FrequencyCandidates {
    fn private_heap_bytes(&self) -> u64 {
        self.key_bytes
            + crate::std_collection_memory::btree_map_bytes::<Vec<u8>, u64>(self.counts.len())
                .assured("the resident candidate index fits memory")
    }

    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            counts: BTreeMap::new(),
            key_bytes: 0,
        }
    }
    fn admit_borrowed(&mut self, key: &[u8]) {
        if let Some(count) = self.counts.get_mut(key) {
            *count = count
                .checked_add(1)
                .assured("a branch cannot admit 2^64 rows");
            return;
        }
        if self.counts.len() < self.capacity {
            self.insert(key.to_vec(), 1);
            return;
        }
        self.decrement(1);
    }
    fn add(&mut self, key: Vec<u8>, weight: u64) {
        if let Some(count) = self.counts.get_mut(&key) {
            *count = count
                .checked_add(weight)
                .assured("a branch cannot admit 2^64 rows");
            return;
        }
        if self.counts.len() < self.capacity {
            self.insert(key, weight);
            return;
        }
        let minimum = self
            .counts
            .values()
            .copied()
            .min()
            .assured("a full frequency sketch has candidates");
        let decrement = minimum.min(weight);
        self.decrement(decrement);
        if weight > decrement {
            self.add(key, weight - decrement);
        }
    }
    fn insert(&mut self, key: Vec<u8>, weight: u64) {
        self.key_bytes += super::super::state_memory::slots::<u8>(key.capacity());
        self.counts.insert(key, weight);
    }

    fn decrement(&mut self, by: u64) {
        let key_bytes = &mut self.key_bytes;
        self.counts.retain(|key, count| {
            *count = count
                .checked_sub(by)
                .verified("the decrement is bounded by the minimum count");
            if *count == 0 {
                *key_bytes -= super::super::state_memory::slots::<u8>(key.capacity());
            }
            *count > 0
        });
    }

    fn merge(&mut self, other: &Self) {
        for (key, count) in &other.counts {
            self.add(key.clone(), *count);
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    /// Retained rows in admission order, standing in for the window's retained queue.
    struct Retained(Vec<WindowRow>);

    impl RetainedWindowRows for Retained {
        fn retained(&self) -> usize {
            self.0.len()
        }

        fn retained_row(&self, position: usize) -> &WindowRow {
            &self.0[position]
        }
    }

    /// One generated step of a sketch window: admit a batch of rows, or step past the oldest.
    #[derive(Debug, bolero::TypeGenerator)]
    enum PaneStep {
        Admit {
            #[generator(bolero::generator::produce_with::<Vec<PaneRow>>().len(0_usize..=24))]
            rows: Vec<PaneRow>,
        },
        Retract {
            count: u8,
        },
    }

    /// A generated row: the pane it falls in, its position within the pane and its argument.
    #[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
    struct PaneRow {
        pane: u8,
        offset: u8,
        value: Option<i8>,
    }

    /// A generated window: which sketch it keeps and the steps it takes.
    #[derive(Debug, bolero::TypeGenerator)]
    struct PaneCase {
        sketch: u8,
        #[generator(bolero::generator::produce_with::<Vec<PaneStep>>().len(0_usize..=12))]
        steps: Vec<PaneStep>,
    }

    const PANE_NANOS: i64 = 1_000;

    fn layout() -> WindowPaneLayout {
        WindowPaneLayout {
            pane_nanos: PANE_NANOS,
            maximum_panes: 8,
        }
    }

    fn config(selector: u8) -> WindowSketchConfig {
        let capacity = NonZeroUsize::new(32).verified("32 is not zero");
        match selector % 3 {
            0 => WindowSketchConfig::Distinct { precision: 4 },
            1 => WindowSketchConfig::Quantile { capacity },
            _ => WindowSketchConfig::TopK {
                k: NonZeroUsize::new(2).verified("2 is not zero"),
                capacity,
            },
        }
    }

    /// The single-demand plan of the sketch aggregate `config` keeps over an `I64` argument.
    fn plan(config: WindowSketchConfig) -> WindowAccumulatorPlan {
        let (set, output) = match config {
            WindowSketchConfig::Distinct { .. } => (
                "SET x = APPROX_COUNT_DISTINCT(input.latency, 4)",
                ParseAsType::I64,
            ),
            WindowSketchConfig::Quantile { .. } => (
                "SET x = APPROX_QUANTILE(input.latency, 50, 32)",
                ParseAsType::F64,
            ),
            WindowSketchConfig::TopK { .. } => (
                "SET x = APPROX_TOP_K(input.latency, 2, 32)",
                ParseAsType::Vec {
                    element: Box::new(ParseAsType::I64),
                },
            ),
        };
        crate::runtime::test_fixtures::window_plan(set, ParseAsType::I64, &[("x", output)])
    }

    /// Append one argument batch's rows to the retained queue.
    fn append(retained: &mut Retained, plan: &WindowAccumulatorPlan, rows: &[PaneRow]) {
        let values: Int64Array = rows.iter().map(|row| row.value.map(i64::from)).collect();
        let array: ArrayRef = StdArc::new(values);
        let arguments = Arc::new(
            WindowArgumentColumns::new(plan, vec![WindowArguments::Single(array)], rows.len())
                .verified("the generated column has the plan's argument type and row count"),
        );
        for (row, generated) in rows.iter().enumerate() {
            let nanos = i64::from(generated.pane) * PANE_NANOS + i64::from(generated.offset) * 3;
            let sequence = u64::try_from(retained.0.len()).assured("test windows hold few rows");
            retained.0.push(WindowRow {
                sequence,
                timestamp: Timestamp::from_unix_nanos(nanos),
                arguments: Arc::clone(&arguments),
                row,
            });
        }
    }

    /// Each pane holds an empty sketch that admitted the pane's retained rows in order.
    fn reference(config: WindowSketchConfig, retained: &Retained) -> BTreeMap<i64, WindowSketch> {
        let mut panes = BTreeMap::new();
        for position in 0..retained.retained() {
            let row = retained.retained_row(position);
            let argument = row.arguments.demand(0).first();
            let pane = layout().pane_of(row.timestamp.unix_nanos());
            match config {
                WindowSketchConfig::Quantile { .. } => {
                    if let Some(value) = argument.number_at(row.row) {
                        panes
                            .entry(pane)
                            .or_insert_with(|| WindowSketch::new(config))
                            .admit_number(value);
                    }
                }
                WindowSketchConfig::Distinct { .. } | WindowSketchConfig::TopK { .. } => {
                    if let Some(key) = argument.sketch_key(row.row) {
                        panes
                            .entry(pane)
                            .or_insert_with(|| WindowSketch::new(config))
                            .admit_key(&key);
                    }
                }
            }
        }
        panes
    }

    /// Debug renders every register, centroid and candidate count, and f64 values round trip.
    fn rendered(panes: &BTreeMap<i64, WindowSketch>) -> String {
        format!("{panes:?}")
    }

    /// Admitting rows in runs and stepping past the oldest rows leaves every pane equal to an empty
    /// sketch that admitted exactly that pane's retained rows, in order: a pane is created by its
    /// first admitted row, once, and no pane exists without a contributing row.
    #[test]
    fn bolero_pane_sketches_equal_per_pane_admission() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .with_type::<PaneCase>()
            .for_each(|case| {
                let config = config(case.sketch);
                let plan = plan(config);
                let mut sketches = PaneSketches::new(config, layout());
                let mut retained = Retained(Vec::new());
                for step in &case.steps {
                    match step {
                        PaneStep::Admit { rows } => {
                            let start = retained.retained();
                            append(&mut retained, &plan, rows);
                            sketches.admit(0, &retained, start..retained.retained());
                        }
                        PaneStep::Retract { count } => {
                            let removed = usize::from(*count).min(retained.retained());
                            sketches.retain_after(0, &retained, removed);
                            retained.0.drain(..removed);
                        }
                    }
                    assert_eq!(
                        rendered(&sketches.panes),
                        rendered(&reference(config, &retained))
                    );
                }
            });
    }

    #[test]
    fn a_pane_sketch_is_created_by_its_first_row_and_admits_every_later_row() {
        for selector in 0..3 {
            let config = config(selector);
            let plan = plan(config);
            let mut sketches = PaneSketches::new(config, layout());
            let mut retained = Retained(Vec::new());
            let rows = [
                PaneRow {
                    pane: 2,
                    offset: 0,
                    value: Some(7),
                },
                PaneRow {
                    pane: 2,
                    offset: 1,
                    value: Some(7),
                },
                PaneRow {
                    pane: 3,
                    offset: 0,
                    value: None,
                },
                PaneRow {
                    pane: 2,
                    offset: 2,
                    value: Some(-3),
                },
            ];
            append(&mut retained, &plan, &rows);
            sketches.admit(0, &retained, 0..2);
            sketches.admit(0, &retained, 2..4);
            // An absent argument contributes nothing, so its pane never gets a sketch.
            assert_eq!(sketches.panes.keys().copied().collect::<Vec<_>>(), vec![2]);
            assert_eq!(
                rendered(&sketches.panes),
                rendered(&reference(config, &retained))
            );
        }
    }

    #[test]
    fn hll_merges_registers_and_tracks_distinct_count_with_bounded_error() {
        let mut whole = HyperLogLog::new(12);
        let mut left = HyperLogLog::new(12);
        let mut right = HyperLogLog::new(12);
        for value in 0_u64..10_000 {
            let key = value.to_le_bytes();
            whole.admit(&key);
            if value % 2 == 0 {
                left.admit(&key);
            } else {
                right.admit(&key);
            }
        }
        left.merge(&right);
        assert_eq!(left.registers, whole.registers);
        let estimate = whole
            .estimate()
            .verified("ten thousand distinct keys fit I64");
        assert!((estimate - 10_000).abs() < 500);
        assert_eq!(HyperLogLog::new(12).estimate().verified("zero fits I64"), 0);
    }

    #[test]
    fn bounded_centroids_merge_and_approximate_the_median() {
        let mut left = BoundedTDigest::new(256);
        let mut right = BoundedTDigest::new(256);
        for value in 0_u64..10_000 {
            if value % 2 == 0 {
                left.admit(value.approx_into());
            } else {
                right.admit(value.approx_into());
            }
        }
        left.merge(&right);
        assert!(left.centroids.len() <= 256);
        let median = left.quantile(50.0).verified("the test admitted values");
        assert!((median - 4_999.5).abs() < 200.0, "median {median}");
        assert_eq!(BoundedTDigest::new(256).quantile(50.0), None);
    }

    #[test]
    fn t_digest_preserves_duplicate_heavy_median_and_adversarial_upper_tail() {
        let mut digest = BoundedTDigest::new(128);
        for _ in 0..9_000 {
            digest.admit(0.0);
        }
        for offset in 0..1_000_u64 {
            digest.admit(1_000_000_000.0 + offset.approx_into::<f64>());
        }
        assert!(digest.centroids.len() <= 128);
        assert_eq!(digest.quantile(50.0), Some(0.0));
        let upper = digest
            .quantile(95.0)
            .verified("the test admitted ten thousand values");
        assert!(
            (upper - 1_000_000_499.5).abs() < 150.0,
            "upper tail {upper}"
        );
    }

    #[test]
    fn bounded_frequency_candidates_keep_heavy_hitters_after_merge() {
        let mut left = FrequencyCandidates::new(16);
        let mut right = FrequencyCandidates::new(16);
        for _ in 0..100 {
            left.admit_borrowed(b"hot");
        }
        for _ in 0..80 {
            right.admit_borrowed(b"warm");
        }
        for value in 0_u16..200 {
            let key = value.to_le_bytes().to_vec();
            if value % 2 == 0 {
                left.admit_borrowed(&key);
            } else {
                right.admit_borrowed(&key);
            }
        }
        left.merge(&right);
        assert!(left.counts.len() <= 16);
        let hot = left
            .counts
            .get(b"hot".as_slice())
            .verified("a 100/380 item exceeds the 1/17 heavy-hitter threshold");
        let warm = left
            .counts
            .get(b"warm".as_slice())
            .verified("an 80/380 item exceeds the 1/17 heavy-hitter threshold");
        let hot_error = 100_u64
            .checked_sub(*hot)
            .verified("Misra-Gries counts do not overestimate");
        let warm_error = 80_u64
            .checked_sub(*warm)
            .verified("Misra-Gries counts do not overestimate");
        assert!(hot_error <= 23);
        assert!(warm_error <= 23);
    }

    #[test]
    fn borrowed_frequency_admission_matches_owned_candidates() {
        let mut borrowed = FrequencyCandidates::new(3);
        let mut owned = FrequencyCandidates::new(3);
        for key in [b"a".as_slice(), b"b", b"a", b"c", b"d", b"a", b"e"] {
            borrowed.admit_borrowed(key);
            owned.add(key.to_vec(), 1);
        }
        assert_eq!(borrowed.counts, owned.counts);
    }
}
