//! Correlators, and records that wait in a branch of one, for the tests of its saved copies.
//!
//! Layer: harness.
//! - **Owns.** One fixed and one generated correlator as far as a saved copy knows it, the template
//!   of a unit that runs the fixed one, records that arrive together, a branch that keeps them
//!   waiting, a store and a staging area of a test's own, and comparing the records a copy made wait
//!   with the ones it was taken of, bit for bit.
//! - **Depends on.** The typed column generators, the production waiting state with its publisher,
//!   the key programs and templates of processors, and the copy's layout.
//! - **Must not know.** How a copy is framed, or what a test asserts about one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "builds test-only waiting records")
)]

use std::{num::NonZeroUsize, time::Duration};

use ahash::HashMap;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Entropy};
use nervix_execution::{ExecutionConfig, Executor, MemoryClass, OperationLimits};
use nervix_models::{
    CheckpointLineage, CheckpointRevision, CorrelationTimeoutAction, CorrelationTimeoutPolicy,
    CorrelatorMatchPolicy, CorrelatorSide, LocalDatabase, LocalDatabaseFailures, ModelKind,
    ModelName, NodeRef, NodeUnitRef, ParseAsType, RelayName, SchemaFingerprint,
    SettingDefinition as _, Timestamp, Unit,
};
use nervix_primitives::sync::{Arc, StdArc};
use tempfile::TempDir;
use ubyte::ByteUnit;

use super::{
    CorrelatorSnapshotError, CorrelatorStateLayout, ObservedRelay, PublishedCorrelatorRecords,
    ReplicatedCorrelatorState, WaitingRecords, WaitingRecordsPublisher, frame, whole_copy_share,
};
use crate::{
    runtime::{
        BranchKey, BranchTemplate, CorrelationKeyValue, CorrelatorBranchState,
        CorrelatorPendingMessage, HeldCorrelatorRecord, HeldRowsSnapshot, NewRowRoots,
        PersistedRuntimeStateEntry, RelayBoundaryServices, RelayMessage,
        RelayProcessorOperationTemplate, RelayProcessorOutputsTemplate,
        RelayProcessorRelayTemplate, RelayRecordBatch, ReorderKeyPart, RestoreStagingMaxBytes,
        Runtime, RuntimePersistenceError, RuntimeState, RuntimeStatePlacement, RuntimeStateStore,
        VmTypedArray, WorkOrigin,
        arrow_column_cases::{generated_columns, generated_schema_type},
        compile_correlator_key_programs,
        processor_key_columns::named_key_part,
        snapshot_staging::{SnapshotStaging, SnapshotStagingLimits},
        state_memory,
        test_fixtures::{
            OptionalTestField, domain, held_domain_clock, junction_branch_template, named,
            string_branch_key, test_correlation_key_plan, test_optional_schema,
        },
    },
    runtime_ack::{AckRootTracker, AckSet},
    runtime_schema::{
        CompiledSchema, RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow, RuntimeValue,
        RuntimeValueColumn,
    },
};

/// The text column of a generated schema whose every row holds the correlator's padding, so that a
/// few records take more than one section.
const PADDING: &str = "padding";

/// The correlator every fixture runs, and the relay the unit of orders and payments sends an order
/// on to whose payment never came.
pub(in crate::runtime) const SETTLE_ORDERS: &str = "settle_orders";
pub(in crate::runtime) const UNPAID: &str = "unpaid";

/// One correlator as its saved copies know it: what its sides read, what its records wait under
/// and observe as they arrive, and the branch they wait in.
pub(in crate::runtime) struct Correlator {
    left: Arc<CompiledSchema>,
    right: Arc<CompiledSchema>,
    key: Arc<CompiledSchema>,
    observed: Vec<ObservedSchema>,
    padding: usize,
    pub(super) layout: Arc<CorrelatorStateLayout>,
    pub(in crate::runtime) branch: Option<BranchKey>,
}

/// A materialized relay the correlator declares.
struct ObservedSchema {
    relay: RelayName,
    schema: Arc<CompiledSchema>,
}

/// Records of one side that arrived together, so they share their columns, the time they arrived
/// at and what they observed.
pub(super) struct Arrival {
    pub(super) side: CorrelatorSide,
    pub(super) received_at: Timestamp,
    pub(super) records: Vec<ArrivingRecord>,
    pub(super) observed: HashMap<String, RuntimeValue>,
}

/// One arriving record and the key it waits under.
pub(super) struct ArrivingRecord {
    pub(super) row: RuntimeRow,
    pub(super) key: CorrelationKeyValue,
}

/// One branch of a correlator as its task holds it: the records it keeps waiting, the copies it
/// publishes of them, and the roots the records hold.
pub(super) struct Branch {
    pub(super) state: CorrelatorBranchState,
    pub(super) publisher: WaitingRecordsPublisher,
    pub(super) tracker: Arc<AckRootTracker>,
    key: Option<BranchKey>,
}

/// The records a branch keeps waiting now, as its publications read them.
pub(super) struct Waiting {
    pub(super) left: HeldRowsSnapshot<HeldCorrelatorRecord>,
    pub(super) right: HeldRowsSnapshot<HeldCorrelatorRecord>,
}

/// A state store and a staging area, which end with the test that opened them.
pub(super) struct Storage {
    pub(super) store: Arc<RuntimeStateStore>,
    pub(super) staging: SnapshotStaging,
    _directories: [TempDir; 2],
}

impl ObservedSchema {
    fn new(relay: &str, schema: Arc<CompiledSchema>) -> Self {
        Self {
            relay: named(relay),
            schema,
        }
    }
}

impl Correlator {
    fn new(
        sides: [Arc<CompiledSchema>; 2],
        key: Arc<CompiledSchema>,
        observed: Vec<ObservedSchema>,
        padding: usize,
        branch: Option<BranchKey>,
    ) -> Self {
        let [left, right] = sides;
        let mut schemas = Vec::with_capacity(observed.len());
        for relay in &observed {
            schemas.push(relay.schema.arrow_schema());
        }
        let relays = observed
            .iter()
            .zip(&schemas)
            .map(|(observed, schema)| ObservedRelay {
                relay: &observed.relay,
                schema,
            });
        let layout = Arc::new(CorrelatorStateLayout::new(&left, &right, &key, relays));
        Self {
            left,
            right,
            key,
            observed,
            padding,
            layout,
            branch,
        }
    }

    /// Orders and payments that meet under one order number and an optional region, while each
    /// observes the discounts table as it arrives.
    pub(in crate::runtime) fn orders_and_payments() -> Self {
        Self::orders_and_payments_of("acme")
    }

    /// The same in the branch of `tenant`.
    pub(super) fn orders_and_payments_of(tenant: &str) -> Self {
        let orders = test_optional_schema(&[
            required("order_id", ParseAsType::String),
            required("amount", ParseAsType::I64),
            optional("note", ParseAsType::String),
        ]);
        let payments = test_optional_schema(&[
            required("order_id", ParseAsType::String),
            required("amount", ParseAsType::I64),
        ]);
        let key = test_optional_schema(&order_key_fields());
        let discounts = ObservedSchema::new(
            "discounts",
            test_optional_schema(&[
                required("percent", ParseAsType::I64),
                optional("label", ParseAsType::String),
            ]),
        );
        Self::new(
            [orders, payments],
            key,
            vec![discounts],
            0,
            string_branch_key("tenant", tenant),
        )
    }

    /// The unit of [`Self::orders_and_payments`], as a schedule binds it. Its branches keep an order
    /// `max_time` for its payment and then send it on to [`UNPAID`], which `unpaid` serves. A
    /// payment they drop, and no route carries a pair on.
    pub(in crate::runtime) fn template(
        &self,
        max_time: Duration,
        unpaid: Arc<RelayBoundaryServices>,
    ) -> BranchTemplate {
        let settle_orders = named::<ModelName>(SETTLE_ORDERS);
        let mut template = junction_branch_template(SETTLE_ORDERS, "orders");
        let node = NodeRef::new(ModelKind::Correlator, RelayName::from(&settle_orders));
        template.owner = NodeUnitRef::new(node, Unit::SINGLE);
        template.relays.insert(
            named(UNPAID),
            RelayProcessorRelayTemplate { services: unpaid },
        );
        let correlate_by =
            test_correlation_key_plan("INHERIT order_id", "INHERIT order_id", &order_key_fields());
        let key_programs = compile_correlator_key_programs(
            &settle_orders,
            &correlate_by,
            &self.left,
            &self.right,
            None,
            nervix_vm::VmSettings::default(),
        )
        .assured("both sides carry the order number the key inherits");
        let processor = template
            .processors
            .get_mut(&settle_orders)
            .assured("the template declares its one processor");
        processor.kind = ModelKind::Correlator;
        processor.input_relays = vec![named("orders"), named("payments")];
        processor.operation = RelayProcessorOperationTemplate::Correlator {
            output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
            left_relays: vec![named("orders")],
            right_relays: vec![named("payments")],
            correlate_by,
            match_policy: CorrelatorMatchPolicy::Earliest,
            max_time,
            timeout_policy: CorrelationTimeoutPolicy {
                left: CorrelationTimeoutAction::SendTo {
                    relay: named(UNPAID),
                },
                right: CorrelationTimeoutAction::Drop,
            },
            compiled_key_programs: Some(key_programs),
            compiled_output_programs: Vec::new(),
            state_layout: Some(self.layout.clone()),
        };
        template
    }

    /// The schemas of the relays a unit of this correlator reads and writes, as its domain's
    /// routing carries them.
    pub(in crate::runtime) fn relay_schemas(&self) -> HashMap<RelayName, Arc<CompiledSchema>> {
        HashMap::from_iter([
            (named("orders"), self.left.clone()),
            (named("payments"), self.right.clone()),
            (named(UNPAID), self.left.clone()),
        ])
    }

    /// The key a record of order `order` waits under, without a region.
    pub(super) fn order_key(order: &str) -> CorrelationKeyValue {
        CorrelationKeyValue::new(vec![
            ReorderKeyPart::Utf8(order.to_owned()),
            ReorderKeyPart::Null,
        ])
    }

    /// The rows of one batch of `side` that arrives `received_at` nanoseconds in, one for each of
    /// `orders`. Each carries its position as its amount, and an order's odd positions have no
    /// note.
    pub(super) fn rows(
        &self,
        side: CorrelatorSide,
        received_at: i64,
        orders: &[&str],
    ) -> Vec<RuntimeRow> {
        let numbers: ArrayRef = StdArc::new(StringArray::from(orders.to_vec()));
        let mut amounts = Vec::with_capacity(orders.len());
        let mut notes = Vec::with_capacity(orders.len());
        for (position, order) in orders.iter().enumerate() {
            amounts.push(i64::try_from(position).verified("a test arrival has a few records"));
            notes.push((position % 2 == 0).then(|| format!("note of {order}")));
        }
        let amounts: ArrayRef = StdArc::new(Int64Array::from(amounts));
        let notes: ArrayRef = StdArc::new(StringArray::from(notes));
        let columns = match side {
            CorrelatorSide::Left => vec![numbers, amounts, notes],
            CorrelatorSide::Right => vec![numbers, amounts],
        };
        let batch = Arc::new(Self::batch(self.side(side), columns));
        let received_at = Timestamp::from_unix_nanos(received_at);
        let mut rows = Vec::with_capacity(orders.len());
        for position in 0..orders.len() {
            let metadata =
                RuntimeRecordMetadata::from_ingested_at_watermarks(received_at, received_at);
            rows.push(
                RuntimeRow::new(batch.clone(), position, metadata).assured("every order has a row"),
            );
        }
        rows
    }

    /// The same rows as one batch of `side` that its relay delivers to the branch, for whose rows
    /// nobody waits.
    pub(in crate::runtime) fn delivered(
        &self,
        side: CorrelatorSide,
        received_at: i64,
        orders: &[&str],
    ) -> RelayRecordBatch {
        let mut messages = Vec::with_capacity(orders.len());
        for record in self.rows(side, received_at, orders) {
            messages.push(RelayMessage {
                key: self.branch.clone(),
                record,
                acks: AckSet::empty(),
            });
        }
        RelayRecordBatch::from_messages(self.side(side).clone(), messages)
            .assured("the rows were built with the schema of their side")
    }

    /// The same rows, each under the key of its order and having observed nothing.
    pub(super) fn arrival(
        &self,
        side: CorrelatorSide,
        received_at: i64,
        orders: &[&str],
    ) -> Arrival {
        let rows = self.rows(side, received_at, orders);
        let mut records = Vec::with_capacity(orders.len());
        for (row, order) in rows.into_iter().zip(orders) {
            records.push(ArrivingRecord {
                row,
                key: Self::order_key(order),
            });
        }
        Arrival {
            side,
            received_at: Timestamp::from_unix_nanos(received_at),
            records,
            observed: HashMap::default(),
        }
    }

    /// A correlator of generated schemas: nested lists, optional fields and every scalar type on
    /// each side, in the key and, but for `BYTES`, in up to two materialized relays.
    pub(super) fn generated(arbitrary: &mut Arbitrary<'_>) -> Self {
        let left = generated_schema(arbitrary, HoldsBytes::Allowed);
        let right = generated_schema(arbitrary, HoldsBytes::Allowed);
        let key = generated_schema(arbitrary, HoldsBytes::Allowed);
        let relays = arbitrary.entropy().count(2);
        let mut observed = Vec::with_capacity(relays);
        for relay in ["profiles", "limits"].into_iter().take(relays) {
            // The registry refuses a materialized relay with a `BYTES` field.
            let schema = generated_schema(arbitrary, HoldsBytes::Refused);
            observed.push(ObservedSchema::new(relay, schema));
        }
        let padding = arbitrary.entropy().pick([0, 40, 2049]);
        let branch = if arbitrary.entropy().flag() {
            string_branch_key("tenant", arbitrary.entropy().pick(["", "acme", "é"]))
        } else {
            None
        };
        Self::new([left, right], key, observed, padding, branch)
    }

    /// Up to twelve records that arrive together on either side.
    pub(super) fn generated_arrival(&self, arbitrary: &mut Arbitrary<'_>) -> Arrival {
        let side = arbitrary.entropy().pick(CorrelatorSide::BOTH);
        self.generated_arrival_on(arbitrary, side)
    }

    /// Up to twelve records of `side` that arrive together, with generated values in every column.
    /// The records of some arrivals share one key, and some arrivals observe values.
    fn generated_arrival_on(&self, arbitrary: &mut Arbitrary<'_>, side: CorrelatorSide) -> Arrival {
        let rows = arbitrary
            .entropy()
            .count(11)
            .checked_add(1)
            .verified("at most twelve records arrive together");
        let batch = Arc::new(self.generated_batch(arbitrary, self.side(side), rows));
        let key_batch = self.generated_batch(arbitrary, &self.key, rows);
        let mut key_columns = Vec::new();
        for column in key_batch.batch().columns() {
            let typed = VmTypedArray::try_from_array_ref(StdArc::clone(column))
                .assured("a generated key column has a declared type");
            key_columns.push(typed);
        }
        let one_key = arbitrary.entropy().flag();
        let mut records = Vec::with_capacity(rows);
        for row in 0..rows {
            let key_row = if one_key { 0 } else { row };
            let mut parts = Vec::with_capacity(key_columns.len());
            for column in &key_columns {
                parts.push(named_key_part(column, key_row));
            }
            let first = arbitrary.entropy().any_i64();
            let second = arbitrary.entropy().any_i64();
            let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(
                Timestamp::from_unix_nanos(first.min(second)),
                Timestamp::from_unix_nanos(first.max(second)),
            );
            records.push(ArrivingRecord {
                row: RuntimeRow::new(batch.clone(), row, metadata).assured("the row was generated"),
                key: CorrelationKeyValue::new(parts),
            });
        }
        let observed = if arbitrary.entropy().flag() {
            self.generated_observation(arbitrary)
        } else {
            HashMap::default()
        };
        Arrival {
            side,
            received_at: Timestamp::from_unix_nanos(arbitrary.entropy().any_i64()),
            records,
            observed,
        }
    }

    /// Pairs a generated one of the records that wait in `branch` with a partner that arrives on
    /// the other side. Every record under its key leaves, so what stays has gaps.
    pub(super) fn generated_pair(&self, arbitrary: &mut Arbitrary<'_>, branch: &mut Branch) {
        let waiting = Waiting::of(branch);
        let mut records = Vec::new();
        for record in waiting.left.entries() {
            records.push((CorrelatorSide::Left, record));
        }
        for record in waiting.right.entries() {
            records.push((CorrelatorSide::Right, record));
        }
        let count = NonZeroUsize::new(records.len()).assured("a record waits in the branch");
        let (side, record) = records[arbitrary.entropy().index(count)];
        let mut partner = self.generated_arrival_on(arbitrary, side.opposite());
        partner.records.truncate(1);
        for arriving in &mut partner.records {
            arriving.key = record.key.clone();
        }
        let policy = arbitrary.entropy().pick([
            CorrelatorMatchPolicy::Earliest,
            CorrelatorMatchPolicy::Latest,
        ]);
        let (left, right) = branch.pair(policy, partner);
        left.message.acks.ack_success();
        right.message.acks.ack_success();
    }

    /// The values one arrival finds in the materialized relays, which has no entry for a null.
    fn generated_observation(
        &self,
        arbitrary: &mut Arbitrary<'_>,
    ) -> HashMap<String, RuntimeValue> {
        let mut observed = HashMap::default();
        for relay in &self.observed {
            let values = self.generated_batch(arbitrary, &relay.schema, 1);
            let schema = values.schema();
            for (field, column) in schema.fields().iter().zip(values.batch().columns()) {
                let name = format!("relay_state.{}.{}", relay.relay.as_str(), field.name());
                let value = RuntimeValueColumn::new(name.as_str(), StdArc::clone(column))
                    .assured("a materialized column has a type a captured value has")
                    .nullable_value_at(0)
                    .assured("the one generated row is readable");
                if let Some(value) = value {
                    observed.insert(name, value);
                }
            }
        }
        observed
    }

    /// `rows` rows of `schema` with generated values, null only where a field is optional.
    fn generated_batch(
        &self,
        arbitrary: &mut Arbitrary<'_>,
        schema: &CompiledSchema,
        rows: usize,
    ) -> RuntimeRecordBatch {
        let mut columns = Vec::new();
        for field in schema.declared_fields() {
            if field.name.as_str() == PADDING {
                let text = "p".repeat(self.padding);
                let padding: ArrayRef = StdArc::new(StringArray::from(vec![text; rows]));
                columns.push(padding);
                continue;
            }
            let mut valid = Vec::with_capacity(rows);
            for _ in 0..rows {
                valid.push(!field.optional || arbitrary.entropy().flag());
            }
            columns.push(generated_columns(arbitrary, &field.ty, &valid));
        }
        Self::batch(schema, columns)
    }

    fn batch(schema: &CompiledSchema, columns: Vec<ArrayRef>) -> RuntimeRecordBatch {
        let schema = schema.arrow_schema();
        let batch = RecordBatch::try_new(StdArc::clone(&schema), columns)
            .assured("the columns are built for the schema's fields");
        RuntimeRecordBatch::from_record_batch(schema, batch)
            .assured("the batch was built with this schema")
    }

    fn side(&self, side: CorrelatorSide) -> &Arc<CompiledSchema> {
        match side {
            CorrelatorSide::Left => &self.left,
            CorrelatorSide::Right => &self.right,
        }
    }

    /// Where the branch's copies are kept, under the owner run `lineage`.
    pub(super) fn placement(&self, lineage: u64) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            domain: domain("shop"),
            state: RuntimeState::Correlator {
                schema: SchemaFingerprint::from_digest([3; 32]),
            },
            kind: ModelKind::Correlator,
            identifier: named(SETTLE_ORDERS),
            unit: Unit::SINGLE,
            branch_key: self.branch.clone(),
            checkpoint_lineage: CheckpointLineage::new(lineage).into(),
        }
    }

    /// The branch's publication under the owner run `lineage`, opened from `stored`, the copy its
    /// node's store holds.
    pub(super) fn publication(
        &self,
        lineage: u64,
        stored: Option<PersistedRuntimeStateEntry>,
        executor: &Executor,
    ) -> Result<Arc<ReplicatedCorrelatorState>, Report<CorrelatorSnapshotError>> {
        let line = state_memory::line(executor);
        let state =
            ReplicatedCorrelatorState::new(self.placement(lineage), stored, executor, Some(&line))?;
        Ok(Arc::new(state))
    }

    /// The same, counted in the state memory of `runtime`'s node as a running branch's is.
    pub(super) fn counted_publication(
        &self,
        stored: Option<PersistedRuntimeStateEntry>,
        runtime: &Runtime,
    ) -> Result<Arc<ReplicatedCorrelatorState>, Report<CorrelatorSnapshotError>> {
        let state = ReplicatedCorrelatorState::counted(self.placement(0), stored, runtime)?;
        Ok(Arc::new(state))
    }

    /// The branch of `incarnation` as its task opens it on `publication`, before any input, at a
    /// time later than any of its records arrived.
    pub(super) async fn branch(
        &self,
        publication: &Arc<ReplicatedCorrelatorState>,
        incarnation: u64,
        executor: &Executor,
    ) -> Result<Branch, Report<CorrelatorSnapshotError>> {
        let latest = Timestamp::from_unix_nanos(i64::MAX);
        self.branch_at(latest, publication, incarnation, executor)
            .await
    }

    /// The same while the domain's clock reads `now`. A refused copy must have left no record of
    /// it waiting, no root and no reserved memory.
    pub(super) async fn branch_at(
        &self,
        now: Timestamp,
        publication: &Arc<ReplicatedCorrelatorState>,
        incarnation: u64,
        executor: &Executor,
    ) -> Result<Branch, Report<CorrelatorSnapshotError>> {
        let tracker = Arc::new(AckRootTracker::default());
        let data_before = executor.data_memory().total_bytes;
        let mut state = CorrelatorBranchState::counted(&state_memory::line(executor));
        let restored = WaitingRecordsPublisher::restore(
            publication.clone(),
            self.layout.clone(),
            incarnation,
            &mut state,
            &NewRowRoots::new(tracker.clone(), None),
            &held_domain_clock(now),
            executor,
        )
        .await;
        assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
        assert_eq!(
            tracker.outstanding(),
            state.waiting_records(),
            "every record that waits holds one root, and nothing else does"
        );
        match restored {
            Ok(publisher) => Ok(Branch {
                state,
                publisher,
                tracker,
                key: self.branch.clone(),
            }),
            Err(refused) => {
                assert_eq!(
                    state.waiting_records(),
                    0,
                    "a refused copy brings no record back: {refused:?}"
                );
                drop(state);
                assert_copy_room_returned(executor, data_before);
                Err(refused)
            }
        }
    }
}

impl Arrival {
    /// The same records, having found `percent` and `label` in the discounts table.
    pub(super) fn observing(mut self, percent: i64, label: Option<&str>) -> Self {
        self.observed.insert(
            "relay_state.discounts.percent".to_owned(),
            RuntimeValue::I64(percent),
        );
        if let Some(label) = label {
            self.observed.insert(
                "relay_state.discounts.label".to_owned(),
                RuntimeValue::String(label.to_owned()),
            );
        }
        self
    }
}

impl Branch {
    /// Makes the records of `arrival` wait, none of which finds a partner.
    pub(super) fn wait(&mut self, arrival: Arrival) {
        let Arrival {
            side,
            received_at,
            records,
            observed,
        } = arrival;
        let observed = self.state.side_inputs(observed);
        let roots = NewRowRoots::new(self.tracker.clone(), None);
        for ArrivingRecord { row, key } in records {
            let message = RelayMessage {
                key: self.key.clone(),
                record: row,
                acks: roots.start(WorkOrigin::Accepted),
            };
            let pending =
                CorrelatorPendingMessage::arriving(received_at, message, observed.clone());
            self.state.wait_on(side, key, pending);
        }
        self.publisher.changed();
    }

    /// Pairs the one record of `arrival` with a record that waits under an equal key on the other
    /// side, which every record under that key leaves, and returns both, the left one first.
    pub(super) fn pair(
        &mut self,
        policy: CorrelatorMatchPolicy,
        arrival: Arrival,
    ) -> (CorrelatorPendingMessage, CorrelatorPendingMessage) {
        let Arrival {
            side,
            received_at,
            mut records,
            observed,
        } = arrival;
        let observed = self.state.side_inputs(observed);
        let ArrivingRecord { row, key } = records.pop().assured("one record arrives");
        assert!(records.is_empty(), "only one record arrives");
        let message = RelayMessage {
            key: self.key.clone(),
            record: row,
            acks: NewRowRoots::new(self.tracker.clone(), None).start(WorkOrigin::Accepted),
        };
        let pending = CorrelatorPendingMessage::arriving(received_at, message, observed);
        let pair = self
            .state
            .correlate(side, policy, key, pending)
            .assured("a record waits under the arriving record's key");
        self.publisher.changed();
        pair
    }

    /// Publishes what waits now, as the branch task does when its snapshot task asks.
    pub(super) fn publish(&mut self) {
        self.publisher.publish(&mut self.state);
    }
}

impl Waiting {
    pub(super) fn of(branch: &mut Branch) -> Self {
        let (left, right) = branch.state.held_snapshots();
        Self { left, right }
    }

    pub(super) fn records(&self) -> usize {
        self.left
            .entries()
            .len()
            .checked_add(self.right.entries().len())
            .verified("a test branch holds a few records")
    }

    /// Asserts that these are the records `saved` holds, in the same order on each side, equal in
    /// every bit, and that records which shared what they observed still do.
    pub(super) fn assert_restored(&self, saved: &Self) {
        let mut shared = HashMap::default();
        for (found, saved) in [(&self.left, &saved.left), (&self.right, &saved.right)] {
            let found = found.entries();
            let saved = saved.entries();
            assert_eq!(found.len(), saved.len(), "every saved record waits again");
            for (found, saved) in found.into_iter().zip(saved) {
                assert_same_record(found, saved);
                let before = Arc::as_ptr(&saved.materialized_state).addr();
                let after = Arc::as_ptr(&found.materialized_state).addr();
                let first = *shared.entry(before).or_insert(after);
                assert_eq!(
                    first, after,
                    "records that arrived together still share the values they observed"
                );
            }
        }
    }
}

impl Storage {
    pub(super) fn open(executor: &Executor) -> Self {
        let state = tempfile::tempdir().assured("the state directory opens");
        let staged = tempfile::tempdir().assured("the staging directory opens");
        let staging = staging_in(&staged, executor);
        let database = fjall::Database::builder(state.path())
            .open()
            .assured("the state database opens");
        let store = Arc::new(
            RuntimeStateStore::from_database(
                database,
                executor.clone(),
                RestoreStagingMaxBytes::default_value(&()).as_u64(),
                LocalDatabaseFailures::unowned(LocalDatabase::Node),
            )
            .assured("the state store opens"),
        );
        Self {
            store,
            staging,
            _directories: [state, staged],
        }
    }
}

impl ReplicatedCorrelatorState {
    /// The copy published last, encoded whole, when its revision is after `after_lsm`. A requester
    /// that already holds that revision costs no encoding.
    pub(super) async fn snapshot_after(
        &self,
        after_lsm: Option<u64>,
        executor: &Executor,
    ) -> Result<Option<PersistedRuntimeStateEntry>, Report<RuntimePersistenceError>> {
        let Some(published) = self.generations.load_after(after_lsm) else {
            return Ok(None);
        };
        let revision = self.revision_of(&published);
        let payload = match &published.value {
            None => frame::empty_copy(revision.lsm, executor),
            Some(PublishedCorrelatorRecords::Sealed(copy)) => Ok(copy.bytes.clone()),
            Some(PublishedCorrelatorRecords::Live(records)) => {
                self.encode_whole(records, revision, executor).await
            }
        }
        .change_context(RuntimePersistenceError::CorrelatorSnapshot)?;
        Ok(Some(PersistedRuntimeStateEntry {
            lineage: revision.lineage,
            lsm: revision.lsm,
            payload,
        }))
    }

    async fn encode_whole(
        &self,
        records: &WaitingRecords,
        revision: CheckpointRevision,
        executor: &Executor,
    ) -> Result<Vec<u8>, Report<CorrelatorSnapshotError>> {
        // Records that retain more than Quiesce can admit cannot be held whole, so they
        // are refused before a section is encoded for nothing.
        let capacity = executor.budget_capacity(nervix_execution::DataKind::Quiesce);
        let Some(retained) = records.retained_within(capacity).await else {
            return Err(Report::new(CorrelatorSnapshotError::Admission));
        };
        let copy = self.collect(records, revision).await?;
        let copy = &copy;
        let share = whole_copy_share(retained, executor);
        executor
            .within_allowance(
                nervix_execution::DataKind::Quiesce,
                share,
                |bulk| async move {
                    let (payload, _charge) = copy.encode(&bulk).await?;
                    Ok(payload)
                },
            )
            .await
            .change_context(CorrelatorSnapshotError::Admission)?
    }
}

/// The copy `publication` published last, whole.
pub(super) async fn copy_of(
    publication: &ReplicatedCorrelatorState,
    executor: &Executor,
) -> PersistedRuntimeStateEntry {
    publication
        .snapshot_after(None, executor)
        .await
        .assured("a published copy encodes")
        .verified("a publication always has a current revision")
}

/// A staging area in `directory`.
pub(super) fn staging_in(directory: &TempDir, executor: &Executor) -> SnapshotStaging {
    SnapshotStaging::new(
        directory.path().to_path_buf(),
        executor.clone(),
        SnapshotStagingLimits::default(),
    )
}

/// Whether a generated schema may hold `BYTES`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum HoldsBytes {
    Allowed,
    Refused,
}

/// What orders and payments meet under.
fn order_key_fields() -> [OptionalTestField; 2] {
    [
        required("order_id", ParseAsType::String),
        optional("region", ParseAsType::String),
    ]
}

fn required(name: &'static str, ty: ParseAsType) -> OptionalTestField {
    OptionalTestField {
        name,
        ty,
        optional: false,
    }
}

fn optional(name: &'static str, ty: ParseAsType) -> OptionalTestField {
    OptionalTestField {
        name,
        ty,
        optional: true,
    }
}

/// One to three fields of generated types, each optional or required, and the padding.
fn generated_schema(arbitrary: &mut Arbitrary<'_>, bytes: HoldsBytes) -> Arc<CompiledSchema> {
    let names = ["first", "second", "third"];
    let fields = arbitrary
        .entropy()
        .count(2)
        .checked_add(1)
        .verified("a generated schema has at most three typed fields");
    let mut declared = Vec::new();
    for name in names.into_iter().take(fields) {
        let mut ty = generated_schema_type(arbitrary, 2);
        if bytes == HoldsBytes::Refused && ty.contains_bytes() {
            ty = ParseAsType::String;
        }
        if arbitrary.entropy().flag() {
            declared.push(optional(name, ty));
        } else {
            declared.push(required(name, ty));
        }
    }
    declared.push(required(PADDING, ParseAsType::String));
    test_optional_schema(&declared)
}

/// An executor that divides a copy into sections of at most `section_bytes`, and takes at most
/// `record_bytes` for the identity of one row.
pub(super) fn bounded_executor(section_bytes: u64, record_bytes: u64) -> Executor {
    Executor::new(ExecutionConfig {
        limits: OperationLimits {
            snapshot_section_bytes: ByteUnit::Byte(section_bytes),
            snapshot_record_bytes: ByteUnit::Byte(record_bytes),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .assured("the bounded snapshot limits fit the default execution budgets")
}

/// The limits one generated copy is divided by. A record of a generated correlator takes less than
/// the smallest section, its schema's framing included.
pub(super) fn generated_executor(entropy: &mut Entropy<'_>) -> Executor {
    let section_bytes = entropy.pick([16_384, 32_768, 1_048_576]);
    let record_bytes = entropy.pick([1024, 2048, 32_768]);
    bounded_executor(section_bytes, record_bytes)
}

/// Checks that a copy returned its scratch and left only the Data its callers already held.
pub(super) fn assert_copy_room_returned(executor: &Executor, data_before: u64) {
    assert_eq!(executor.data_memory().total_bytes, data_before);
    assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
}

fn assert_same_record(found: &HeldCorrelatorRecord, saved: &HeldCorrelatorRecord) {
    // Arrow compares the values of two columns as bytes, so two NaNs differ when their bits do.
    assert_eq!(
        found.row.one_row_batch().batch(),
        saved.row.one_row_batch().batch()
    );
    let (found_metadata, saved_metadata) = (found.row.metadata(), saved.row.metadata());
    assert_eq!(
        found_metadata.ingested_at_low_watermark(),
        saved_metadata.ingested_at_low_watermark()
    );
    assert_eq!(
        found_metadata.ingested_at_high_watermark(),
        saved_metadata.ingested_at_high_watermark()
    );
    assert_eq!(found.received_at, saved.received_at);
    assert!(
        same_parts(found.key.parts(), saved.key.parts()),
        "a record waits under {:?}, not under the saved {:?}",
        found.key,
        saved.key
    );
    let (found_values, saved_values) = (
        found.materialized_state.values(),
        saved.materialized_state.values(),
    );
    assert_eq!(found_values.len(), saved_values.len());
    for (name, saved) in saved_values {
        let found = found_values
            .get(name)
            .unwrap_or_else(|| panic!("the observed value of {name} is gone"));
        assert!(
            same_value(found, saved),
            "{name} was observed as {saved:?}, not as {found:?}"
        );
    }
}

fn same_parts(found: &[ReorderKeyPart], saved: &[ReorderKeyPart]) -> bool {
    found.len() == saved.len()
        && found
            .iter()
            .zip(saved)
            .all(|(found, saved)| same_part(found, saved))
}

/// Whether two parts of a key hold the same bits. Their own equality takes two NaNs for equal, and
/// a zero of either sign.
fn same_part(found: &ReorderKeyPart, saved: &ReorderKeyPart) -> bool {
    match (found, saved) {
        (ReorderKeyPart::Float32(found), ReorderKeyPart::Float32(saved)) => {
            found.0.to_bits() == saved.0.to_bits()
        }
        (ReorderKeyPart::Float64(found), ReorderKeyPart::Float64(saved)) => {
            found.0.to_bits() == saved.0.to_bits()
        }
        (ReorderKeyPart::List(found), ReorderKeyPart::List(saved)) => same_parts(found, saved),
        _ => found == saved,
    }
}

/// Whether two captured values hold the same bits, as [`same_part`] says for the parts of a key. A
/// time also keeps its offset, which its own equality ignores.
fn same_value(found: &RuntimeValue, saved: &RuntimeValue) -> bool {
    match (found, saved) {
        (RuntimeValue::F32(found), RuntimeValue::F32(saved)) => {
            found.0.to_bits() == saved.0.to_bits()
        }
        (RuntimeValue::F64(found), RuntimeValue::F64(saved)) => {
            found.0.to_bits() == saved.0.to_bits()
        }
        (RuntimeValue::Datetime(found), RuntimeValue::Datetime(saved)) => {
            found == saved && found.offset() == saved.offset()
        }
        (RuntimeValue::Array(found), RuntimeValue::Array(saved))
        | (RuntimeValue::Vec(found), RuntimeValue::Vec(saved)) => {
            found.len() == saved.len()
                && found
                    .iter()
                    .zip(saved)
                    .all(|(found, saved)| same_value(found, saved))
        }
        _ => found == saved,
    }
}
