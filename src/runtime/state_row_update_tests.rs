//! Layer: test harness.
//! - **Owns.** That a `SET` list the rows of its table cannot take is refused with what they offer,
//!   that a list gives each row its own values, each read after the assignments before it, that a
//!   field of every type can be set, and that a row the list fails on or whose values are large
//!   takes nothing from the others.
//! - **Depends on.** The compiled list, the grammar of the statements that write one, the columns a
//!   relay's records have as a state table, generated records of every field type, and an executor
//!   whose bulk memory a test can outgrow.
//! - **Must not know.** Which records a statement selects or what their state does with the values.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU32};

use arrow_array::{Array as _, ArrayRef, Int64Array, RecordBatch, StringArray, new_null_array};
use arrow_schema::DataType;
use chrono::DateTime;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, fields_of_every_type};
use nervix_execution::{AdmissionError, ExecutionConfig, MemoryBudgets, OperationLimits};
use nervix_models::{ChangeState, CreateSchema, ParseAsType, StateRowChange, Statement};
use nervix_primitives::sync::StdArc;
use nervix_vm::{CompileErrorCode, UdfParameter, UdfSignature};
use rstest::rstest;
use ubyte::ByteUnit;

use super::*;
use crate::{
    runtime::{
        BranchKey, RuntimeRow,
        state_table_filter::{project_branch_columns, project_record_columns},
        test_fixtures::{branch_key, named},
    },
    runtime_schema::{
        RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeValue, RuntimeValueColumn,
        generated_batches::{GeneratedDomain, GeneratedSchema, LogicalValue},
    },
};

/// When the source sent the records of the tests, in nanoseconds after the epoch.
const SENT_AT: i64 = 1_700_000_000_000_000_000;

fn sent() -> Timestamp {
    Timestamp::from_unix_nanos(SENT_AT)
}

/// The `SET` list of an update, as its statement writes it.
fn list(text: &str) -> StateAssignments {
    let source = format!("UPDATE RELAY profiles MATERIALIZED STATE record SET {text};");
    let statement = nervix_plexus::server_statement::parse_server_statement(&source)
        .assured("the test's list is one the grammar takes");
    let Statement::ChangeState(ChangeState {
        change: StateRowChange::Update(assignments),
        ..
    }) = statement
    else {
        panic!("an UPDATE ... STATE updates rows: {statement:?}");
    };
    *assignments
}

fn field(name: &str, ty: ParseAsType) -> SchemaField {
    SchemaField {
        name: named(name),
        ty,
        optional: false,
        sensitive: false,
    }
}

/// The columns of the records of a relay whose branches are told apart by tenant and account.
struct Profiles {
    branch: Vec<SchemaField>,
    own: Vec<SchemaField>,
    derived: Vec<SchemaField>,
}

impl Profiles {
    fn declared() -> Self {
        let secret = |name| SchemaField {
            sensitive: true,
            ..field(name, ParseAsType::String)
        };
        let optional = |name, ty| SchemaField {
            optional: true,
            ..field(name, ty)
        };
        Self {
            branch: vec![field("tenant", ParseAsType::String), secret("account")],
            own: vec![
                field("quota", ParseAsType::I64),
                field("label", ParseAsType::String),
                optional("nickname", ParseAsType::String),
                secret("token"),
                optional("seen", ParseAsType::Datetime),
            ],
            derived: vec![
                field("ingested_at_low_watermark", ParseAsType::Datetime),
                field("ingested_at_high_watermark", ParseAsType::Datetime),
            ],
        }
    }

    fn columns(&self) -> StateRowColumns<'_> {
        StateRowColumns {
            branch: Some(&self.branch),
            own: &self.own,
            derived: &self.derived,
        }
    }

    /// Why the records cannot take `text`, which the statement's planning and the node that would
    /// run it both say.
    fn refusal(&self, text: &str) -> StateRowUpdateRefusal {
        let refusal =
            CompiledStateRowUpdate::validate(&list(text), self.columns(), UdfSignatures::default())
                .expect_err("the records cannot take the list");
        let compiled = self
            .compiled(text)
            .expect_err("no node compiles a list that planning refuses");
        assert_eq!(compiled, refusal);
        refusal
    }

    fn compiled(&self, text: &str) -> Result<CompiledStateRowUpdate, StateRowUpdateRefusal> {
        CompiledStateRowUpdate::compile(
            &list(text),
            self.columns(),
            &UdfExecutor::default(),
            VmSettings::default(),
        )
    }
}

/// A record of the relay, in the branch of its tenant.
#[derive(Clone)]
struct Profile {
    tenant: &'static str,
    quota: i64,
    label: String,
}

fn profile(tenant: &'static str, quota: i64, label: &str) -> Profile {
    Profile {
        tenant,
        quota,
        label: label.to_string(),
    }
}

/// `profiles` as the rows of one batch, with no nickname, and the branch of each.
fn stored(declared: &Profiles, profiles: &[Profile]) -> (Vec<RuntimeRow>, Vec<Option<BranchKey>>) {
    let schema = StdArc::new(SchemaField::arrow_schema(&declared.own));
    let seen = schema.field(4).data_type().clone();
    let columns: Vec<ArrayRef> = vec![
        StdArc::new(Int64Array::from_iter_values(
            profiles.iter().map(|profile| profile.quota),
        )),
        StdArc::new(StringArray::from_iter_values(
            profiles.iter().map(|profile| &profile.label),
        )),
        new_null_array(&DataType::Utf8, profiles.len()),
        StdArc::new(StringArray::from_iter_values(
            profiles
                .iter()
                .map(|profile| format!("{}-token", profile.tenant)),
        )),
        new_null_array(&seen, profiles.len()),
    ];
    let batch = RecordBatch::try_new(schema, columns)
        .assured("the fixture's columns have the types their fields declare");
    let batch = RuntimeRecordBatch::from_record_batch(batch.schema(), batch)
        .assured("a batch has the schema it names");
    let batch = Arc::new(batch);
    let mut rows = Vec::new();
    let mut branches = Vec::new();
    for (row, profile) in profiles.iter().enumerate() {
        rows.push(
            RuntimeRow::new(
                batch.clone(),
                row,
                RuntimeRecordMetadata::from_ingested_at_watermarks(sent(), sent()),
            )
            .assured("the batch has a row for each profile"),
        );
        branches.push(branch_key([
            (
                named("tenant"),
                RuntimeValue::String(profile.tenant.to_string()),
            ),
            (
                named("account"),
                RuntimeValue::String(format!("{}-account", profile.tenant)),
            ),
        ]));
    }
    (rows, branches)
}

/// Computes `update` over `profiles`, up to the values themselves.
async fn computed(
    executor: &Executor,
    update: &CompiledStateRowUpdate,
    profiles: &[Profile],
) -> ComputedRows {
    let declared = Profiles::declared();
    let (rows, branches) = stored(&declared, profiles);
    let rows = rows.iter().collect::<Vec<_>>();
    let read = ReadColumns {
        state: project_record_columns(update.state_columns(), declared.own.len(), &rows)
            .assured("the list reads columns the records have"),
        branch: project_branch_columns(
            update.branch_fields(),
            branches.iter().map(Option::as_ref),
            rows.len(),
        )
        .assured("the list reads fields the branch key has"),
    };
    update
        .compute(executor, read, rows.len(), sent())
        .await
        .assured("the fixture's executor runs a program over a few rows")
}

/// The fields a list sets in one row, each with its new value, or nothing for a row it failed on.
type Written = Option<BTreeMap<&'static str, Option<RuntimeValue>>>;

/// What `text` writes into each of `profiles`.
async fn written(text: &str, profiles: &[Profile]) -> Vec<Written> {
    const NAMES: [&str; 5] = ["quota", "label", "nickname", "token", "seen"];
    let executor = Executor::default();
    let update = Profiles::declared()
        .compiled(text)
        .assured("the records take the test's list");
    computed(&executor, &update, profiles)
        .await
        .into_rows(&executor, |_, values| {
            let mut written = BTreeMap::new();
            for ReplacedColumn { column, values } in values {
                assert_eq!(values.len(), 1, "a row has one value in a column");
                let name = NAMES[column];
                let value = RuntimeValueColumn::new(name, values)?.nullable_value_at(0)?;
                written.insert(name, value);
            }
            Ok(written)
        })
        .await
        .assured("the fixture's executor admits the copies of a few values")
}

fn text(value: &str) -> Option<RuntimeValue> {
    Some(RuntimeValue::String(value.to_string()))
}

fn number(value: i64) -> Option<RuntimeValue> {
    Some(RuntimeValue::I64(value))
}

fn sets<const FIELDS: usize>(fields: [(&'static str, Option<RuntimeValue>); FIELDS]) -> Written {
    Some(BTreeMap::from(fields))
}

/// An executor whose bulk memory holds one mebibyte.
fn one_mebibyte_of_bulk() -> Executor {
    Executor::new(ExecutionConfig {
        data: nervix_execution::DataLimits {
            data: ubyte::ByteUnit::Byte((ByteUnit::Mebibyte(1)).as_u64() / 2),
            completion_extra: ubyte::ByteUnit::Byte((ByteUnit::Mebibyte(1)).as_u64().div_ceil(2)),
            ..nervix_execution::ExecutionConfig::default().data
        },
        limits: OperationLimits {
            relay_encoded_bytes: ubyte::ByteUnit::Kibibyte(1),
            relay_decoded_bytes: ubyte::ByteUnit::Kibibyte(1),
            relay_scratch_bytes: ubyte::ByteUnit::Kibibyte(1),
            snapshot_section_bytes: ByteUnit::Kibibyte(256),
            snapshot_record_bytes: ByteUnit::Kibibyte(64),
            snapshot_header_bytes: ByteUnit::Kibibyte(16),
            bulk_chunk_bytes: ByteUnit::Kibibyte(16),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .assured("two sections, a header and a chunk fit one mebibyte")
}

/// What the rows do not offer is named together with what they do.
#[rstest]
#[case::branch_key_field(
    "branch.tenant = 'beta'",
    "'branch.tenant' is a branch key field, which cannot be set; SET changes: quota, label, \
     nickname, token, seen"
)]
#[case::branch_key_field_by_its_name_alone(
    "tenant = 'beta'",
    "'tenant' is a branch key field, which cannot be set; SET changes: quota, label, nickname, \
     token, seen"
)]
#[case::derived_column(
    "ingested_at_high_watermark = state.ingested_at_low_watermark",
    "'ingested_at_high_watermark' is read-only; SET changes: quota, label, nickname, token, seen"
)]
#[case::unknown_field(
    "quota = 1, missing = 2",
    "'missing' is not a field of the table; SET changes: quota, label, nickname, token, seen"
)]
#[case::scope_of_a_route(
    "message.quota = 1",
    "'message.quota' is not a field of the table; SET changes: quota, label, nickname, token, seen"
)]
#[case::unknown_column(
    "quota = state.missing",
    "unknown column 'state.missing'; SET reads: branch.tenant, branch.account, state.quota, \
     state.label, state.nickname, state.token, state.seen, state.ingested_at_low_watermark, \
     state.ingested_at_high_watermark"
)]
#[case::unknown_branch_field(
    "label = lower(branch.region)",
    "unknown column 'branch.region'; SET reads: branch.tenant, branch.account, state.quota, \
     state.label, state.nickname, state.token, state.seen, state.ingested_at_low_watermark, \
     state.ingested_at_high_watermark"
)]
#[case::input_of_a_route(
    "quota = input.quota",
    "input.quota is unavailable in SET of a state row. SET reads state.<field>, branch.<field> \
     and constants"
)]
#[case::bare_field(
    "quota = quota + 1",
    "quota is unavailable in SET of a state row. SET reads state.<field>, branch.<field> and \
     constants"
)]
#[case::a_conversion_no_field_gives_a_type(
    "label = concat(branch.tenant, ': ', CAST(state.quota))",
    "CAST needs a result type here. Write CAST::<I64>(...) with the intended type"
)]
#[case::another_value_every_time(
    "label = 'a', nickname = CAST(uuid_v4())",
    "'uuid_v4' is not deterministic; SET calls only functions that give the same row the same \
     value every time"
)]
#[case::the_clock(
    "seen = now()",
    "'now' is not deterministic; SET calls only functions that give the same row the same value \
     every time"
)]
fn a_list_that_names_what_its_rows_lack_is_refused_with_what_they_offer(
    #[case] text: &str,
    #[case] refusal: &str,
) {
    assert_eq!(Profiles::declared().refusal(text).to_string(), refusal);
}

/// The complete record must still be one of its schema, nothing sensitive is laid open, and a value
/// calls only what a state row can compute. The refusal names the field or the function.
#[rstest]
#[case::another_type("quota = 'many'", CompileErrorCode::TypeMismatch, "quota")]
#[case::a_narrower_number(
    "quota = CAST::<I32>(state.quota)",
    CompileErrorCode::TypeMismatch,
    "quota"
)]
#[case::perhaps_no_value(
    "label = state.nickname",
    CompileErrorCode::NullForRequiredField,
    "label"
)]
#[case::a_sensitive_field("label = state.token", CompileErrorCode::SensitiveLeak, "label")]
#[case::part_of_a_sensitive_field(
    "nickname = upper(state.token)",
    CompileErrorCode::SensitiveLeak,
    "nickname"
)]
#[case::a_sensitive_branch_key_field(
    "label = concat(branch.tenant, branch.account)",
    CompileErrorCode::SensitiveLeak,
    "label"
)]
#[case::a_sensitive_value_an_earlier_assignment_wrote(
    "token = 'rotated', label = state.token",
    CompileErrorCode::SensitiveLeak,
    "label"
)]
#[case::the_lookup_of_a_graph_node(
    "nickname = LOOKUP_HASH_MAP('tiers', state.label, 'tier')",
    CompileErrorCode::UnknownFunction,
    "lookup_hash_map"
)]
fn a_value_its_field_cannot_take_is_refused(
    #[case] text: &str,
    #[case] code: CompileErrorCode,
    #[case] named: &str,
) {
    let refusal = Profiles::declared().refusal(text);
    let StateRowUpdateRefusal::Invalid(error) = &refusal else {
        panic!("the engine refuses the value: {refusal:?}");
    };
    assert_eq!(error.code, code, "{refusal}");
    assert!(
        refusal.to_string().contains(&format!("'{named}'")),
        "{refusal}"
    );
}

/// A function of the domain can be called when it gives the same row the same value every time.
#[test]
fn a_function_of_the_domain_is_called_unless_it_is_volatile() {
    let declared = Profiles::declared();
    let mut functions = UdfSignatures::default();
    for (name, volatile) in [("doubled", false), ("drawn", true)] {
        functions.insert(
            name,
            UdfSignature {
                arguments: vec![UdfParameter {
                    data_type: DataType::Int64,
                    optional: false,
                }],
                return_type: DataType::Int64,
                return_optional: false,
                volatile,
            },
        );
    }
    let validated = |text| {
        CompiledStateRowUpdate::validate(&list(text), declared.columns(), functions.clone())
            .map_err(|refusal| refusal.to_string())
    };

    assert_eq!(validated("quota = udf::doubled(state.quota)"), Ok(()));
    assert_eq!(
        validated("quota = 1 + udf::drawn(state.quota)"),
        Err(
            "'drawn' is not deterministic; SET calls only functions that give the same row the \
             same value every time"
                .to_string()
        )
    );
    let unknown = CompiledStateRowUpdate::validate(
        &list("quota = udf::missing(state.quota)"),
        declared.columns(),
        functions,
    );
    let Err(StateRowUpdateRefusal::Invalid(error)) = unknown else {
        panic!("the domain declares no such function: {unknown:?}");
    };
    assert_eq!(error.code, CompileErrorCode::UnknownFunction);
}

/// The rows of a graph node that runs once have no branch to read.
#[test]
fn a_row_outside_any_branch_offers_no_branch_scope() {
    let declared = Profiles::declared();
    let columns = StateRowColumns {
        branch: None,
        ..declared.columns()
    };
    let refused = |text| {
        CompiledStateRowUpdate::validate(&list(text), columns, UdfSignatures::default())
            .map_err(|refusal| refusal.to_string())
    };

    assert_eq!(refused("label = upper(state.label)"), Ok(()));
    assert_eq!(
        refused("label = branch.tenant"),
        Err(
            "branch.tenant is unavailable in SET of a state row. SET reads state.<field> and \
             constants"
                .to_string()
        )
    );
    assert_eq!(
        refused("tenant = 'beta'"),
        Err(
            "'tenant' is not a field of the table; SET changes: quota, label, nickname, token, \
             seen"
                .to_string()
        )
    );
}

/// A record can have a field of the same name as a field of its branch key. The bare name is the
/// record's own data, and `branch.` names the key.
#[test]
fn a_record_field_with_the_name_of_a_key_field_is_the_records_own() {
    let mut declared = Profiles::declared();
    declared.own.push(field("tenant", ParseAsType::String));

    assert!(declared.compiled("tenant = upper(branch.tenant)").is_ok());
    assert_eq!(
        declared.refusal("branch.tenant = 'beta'").to_string(),
        "'branch.tenant' is a branch key field, which cannot be set; SET changes: quota, label, \
         nickname, token, seen, tenant"
    );
}

/// A list takes only the columns its values name, so a record's other fields are never read.
#[test]
fn a_list_reads_only_the_columns_its_values_name() {
    let declared = Profiles::declared();
    let reads = |text| {
        let update = declared
            .compiled(text)
            .assured("the records take the test's list");
        let branch = update
            .branch_fields()
            .iter()
            .map(|field| field.name.to_string())
            .collect::<Vec<_>>();
        (update.state_columns().to_vec(), branch)
    };

    assert_eq!(reads("quota = 0, nickname = null"), (vec![], vec![]));
    assert_eq!(
        reads("label = concat(state.label, '/', branch.tenant), quota = state.quota + 1"),
        (vec![0, 1], vec!["tenant".to_string()])
    );
    assert_eq!(
        reads("seen = state.ingested_at_high_watermark"),
        (vec![6], vec![])
    );
}

#[nervix_primitives::test]
async fn an_assignment_reads_what_the_ones_before_it_wrote() {
    let profiles = [profile("acme", 7, "old"), profile("beta", 11, "older")];

    assert_eq!(
        written(
            "quota = state.quota * 2, label = CAST(state.quota), nickname = state.label",
            &profiles
        )
        .await,
        [
            sets([
                ("quota", number(14)),
                ("label", text("14")),
                ("nickname", text("14")),
            ]),
            sets([
                ("quota", number(22)),
                ("label", text("22")),
                ("nickname", text("22")),
            ]),
        ]
    );
    // The same assignments the other way round read the record as it was.
    assert_eq!(
        written(
            "nickname = state.label, label = CAST(state.quota), quota = state.quota * 2",
            &profiles[..1]
        )
        .await,
        [sets([
            ("quota", number(14)),
            ("label", text("7")),
            ("nickname", text("old")),
        ])]
    );
    // The example of the manual.
    assert_eq!(
        written(
            "quota = state.quota * 2, label = concat(branch.tenant, ': ', \
             CAST::<STRING>(state.quota))",
            &profiles
        )
        .await,
        [
            sets([("quota", number(14)), ("label", text("acme: 14"))]),
            sets([("quota", number(22)), ("label", text("beta: 22"))]),
        ]
    );
    // One field can be set twice.
    assert_eq!(
        written(
            "quota = state.quota + 1, quota = state.quota * 10",
            &profiles
        )
        .await,
        [
            sets([("quota", number(80))]),
            sets([("quota", number(120))])
        ]
    );
}

/// A row's branch and what its node noted about it are read like the row's own fields, a value that
/// reads nothing is the same in every row, and a sensitive value may be kept or laid open on
/// purpose.
#[nervix_primitives::test]
async fn a_list_reads_the_row_its_branch_and_constants() {
    let profiles = [profile("acme", 7, "a"), profile("beta", 11, "b")];
    let sent = DateTime::from_timestamp_nanos(SENT_AT).fixed_offset();

    assert_eq!(
        written(
            "label = concat(branch.tenant, ':', state.label), quota = 5, nickname = null, seen = \
             state.ingested_at_low_watermark",
            &profiles
        )
        .await,
        ["acme:a", "beta:b"].map(|label| sets([
            ("quota", number(5)),
            ("label", text(label)),
            ("nickname", None),
            ("seen", Some(RuntimeValue::Datetime(sent))),
        ]))
    );
    assert_eq!(
        written(
            "token = concat(branch.account, state.label), nickname = leak_sensitive(state.token)",
            &profiles[..1]
        )
        .await,
        [sets([
            ("token", text("acme-accounta")),
            ("nickname", text("acme-accounta")),
        ])]
    );
}

/// Every type a field can have: each scalar, a list of it, and an array of such lists.
fn every_type() -> Vec<ParseAsType> {
    let len = NonZeroU32::new(2).assured("two is not zero");
    let mut types = Vec::new();
    for field in fields_of_every_type() {
        types.push(match field.ty {
            // The shared fields hold the longest array there is, which no test can fill.
            ParseAsType::Array { element, .. } => ParseAsType::Array { element, len },
            ty => ty,
        });
    }
    types
}

/// Bytes a generator draws four rows from, their values spread from `seed`. The rows are cut from
/// the middle of a larger batch, so no column starts where its buffers do.
fn four_rows(seed: usize) -> Vec<u8> {
    let mut bytes = vec![1, 4, 1];
    for index in 0..8192_usize {
        let spread = index * 167 + index / 251 * 31 + seed * 59;
        bytes.push(u8::try_from(spread % 256).assured("a remainder of 256 is one byte"));
    }
    bytes
}

/// A field of every type takes a value that is computed for it, and an `OPTIONAL` one can be left
/// without any. The new row is one of the relay's schema, and its other fields stay as they are.
#[nervix_primitives::test]
async fn a_field_of_every_type_can_be_set() {
    let executor = Executor::default();
    let (mut from_first, mut from_second) = (0, 0);
    for (seed, ty) in every_type().into_iter().enumerate() {
        let declared = |name, optional| SchemaField {
            optional,
            ..field(name, ty.clone())
        };
        let schema = GeneratedSchema::new(CreateSchema {
            labels: Default::default(),
            name: named("profile"),
            fields: vec![
                declared("first", true),
                declared("second", false),
                declared("chosen", false),
                declared("cleared", true),
            ],
        });
        let columns = StateRowColumns {
            branch: None,
            own: &schema.model.fields,
            derived: &[],
        };
        let update = CompiledStateRowUpdate::compile(
            &list("chosen = coalesce(state.first, state.second), cleared = null"),
            columns,
            &UdfExecutor::default(),
            VmSettings::default(),
        )
        .unwrap_or_else(|refusal| panic!("a field of type {ty} can be set: {refusal}"));

        let bytes = four_rows(seed);
        let mut arbitrary = Arbitrary::new(&bytes, Domain::Vocabulary);
        let batch = GeneratedDomain::Arrow.batch(&mut arbitrary, &schema);
        let stored = LogicalValue::rows(&batch);
        assert_eq!(stored.len(), 4, "{ty}");
        let batch = Arc::new(schema.runtime_batch(batch));
        let mut rows = Vec::new();
        for row in 0..stored.len() {
            let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(sent(), sent());
            rows.push(
                RuntimeRow::new(batch.clone(), row, metadata)
                    .assured("the batch has a row for each of its values"),
            );
        }
        let gathered = rows.iter().collect::<Vec<_>>();
        let read = ReadColumns {
            state: project_record_columns(update.state_columns(), columns.own.len(), &gathered)
                .assured("the list reads columns the records have"),
            branch: Vec::new(),
        };
        let corrected = update
            .compute(&executor, read, rows.len(), sent())
            .await
            .assured("the fixture's executor runs a program over a few rows")
            .into_rows(&executor, move |row, values| rows[row].with_columns(values))
            .await
            .unwrap_or_else(|error| panic!("a record takes values of type {ty}: {error:?}"));

        assert_eq!(corrected.len(), stored.len(), "{ty}");
        for (mut expected, corrected) in stored.into_iter().zip(corrected) {
            let corrected = corrected.unwrap_or_else(|| panic!("no value of type {ty} fails"));
            expected[2] = match &expected[0] {
                Some(first) => {
                    from_first += 1;
                    Some(first.clone())
                }
                None => {
                    from_second += 1;
                    expected[1].clone()
                }
            };
            expected[3] = None;
            assert_eq!(
                LogicalValue::rows(corrected.one_row_batch().batch()),
                [expected],
                "{ty}"
            );
        }
    }
    assert!(
        from_first > 0 && from_second > 0,
        "the records have {from_first} first values and lack {from_second}"
    );
}

/// A row the list cannot compute every value of is given none, whichever assignment failed, and the
/// rows around it are given theirs.
#[nervix_primitives::test]
async fn a_row_the_list_fails_on_is_given_nothing_and_the_others_are() {
    let profiles = [
        profile("acme", 5, "a"),
        profile("beta", 0, "b"),
        profile("gamma", 10, "c"),
    ];

    assert_eq!(
        written(
            "label = concat(state.label, '!'), quota = 100 / state.quota",
            &profiles
        )
        .await,
        [
            sets([("quota", number(20)), ("label", text("a!"))]),
            None,
            sets([("quota", number(10)), ("label", text("c!"))]),
        ]
    );
    // Alone in its chunk, the row fails the same way.
    assert_eq!(
        written("quota = 100 / state.quota", &profiles[1..2]).await,
        [None]
    );
}

/// A record keeps its new values for as long as nothing newer arrives, so they must not keep the
/// values of the rows they were computed beside.
#[nervix_primitives::test]
async fn the_values_of_a_row_keep_no_other_row_in_memory() {
    const LABEL: usize = 4096;
    let executor = Executor::default();
    let update = Profiles::declared()
        .compiled("label = concat(state.label, '!')")
        .assured("the records take the test's list");
    let profiles = vec![profile("acme", 1, &"l".repeat(LABEL)); 64];

    let kept = computed(&executor, &update, &profiles)
        .await
        .into_rows(&executor, |_, values| {
            let mut bytes = 0;
            for value in values {
                bytes += value.values.get_buffer_memory_size();
            }
            Ok::<_, error_stack::Report<crate::runtime_schema::RuntimeSchemaError>>(bytes)
        })
        .await
        .assured("the fixture's executor admits 64 short labels");
    assert_eq!(kept.len(), profiles.len());
    for bytes in kept {
        let bytes = bytes.assured("no row fails");
        assert!(
            (LABEL..2 * LABEL).contains(&bytes),
            "one label of {LABEL} bytes keeps {bytes}"
        );
    }
}

/// Rows whose values are too large to copy together are refused together, and each is copied alone,
/// even one that is larger than all the memory there is for it.
#[nervix_primitives::test]
async fn values_larger_than_the_bulk_memory_are_copied_one_row_at_a_time() {
    const LARGE: usize = 3 << 20;
    let executor = one_mebibyte_of_bulk();
    let update = Profiles::declared()
        .compiled("label = concat(state.label, '!')")
        .assured("the records take the test's list");
    let large = profile("acme", 1, &"l".repeat(LARGE));

    let refused = computed(&executor, &update, &[large.clone(), large.clone()])
        .await
        .into_rows(&executor, |_, _| {
            Ok::<_, error_stack::Report<crate::runtime_schema::RuntimeSchemaError>>(())
        })
        .await
        .expect_err("the values of both rows never fit together");
    assert!(
        matches!(
            refused.downcast_ref::<AdmissionError>(),
            Some(AdmissionError::ExceedsBudget { .. })
        ),
        "{refused:?}"
    );

    let alone = computed(&executor, &update, &[large])
        .await
        .into_rows(&executor, |_, values| {
            Ok::<_, error_stack::Report<crate::runtime_schema::RuntimeSchemaError>>(
                values[0].values.to_data().len(),
            )
        })
        .await
        .assured("one row takes all the memory there is");
    assert_eq!(alone, [Some(1)]);
}
