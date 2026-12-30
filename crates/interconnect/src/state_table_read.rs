//! The owner-page operation of an ordered state table read.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The request for one page of the rows a unit holds, and the owner's answer, which
//!   begins with a descriptor of the page.
//! - **Depends on.** State table positions, state identities and interconnect bulk admission.
//! - **Must not know.** Plexus, Row frames, how a page finds its rows, or how the pages of several
//!   units become one reply.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the boundary declared above")
)]

use std::{mem::size_of, num::NonZeroU64, time::Duration};

use meticulous::ResultExt as _;
use nervix_models::{
    BranchKeyPosition, ClusterNodeIdentity, DomainName, Expression, RemoteBranchKey,
    SchemaFingerprint, StateInspectionRejection, StatePartitioning, StateTableBranchFailure,
    StateTableBranchPosition, StateTableReach, StateTableRef, StateTableRowPositions, Unit,
};
use rkyv::{Archive, Deserialize, Serialize};

use crate::{InterconnectStreamRequest, PoolClass, RequestSubquota};

/// Which of the branches its unit holds a page reads.
///
/// While a partition transition moves keys, the state of one key can lie in two units: in the one
/// that held it and in the one that has taken it over. The two are asked for the same keys, and the
/// reader keeps one copy of each.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub enum StateTableCopies {
    /// Every branch the unit holds.
    Held,
    /// The branches that the current partition count places in this unit.
    PlacedIn(Unit),
    /// The branches the unit held when an external system began to place keys anew, and that no
    /// input since has placed anywhere.
    AwaitingClaim,
    /// The branches that input since then has placed in the unit.
    Claimed,
}

/// The next rows of one state table that `unit` holds, in key order, from the process that owns it.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct ReadStateTablePage {
    pub domain: DomainName,
    pub table: StateTableRef,
    pub unit: Unit,
    /// The committed state the reader planned the page by. The owner answers once it has applied
    /// that state too.
    pub control_revision: u64,
    /// The identity of the table's state, which the rows must be laid out by.
    pub schema: SchemaFingerprint,
    /// How the state was divided when the reader chose the unit.
    pub partitioning: StatePartitioning,
    pub copies: StateTableCopies,
    /// Whether the page names every branch it finds among its copies, for a reader that compares
    /// the copies of several units.
    pub names_every_branch: bool,
    /// The structured `WHERE` predicate, evaluated on the owning node over Arrow batches.
    pub where_clause: Option<Expression>,
    /// Where the page continues, or nothing to begin with the unit's first branch.
    pub after: Option<StateTableBranchPosition>,
    /// The last branch the page may read. The reader has read another copy of the keys that far.
    pub until: Option<BranchKeyPosition>,
    pub max_rows: NonZeroU64,
    /// The hard byte bound for the encoded bodies.
    pub max_bytes: u32,
    /// The encoded bodies the reader's currently free bulk memory can hold with their decoding
    /// charge. This limits optional rows. The first row is still eligible for admission.
    pub preferred_body_bytes: u32,
    /// How long the owner may go on examining rows once it has something to answer with, from when
    /// the request arrives. It then answers with what it found, so the reader waits for that answer
    /// for as long as the owner lives.
    ///
    /// A page that has examined nothing yet may wait for others, such as for memory or for another
    /// task, as long as its request names, which is no shorter: a reader that shares its time among
    /// several units still waits for each of them as long as it waits at all. The owner's own work
    /// counts for none of that wait. Once it is over the reader learns that and nothing else, and is
    /// still where it was.
    pub examines_for: Duration,
    pub target: ClusterNodeIdentity,
}

impl ReadStateTablePage {
    /// Whether a page that came to `reached` has examined anything this request asked for. A
    /// reader that asked for the next page from a position it had already come to would never end.
    pub fn moves_on_to(&self, reached: &StateTableBranchPosition) -> bool {
        if let Some(after) = &self.after
            && !reached.follows(after)
        {
            return false;
        }
        match (&self.until, &reached.branch) {
            (Some(until), Some(branch)) => branch <= until,
            (Some(_), None) => false,
            (None, _) => true,
        }
    }
}

impl InterconnectStreamRequest for ReadStateTablePage {
    const NAME: &'static str = "read_state_table_page";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Transfer;
}

/// What one page holds. Its rows follow in Arrow bodies, which have the fields the table's state
/// identity gives them.
#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub struct StateTablePageDescriptor {
    /// The branches of the page in key order, each with its share of the page's rows. A page asked
    /// to name every branch also names those none of whose rows it holds, so the reader knows which
    /// copy of them to leave out.
    pub runs: Vec<StateTableRunTransfer>,
    /// Where each row stands in its branch.
    pub positions: StateTableRowPositions,
    /// How far the owner has examined the unit's branches.
    pub reached: StateTableReach,
    /// The identities of the Arrow bodies that hold the rows, in row order, each within the owner's
    /// snapshot section bound. A page without rows has none.
    pub bodies: Vec<StatePageBody>,
    /// Branches whose WASM guest scan failed during this page read while other branches continued;
    /// always empty for native state tables.
    pub branch_failures: Vec<StateTableBranchFailure>,
}

/// One branch of a page.
#[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
pub struct StateTableRunTransfer {
    /// The branch key's typed fields; absent for unparametrized state.
    pub branch: RemoteBranchKey,
    /// How many rows of the page are the branch's.
    pub rows: u64,
}

/// The identity of one native Arrow body a page stream carries after its descriptor: its exact
/// length and SHA-256 digest, verified before the body is decoded.
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct StatePageBody {
    pub bytes: u64,
    pub digest: [u8; 32],
}

/// Why the owner of a unit answers no page.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub enum StateTablePageRefusal {
    /// The reader's plan no longer holds. The owner has applied the later committed state at
    /// `revision`, and the unit does not answer there as the plan expects. The reader plans again
    /// once it has applied that state too.
    Superseded {
        revision: u64,
    },
    Rejected(StateInspectionRejection),
}

impl From<StateInspectionRejection> for StateTablePageRefusal {
    fn from(reason: StateInspectionRejection) -> Self {
        Self::Rejected(reason)
    }
}

/// What the owner of a unit answers a request for a page with.
pub type StateTablePageReply = Result<StateTablePageDescriptor, StateTablePageRefusal>;

/// What a page may still put into its descriptor, counted from above while the page grows.
///
/// A descriptor travels as one bounded message. An owner asks this before it takes another branch
/// or row, so its page ends while the descriptor still fits. Each question answers with the room
/// that is left, or with nothing when what is asked for does not fit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StateTableDescriptorRoom {
    limit: u64,
    /// The rows of a body that carries more row bytes than this are divided between two.
    body_bytes: u64,
    /// The message without its branches, rows, bodies, failures and position.
    fixed: u64,
    runs: u64,
    rows: u64,
    /// The longest position of a branch the page has come to.
    position: u64,
    /// Archived bytes taken by per-branch scan failure records.
    failures: u64,
}

impl StateTableDescriptorRoom {
    /// The most bytes one row's position takes: a time of eight bytes and a digest of sixteen.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the widest row position, a remembered key's, is archived as an eight-byte \
                      time and a sixteen-byte digest"
        )
    )]
    const ROW_POSITION_BYTES: u64 = 24;

    /// The most bytes of padding before one archived value.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(fixed, reason = "rkyv aligns no archived value to more than 16 bytes")
    )]
    const PADDING_BYTES: u64 = 16;

    /// The lists of a descriptor, each of which begins aligned: its runs, row positions, position
    /// bytes, bodies, and per-branch failures.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(fixed, reason = "a page descriptor holds five lists")
    )]
    const LISTS: u64 = 5;

    /// The room of an empty page in a descriptor of at most `limit` bytes. The owner halves the
    /// rows of every body that carries more than `body_bytes` row bytes.
    pub fn new(limit: u64, body_bytes: u64) -> Option<Self> {
        let padding = Self::LISTS.checked_mul(Self::PADDING_BYTES)?;
        let fixed = bytes_of::<rkyv::Archived<StateTablePageReply>>().checked_add(padding)?;
        let room = Self {
            limit,
            body_bytes: body_bytes.max(1),
            fixed,
            runs: 0,
            rows: 0,
            position: 0,
            failures: 0,
        };
        room.holding(0)
    }

    /// The room left once the page records one per-branch scan failure, with rows of `row_bytes`
    /// on the page.
    pub fn with_branch_failure(
        self,
        failure: &StateTableBranchFailure,
        row_bytes: u64,
    ) -> Option<Self> {
        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(failure)
            .assured("an in-memory branch failure encodes");
        let added = length(encoded.len()).checked_add(Self::PADDING_BYTES)?;
        let next = Self {
            failures: self.failures.checked_add(added)?,
            ..self
        };
        next.holding(row_bytes)
    }

    /// The room left once the page comes to a branch whose position takes `position` bytes, with
    /// rows of `row_bytes` on the page.
    pub fn at_position(self, position: u64, row_bytes: u64) -> Option<Self> {
        let next = Self {
            position: self.position.max(position),
            ..self
        };
        next.holding(row_bytes)
    }

    /// The room left once the page names one more branch, whose key takes `key` bytes beside the
    /// record of its run, with rows of `row_bytes` on the page.
    pub fn with_run(self, key: u64, row_bytes: u64) -> Option<Self> {
        let next = Self {
            runs: self.runs.checked_add(Self::run_bytes(key)?)?,
            ..self
        };
        next.holding(row_bytes)
    }

    /// The most bytes one named branch takes of a descriptor: the record of its run, and its key,
    /// which takes `key` bytes beside that.
    pub fn run_bytes(key: u64) -> Option<u64> {
        bytes_of::<rkyv::Archived<StateTableRunTransfer>>()
            .checked_add(key)?
            .checked_add(Self::PADDING_BYTES)
    }

    /// The room left once the page takes one more row, which makes its rows `row_bytes` long.
    pub fn with_row(self, row_bytes: u64) -> Option<Self> {
        let next = Self {
            rows: self.rows.checked_add(1)?,
            ..self
        };
        next.holding(row_bytes)
    }

    /// This room, when its descriptor fits with the bodies of rows of `row_bytes`.
    fn holding(self, row_bytes: u64) -> Option<Self> {
        if self.bytes(row_bytes)? > self.limit {
            return None;
        }
        Some(self)
    }

    /// The most bytes the descriptor takes with the bodies of rows of `row_bytes`.
    fn bytes(self, row_bytes: u64) -> Option<u64> {
        let positions = self.rows.checked_mul(Self::ROW_POSITION_BYTES)?;
        let bodies = self
            .most_bodies(row_bytes)?
            .checked_mul(bytes_of::<rkyv::Archived<StatePageBody>>())?;
        let mut bytes = self.fixed;
        for part in [self.runs, positions, self.position, bodies, self.failures] {
            bytes = bytes.checked_add(part)?;
        }
        Some(bytes)
    }

    /// The most bodies the page's rows, which are `row_bytes` long, are divided into. On each level
    /// of halving, only the parts that carry more than one body may divide again, and fewer rows
    /// than two never do.
    pub fn most_bodies(&self, row_bytes: u64) -> Option<u64> {
        let levels = u64::from(u64::BITS - self.rows.leading_zeros());
        let divided = levels.checked_mul(row_bytes / self.body_bytes)?;
        Some(divided.checked_add(1)?.min(self.rows))
    }
}

fn bytes_of<T>() -> u64 {
    length(size_of::<T>())
}

fn length(bytes: usize) -> u64 {
    u64::try_from(bytes).assured("the size of a value in memory fits a u64")
}

#[cfg(all(
    test,
    not(any(feature = "shuttle", feature = "turmoil", feature = "loom"))
))]
mod tests {
    use meticulous::OptionExt as _;
    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_execution::Executor;
    use nervix_models::{
        ClusterNodeIncarnation, ModelKind, ModelName, NodeRef, ProcessorStateSection,
        StateTableBranchRows,
    };
    use nervix_primitives::runtime::{Builder, Runtime};

    use super::*;
    use crate::RkyvMessage;

    fn runtime() -> Runtime {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("ordinary fixture runtime")
    }

    /// Encodes `message` with the admitted production codec, decodes it, and asserts the decoded
    /// value is the original and encodes to the same bytes: branch-key floats compare by their bits
    /// through the bytes, so a signed zero cannot be normalized away.
    async fn assert_round_trip<M>(executor: &Executor, message: M)
    where
        M: RkyvMessage + Clone + PartialEq + std::fmt::Debug,
    {
        let class = PoolClass::Bulk;
        let limit = class.payload_limit(executor);
        let (encoded, _charge) = message
            .clone()
            .encode_rkyv(executor.clone(), class, limit)
            .await
            .assured("a bounded message encodes");
        let (decoded, _charge) = M::decode_rkyv(executor.clone(), class, encoded.clone())
            .await
            .assured("the encoded message decodes");
        assert_eq!(decoded, message);
        let (again, _charge) = decoded
            .encode_rkyv(executor.clone(), class, limit)
            .await
            .assured("the decoded message encodes");
        assert_eq!(
            again, encoded,
            "every bit of the message survives the round trip"
        );
    }

    fn table(arbitrary: &mut Arbitrary<'_>) -> StateTableRef {
        match arbitrary.entropy().byte() % 3 {
            0 => return StateTableRef::Relay(arbitrary.name()),
            1 => {
                return StateTableRef::WasmTable {
                    processor: arbitrary.name(),
                    table: arbitrary.name(),
                };
            }
            _ => {}
        }
        let (kind, section) = arbitrary.entropy().pick([
            (ModelKind::Reorderer, ProcessorStateSection::Pending),
            (ModelKind::Correlator, ProcessorStateSection::Left),
            (ModelKind::Correlator, ProcessorStateSection::Right),
            (ModelKind::Deduplicator, ProcessorStateSection::Keys),
            (ModelKind::WindowProcessor, ProcessorStateSection::Rows),
            (ModelKind::WindowProcessor, ProcessorStateSection::Header),
            (
                ModelKind::WindowProcessor,
                ProcessorStateSection::Accumulators,
            ),
            (ModelKind::Inferencer, ProcessorStateSection::State),
            (ModelKind::WasmProcessor, ProcessorStateSection::Header),
        ]);
        StateTableRef::Processor {
            processor: NodeRef::new(kind, arbitrary.name::<ModelName>()),
            section,
        }
    }

    fn request(arbitrary: &mut Arbitrary<'_>) -> ReadStateTablePage {
        let copies = match arbitrary.entropy().byte() % 4 {
            0 => StateTableCopies::Held,
            1 => StateTableCopies::PlacedIn(arbitrary.unit()),
            2 => StateTableCopies::AwaitingClaim,
            _ => StateTableCopies::Claimed,
        };
        let continues = arbitrary.entropy().flag();
        let ends = arbitrary.entropy().flag();
        ReadStateTablePage {
            domain: arbitrary.name(),
            table: table(arbitrary),
            unit: arbitrary.unit(),
            control_revision: arbitrary.entropy().any_u64(),
            schema: arbitrary.schema_fingerprint(),
            partitioning: arbitrary.state_partitioning(),
            copies,
            names_every_branch: arbitrary.entropy().flag(),
            where_clause: arbitrary.entropy().flag().then(|| arbitrary.expression()),
            after: continues.then(|| arbitrary.state_table_branch_position()),
            until: ends.then(|| arbitrary.branch_key_position()),
            max_rows: arbitrary.positive_u64(),
            max_bytes: u32::from_le_bytes(std::array::from_fn(|_| arbitrary.entropy().byte())),
            preferred_body_bytes: u32::from_le_bytes(std::array::from_fn(|_| {
                arbitrary.entropy().byte()
            })),
            examines_for: Duration::from_nanos(arbitrary.entropy().any_u64()),
            target: ClusterNodeIdentity::new(
                arbitrary.name(),
                ClusterNodeIncarnation::new(arbitrary.positive_u64().get()),
            ),
        }
    }

    fn descriptor(arbitrary: &mut Arbitrary<'_>) -> StateTablePageDescriptor {
        let mut runs = Vec::new();
        let mut rows = 0_usize;
        for _ in 0..arbitrary.entropy().count(3) {
            let held = arbitrary.entropy().count(3);
            rows = rows
                .checked_add(held)
                .assured("a generated page has a few rows");
            runs.push(StateTableRunTransfer {
                branch: arbitrary.remote_branch_key(),
                rows: u64::try_from(held).assured("a generated run has a few rows"),
            });
        }
        let mut bodies = Vec::new();
        for _ in 0..arbitrary.entropy().count(3) {
            bodies.push(StatePageBody {
                bytes: arbitrary.positive_u64().get(),
                digest: arbitrary.digest(),
            });
        }
        let reached = if arbitrary.entropy().flag() {
            StateTableReach::Branch(arbitrary.state_table_branch_position())
        } else {
            StateTableReach::End
        };
        let mut branch_failures = Vec::new();
        for _ in 0..arbitrary.entropy().count(2) {
            let reason = arbitrary.entropy().pick([
                nervix_models::StateTableBranchFailureReason::ModuleCompilation,
                nervix_models::StateTableBranchFailureReason::Instantiation,
                nervix_models::StateTableBranchFailureReason::Initialization,
                nervix_models::StateTableBranchFailureReason::StateRestore,
                nervix_models::StateTableBranchFailureReason::Trap,
                nervix_models::StateTableBranchFailureReason::LimitExceeded,
                nervix_models::StateTableBranchFailureReason::InvalidReply,
                nervix_models::StateTableBranchFailureReason::GuestRefused,
                nervix_models::StateTableBranchFailureReason::Deadline,
            ]);
            branch_failures.push(StateTableBranchFailure {
                branch_fingerprint: arbitrary
                    .entropy()
                    .flag()
                    .then(|| nervix_models::BranchKeyFingerprint::new(arbitrary.digest())),
                reason,
                detail: arbitrary.entropy().flag().then(|| arbitrary.name_text()),
            });
        }
        StateTablePageDescriptor {
            runs,
            positions: arbitrary.state_table_row_positions(rows),
            reached,
            bodies,
            branch_failures,
        }
    }

    fn reply(arbitrary: &mut Arbitrary<'_>) -> StateTablePageReply {
        if arbitrary.entropy().flag() {
            return Err(refusal(arbitrary));
        }
        Ok(descriptor(arbitrary))
    }

    fn refusal(arbitrary: &mut Arbitrary<'_>) -> StateTablePageRefusal {
        if arbitrary.entropy().flag() {
            return StateTablePageRefusal::Superseded {
                revision: arbitrary.entropy().any_u64(),
            };
        }
        let reason = arbitrary.entropy().pick([
            StateInspectionRejection::OwnerUnavailable,
            StateInspectionRejection::NotReady,
            StateInspectionRejection::ReplyTooLarge,
            StateInspectionRejection::InvalidCondition,
        ]);
        StateTablePageRefusal::Rejected(reason)
    }

    #[test]
    fn bolero_state_table_page_messages_round_trip() {
        let runtime = runtime();
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let request = request(&mut arbitrary);
                let reply = reply(&mut arbitrary);
                runtime.block_on(async {
                    let executor = Executor::default();
                    assert_round_trip(&executor, request).await;
                    assert_round_trip(&executor, reply).await;
                });
            });
    }

    #[test]
    fn a_page_moves_on_only_past_where_its_request_begins_and_up_to_where_it_ends() {
        let mut arbitrary = Arbitrary::new(&[7; 256], Domain::Vocabulary);
        let key = |bytes: &[u8]| BranchKeyPosition::new(bytes.to_vec());
        let all_of = |bytes: &[u8]| StateTableBranchPosition {
            branch: Some(key(bytes)),
            rows: StateTableBranchRows::All,
        };
        let request = ReadStateTablePage {
            after: Some(all_of(b"b")),
            until: Some(key(b"d")),
            ..request(&mut arbitrary)
        };
        assert!(!request.moves_on_to(&all_of(b"a")));
        assert!(!request.moves_on_to(&all_of(b"b")));
        assert!(request.moves_on_to(&all_of(b"c")));
        assert!(request.moves_on_to(&all_of(b"d")));
        assert!(!request.moves_on_to(&all_of(b"e")));

        let request = ReadStateTablePage {
            after: None,
            until: None,
            ..request
        };
        assert!(request.moves_on_to(&all_of(b"a")));
    }

    /// How many bodies an owner divides `rows`, the bytes of each row, into.
    fn divided(rows: &[u64], body_bytes: u64) -> usize {
        if rows.len() <= 1 || rows.iter().sum::<u64>() <= body_bytes {
            return usize::from(!rows.is_empty());
        }
        let (first, second) = rows.split_at(rows.len().div_ceil(2));
        divided(first, body_bytes)
            .checked_add(divided(second, body_bytes))
            .assured("a page has fewer bodies than rows")
    }

    #[test]
    fn bolero_a_descriptor_stays_within_the_room_its_page_counted() {
        let runtime = runtime();
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let body_bytes = arbitrary.entropy().between(1..=96);
                let mut room = StateTableDescriptorRoom::new(u64::MAX, body_bytes)
                    .assured("every descriptor fits the greatest limit");
                let mut runs = Vec::new();
                let mut rows = Vec::new();
                let mut row_bytes = 0_u64;
                for _ in 0..arbitrary.entropy().count(9) {
                    let branch = arbitrary.remote_branch_key();
                    let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&branch)
                        .assured("a branch key encodes into memory");
                    let beside_run = length(encoded.len())
                        .checked_sub(bytes_of::<rkyv::Archived<RemoteBranchKey>>())
                        .assured("an encoded key holds its own record");
                    room = room
                        .with_run(beside_run, row_bytes)
                        .assured("a few branches fit the greatest limit");
                    let held = arbitrary.entropy().count(9);
                    for _ in 0..held {
                        let row = arbitrary.entropy().up_to(64);
                        rows.push(row);
                        row_bytes = row_bytes
                            .checked_add(row)
                            .assured("a generated page has a few rows");
                        room = room
                            .with_row(row_bytes)
                            .assured("a few rows fit the greatest limit");
                    }
                    runs.push(StateTableRunTransfer {
                        branch,
                        rows: length(held),
                    });
                }
                let position = arbitrary.state_table_branch_position();
                let key = position
                    .branch
                    .as_ref()
                    .map_or(0, |key| key.as_bytes().len());
                room = room
                    .at_position(length(key), row_bytes)
                    .assured("one position fits the greatest limit");
                let mut bodies = Vec::new();
                for _ in 0..divided(&rows, body_bytes) {
                    bodies.push(StatePageBody {
                        bytes: arbitrary.positive_u64().get(),
                        digest: arbitrary.digest(),
                    });
                }
                let descriptor = StateTablePageDescriptor {
                    runs,
                    positions: arbitrary.state_table_row_positions(rows.len()),
                    reached: StateTableReach::Branch(position),
                    bodies,
                    branch_failures: Vec::new(),
                };
                let reply: StateTablePageReply = Ok(descriptor);
                let counted = room
                    .bytes(row_bytes)
                    .assured("a few rows fit the greatest limit");
                let encoded = runtime.block_on(async {
                    let executor = Executor::default();
                    let class = PoolClass::Bulk;
                    let (encoded, _charge) = reply
                        .encode_rkyv(executor.clone(), class, class.payload_limit(&executor))
                        .await
                        .assured("a bounded message encodes");
                    encoded.len()
                });
                assert!(
                    length(encoded) <= counted,
                    "the descriptor takes {encoded} bytes and its page counted {counted}"
                );
                let exact = StateTableDescriptorRoom {
                    limit: counted,
                    ..room
                };
                assert_eq!(exact.holding(row_bytes), Some(exact));
                let short = StateTableDescriptorRoom {
                    limit: counted
                        .checked_sub(1)
                        .assured("a descriptor is never empty"),
                    ..room
                };
                assert_eq!(short.holding(row_bytes), None);
            });
    }

    #[test]
    fn bolero_malformed_state_table_page_messages_fail_typed() {
        let runtime = runtime();
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let Some((selector, payload)) = bytes.split_first() else {
                    return;
                };
                let payload = payload.to_vec();
                runtime.block_on(async {
                    let executor = Executor::default();
                    let class = PoolClass::Bulk;
                    if selector.is_multiple_of(2) {
                        let decoded =
                            ReadStateTablePage::decode_rkyv(executor.clone(), class, payload).await;
                        if let Ok((decoded, _charge)) = decoded {
                            assert_round_trip(&executor, decoded).await;
                        }
                    } else {
                        let decoded =
                            StateTablePageReply::decode_rkyv(executor.clone(), class, payload)
                                .await;
                        if let Ok((decoded, _charge)) = decoded {
                            assert_round_trip(&executor, decoded).await;
                        }
                    }
                });
            });
    }
}
