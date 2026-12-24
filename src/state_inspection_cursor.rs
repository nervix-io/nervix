//! Sealed continuations for one domain-owned state inspection.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The canonical cursor of each inspected kind, the read a continuation belongs to,
//!   the key each node derives from the cluster's continuation secret, and the sealed token: its
//!   layout, sealing and opening.
//! - **Depends on.** Typed names and fingerprints, the consensus continuation secret, the
//!   cryptography boundary's sealing, opening and randomness, serde JSON, rkyv and maintained
//!   base64 encoding.
//! - **Must not know.** Schedules, rows, state storage, sessions or how a position is found again.
//!
//! A continuation is a sealed token. The cursor inside it says how far the read has come and what
//! it was a read of. The position of a state table read is made of values, those of a branch key
//! among them, which nobody but a node of the cluster can read. The read a token belongs to (the
//! statement, the domain, the inspected entity and what the read selects) is the seal's associated
//! data, so the token opens for that read alone. Each node seals under a key it derives from the
//! cluster's continuation secret, its name, a random identity of its start and a key generation,
//! with AES-256-GCM and a nonce the module generates, so no two nodes or starts share a key. The
//! token names the issuer, its start, the secret and key generations and the nonce, so any node
//! derives the key that opens it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the boundary declared above")
)]

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::{CONTINUATION_KEY_LEN, ContinuationSecret};
use nervix_crypto::{aead, random};
use nervix_models::{
    ClusterNodeName, DomainName, FieldName, NodeRef, SchemaFingerprint,
    StateInspectionBranchSelection, StatePartitioning, StateTablePosition, Unit, WasmStateBinding,
    WasmStateEntryKey,
};
use nervix_primitives::sync::Mutex;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

/// The width of a node's start identity, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "128 random bits keep two starts of the same node from deriving one key, a \
                  collision chance far below the 2^-32 SP 800-38D accepts for random nonces"
    )
)]
const START_IDENTITY_LEN: usize = 16;

/// The label that opens every continuation key's fixed input, keeping it apart from any other
/// derivation from the same secret.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the SP 800-108 label of the continuation key derivation, part of the stored \
                  token contract"
    )
)]
const KEY_LABEL: &[u8] = b"nervix state inspection continuation key";

/// How far a read of a state table has come.
///
/// The position names values, so the read goes on from it whatever the state has become since. It
/// is a position among the rows of one state identity, whose branches are divided in one way.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StateInspectionCursor {
    pub(crate) schema: SchemaFingerprint,
    pub(crate) partitioning: StatePartitioning,
    /// Nothing for a read that has not come past anything yet.
    pub(crate) position: Option<StateTablePosition>,
}

impl StateInspectionCursor {
    /// Whether both cursors stand among the same rows. The rows of another state identity are other
    /// rows, and the positions among branches divided in another way name other partitions.
    pub(crate) fn shares_rows_with(&self, other: &Self) -> bool {
        self.schema == other.schema && self.partitioning == other.partitioning
    }
}

/// How far a read of a WASM processor's guest state has come: the last branch entry it returned.
///
/// The read goes on from that entry whatever its guests have saved and whichever branches a reset
/// has started again since. It is a position among the guest states of one state identity, which
/// the pinned module is part of, and whose branches are divided in one way.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WasmStateInspectionCursor {
    pub(crate) schema: SchemaFingerprint,
    pub(crate) binding: WasmStateBinding,
    pub(crate) partitioning: StatePartitioning,
    pub(crate) unit: Unit,
    pub(crate) after: WasmStateEntryKey,
}

/// The statement family a read is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) enum InspectedState {
    /// `SHOW RELAY ... MATERIALIZED STATE`.
    MaterializedRelay,
    /// `SHOW <processor kind> ... STATE` of a deduplicator, reorderer, correlator, window processor
    /// or inferencer.
    Processor,
    /// `SHOW WASM PROCESSOR ... STATE`.
    WasmProcessor,
}

/// The read a continuation belongs to: the statement, the domain, the inspected entity and what the
/// read selects of its state. Its encoding is the seal's associated data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ContinuationScope {
    state: InspectedState,
    domain: DomainName,
    entity: NodeRef,
    selection: ReadSelection,
}

/// What a read selects of the state of its entity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
enum ReadSelection {
    /// The guest state of these branches.
    Branches(StateInspectionBranchSelection),
    /// The rows of one state table that a condition holds for, which is written canonically.
    Table {
        table: FieldName,
        condition: Option<String>,
    },
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum StateInspectionCursorError {
    #[error("the inspection continuation exceeds its {limit}-byte bound")]
    TooLarge { limit: usize },
    #[error("the inspection continuation is not canonical base64")]
    Base64,
    #[error("the inspection continuation does not contain the current sealed shape")]
    Shape,
    #[error("the inspection continuation is not canonically encoded")]
    NonCanonical,
    #[error("the inspection continuation was sealed under another generation of the secret")]
    SecretGeneration,
    #[error("the inspection continuation does not open for this read")]
    Unopened,
    #[error("the opened inspection continuation does not hold the current cursor shape")]
    Cursor,
    #[error("the inspection continuation could not be sealed")]
    Seal,
}

/// The token's layout before its base64 text: who sealed it, under which key, and the sealed
/// cursor.
#[derive(Debug, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct SealedContinuation {
    issuer: ClusterNodeName,
    start: [u8; START_IDENTITY_LEN],
    secret_generation: u64,
    key_generation: u64,
    nonce: [u8; aead::NONCE_LEN],
    /// The cursor's JSON encrypted in place, followed by its full tag.
    sealed: Vec<u8>,
}

/// The key `issuer`'s start `start` sealed with under generation `secret_generation` of the
/// secret and its own `key_generation`.
fn continuation_key(
    secret: &ContinuationSecret,
    issuer: &ClusterNodeName,
    start: &[u8; START_IDENTITY_LEN],
    key_generation: u64,
) -> nervix_crypto::secret::SecretBytes<CONTINUATION_KEY_LEN> {
    let issuer = issuer.as_str().as_bytes();
    let issuer_length =
        u32::try_from(issuer.len()).assured("a validated node name is far shorter than 2^32 bytes");
    // The label, a zero separator, then the context: each field fixed-width or prefixed with its
    // length, so two different contexts never encode to the same input.
    let mut fixed_input = Vec::new();
    fixed_input.extend_from_slice(KEY_LABEL);
    fixed_input.push(0);
    fixed_input.extend_from_slice(&secret.generation().get().to_be_bytes());
    fixed_input.extend_from_slice(&issuer_length.to_be_bytes());
    fixed_input.extend_from_slice(issuer);
    fixed_input.extend_from_slice(start);
    fixed_input.extend_from_slice(&key_generation.to_be_bytes());
    // SP 800-108r1 section 4 ends the fixed input with the output length in bits.
    let bits = CONTINUATION_KEY_LEN
        .checked_mul(8)
        .assured("a 32-byte key is 256 bits");
    let bits = u32::try_from(bits).assured("a 32-byte key is 256 bits");
    fixed_input.extend_from_slice(&bits.to_be_bytes());
    secret.derive_key(&fixed_input)
}

impl SealedContinuation {
    /// The canonical token of this layout: its archive in unpadded URL-safe base64, within `limit`
    /// bytes.
    fn encode(&self, limit: usize) -> Result<String, Report<StateInspectionCursorError>> {
        let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(self)
            .change_context(StateInspectionCursorError::Shape)?;
        let token = base64_simd::URL_SAFE_NO_PAD.encode_to_string(&bytes);
        if token.len() > limit {
            return Err(Report::new(StateInspectionCursorError::TooLarge { limit }));
        }
        Ok(token)
    }

    /// The layout a canonical token carries. Any other text, a differently written encoding of the
    /// same values included, is refused.
    fn decode(token: &str, limit: usize) -> Result<Self, Report<StateInspectionCursorError>> {
        if token.len() > limit {
            return Err(Report::new(StateInspectionCursorError::TooLarge { limit }));
        }
        let bytes = base64_simd::URL_SAFE_NO_PAD
            .decode_to_vec(token)
            .change_context(StateInspectionCursorError::Base64)?;
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
        aligned.extend_from_slice(&bytes);
        let sealed = rkyv::from_bytes::<Self, rkyv::rancor::Error>(&aligned)
            .change_context(StateInspectionCursorError::Shape)?;
        if sealed.encode(limit)? != token {
            return Err(Report::new(StateInspectionCursorError::NonCanonical));
        }
        Ok(sealed)
    }
}

impl ContinuationScope {
    pub(crate) fn for_branches(
        state: InspectedState,
        domain: DomainName,
        entity: NodeRef,
        branches: StateInspectionBranchSelection,
    ) -> Self {
        Self {
            state,
            domain,
            entity,
            selection: ReadSelection::Branches(branches),
        }
    }

    pub(crate) fn for_table(
        state: InspectedState,
        domain: DomainName,
        entity: NodeRef,
        table: FieldName,
        condition: Option<String>,
    ) -> Self {
        Self {
            state,
            domain,
            entity,
            selection: ReadSelection::Table { table, condition },
        }
    }

    /// The seal's associated data: the read's canonical JSON.
    fn associated_data(&self) -> Result<Vec<u8>, Report<StateInspectionCursorError>> {
        serde_json::to_vec(self).change_context(StateInspectionCursorError::Shape)
    }

    /// The cursor `token` holds, when the token opens for this read under `secret`.
    pub(crate) fn open<T: DeserializeOwned>(
        &self,
        secret: &ContinuationSecret,
        token: &str,
        limit: usize,
    ) -> Result<T, Report<StateInspectionCursorError>> {
        let SealedContinuation {
            issuer,
            start,
            secret_generation,
            key_generation,
            nonce,
            mut sealed,
        } = SealedContinuation::decode(token, limit)?;
        if secret_generation != secret.generation().get() {
            return Err(Report::new(StateInspectionCursorError::SecretGeneration));
        }
        let key = aead::Key::new(&continuation_key(secret, &issuer, &start, key_generation));
        let associated_data = self.associated_data()?;
        let cursor = key
            .open_in_place(
                aead::Nonce::from_bytes(nonce),
                &associated_data,
                &mut sealed,
            )
            .change_context(StateInspectionCursorError::Unopened)?;
        serde_json::from_slice(cursor).change_context(StateInspectionCursorError::Cursor)
    }
}

/// The key a node seals with now: derived from the newest secret a read on this node has applied,
/// and replaced by the key of its next generation once it has sealed all a key may.
struct IssuedKey {
    /// The secret the key was derived from, which also derives the key's successor.
    secret: ContinuationSecret,
    key_generation: u64,
    sealer: aead::RandomNonceSealer,
}

impl IssuedKey {
    fn derive(
        secret: ContinuationSecret,
        issuer: &ClusterNodeName,
        start: &[u8; START_IDENTITY_LEN],
        key_generation: u64,
    ) -> Self {
        let sealer =
            aead::RandomNonceSealer::new(&continuation_key(&secret, issuer, start, key_generation));
        Self {
            secret,
            key_generation,
            sealer,
        }
    }

    /// The key of the next generation under the same secret, which takes over once this key has
    /// sealed all it may.
    fn successor(&self, issuer: &ClusterNodeName, start: &[u8; START_IDENTITY_LEN]) -> Self {
        let next = self.key_generation.checked_add(1).assured(
            "each key generation seals 2^32 continuations, so 2^64 generations never pass",
        );
        Self::derive(self.secret.clone(), issuer, start, next)
    }
}

/// Seals the continuations this node issues, under keys only this start of this node derives.
pub(crate) struct ContinuationSeal {
    issuer: ClusterNodeName,
    start: [u8; START_IDENTITY_LEN],
    /// The key this node seals under, which one seal at a time uses and replaces.
    key: Mutex<Option<IssuedKey>>,
}

impl ContinuationSeal {
    /// The seal of node `issuer`, under a start identity drawn at random now.
    pub(crate) fn new(issuer: ClusterNodeName) -> Self {
        let mut start = [0; START_IDENTITY_LEN];
        random::fill(&mut start);
        Self {
            issuer,
            start,
            key: Mutex::new(None),
        }
    }

    /// `cursor` sealed for `scope` under `secret`, as a token within `limit` bytes.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "an operator's state inspection seals the continuation it returns, once per \
                      page or per returned guest-state entry, outside graph execution"
        )
    )]
    pub(crate) async fn seal(
        &self,
        secret: &ContinuationSecret,
        scope: &ContinuationScope,
        cursor: &impl Serialize,
        limit: usize,
    ) -> Result<String, Report<StateInspectionCursorError>> {
        let mut current = self.key.lock().await;
        self.seal_under(&mut current, secret, scope, cursor, limit)
    }

    /// `cursor` sealed under the key `current` holds. The seal derives a key first when it holds
    /// none, or one of an older secret than the read applied, and replaces a key once it has sealed
    /// all it may. It never returns to an older secret, so it derives each key once and counts every
    /// invocation of it.
    fn seal_under(
        &self,
        current: &mut Option<IssuedKey>,
        secret: &ContinuationSecret,
        scope: &ContinuationScope,
        cursor: &impl Serialize,
        limit: usize,
    ) -> Result<String, Report<StateInspectionCursorError>> {
        let mut sealed =
            serde_json::to_vec(cursor).change_context(StateInspectionCursorError::Shape)?;
        let associated_data = scope.associated_data()?;
        let issued = match current.take() {
            // The key of the read's secret, or of a newer one another read applied since: the
            // token of a read that predates a rotation is sealed under the rotated secret, which
            // every node opens it with once the rotation reaches it.
            Some(issued) if issued.secret.generation() >= secret.generation() => issued,
            // The first seal of this start, or the first since this node applied a newer secret.
            _ => IssuedKey::derive(secret.clone(), &self.issuer, &self.start, 0),
        };
        let issued = current.insert(issued);
        let nonce = match issued
            .sealer
            .seal_in_place_append_tag(&associated_data, &mut sealed)
        {
            Ok(nonce) => nonce,
            // The refusal leaves the plaintext as it was, so the successor seals it.
            Err(report)
                if matches!(
                    report.current_context(),
                    aead::AeadError::InvocationLimitReached
                ) =>
            {
                *issued = issued.successor(&self.issuer, &self.start);
                issued
                    .sealer
                    .seal_in_place_append_tag(&associated_data, &mut sealed)
                    .change_context(StateInspectionCursorError::Seal)?
            }
            Err(report) => return Err(report.change_context(StateInspectionCursorError::Seal)),
        };
        let envelope = SealedContinuation {
            issuer: self.issuer.clone(),
            start: self.start,
            secret_generation: issued.secret.generation().get(),
            key_generation: issued.key_generation,
            nonce: nonce.to_bytes(),
            sealed,
        };
        envelope.encode(limit)
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::num::{NonZeroU16, NonZeroU64};

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_consensus::{CONTINUATION_SECRET_LEN, ContinuationSecret};
    use nervix_models::{
        ClusterNodeName, DomainName, FieldName, ModelKind, NodeRef, PartitionEpochNumber,
        RelayName, ResolvedParametrizerPartitions, StatePartitioning,
    };

    use super::{ContinuationScope, InspectedState};

    /// The bound every test token is held to: the session's default string bound.
    pub(crate) const LIMIT: usize = nervix_client_wire::SessionLimits::DEFAULT.string_bytes();

    pub(crate) fn secret(generation: u64, byte: u8) -> ContinuationSecret {
        ContinuationSecret::for_tests(
            NonZeroU64::new(generation).assured("test generations are positive"),
            [byte; CONTINUATION_SECRET_LEN],
        )
    }

    pub(crate) fn node(name: &str) -> ClusterNodeName {
        ClusterNodeName::parse(name).assured("test node names are valid")
    }

    /// A state that a parametrizer divides by four since the first change of its count.
    pub(crate) fn four_partitions() -> StatePartitioning {
        let count = NonZeroU16::new(4).assured("four is not zero");
        StatePartitioning::Partitions {
            epoch: PartitionEpochNumber::FIRST.next(),
            count: ResolvedParametrizerPartitions::Direct(count),
        }
    }

    pub(crate) fn relay_scope() -> ContinuationScope {
        ContinuationScope::for_table(
            InspectedState::MaterializedRelay,
            DomainName::parse("sales").assured("valid domain"),
            NodeRef::new(
                ModelKind::Relay,
                RelayName::parse("events").assured("valid relay"),
            ),
            FieldName::parse("record").assured("valid table name"),
            None,
        )
    }
}

#[cfg(test)]
mod tests {
    use nervix_models::{
        BranchKeyPosition, ModelKind, ModelName, StateTableBranchPosition, StateTableBranchRows,
        StateTableLane, StateTableReach, StateTableRowPosition, Unit,
    };

    use super::{test_support::*, *};

    fn cursor() -> StateInspectionCursor {
        StateInspectionCursor {
            schema: SchemaFingerprint::from_digest([7; 32]),
            partitioning: four_partitions(),
            position: Some(StateTablePosition {
                lane: StateTableLane::Unit(Unit::partition(3)),
                reached: StateTableReach::Branch(StateTableBranchPosition {
                    branch: Some(BranchKeyPosition::new(b"\x02acme\x00\x01".to_vec())),
                    rows: StateTableBranchRows::Through(StateTableRowPosition::Sequence(u64::MAX)),
                }),
            }),
        }
    }

    #[test]
    fn a_sealed_cursor_keeps_its_complete_position_within_its_bound() {
        let seal = ContinuationSeal::new(node("node-1"));
        let secret = secret(1, 5);
        let scope = relay_scope();
        let original = cursor();
        let mut key = None;
        let token = seal
            .seal_under(&mut key, &secret, &scope, &original, LIMIT)
            .assured("the fixed cursor fits the default bound");
        assert_eq!(
            scope
                .open::<StateInspectionCursor>(&secret, &token, token.len())
                .assured("the exact bound is inclusive"),
            original
        );
        assert!(
            scope
                .open::<StateInspectionCursor>(&secret, &token, token.len() - 1)
                .is_err()
        );
        assert!(
            seal.seal_under(&mut key, &secret, &scope, &original, token.len() - 1)
                .is_err(),
            "a token that would pass its bound is refused"
        );
    }

    #[test]
    fn bolero_state_inspection_cursor_round_trips() {
        let secret = secret(1, 5);
        let scope = relay_scope();
        bolero::check!()
            .with_iterations(128)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let seal = ContinuationSeal::new(node("node-1"));
                let mut key = None;
                let mut arbitrary =
                    nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
                let begun = arbitrary.entropy().flag();
                let original = StateInspectionCursor {
                    schema: arbitrary.schema_fingerprint(),
                    partitioning: arbitrary.state_partitioning(),
                    position: begun.then(|| arbitrary.state_table_position()),
                };
                let token = seal
                    .seal_under(&mut key, &secret, &scope, &original, LIMIT)
                    .assured("a bounded generated cursor fits");
                let opened = scope
                    .open::<StateInspectionCursor>(&secret, &token, LIMIT)
                    .assured("a sealed cursor opens for its own read");
                assert_eq!(opened, original);
                let kind = match arbitrary.entropy().byte() % 6 {
                    0 => ModelKind::Relay,
                    1 => ModelKind::Reorderer,
                    2 => ModelKind::Correlator,
                    3 => ModelKind::Deduplicator,
                    4 => ModelKind::WindowProcessor,
                    _ => ModelKind::Inferencer,
                };
                let other = ContinuationScope::for_table(
                    InspectedState::Processor,
                    arbitrary.name(),
                    NodeRef::new(kind, arbitrary.name::<ModelName>()),
                    arbitrary.name(),
                    None,
                );
                assert!(
                    other
                        .open::<StateInspectionCursor>(&secret, &token, LIMIT)
                        .is_err(),
                    "a cursor opens for no other read"
                );
            });
    }

    #[test]
    fn a_state_table_cursor_binds_its_table_name_and_where_condition() {
        let seal = ContinuationSeal::new(node("node-1"));
        let secret = secret(1, 5);
        let scope = |table, condition: Option<&str>| {
            ContinuationScope::for_table(
                InspectedState::Processor,
                DomainName::parse("sales").assured("valid domain"),
                NodeRef::new(
                    ModelKind::WindowProcessor,
                    ModelName::parse("latency_windows").assured("valid processor"),
                ),
                FieldName::parse(table).assured("valid table name"),
                condition.map(str::to_string),
            )
        };
        let read = scope("rows", Some("state.latency > 1000"));
        let original = cursor();
        let mut key = None;
        let token = seal
            .seal_under(&mut key, &secret, &read, &original, LIMIT)
            .assured("state table cursor seals");
        assert_eq!(
            read.open::<StateInspectionCursor>(&secret, &token, LIMIT)
                .assured("matching table and WHERE opens the cursor"),
            original
        );
        for other in [
            scope("header", Some("state.latency > 1000")),
            scope("rows", Some("state.latency > 2000")),
            scope("rows", None),
        ] {
            assert!(
                other
                    .open::<StateInspectionCursor>(&secret, &token, LIMIT)
                    .is_err(),
                "{other:?}"
            );
        }
    }
}

#[cfg(test)]
mod wasm_tests {
    use nervix_models::{
        BranchKeyFingerprint, ModelKind, ModelName, ResourceName, WasmProcessorName,
    };

    use super::{test_support::*, *};

    fn wasm_scope(processor: WasmProcessorName) -> ContinuationScope {
        ContinuationScope::for_branches(
            InspectedState::WasmProcessor,
            DomainName::parse("sales").assured("valid domain"),
            NodeRef::new(ModelKind::WasmProcessor, processor),
            StateInspectionBranchSelection::All,
        )
    }

    fn cursor() -> WasmStateInspectionCursor {
        WasmStateInspectionCursor {
            schema: SchemaFingerprint::from_digest([7; 32]),
            binding: WasmStateBinding {
                resource: ResourceName::parse("counting_guests").assured("valid resource"),
                version: 4,
                file: "counting.wasm".to_string(),
            },
            partitioning: four_partitions(),
            unit: Unit::partition(3),
            after: WasmStateEntryKey(Some(BranchKeyFingerprint::new([29; 32]))),
        }
    }

    #[test]
    fn a_wasm_cursor_opens_for_its_read_alone_and_never_as_another_kinds_cursor() {
        let seal = ContinuationSeal::new(node("node-1"));
        let secret = secret(1, 9);
        let scope =
            wasm_scope(WasmProcessorName::parse("counting_guest").assured("valid processor"));
        let original = cursor();
        let mut key = None;
        let token = seal
            .seal_under(&mut key, &secret, &scope, &original, LIMIT)
            .assured("the fixed cursor fits");
        assert_eq!(
            scope
                .open::<WasmStateInspectionCursor>(&secret, &token, LIMIT)
                .assured("the WASM cursor opens for its read"),
            original
        );
        assert!(
            scope
                .open::<StateInspectionCursor>(&secret, &token, LIMIT)
                .is_err(),
            "a WASM cursor is no materialized or processor cursor"
        );
        assert!(
            relay_scope()
                .open::<WasmStateInspectionCursor>(&secret, &token, LIMIT)
                .is_err(),
            "a WASM continuation opens for no relay read"
        );
    }

    #[test]
    fn bolero_wasm_state_inspection_cursor_round_trips() {
        let secret = secret(1, 9);
        bolero::check!()
            .with_iterations(128)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let seal = ContinuationSeal::new(node("node-1"));
                let mut key = None;
                let mut arbitrary =
                    nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
                let fingerprint =
                    BranchKeyFingerprint::new(std::array::from_fn(|_| arbitrary.entropy().byte()));
                let scope = wasm_scope(arbitrary.name());
                let original = WasmStateInspectionCursor {
                    schema: arbitrary.schema_fingerprint(),
                    binding: WasmStateBinding {
                        resource: arbitrary.name(),
                        version: arbitrary.entropy().any_u64(),
                        file: arbitrary.name::<ModelName>().as_str().to_string(),
                    },
                    partitioning: arbitrary.state_partitioning(),
                    unit: if arbitrary.entropy().flag() {
                        Unit::SINGLE
                    } else {
                        Unit::partition(u32::from(arbitrary.entropy().byte()))
                    },
                    after: WasmStateEntryKey(arbitrary.entropy().flag().then_some(fingerprint)),
                };
                let token = seal
                    .seal_under(&mut key, &secret, &scope, &original, LIMIT)
                    .assured("a bounded generated cursor fits");
                let opened = scope
                    .open::<WasmStateInspectionCursor>(&secret, &token, LIMIT)
                    .assured("a sealed cursor opens for its own read");
                assert_eq!(opened, original);
            });
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod sealing_tests {
    use base64::Engine as _;
    use nervix_models::{
        BranchKeyFingerprint, BranchKeyPosition, ModelKind, ModelName, RelayName,
        StateTableBranchPosition, StateTableBranchRows, StateTableLane, StateTableReach,
    };

    use super::{test_support::*, *};

    fn cursor() -> StateInspectionCursor {
        StateInspectionCursor {
            schema: SchemaFingerprint::from_digest([3; 32]),
            partitioning: StatePartitioning::Undivided,
            position: Some(StateTablePosition {
                lane: StateTableLane::Unit(Unit::SINGLE),
                reached: StateTableReach::Branch(StateTableBranchPosition {
                    branch: Some(BranchKeyPosition::new(b"acme".to_vec())),
                    rows: StateTableBranchRows::All,
                }),
            }),
        }
    }

    fn sealed(seal: &ContinuationSeal, secret: &ContinuationSecret) -> String {
        let mut key = None;
        seal.seal_under(&mut key, secret, &relay_scope(), &cursor(), LIMIT)
            .assured("the fixed cursor fits")
    }

    #[test]
    fn a_continuation_opens_through_any_node_and_after_its_issuer_restarts() {
        let secret = secret(1, 5);
        let issuer = ContinuationSeal::new(node("node-1"));
        let token = sealed(&issuer, &secret);
        // Opening needs only the cluster's secret, which every node holds: another node, and the
        // issuer under the new start identity a restart draws, open the token alike.
        let restarted = ContinuationSeal::new(node("node-1"));
        assert_ne!(
            issuer.start, restarted.start,
            "every start draws its own identity"
        );
        assert_ne!(
            sealed(&restarted, &secret),
            token,
            "a restarted issuer seals under a key of its own"
        );
        assert_eq!(
            relay_scope()
                .open::<StateInspectionCursor>(&secret, &token, LIMIT)
                .assured("the token opens on any node"),
            cursor()
        );
    }

    #[test]
    fn a_continuation_reveals_no_cursor_to_a_client() {
        let token = sealed(&ContinuationSeal::new(node("node-1")), &secret(1, 5));
        let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(&token)
            .assured("a token is unpadded URL-safe base64");
        assert!(serde_json::from_slice::<serde_json::Value>(&decoded).is_err());
        let text = String::from_utf8_lossy(&decoded);
        // The key's bytes are written as hexadecimal digits.
        for field in ["position", "schema", "partitioning", "acme", "61636d65"] {
            assert!(!text.contains(field), "{field} is sealed: {text:?}");
        }
    }

    #[test]
    fn every_changed_character_and_every_shortened_token_is_refused() {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let secret = secret(1, 5);
        let scope = relay_scope();
        let token = sealed(&ContinuationSeal::new(node("node-1")), &secret);
        for index in 0..token.len() {
            let mut changed = token.clone().into_bytes();
            let position = ALPHABET
                .iter()
                .position(|byte| *byte == changed[index])
                .assured("a token is written in the base64 alphabet");
            changed[index] = ALPHABET[(position + 1) % ALPHABET.len()];
            let changed = String::from_utf8(changed).assured("the alphabet is ASCII");
            assert!(
                scope
                    .open::<StateInspectionCursor>(&secret, &changed, LIMIT)
                    .is_err(),
                "a token changed at character {index} is refused"
            );
            assert!(
                scope
                    .open::<StateInspectionCursor>(&secret, &token[..index], LIMIT)
                    .is_err(),
                "a token shortened to {index} characters is refused"
            );
        }
    }

    #[test]
    fn a_continuation_opens_for_no_other_read() {
        let secret = secret(1, 5);
        let token = sealed(&ContinuationSeal::new(node("node-1")), &secret);
        let domain = DomainName::parse("sales").assured("valid domain");
        let events = NodeRef::new(
            ModelKind::Relay,
            RelayName::parse("events").assured("valid relay"),
        );
        let record = FieldName::parse("record").assured("valid table name");
        for other in [
            ContinuationScope::for_table(
                InspectedState::Processor,
                domain.clone(),
                events.clone(),
                record.clone(),
                None,
            ),
            ContinuationScope::for_table(
                InspectedState::MaterializedRelay,
                DomainName::parse("billing").assured("valid domain"),
                events.clone(),
                record.clone(),
                None,
            ),
            ContinuationScope::for_table(
                InspectedState::MaterializedRelay,
                domain.clone(),
                NodeRef::new(
                    ModelKind::Relay,
                    RelayName::parse("orders").assured("valid relay"),
                ),
                record.clone(),
                None,
            ),
            ContinuationScope::for_table(
                InspectedState::MaterializedRelay,
                domain.clone(),
                events.clone(),
                record,
                Some("branch.tenant = 'acme'".to_string()),
            ),
            ContinuationScope::for_branches(
                InspectedState::MaterializedRelay,
                domain,
                events,
                StateInspectionBranchSelection::All,
            ),
        ] {
            let refused = other
                .open::<StateInspectionCursor>(&secret, &token, LIMIT)
                .map(|_| ())
                .map_err(|report| {
                    matches!(
                        report.current_context(),
                        StateInspectionCursorError::Unopened
                    )
                });
            assert_eq!(refused, Err(true), "{other:?}");
        }
    }

    #[test]
    fn a_rotated_or_different_secret_refuses_earlier_continuations() {
        let first = secret(1, 5);
        let token = sealed(&ContinuationSeal::new(node("node-1")), &first);
        let rotated = relay_scope()
            .open::<StateInspectionCursor>(&secret(2, 6), &token, LIMIT)
            .map(|_| ())
            .map_err(|report| {
                matches!(
                    report.current_context(),
                    StateInspectionCursorError::SecretGeneration
                )
            });
        assert_eq!(rotated, Err(true));
        let different = relay_scope()
            .open::<StateInspectionCursor>(&secret(1, 6), &token, LIMIT)
            .map(|_| ())
            .map_err(|report| {
                matches!(
                    report.current_context(),
                    StateInspectionCursorError::Unopened
                )
            });
        assert_eq!(different, Err(true));
    }

    #[test]
    fn a_seal_moves_to_a_newer_secret_and_never_back_to_an_older_one() {
        let seal = ContinuationSeal::new(node("node-1"));
        let first = secret(1, 5);
        let second = secret(2, 6);
        let scope = relay_scope();
        let mut key = Some(IssuedKey::derive(
            first.clone(),
            &seal.issuer,
            &seal.start,
            7,
        ));
        let token = seal
            .seal_under(&mut key, &first, &scope, &cursor(), LIMIT)
            .assured("the fixed cursor fits");
        let issued = key.as_ref().assured("the seal keeps its key");
        assert_eq!(issued.key_generation, 7, "an unexhausted key keeps sealing");
        assert_eq!(
            scope
                .open::<StateInspectionCursor>(&first, &token, LIMIT)
                .assured("any node derives the key generation the token names"),
            cursor()
        );

        let token = seal
            .seal_under(&mut key, &second, &scope, &cursor(), LIMIT)
            .assured("the fixed cursor fits");
        let issued = key.as_ref().assured("the seal keeps its key");
        assert_eq!(issued.secret.generation().get(), 2);
        assert_eq!(
            issued.key_generation, 0,
            "a new secret starts its key generations again"
        );
        assert!(
            scope
                .open::<StateInspectionCursor>(&second, &token, LIMIT)
                .is_ok()
        );
        assert!(
            scope
                .open::<StateInspectionCursor>(&first, &token, LIMIT)
                .is_err()
        );

        // A read that applied the earlier secret seals after the rotation reached this node: the
        // seal keeps the newer key, which goes on counting, rather than deriving the older key
        // again with a count started afresh.
        let token = seal
            .seal_under(&mut key, &first, &scope, &cursor(), LIMIT)
            .assured("the fixed cursor fits");
        let issued = key.as_ref().assured("the seal keeps its key");
        assert_eq!(issued.secret.generation().get(), 2);
        assert_eq!(issued.key_generation, 0);
        assert_eq!(issued.sealer.invocations(), 2);
        assert_eq!(
            scope
                .open::<StateInspectionCursor>(&second, &token, LIMIT)
                .assured("the token is sealed under the rotated secret"),
            cursor()
        );
    }

    #[test]
    fn an_exhausted_key_hands_over_to_its_successor_which_any_node_derives() {
        let seal = ContinuationSeal::new(node("node-1"));
        let secret = secret(1, 5);
        let scope = relay_scope();
        let mut key = Some(IssuedKey {
            secret: secret.clone(),
            key_generation: 3,
            sealer: aead::RandomNonceSealer::at_invocation(
                &continuation_key(&secret, &seal.issuer, &seal.start, 3),
                aead::MAX_INVOCATIONS,
            ),
        });
        let token = seal
            .seal_under(&mut key, &secret, &scope, &cursor(), LIMIT)
            .assured("the fixed cursor fits");
        let issued = key.as_ref().assured("the seal keeps its key");
        assert_eq!(
            issued.key_generation, 4,
            "an exhausted key hands over to the next generation"
        );
        assert_eq!(issued.sealer.invocations(), 1);
        let envelope =
            SealedContinuation::decode(&token, LIMIT).assured("the seal writes a canonical token");
        assert_eq!(envelope.secret_generation, 1);
        assert_eq!(envelope.key_generation, 4);
        assert_eq!(
            scope
                .open::<StateInspectionCursor>(&secret, &token, LIMIT)
                .assured("any node derives the successor the token names"),
            cursor()
        );
    }

    #[test]
    fn bolero_sealed_continuations_open_for_their_read_alone() {
        bolero::check!()
            .with_iterations(128)
            .with_max_len(512)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary =
                    nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Vocabulary);
                let secret_bytes = std::array::from_fn(|_| arbitrary.entropy().byte());
                let generation = arbitrary.positive_u64();
                let secret = ContinuationSecret::for_tests(generation, secret_bytes);
                let seal = ContinuationSeal::new(arbitrary.name());
                let selection = match arbitrary.entropy().byte() % 4 {
                    0 => ReadSelection::Branches(StateInspectionBranchSelection::All),
                    1 => ReadSelection::Branches(StateInspectionBranchSelection::Unparametrized),
                    2 => {
                        let fingerprint = std::array::from_fn(|_| arbitrary.entropy().byte());
                        let fingerprint = BranchKeyFingerprint::new(fingerprint);
                        ReadSelection::Branches(StateInspectionBranchSelection::Branch(fingerprint))
                    }
                    _ => ReadSelection::Table {
                        table: arbitrary.name(),
                        condition: arbitrary
                            .entropy()
                            .flag()
                            .then(|| "branch.tenant = 'acme'".to_string()),
                    },
                };
                let state = match arbitrary.entropy().byte() % 3 {
                    0 => InspectedState::MaterializedRelay,
                    1 => InspectedState::Processor,
                    _ => InspectedState::WasmProcessor,
                };
                let scope = ContinuationScope {
                    state,
                    domain: arbitrary.name(),
                    entity: NodeRef::new(ModelKind::Relay, arbitrary.name::<ModelName>()),
                    selection: selection.clone(),
                };
                let begun = arbitrary.entropy().flag();
                let original = StateInspectionCursor {
                    schema: arbitrary.schema_fingerprint(),
                    partitioning: arbitrary.state_partitioning(),
                    position: begun.then(|| arbitrary.state_table_position()),
                };
                let mut key = None;
                let token = seal
                    .seal_under(&mut key, &secret, &scope, &original, LIMIT)
                    .assured("a bounded generated cursor fits");
                assert_eq!(
                    scope
                        .open::<StateInspectionCursor>(&secret, &token, LIMIT)
                        .assured("a token opens for its read under its secret"),
                    original
                );
                let index = usize::from(arbitrary.entropy().byte()) % token.len();
                assert!(
                    scope
                        .open::<StateInspectionCursor>(&secret, &token[..index], LIMIT)
                        .is_err(),
                    "a shortened token is refused"
                );
                let mut flipped = secret_bytes;
                flipped[index % flipped.len()] ^= 1;
                assert!(
                    scope
                        .open::<StateInspectionCursor>(
                            &ContinuationSecret::for_tests(generation, flipped),
                            &token,
                            LIMIT,
                        )
                        .is_err(),
                    "a token opens under no other secret"
                );
                let other = ContinuationScope {
                    state,
                    domain: arbitrary.name(),
                    entity: NodeRef::new(ModelKind::Deduplicator, arbitrary.name::<ModelName>()),
                    selection,
                };
                assert!(
                    other
                        .open::<StateInspectionCursor>(&secret, &token, LIMIT)
                        .is_err(),
                    "a token opens for no other read"
                );
            });
    }

    #[test]
    fn bolero_arbitrary_text_never_opens_as_a_continuation() {
        let secret = secret(1, 5);
        let scope = relay_scope();
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .for_each(|bytes: &[u8]| {
                let text = String::from_utf8_lossy(bytes);
                assert!(
                    scope
                        .open::<StateInspectionCursor>(&secret, &text, LIMIT)
                        .is_err(),
                    "no text the cluster did not seal opens"
                );
            });
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use nervix_model_harness::shuttle::check_interleavings;
    use nervix_models::{
        BranchKeyPosition, StateTableBranchPosition, StateTableBranchRows, StateTableLane,
        StateTableReach,
    };
    use nervix_primitives::{
        sync::{Arc, Mutex as SecretCell},
        task,
    };

    use super::{test_support::*, *};

    fn cursor() -> StateInspectionCursor {
        StateInspectionCursor {
            schema: SchemaFingerprint::from_digest([3; 32]),
            partitioning: StatePartitioning::Undivided,
            position: Some(StateTablePosition {
                lane: StateTableLane::Unit(Unit::SINGLE),
                reached: StateTableReach::Branch(StateTableBranchPosition {
                    branch: Some(BranchKeyPosition::new(b"acme".to_vec())),
                    rows: StateTableBranchRows::All,
                }),
            }),
        }
    }

    /// Two reads seal continuations while a rotation replaces the secret the node applied. Each
    /// token is sealed under exactly one generation, the one it names, which is at least the
    /// generation its read applied: it opens under that secret and under no other. The seal never
    /// returns to an older secret, so it derives the rotated key once and that key counts every
    /// continuation sealed under it.
    #[test]
    fn shuttle_a_rotation_while_continuations_are_sealed_and_opened_seals_each_under_one_generation()
     {
        check_interleavings(|| {
            shuttle::future::block_on(async {
                let seal = Arc::new(ContinuationSeal::new(node("node-1")));
                let first = secret(1, 5);
                let second = secret(2, 6);
                let applied = Arc::new(SecretCell::new(first.clone()));
                let read =
                    |seal: Arc<ContinuationSeal>, applied: Arc<SecretCell<ContinuationSecret>>| async move {
                        let secret: ContinuationSecret = applied.lock().await.clone();
                        let token = seal
                            .seal(&secret, &relay_scope(), &cursor(), LIMIT)
                            .await
                            .assured("the fixed cursor fits");
                        Sealed {
                            applied: secret.generation().get(),
                            token,
                        }
                    };
                let reads = [
                    task::spawn(read(seal.clone(), applied.clone())),
                    task::spawn(read(seal.clone(), applied.clone())),
                ];
                let rotation = task::spawn({
                    let applied = applied.clone();
                    let second = second.clone();
                    async move {
                        *applied.lock().await = second;
                    }
                });
                let mut sealed = Vec::new();
                for read in reads {
                    sealed.push(read.await.assured("a read task ends"));
                }
                rotation.await.assured("the rotation task ends");
                let last = seal
                    .seal(&second, &relay_scope(), &cursor(), LIMIT)
                    .await
                    .assured("the fixed cursor fits");
                sealed.push(Sealed {
                    applied: 2,
                    token: last,
                });
                let mut under_second = 0_u64;
                for Sealed { applied, token } in sealed {
                    let named = SealedContinuation::decode(&token, LIMIT)
                        .assured("the seal writes a canonical token")
                        .secret_generation;
                    assert!(
                        named >= applied,
                        "a token is sealed under its read's secret or a newer one"
                    );
                    let (own, other) = if named == 1 {
                        (&first, &second)
                    } else {
                        under_second = under_second
                            .checked_add(1)
                            .assured("three tokens are counted");
                        (&second, &first)
                    };
                    assert_eq!(
                        relay_scope()
                            .open::<StateInspectionCursor>(own, &token, LIMIT)
                            .assured("a token opens under the generation it names"),
                        cursor()
                    );
                    assert!(
                        relay_scope()
                            .open::<StateInspectionCursor>(other, &token, LIMIT)
                            .is_err(),
                        "a token opens under no other generation"
                    );
                }
                let issued = seal.key.lock().await;
                let issued = issued
                    .as_ref()
                    .assured("the seal keeps the key it sealed with");
                assert_eq!(issued.secret.generation().get(), 2);
                assert_eq!(
                    issued.sealer.invocations(),
                    under_second,
                    "the rotated key was derived once and sealed every token naming it"
                );
            });
        });
    }

    /// The generation a read applied and the token it was handed.
    struct Sealed {
        applied: u64,
        token: String,
    }
}
