# Kani Proofs

*Plexus, the Nervix graph definition language.*

A few decisions in Nervix are small and synchronous, and a wrong answer at one of their boundaries
loses, holds or corrupts accepted work. Examples are whether a batch fits in a relay's byte budget,
whether a bounded writer kept every byte it accepted and why it stopped, which replicas count as
holding a checkpoint, and which whole number of seconds a duration becomes. Unit tests and Bolero
properties try examples of such a decision. [Kani](https://model-checking.github.io/kani/) checks
it for every input in a stated range. It compiles the same Rust code the product runs into a model,
hands it symbolic inputs, and asks a solver whether any input can break an assertion. When one can,
it returns the input as a counterexample.

A **proof** is a registered harness that calls the production decision with symbolic inputs,
states its domain with assumptions, asserts an invariant against an independent reference and
names the boundary cases it must reach. A proof is accepted only when the verifier finishes, every
assertion holds or is proved unreachable, every registered witness is reached, and no operation the
verifier cannot analyze can run.

This chapter owns when Nervix requires a proof and what one establishes: proof domains and
assumptions, full-width and bounded-sequence claims, required witnesses, negative qualification,
writing and running a proof, reproducing a failure, the pinned verifier and its upgrade, the
compiler wrapper, CI selection, release records and the separation of proof evidence from
coverage. Three rules hold throughout.

- A proof checks the production decision, never a copy of it. When the verifier cannot reach the
  decision where it stands, the decision moves into a synchronous function beside its owner that
  the production path calls, and the proof checks that function.
- A claim is exactly its registration: its package and harness, its domain, its assumptions, its
  invariant, its witnesses and its target. Nothing outside that registration is claimed.
- A proof complements the owner's unit tests, its public scenarios and its concurrency evidence and
  replaces none of them. It says nothing about waiting, interleaving, network delivery or physical
  durability.

## What A Proof Establishes

A verified proof establishes that, on the pinned target, the production decision satisfies the
registered invariant for every input of the registered domain. For the relay's exact-fit proof
that is every positive `u64` limit and every used count below it, with a weight equal to the
remaining room. For the bounded writer it is every sequence of up to three writes of zero to four
bytes under a limit of one to twelve bytes.

It establishes nothing outside that domain and nothing about the code around the decision. The
relay proofs say how a charge is decided once the caller holds the budget word, not when a waiting
sender wakes, in which order publications become visible, or whether waiting is fair. The replica
progress proofs say how the ledger counts the reports it receives, not that a report arrives or
that the checkpoint it names is stored. The duration proofs cover the integer conversion, not
binary64 or text parsing and not the error report a caller receives.

Each form of evidence has its own scope, and a qualification records them separately:

| Evidence | Scope of its claim |
| --- | --- |
| A Kani proof | Every input of its registered domain for one sequential decision, on its pinned target |
| An owner unit test or a Bolero property | The examples or generated cases a run executes, through the production owner |
| A Shuttle check or a Loom model | The schedules or memory orderings the model checker explores over the production owner |
| A Turmoil scenario | The simulated network runs its seeds execute |
| A Cucumber scenario | The public behavior of one- and three-node clusters in the scenarios it runs |
| A Chaos suite | The packaged release image and its diagnostic image under real process, pause and network faults |
| A Deloxide lane | The tracked thread-blocking locks its registered workloads reach |

Symbolic coverage of a decision's inputs is not line coverage and establishes no scheduling,
liveness or deadlock claim. [Data-Plane Concurrency](./data-plane-concurrency.md) owns the
concurrency evidence, [Property Testing And Fuzzing](./property-testing-and-fuzzing.md) the Bolero
targets and [External Cluster Chaos](./cluster-chaos.md) the packaged-image suites.

## When A Proof Is Required

A decision requires a registered proof when all four of these hold:

1. **It is a synchronous decision.** It computes an answer from values its caller hands it:
   arithmetic, comparison, bit packing, an encoding or bookkeeping over a small state. Nothing
   inside it waits, performs I/O, reads a clock, takes a lock or depends on another thread.
2. **A wrong boundary answer is serious.** An error would lose, repeat or hold accepted work,
   admit more than a declared bound allows, whether bytes, branches or another count, misreport
   progress or durability, damage bytes already accepted, change a value crossing a boundary
   without the rule the statement wrote, or let one identity be mistaken for another.
3. **Examples cannot reach its boundaries.** Its inputs are full-width integers, packed fields or
   every short sequence of steps, so tests and properties sample a space whose edges they rarely
   hit.
4. **The verifier can reach it.** The decision compiles under Kani without a reachable operation
   the verifier cannot analyze, and the solver finishes within a registered budget.

When the first three hold, the proof is required. When the fourth fails, the decision moves into a
synchronous function beside its owner that the production path calls, and the proof checks that
function. The move follows [No
Regressions](https://github.com/nervix-io/nervix/blob/main/AGENTS.md#no-regressions): the public
interface, the reported errors and the generated code of a hot path stay as they were,
and a hot-path move is measured on the same host before and after. If no such function can exist,
the task records why on ClickUp and keeps the owner's other evidence; nothing claims a proof that
did not run.

### The Registered Families

The registered families cover the decisions listed below.
[EPIC: Kani proofs for critical Nervix code](https://app.clickup.com/t/86bd9bc1c)

| Family | Package | Proofs | Domain | Owner |
| --- | --- | --- | --- | --- |
| Relay byte budget and publication keys | `nervix-relay-channel` | `relay-exact-fit`, `relay-admission-precedence`, `relay-budget-word-encoding`, `relay-budget-word-decoding`, `relay-inline-reservation`, `relay-inline-head-grant`, `relay-inline-return-charge`, `relay-slot-key-encoding`, `relay-slot-key-decoding` | Full width: every `u64` limit, charge, weight and budget word, every `usize` waiter count, every `u32` slot index and every generation below 2^31 | [Standalone weighted relay channel](./data-plane-concurrency.md#standalone-weighted-relay-channel) |
| Bounded writes | `nervix-bounded-write` | `bounded-write-accept`, `bounded-write-refuse`, `bounded-write-outcome`, `bounded-write-sticky-example` | Bounded sequences: up to three writes of zero to four arbitrary bytes under limits of one to twelve bytes, with every encoder result | [Value Models](./wire-schema-binding.md#value-models) |
| Replica checkpoint progress | `nervix-checkpoint-replication` | `replica-progress-report`, `replica-progress-holding`, `replica-progress-awaiting` | Bounded sequences of up to four reports over three replica identities, every membership, full-width `u64` revisions | [Checkpoint replication](./data-plane-concurrency.md#checkpoint-replication) |
| Replica readiness | `nervix-checkpoint-replication` | `replica-readiness-order`, `replica-readiness-run` | Full width: one event from every record an owner can have of a replica, with every `u64` run and every `u64` number of an answer | [Whether a replica takes offers](./data-plane-concurrency.md#whether-a-replica-takes-offers) |
| Revision of state taken over | `nervix-checkpoint-replication` | `taken-over-revision` | Full width: every `u64` history and number of the released state and of the state the unit kept, if it kept one, and every `u64` history of the unit | [Checkpoint replication](./data-plane-concurrency.md#checkpoint-replication) |
| Whole-unit durations | `nervix-duration-interchange` | `duration-write-` and `duration-read-` for `nanoseconds`, `microseconds`, `milliseconds` and `seconds` | Full width: every `i64` nanosecond count written under every rounding rule, every `i128` whole count read | [Encoding Rules](./wire-schema-binding.md#encoding-rules) |
| Decimal digits | `nervix-decimal` | `decimal-digits-bound` | Full width: every 256-bit unscaled integer under every precision from 1 to 76 and every scale up to it | [Decimals](./schemas-and-codecs.md#decimals) |
| Decimal fixed-point scaling | `nervix-decimal` | `decimal-fixed-point-scale`, `decimal-fixed-point-read`, `decimal-fixed-point-write` | Full width `u64` scale validation (`0..=76`); every `i32` wire integer across wire scales `0..=4` into `DECIMAL<6, 2>`; every valid `DECIMAL<6, 2>` (128-bit) and `i32` plus `±10^39` `DECIMAL<40, 2>` (256-bit) across wire scales `0..=3` against signed target bounds `-100000..=100000` | [Fixed-Point Decimal Rules](./schemas-and-codecs.md#fixed-point-decimal-rules) |
| Decimal rounding | `nervix-decimal` | `decimal-rounding-choice-128`, `decimal-rounding-choice-256`, `decimal-rounding-step`, `decimal-rounding-value`, `decimal-rescale-rounded`, `decimal-rescale-exact` | Full width for the choice between two multiples: every positive step, and every count and remainder a division by it can give, in 128 and in 256 bits, under all five rules; and for the step: every decimal type and every `i16` number of digits to keep. Every value of six digits for a whole rounding and a whole change of scale, their divisions included | [Precision Rounding](./filter-map-functions.md#precision-rounding) |
| Float conversions | `nervix-vm` | `conversion-float-whole-` for `u8`, `i8`, `u16`, `i16`, `u32`, `i32`, `u64` and `i64`, and `conversion-float-narrowing` | Full width: every `F64` bit pattern, against each integer type's range and against `F32` | [Conversions](./filter-map-functions.md#conversions) |
| Parametrizer branch shares | `nervix-models` | `branch-shares-limit`, `branch-shares-partition`, `branch-shares-unit`, `branch-shares-groups` | Full width: every positive `u64` total, positive `u16` count for direct and inherited layouts, and `u32` partition index | [The Branch Maximum](./relay.md#the-branch-maximum) |
| Producer row outcomes and per-row rate-limit split | `nervix-models` | `producer-submission-row-outcomes`, `client-producer-per-row-split` | Every three-row sequence of completed, rejected, timed-out, interrupted, throttled and not-taken decisions (six witnesses) and every four-row per-row rate-limit split sequence (four witnesses covering all-accepted, pause-suffix, mixed skip+pause and skip-only batches) | [Outcomes, Admission, And Ends](./client-session-protocol.md#outcomes-admission-and-ends) |
| Credential revision | `nervix-models` | `credential-revision-continuation` | Every `u64` applied revision and every optional prior `u64` revision. The witnesses cover a fresh login, an exact match and a superseded revision | [Credential Publication](./consensus-storage-and-replication.md#credential-publication) |
| Cluster user identity, access, deletion, and restore safety | `nervix-models` | `user-account-id-monotonic-exhaustion`, `user-access-ordered-decision`, `user-deletion-ordered-decision`, `restore-users-safety-policy` | Full-width non-zero `u64` account identity monotonicity and exhaustion at `u64::MAX` (two witnesses), every actor/target account identity, status, expected target, and `usize` enabled count for access changes (seven witnesses) and deletions (five witnesses), plus every absent/enabled/disabled existing and archived combination across three user slots under all three `ExistingUserPolicy` values and every initiator slot (four witnesses) | [Cluster User Management](./cluster-user-management.md), [Cluster Users](./cluster-users.md), and [What A Restore Recreates](./backup-and-restore.md#what-a-restore-recreates) |
| Licensing capability grace and audit log verdicts | `nervix-models` | `licensing-capability-grace-boundaries`, `licensing-audit-log-verdict` | Full-width signed 64-bit Unix nanosecond `Timestamp` boundaries for transition start, deadline, committed licensing time, optional ephemeral expiry and stop-gate state (five witnesses), plus every pair of `Enabled`, `Disabled` and full-width `PermittedUntil` verdicts for `audit.log` and `audit.log.streaming` across `AuditLogUse::Collection` and `AuditLogUse::Streaming` (five witnesses) | [Licensing Architecture](./licensing-architecture.md#policy-publication-and-enforcement) |
| Branch lifetimes of published state | `nervix-branches` | `branch-lifetime-own`, `branch-lifetime-order`, `branch-lifetime-creation` | Full width: every pair of `Option<u64>` incarnations, the branch's and the published state's | [The lifetimes of a branch key](./data-plane-concurrency.md#the-lifetimes-of-a-branch-key) |
| Idle and draining branches | `nervix-branches` | `branch-expiry-quiet`, `branch-expiry-drained` | Three nodes that answer in any order, with any number of messages between any two answers: counts of taken messages up to 255, which the rule only compares, every positive `Duration` as the `TTL`, and last messages finished never, as the round began, or at any one time from 32,768 ns before that to 32,767 ns after it | [What a branch has in motion](./data-plane-concurrency.md#what-a-branch-has-in-motion) |
| Keys that move during a state change | `nervix-branches` | `moved-key-claimed`, `moved-key-own`, `moved-key-unknown-origin`, `moved-key-without-state` | Bounded sequences of up to three visits of one key, with every `u32` partition number and every pair of `u64` numbers that orders a unit's starts | [State changes](./data-plane-concurrency.md#state-changes) |
| Order of installed revisions | `nervix-revision-installation` | `revision-installation-admission`, `revision-installation-switch` | Bounded sequences of up to four passes over full-width `u64` revisions, each completing its revision, leaving hostnames of it waiting or failing, and every asked `u64` revision | [Hostnames That Pass Between Domains](./execution-plans.md#hostnames-that-pass-between-domains) |
| Parts of a relay batch | `nervix-relay-slicing` | `relay-part-fit`, `relay-part-cut`, `relay-part-admission`, `relay-part-bounds`, `relay-part-records` | Full width: one step from every position in a batch of every `usize` length that has rows left, with every `u64` size and every pair of receive bounds; and for `relay-part-records` every `u64` room, every `NonZeroU64` size of a row's record and every `u64` size beside the records | [Remote Relay Delivery](./interconnect.md#remote-relay-delivery) |
| Staging room | `nervix-staging-room` | `staging-room-empty-area`, `staging-room-file-fit`, `staging-room-promise`, `staging-room-certain-file`, `staging-room-kept-copies` | Full width: every positive `u64` area with every amount held, promised, kept and leaving that the ledger can reach, and every `u64` size | [Staging room](./data-plane-concurrency.md#staging-room) |
| Rate-limit read split | `nervix-rate-limit` | `rate-limit-split-read` | Bounded sequences: every verdict sequence of length 0 to 6 over accepted, `PAUSE`, `SKIP` and never-admissible verdicts | [Returning excess reads and rate-limit holds](./connector-contract.md#returning-excess-reads-and-rate-limit-holds) |
| Elasticsearch document ID and timestamp | `nervix-connector-elasticsearch-declarations` | `elasticsearch-document-id-byte-limit`, `elasticsearch-datetime-encoding` | Every byte count, every possible signed nanosecond remainder after division by one million, and every signed 64-bit nanosecond count | [Connector Contract](./connector-contract.md) |
| Runs of a Snowflake insert | `nervix-connector-snowflake-writes` | `snowflake-write-runs-step`, `snowflake-write-runs-end` | Full width: one more row, or the end of the rows, after every state that any number of rows can leave, with every `u64` room, every `u64` need of memory and of constants, and every `usize` place of a run | [Row write emitters](./connector-contract.md#row-write-emitters) |
| Outcome of a Snowflake write | `nervix-connector-snowflake-writes` | `snowflake-write-settlement` | Full width: one attempt after every state that earlier attempts can leave, for every `NonZeroU64` number of rows and every `u64` number an answer can state | [Row write emitters](./connector-contract.md#row-write-emitters) |
| Token of a BigQuery client's sign-in | `nervix-connector-bigquery` | `bigquery-sign-in-token-serves` | Full width: every `u64` token number, every refused token or none, and every `Duration` until the token expires, or none once it has | [Clients that obtain their own credential](./connector-contract.md#clients-that-obtain-their-own-credential) |
| External answers read whole | `nervix-connector` | `bounded-body-room` | Full width: every `usize` bound, and every size of the body, of its allocation and of the next chunk that can exist | [Bounds and deadlines](./connector-contract.md#bounds-and-deadlines) |

Each family's decision meets all four criteria. The relay decides whether a batch fits, and a
one-byte error keeps a batch waiting when it fits or admits one that does not. Its packed budget
word and slot keys are encodings whose fields must neither bleed into one another nor collide with
the inline tag. The bounded writer decides whether an encoding fit, and a caller deciding whether
to split an oversized result must tell a full buffer from a bad encoding. The progress ledger
decides which replicas hold a checkpoint, and a stale report counted as current misstates what
recovery can rely on. The readiness record decides whether an owner goes on offering its copies to a
replica. One wrong comparison lets a refusal stand after the replica took it back, or lets the
refusal of a run that has ended count for the next one. The owner then offers that replica nothing,
and losing the owner loses everything since the replica's last copy. Each proof lets one event reach
every record the events before can leave: an answer that arrives in time, late or twice, or word of
which run of the replica's node is live. The runs are arbitrary numbers, because the clock that names
a run can be set back. The record is held to the newest answer of the run, which the proofs keep
apart from it. The record of a silent replica is one of the starting points, and every event leaves
another one, so the claims hold after any number of events. The rule for state taken over decides
the history and the number under which a unit keeps the state of a key that another unit gave it. In
a later history the state counts as newer than whatever the unit saves next, and all of that is
lost. With a number no greater than one that the unit kept in the same history, a replica takes an
outdated state for the newer one. The proof orders revisions by one `u128` made of the history and
the number, which shares no comparison with the rule. The duration conversion decides which whole
number a duration becomes, and a
tie rounded the wrong way or a count past the range changes a value without the rule the codec
wrote. A float conversion decides whether a float is a whole number an integer type holds and
whether an `F64` has a closest `F32` inside the `F32` range; a wrong answer turns `2.9` into `2` or
a value too large for `F32` into an infinity, which changes a value without the rule `CAST` states.
Its proofs check each integer type separately against an integer read from the float's bits alone,
which shares no floating-point operation with the decision. The decimal digits check decides whether
a value from outside, a client's column, a peer's stream or a restored archive, holds no more digits
than its type, since Arrow carries any 256-bit integer in a decimal column; admitting one more digit
lets a `DECIMAL<p, s>` hold a number its type does not. Its proof checks every unscaled integer
against bounds it computes by multiplication, not the tables the check reads. The comparison of
decimals of other digits and their exact change of scale decide which rows a route selects, change
no value at a boundary and confuse no key, since keys of one type compare exact unscaled integers;
their Bolero properties hold them to an independent big-integer reference at the edges of every
width.
The decimal rounding rule decides which of the two multiples beside a value it goes to, when a
statement rounds a column or a number moves to fewer digits after the point. A wrong choice at a
half, or one unit to either side of it, changes an amount against the rule the statement wrote. Its
full-width proofs take the division by the step for granted. They check the choice for every count
and remainder that a division can give against twice the remainder, where the rule compares the
remainder with the rest of the step, and check the step itself against powers of ten written out
beside them. Its bounded proofs run the division too, over every value of six digits, and check that
a result with too many digits is refused. The solver finds the multiple below the value there, so no
division checks a division. Divisions of longer values do not finish in the solver; Bolero
properties hold those to the big-integer reference, as they do sums, products and quotients.
The branch share rule decides how many live branches each partition may hold. Its proofs check the
remainder boundary, the shares of scheduled units, and the groups shown by `DESCRIBE PARAMETRIZER`.
The groups cover all partitions in order and add up to the effective maximum, including one branch
per partition when the resolved count exceeds the declared total.
The limit proof checks the declared inputs and the effective limit, and checks native division at
the single-partition boundary and at the largest total and count. The partition and group proofs
check the production operations for every quotient and remainder that native unsigned division
can supply. The unit proof checks which partition's share the production code requests and returns.
The group proof checks the weighted sum by counting its terms. With quotient `q`, remainder
`r` and `P` partitions, the groups must contribute `P` shares of `q` plus exactly `r` extra
branches. When `q` is zero, all `P` partitions contribute an extra branch instead. The branch
lifetime rule decides whether a branch continues from, leaves or withdraws the state published under
its key. One wrong comparison at equal or neighboring incarnations either destroys the rows a key's
present branch saved or lets a branch read the state of a lifetime that has ended. The proofs
compare the rule with equality and with comparisons widened to `u128`, for every pair of
incarnations, as well as for unparametrized work and for state that names none. The expiry rule
decides from the answers of several nodes whether a branch is idle and whether a draining branch is
drained. The nodes answer one after another while messages move between them, so a rule that trusts
one round, or overlooks a message that was finished since, removes a branch with a message still in
it. The proofs run the production decisions over every answer three nodes can give while they start,
pass on and finish any number of messages between their answers. The expired branch had no accepted
message in motion as the round began. The drained one has nothing in motion after its second round,
and every node knows that it drains, so nothing starts in it later. The moved key rule decides
whether a `DELETE ... STATE` or `UPDATE ... STATE` still has to change a branch whose state went
from one unit to another while the statement ran, or of which two units each have a state of their
own. One wrong comparison of two starts changes the state twice, which lets one more copy of a row
pass a deduplicator or adds two to a relay's record for `SET quota = state.quota + 1`, or passes
the branch over while the reply counts it as changed. The proofs order two starts by one `u128`
made of both numbers, which shares no comparison with the rule, and count the visits of a key one
by one. The order of installed revisions decides which committed revision a node may install next,
whether the hostnames that a pass left with their previous owners may still go to the next ones,
and whether anything of a revision is left to do. One wrong comparison at equal revisions installs
an older revision over a newer one, leaves a hostname with its previous owner for good, or hands it
over although a later pass changed what it was prepared from. Requests are then admitted by a
domain that no longer has the hostname, or by one
that cannot process them. A revision whose latest pass failed, taken for a finished one, leaves a
dropped ingestor running. The proofs record what each pass did apart from the production state and
hold every answer to that record. The slice cursor decides which rows of a relay batch travel next
when the batch goes to another node in parts. One row too many or too few at the edge of a part
loses a row or delivers it twice, and a part taken for a fitting one, or a single row cut to none,
keeps the batch from ever arriving. Each proof takes one step from every position in a batch of
every length. A new batch with rows is such a position, and every step leaves another one or the end
of the batch, so the claims hold after any number of steps, and the admitted parts cover every row
once and in order. A second decision of this family says how many rows a node can follow until their
receiver has answered them, each with a record in the node's relay memory. One row too many is a
delivery whose memory the node never has, which loses the rows of a source that cannot send again,
and too few cut a batch into parts it does not need. Its proof holds the answer to 128-bit sums for
every size: the records of the rows fit to the last byte, and those of one row more do not. The
staging room rule decides whether a file fits on the disk space a node may use for staged files,
whether a backup or a restore can be promised its room, and which kept copies have to go. One block
too many writes beyond the space the operator gave, or promises room that never comes; one too few
leaves a backup waiting beside room that is free. The proofs hold every answer to sums computed as
`u128`, and show that no promise takes the room that a file already waiting is certain to get. The
runs of a Snowflake insert decide which rows one statement carries. One constant too many makes an
insert that Snowflake refuses every time, and one byte too many an insert that the node can never
build, so the rows behind it wait without end. A limit one too low refuses a row that could be
written, which loses it. One proof adds a row to every state that earlier rows can leave and holds
the answer to sums in 128 bits. The other takes the first state and the end of the rows. A row
leaves another state that the first proof starts from, so together they cover any number of rows.
The outcome of a Snowflake write decides what an attempt has shown about its rows. Rows taken for
missing although they are stored are written again under a new request ID and stored twice, and rows
taken for stored although they are missing are lost. The proof makes one attempt against a model of
the table that remembers whether the rows are in it. The request gets there or not, its insert
appends, is held back by its guard or fails, and the answer arrives, is lost or states an impossible
number of rows. An attempt leaves another state that the proof starts from, so the claim holds after
any number of them. The rule for the token of a BigQuery client's sign-in decides whether a request
may still use it. A token used too long can expire in the middle of a write, whose rows may then be
stored without an answer. A token that BigQuery refused would be refused again, and one given up too
early makes every request sign in anew. The proof holds the rule to every time a token can have left,
one nanosecond on either side of the margin included. The rule for an external answer that is read
whole decides whether its next chunk still fits. One byte too many lets the other side take memory
beyond the declared bound, and one too few refuses an answer that the bound admits. The proof covers
every size, and it also shows that the allocation never grows past the bound.

### Where Another Method Owns The Claim

- Interleavings, waiting, wake-ups, fairness and publication order belong to Shuttle checks and
  Loom models over the production owner, as [Concurrency
  evidence](https://github.com/nervix-io/nervix/blob/main/AGENTS.md#concurrency-evidence)
  requires. A proof of the decision a protocol makes does not replace the protocol's model.
- A lossless encode/decode pair keeps its registered Bolero round-trip property. A proof of an
  encoding, such as the relay's budget word, adds the full-width claim beside that property.
- Network delivery belongs to Turmoil and the public scenarios, real-process recovery to the Chaos
  suites, and tracked locks to the Deloxide lanes.
- Public behavior belongs to Cucumber. A proof never replaces a scenario the
  [Test-first changes](https://github.com/nervix-io/nervix/blob/main/AGENTS.md#test-first-changes)
  rule requires.
- A decision that only exists inside async orchestration is extracted first, as above. A proof
  never reconstructs the decision beside the code that makes it.

## The Same-Change Rule

A proof describes the product only while it keeps pace with the decision it checks. Every change
keeps the registered proofs current in the same change:

- A change to a proved decision, its inputs, its encoding or the contract its invariant states
  updates the harness, its inventory entry and the owning chapter's statement of the claim. The
  change runs `just test-kani <filter>` for the affected proofs on its final source and carries the
  `kani` label, so CI verifies the complete inventory on its head.
- A change that adds a decision meeting [the criteria](#when-a-proof-is-required) adds its proof,
  its registration and its negative qualification.
- A change that removes a proved decision deletes its harness and its registration with it, as
  [Alpha Stability and
  Compatibility](https://github.com/nervix-io/nervix/blob/main/AGENTS.md#alpha-stability-and-compatibility)
  requires of every removal.
- A refactor, port or move of a proved decision keeps it proved. "Verified for every input of the
  domain" is a property the change preserves.
- A change to the runner, the evidence reader, the installer, the wrapper patch or a pin is a
  change to the Kani tooling and carries the label.
- A changed bound, assumption, witness or solver budget changes the claim. It is stated as such in
  the inventory and the owning chapter and reviewed with the change. A failed proof is a defect of
  the decision or of the claim, repaired at its owner red first, never by narrowing the domain until
  the proof passes.

## Writing A Proof

### The Harness Beside Its Owner

A harness is a private module of the owning crate, declared beside the decision it checks and
compiled only under `cfg(kani)`:

```rust,ignore
#[cfg(kani)]
mod kani_proofs;
```

The workspace declares `cfg(kani)` in its `check-cfg` list, so the attribute compiles without a
warning, and ordinary, modeled and coverage builds never see the module. No checker dependency
enters an ordinary build: the `kani` crate exists only in the verifier's own compilation. A harness
is a function marked `#[kani::proof]` that draws inputs with `kani::any()` or `kani::any_where()`,
narrows them with `kani::assume()`, calls the production function, asserts the invariant with
`assert!` and names its witnesses with `kani::cover!`.

Each harness asserts against an independent reference. The duration proofs compare against widened
`i128` inequalities and compare read counts with the representable bounds before multiplying, so
the reference cannot overflow. The progress proofs keep a per-identity maximum that distinguishes a
missing report from revision zero. The bounded-write proofs compare every retained byte with the
expected prefix at an independently chosen index. A reference that calls the decision under test,
or restates its code, proves nothing.

### Proof Domains And Assumptions

The domain of a proof is the set of inputs its symbolic values can take. `kani::any()` ranges over
every value of a type; `kani::any_where()` and `kani::assume()` remove the inputs the production
callers never supply. Every assumption narrows the claim, so each one names the guarantee that
justifies it, and the inventory's `assumptions` field records it. The exact-fit proof assumes a
live relay whose used count is below its limit, the only state in which an exact fit exists, and
the inline proofs assume a word with the inline tag and a positive limit, the only words the
inline encoding writes. A type narrows the domain without an assumption: a relay weight is a
`NonZeroU64`, so no proof has to exclude a zero weight.

An assumption may also stand for a documented library contract. The progress ledger's decisions are
written once over a small ledger interface: production applies them to a `BTreeMap` of real replica
names and a `BTreeSet` of selected replicas, and the proofs apply the same decisions to three
identity tokens with one slot each. The formal conclusion assumes the standard collection
guarantees: a lookup addresses its own key, changing one entry changes no other, the selected set
yields each member once and insertion records membership. The product owner approved that
assumption on [Kani 04](https://app.clickup.com/t/86bd9bc1g); the owner's unit tests, its Bolero
property and the public checkpoint scenarios exercise the real collections.

The target is part of every claim. The inventory pins `x86_64-unknown-linux-gnu`, where `usize` is
64 bits, and a claim about another target needs its own verification.

### Full-Width And Bounded-Sequence Claims

A **full-width** claim covers every value of the declared integer types, with no loop to bound. The
relay proofs cover every `u64` limit, charge and weight and every budget word, the slot-key proofs
every `u32` index and every reachable generation, and the duration proofs every `i64` nanosecond
count and every `i128` whole count. Such a claim holds for the extremes and for their neighbors:
`u64::MAX`, a charge one byte below a limit, `i64::MIN` divided by a unit.

A **bounded-sequence** claim covers every sequence of steps up to a stated depth. Its registration
states the depth, the byte lengths, the target widths and the assumptions, and the claim says
nothing past them. The bounded writer's claim is three writes of zero to four bytes under limits of
one to twelve bytes; the progress ledger's is four reports over three identities. A loop inside a
bounded harness carries an unwinding bound, `#[kani::unwind(5)]` for the four-report ledger, and
the verifier's unwinding assertions fail the proof when the bound is too small to cover the
registered depth.

A sequence claim may be composed from proofs of its steps when one harness over the whole sequence
does not finish in its budget. Each step proof then starts from every state the earlier steps can
leave, not from the states a test happened to reach. The bounded writer's step proofs start from
any valid buffer of up to eight bytes, which covers every result of zero, one or two writes, and a
separate proof classifies the final state; together they cover every sequence of up to three
writes. The ledger's membership proofs cover every set of optional per-replica maxima, which
includes every state four reports can leave. The registration says how the parts compose.

### Required Witnesses

An assumption that excludes the interesting inputs makes every assertion hold vacuously. A
**witness** guards against that: each `kani::cover!` names a boundary case the domain must reach,
and the verifier reports whether some input satisfies it. The inventory's `witnesses` field is the
number of witnesses the harness declares, and a proof passes only when every one is satisfied; an
unsatisfiable, unreachable or undetermined witness fails it.

Witnesses name the cases a reviewer would look for first: both extremes of each input, an exact
fit and the first byte past it, a limit lowered below the bytes already held, both half ties of a
rounding rule, the first count past each end of a range, an empty membership and an outsider, a
duplicate and an older report, the last generation of a slot, and both sides of the branch share
remainder boundary.

### Solver Budgets

Every proof names its solver, CaDiCaL for all current proofs, and its budget in `timeout_seconds`.
The budget is 45 seconds unless measurement shows a proof needs more: the bounded writer's two step
proofs have 90 seconds after the accepting step timed out at 45, and the decimal proofs that work on
256-bit integers or run a whole rounding have between 90 and 480. The runner also bounds each
verifier invocation, compilation included, at 600 seconds. A timeout leaves the claim unverified
and fails the run. A proof that does not finish is split by its natural partition, by unit, by
membership or by step as the families above are, and never shrunk below the claim it registers.

The proof about an idle branch has 90 seconds too. It took 39 seconds on a busy host, because the
times in it pass through a timestamp's calendar arithmetic.

## Negative Qualification

A proof that has never failed may be vacuous, check the wrong function or assert nothing that
matters. Before a proof is accepted, its task changes the decision it checks in an isolated,
disposable copy of the source, one deliberate error at a time: a boundary, a field mask or a
comparison the invariant must catch. It runs the proof against each such copy, checks that the
unchanged copy still passes, and keeps the verifier's counterexample and concrete playback on the
ClickUp task. The mutation is never committed. The families were qualified this way:

| Proofs | Deliberate error | What the verifier returned |
| --- | --- | --- |
| Relay exact fit | `<` changed to `<=` in the admission rule | A one-byte counterexample |
| Credential revision | Exact equality replaced with a greater-than-or-equal comparison | The maximum applied revision accepted a continuing call from revision zero |
| Relay admission precedence, budget word and slot keys | A broken field mask, size boundary or generation check, each alone | A concrete counterexample for each |
| Relay inline fast path | `used > limit - weight` changed to `>=` in the inline reservation | An exact fit that no longer produced the granted budget word |
| Bounded writes | The refusal latch removed | A one-byte write accepted after a refused two-byte write under a three-byte limit |
| Replica progress | `>=` changed to `==` when a report is recorded | A stale report overwriting a newer one, failing the changed-flag assertion |
| Replica readiness | An answer that arrives again taken for a newer one; the numbers of the answers ignored; the offered revision left on record by a "ready"; a refusal counted whichever run the member list names; a "ready" forgotten on word of another run; the refusal of an ended run kept on word of the next one; runs put in the order of their start times; each alone | A "ready" numbered 17179869184 counted twice; the refusal numbered 6821452235590511273 put in place of the one numbered 6821452235590511275; revision 18446744073709551615 not offered again after a "ready"; a refusal of run 13835058055282163707 counted after the owner was told of run 18446744073709551611; the "ready" of run 18446744073709551613 forgotten on word of run 18446744073709551612; the refusal of run 9223372036854775807 still standing after word of run 18446744073709551615; a newer "ready" of run 6917529027641081918 not counted, because the clock had the run before it start one nanosecond later |
| Whole-unit durations | The halfway comparison weakened | -1,500,000,000 nanoseconds written as -1 second instead of -2 |
| Elasticsearch document ID and timestamp | The ID byte limit made exclusive, a negative remainder allowed for `date`, and the epoch excluded from `date_nanos`, each alone | A 512-byte ID refused, a timestamp with a remainder of -1 nanosecond admitted without exact precision, and the epoch refused |
| Decimal rounding | A half that goes away from zero left where it is; a half sent to the odd multiple; a multiple itself moved up; the number of digits to keep read without its sign; one digit more dropped; the farther multiple taken on the wrong side below zero; a result of one digit too many admitted; a number below zero moved toward zero; a gain of digits computed as a loss; each alone | Half of a step beside the count 170141183460469231731687303715884105726 left at the lower multiple; a remainder of 2 under a step of 4 sent to the odd multiple 170141183460469231731687303715884105727; nothing left over and still moved up; a `DECIMAL<12, 10>` rounded to -171 digits and keeping them all; a `DECIMAL<31, 31>` rounded to 16 digits by a step of 10^16 instead of 10^15; -0.62 rounded to 1.00 instead of -1.00; 9999.32 rounded up to 10000.00 in six digits; -0.98 moved to 0 instead of -1; -7550.02 moved to -0.7551 instead of refused |
| Decimal fixed-point scaling | `MAX_SCALE` made exclusive (`<` instead of `<=`); the nonzero remainder check dropped in `from_fixed_point`; the lower target-bound check dropped in `to_fixed_point`; each alone | Scale `76` refused instead of accepted; `6514275` at scale `3` silently truncated to `6514.27` instead of refused with `LostDigit { scale: 2 }` (and `132343395` returned `TooManyDigits` instead of `LostDigit`); `-2147483648` in `DECIMAL<40, 2>` at scale `2` written out of range instead of refused with `OutOfRange` under `-100000..=100000` |
| Float conversions | The whole-number check removed, the integer range limit made inclusive, the `F32` underflow check removed and the overflow check widened to the infinities, each alone | The largest subnormal converted to `U8` as 0; 256 converted to `U8` and 2^63 to `I64`, each saturated; -6.44e-232 narrowed to zero; `inf` refused although it keeps its value |
| Parametrizer branch shares | The remainder boundary made inclusive, then the minimum share removed in a separate run | An extra share and an overflow at the boundary, and a partition with no share after removing the minimum |
| Branch lifetimes of published state | The arm that makes state naming no lifetime unparametrized work's own removed; a later lifetime required to be more than one ahead; a created branch leaving a later lifetime's state; a removed branch leaving its own state; each alone | Unparametrized work withdrawing its own state; the next lifetime's state withdrawn instead of left, at incarnations 15852670688344145918 and one above; a created branch leaving incarnation 14411518807585587193's state; a removed branch leaving its own |
| Idle and draining branches | A node's counts of taken messages not compared; the first round of answers ignored; a node that has not heard of the drain passed over; the time at which a node finished its last message ignored; accepted messages in motion ignored; only the first such time read; a finish after the clock reading taken for a `TTL` that has passed; each alone | A branch removed while a message travelled from one node to another and back between their answers, once with every node idle in the first round and once with all of them busy in it; a message started right after the answer of the node that had not heard; a branch expired although a node finished its last message 31 nanoseconds after the clock reading, although every node had one in motion, although the second of two finishes fell on the reading itself, and 8,192 nanoseconds before the finish under a `TTL` of one nanosecond |
| Keys that move during a state change | The comparison of a unit's starts made exclusive; the comparison of the units dropped; a state changed while its old unit's copy can still be read; a unit's own visit that settled the key ignored; a unit's own visit taken for another unit's; a state of a unit's own left alone because another unit had settled the key; each alone | A state changed twice after the very start that settled it, number 18446744073709551615, gave it away; a state taken over from the only unit passed over because partition 4294967295 had settled the key; a state removed while the copy in partition 4294967294 could still be read; a state changed again by the unit that had settled it; partition 1073741823 asking for a key that no other unit gave away; the own state of partition 4294967294 passed over because partition 4294967293 had settled the key |
| Order of installed revisions | A completed revision admitted again; a revision whose hostnames wait refused; a new pass leaving earlier hostnames ready to switch; prepared hostnames switched for a newer revision; a revision whose last pass failed taken for one the node runs; each alone | Revision 18446744073709551612 admitted after it completed; revision 18446744073709551614 refused while its hostnames wait; hostnames of an earlier pass switched after a later pass failed; hostnames that revision 12435081943021009337 prepared switched for revision 12435081943022271707; revision 4611686069949270071 taken for one the node runs after its only pass failed |
| Parts of a relay batch | A size equal to its bound refused; a body judged by the bound on the decoded size; a single row cut; a cut that drops one row instead of half of them; a next part as long as the admitted one although fewer rows are left; a next part that starts one row too far; the bounds of a later refusal replacing the earlier ones; each alone | A body of exactly its bound of 9223372036854775808 bytes refused; a body within its own bound refused because the decoded size had a bound of 1 byte; a part without rows; two of three rows kept; a part of 9771011857794982044 rows selected with 557242388561528765 left; a row that no part carries; a body of 9223372036854775807 bytes taken for fitting after a refusal that named 4611686018427387904 |
| Revision of state taken over | The history of the unit that the state comes from kept; the number that the taking unit kept ignored; equal numbers taken for a newer state; a number compared although it was kept in another history; the kept number given once more instead of the one after it; each alone | State left in history 4611686019501129730 by a unit whose history is 4611686019501129731; number 9223372036854775821 given although the unit kept 18446744073709551602 in the same history; number 11529215046068469758 given beside the same number; number 13834987823976939520 raised to 18446673704965373952 because of a number kept in history 18446744073709551615; number 18446744073709551613 given beside the same number |
| Records of the rows a node follows | What a delivery keeps beside its records left out of the sum; a room too small for that taken for the room of one row; an exact fit refused; each alone | A row of 13837099051097522210 bytes followed in a room of 18302628885633695742 bytes that also has to hold 11475171850540023807 beside it; a row followed in a room of 576460752303423488 bytes that has to hold 2882303761517117439 beside it; a row of 9223372036854775808 bytes refused in a room of exactly as many |
| Rate-limit read split | The returned suffix started one message past the `PAUSE` refusal; the returned count shortened by one; a `PAUSE` refusal accepted instead of stopping the walk; each alone | A three-message batch `[Accepted, Paused, Accepted]` returning from index 2 instead of 1; a single-message batch `[Paused]` returning count 0 instead of 1; a three-message batch `[Paused, Paused, NeverAdmissible]` returning nothing and continuing past the stop |
| Runs of a Snowflake insert | A run of exactly as many constants as a statement takes refused; one constant more let into a run; one more let into a single row; a run of exactly the room refused; a row of exactly the room refused; the sum of the memory wrapped; a row beyond both limits refused for its memory; the first row of a run left out of its sum; a run begun without ending the one before it; a refused row numbered; a run ended without its last row; the last run forgotten; a run without a row kept; the runs before the last one dropped; each alone | A row of 200000 constants kept out of a run that had none; 40302 and 159699 constants in one run; a row of 200001 constants carried; 5526610230317049850 and 11769667684681461767 bytes parted under a room of exactly their sum; a row that needs no memory refused in a room of 0 bytes; 9223407221226864640 and 18446489562564796550 bytes in one run under a room of 18446497677524218047; a row of 204096 constants refused for its memory; a run that counts nothing of its first row of 3458764513820550229 bytes; two rows of 200000 constants each in one run; a refused row counted as row 13835058055282163711; a run of two rows ended with one; the only row in no run; an empty run at 9223372036854775808; a list without the run before the last one |
| Outcome of a Snowflake write | More rows than were sent taken for all of them; fewer rows taken for none; a guarded insert without a row leaving its write open; a refused repeat taken for a write that was not made; the refusal of the only request leaving its write open; a lost answer taken for a write that was not made, and for one that was; a failed insert leaving its write open, and taken for one that succeeded; each alone | One missing row counted as written because the answer stated six; 18446744073709551614 stored rows counted as missing because the answer stated three; a write left open although its guard let no row through; 18446744056529682432 stored rows counted as missing because the repeat was refused; a write left open although no request of it ever ran; 18446744073709551615 stored rows counted as missing because the answer was lost; one row counted as written although its request never arrived; two rows of a failed insert left open, and counted as written |
| Token of a BigQuery client's sign-in | A token with exactly the margin left served; a refused token served while it has time left; an expired token served; each alone | A token served with exactly 225 seconds left; token 0 served although BigQuery had refused it, with 1697110443721451743.807012352 seconds left; token 18446744073709551614 served after it had expired |
| External answers read whole | A chunk that fits exactly refused; an allocation that already holds the chunk grown; a body grown to twice its allocation past its bound; a body grown only as far as the chunk needs; each alone | An empty chunk refused by an empty body whose bound is 0; an allocation of 0 bytes grown for an empty chunk; 17289318969475334602 bytes allocated under a bound of 15848167088716775882; 9071841740170919528 bytes allocated, just what the chunk needs, where twice the allocation reaches the bound of 9071841740170919679 |

The runner itself is qualified the same way: an impossible witness, a harness missing from the
inventory and an unwinding bound too small for the registered depth each fail the run. The proofs
also complement mutation testing rather than joining it: ordinary tests never compile the
`cfg(kani)` modules, so `just test-relay-channel-mutants` excludes `kani_proofs.rs`, and the
proofs own the evidence of their own harnesses.

## Running Proofs

```bash
just install-kani                  # build the pinned verifier, keeping the host's compiler wrapper
just validate-kani                 # check the inventory without running a solver
just test-kani relay-exact-fit     # verify every proof whose identifier contains the filter
just test-kani                     # verify the whole inventory
just test-kani-inventory target/kani/run.json   # the owner tests, then every proof, as CI runs them
just verify-kani-record target/kani/run.json "$(git rev-parse HEAD)"   # judge a record as CI does
```

`just validate-kani` checks every registration: unique identifiers and harnesses, each required
field present, a positive witness count and budget, and a source file that defines the named
harness. It runs in `just validate` and in the first CI validation shard of every pull request.
`just test-kani [filter]` first compiles each selected package's harnesses without a filter and
holds them to the inventory in both directions, so a harness nobody registered and a registered
harness the package does not compile both fail. It then verifies the selected proofs one at a time,
checks that each proof's own build compiled exactly that harness, and stops at the first failure.

`just install-kani`, `just test-kani` and `just test-kani-inventory` run in a run of the sizing
owner. Right before each build starts, the owner measures the machine and sets how many compilers
the build may use. That includes the builds the verifier starts for each proof. The proof packages'
unit tests take their thread count from the owner too. [Build And Test
Parallelism](./build-and-test-parallelism.md#where-each-run-takes-its-count) describes the owner.

### Results And Records

Each run writes its evidence under `target/kani/results/<revision>/<attempt>/`:

| File | Content |
| --- | --- |
| `run.json` | The run's record: revision and whether its working tree was clean, the inventory's digest, the pinned verifier, the discovered, selected, executed and completed counts, each package's discovery, each proof's outcome with its wall and solver time, the time per family and in all, the largest peak memory of a process the run started, and the first failure with every proof the run never reached |
| `revision.txt` | The revision and the working tree's status at the start of the run |
| `<package>.discovery.log` | The codegen-only compilation that discovered a package's harnesses |
| `owner-unit-tests.log` | The proof packages' ordinary unit tests, when the run started with them |
| `<proof>.json` | The verifier's raw export |
| `<proof>-typed.json` | The normalized record the typed evidence reader wrote after checking the export |
| `<proof>.log` | The verifier's terse output, with any counterexample and its concrete playback |

The typed evidence reader, `nervix-kani-evidence` in the isolated `tools/nervix-lint` workspace,
interprets the verifier's export so that no Python script reads compiler evidence. A record of a
dirty working tree is evidence for local investigation only; the CI judgment refuses it.

### What Refuses A Proof

The runner and the evidence reader refuse a proof, and with it the run, when:

- the verifier's identity differs from the pins: its commit, CBMC version, compiler commit or
  target;
- the run did not complete, matched no harness, matched more than one, or left a filter unmatched;
- the harness's verdict is not success, or any check failed;
- an operation the verifier cannot analyze can run: each such guard must be proved safe or
  unreachable;
- an assertion is failed, undetermined or unknown, no assertion was verified, or the categories do
  not account for every assertion; an assertion the verifier proves unreachable counts as
  accounted for;
- a registered witness is missing, unsatisfiable, unreachable or undetermined, or the harness
  declares more or fewer witnesses than its registration;
- the verifier exceeded the proof's budget or the invocation bound, or wrote no export;
- a package's compiled harnesses differ from its registrations, or a proof's own build compiled
  another harness.

A refusal is a failed claim, never a skip. `just verify-kani-record` adds the conditions of a
record: it must be of the tested revision and a clean checkout, of this inventory and this verifier,
select and verify every registered proof, and keep each proof's evidence beside it.

## Reproducing A Failure

The verifier is deterministic for a fixed pin, revision and harness, so a failure reproduces by
running the same proof on the same revision: `just test-kani <proof-id>`. The runner asks the
verifier for concrete playback, so a failed assertion's log names the failing check and prints the
concrete values of every symbolic input. Those values become an ordinary unit test of the owner
that fails before the fix, written with the values themselves rather than with the verifier's
generated harness, since product tests never depend on the `kani` crate. The fix lands with that
test, and the proof and the unit test then pass on the fixed source. A timeout reproduces on the
same host class with the same budget; its record keeps the wall and solver times to compare.

The task that found the failure keeps the record, the raw export, the log and the playback. A CI
failure keeps the same files in the `kani-results` artifact whatever the verdict.

## The Pinned Verifier

The inventory's header pins the verifier as one identity:

| Field | Value | Meaning |
| --- | --- | --- |
| `kani_commit` | `87c87010eda7797d7fa14033ca68bcbe17184a63` | The upstream Kani source the driver is built from |
| `kani_version` | `0.68.0` | The released backend bundle that supplies CBMC and its solvers |
| `rust_toolchain` | `nightly-2026-11-21` | The repository's single pinned nightly, which compiles the proofs |
| `rustc_commit` | `c7d5ba59d8e11ee2e2204b173458eec4cb41c973` | The compiler commit that nightly must report |
| `cbmc_version` | `6.11.0` | The model checker that solves the proofs |
| `target` | `x86_64-unknown-linux-gnu` | The target every claim is made for |

`just install-kani` runs `tools/kani/install.sh`. It installs the released backend into
`~/.kani/kani-0.68.0` when CBMC and its solvers are missing and checks the CBMC version, then
clones Kani at the pinned commit into `target/kani-src`, applies `tools/kani/retain-wrapper.patch`
and builds the driver with the pinned nightly and the repository's nightly flags. A marker records
the commit, the patch's digest, the nightly and the CBMC version, and the runner refuses to start
when the built driver does not match the inventory. `python3 scripts/kani_runner.py identity` names
the same pins for the CI compiler cache, so no other verifier shares that cache.

### The Compiler Wrapper

The upstream driver clears Cargo's compiler wrappers before it compiles a package, because a
general-purpose cache cannot serve Kani's compiler. Nervix runs every Rust compilation through the
host-configured kache and never clears a wrapper (see [Commands and
documentation](https://github.com/nervix-io/nervix/blob/main/AGENTS.md#commands-and-documentation)).
The wrapper patch therefore removes the driver's clearing, so every Cargo process of a proof run,
the verifier's own compilations included, runs beneath kache. A proof that fails to compile under
the wrapper is a defect to report, never a reason to unset it.

### Upgrading The Verifier

The verifier's pins move together in one change, which keeps every registered proof verified:

1. Choose a Kani commit that builds with the repository's pinned nightly. A nightly upgrade under
   [Pinned Toolchain](./architecture-enforcement.md#pinned-toolchain) moves `rust_toolchain` and
   `rustc_commit` here in the same change, and needs a Kani commit that supports that nightly.
2. Move every pin: the inventory's header, the commit, backend version and CBMC check in
   `tools/kani/install.sh`, the commit `scripts/kani_runner.py` asserts, and the export schema the
   evidence reader accepts if the verifier's export changed.
3. Rederive `tools/kani/retain-wrapper.patch` against the new driver, so it still keeps the
   wrapper and changes nothing else.
4. Run `just install-kani` cold and warm, then `just test-kani` over the complete inventory, the
   runner's tests in `scripts/tests/test_kani_runner.py` and the evidence reader's tests in
   `tools/nervix-lint`.
5. Compare each proof's outcome, witnesses and solver time with the previous pin, and repeat one
   negative qualification per family, so the new verifier is shown to still refuse a broken
   decision. A proof that now times out or meets an operation the verifier cannot analyze keeps the
   previous pin until its harness is repaired.
6. Carry the `kani` label. The CI cache follows the new identity by itself.

## CI Selection

Every pull request runs `just validate-kani` in the first CI validation shard, so a registration
cannot drift from its harness unnoticed. The complete inventory runs only for a pull request
labeled `kani`, in the `kani` job of the Check workflow. On December 11, 2026, the product owner
chose a label if the full suite took substantially longer than the unit tests, and the measurements
showed it did: on the prior 8-vCPU runner in Check run 49011125460, the proof packages' 90 unit
tests took 52 seconds with their build, while discovery and the 24 proofs took 4 minutes 11
seconds, 2 minutes 3 seconds of it in the solver.

A change carries the label when it touches a registered proof, a decision a proof checks, or the
Kani tooling: the inventory, the runner, the evidence reader, the installer, the wrapper patch or a
pin. The label also runs for a documentation-only pull request, since label-selected checks remain
selected however little the change touches. The job needs no other job, so a rerun of it alone is
complete:

1. It builds the pinned verifier with `just install-kani`, its compiler cache keyed by the
   verifier's identity and the runner's platform, and publishes that cache before the proofs run.
2. It runs `just test-kani-inventory target/kani/run.json`: the proof packages' unit tests, then
   every registered proof.
3. It runs `just verify-kani-record target/kani/run.json <revision>` even after a failure, writes
   the judgment and each family's discovery, proof and solver time beside the unit tests' time to
   the job summary, and uploads the record, the typed evidence, the raw reports, the logs and the
   counterexamples as `kani-results` whatever the verdict.

The job's 30-minute limit leaves room for a growing inventory beside its measured 7 minutes 41
seconds, which peaked at 3.4 GiB of the prior 8-vCPU runner's 16 GB. A proof solves on one CPU,
so a larger runner would shorten only the verifier's build.
[CI labels](./developing-nervix.md#ci-labels) lists the label beside the others.

## Release Records

`tests/release-evidence.toml` names the `kani` method: the `kani` label and a passing `kani` check
on the exact head of the pull request that qualifies a revision.
`just release-evidence <pull-request>` refuses the revision when the label is missing or the
check's latest run there did not pass, and
writes its register under `target/release-evidence/<revision>/`
([Release evidence](./developing-nervix.md#release-evidence)).

A qualification task records on ClickUp, never in the repository: the tested revision, the
verifier's identity and the inventory's digest, the discovered, selected, executed and completed
counts, each proof's bound and outcome with its timings, the owners the proofs cover, the failure
and replay evidence of any failed proof, and where the run's artifacts are kept.

## Proof Evidence And Coverage

A proof's result is not coverage. The proof modules compile only under `cfg(kani)`, so ordinary
and instrumented builds never see them and patch coverage counts no harness line. The `kani` job is
no coverage producer: neither the [ordinary workspace
report](./coverage-reports.md#the-ordinary-workspace-report) nor the [full workspace
union](./coverage-reports.md#the-full-workspace-union) reads its results, which stay in the
`kani-results` artifact. A proved decision still needs its owner's ordinary tests, which keep the
coverage report and its integrity verdict honest, and a covered line still needs its proof when the
criteria above apply.
