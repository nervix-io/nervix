# Architecture Rules And The Debt Ratchet

Nervix separates facts about Rust source from facts about the APIs a compilation resolves. The
source checks inspect inactive code too. The compiler checks identify definitions, normalized
types and source-owned contracts in each declared legal configuration. A method name alone is
never evidence of its owner or effect.

`just ratchet` runs both owners. `just validate` and `just validate-ci` require the same gate;
formatting is applied by the former and checked by the latter. The compiler emits ordinary
`nervix::` diagnostics. The six structural counts compare with `debt-baseline.json`; a count
may decrease and cannot increase. `just ratchet --update` records a decrease only after the
complete gate passes. No numeric allowance controls a semantic rule, and two defects have no count
at all: the gate refuses authored cryptography outside AWS-LC and a product graph that does not
link exactly one AWS-LC module, whatever the baseline holds.

## Components

| Part | Location | Responsibility |
| --- | --- | --- |
| Compiler driver | `tools/nervix-lint/driver` | Registers the `nervix` tool, validates source contracts and expectations, resolves definitions, normalized receivers, aliases, UFCS, trait selections and macro origins, emits the `nervix::` diagnostics and writes one side report per compilation, including its review candidates for the audit. |
| Rule catalog and reports | `tools/nervix-lint/report` | The finite API recognition the driver applies (`report/src/rules.rs`), side-report validation and summaries, and the stable source parser behind the structural counts and the authored-cryptography refusal. |
| Fixtures | `tools/nervix-lint/fixtures`, `tools/nervix-lint/fixture-macros` | The allowed and rejected compiler cases, authored-macro cases and paired doctests that qualify each rule. |
| Declared matrix | `tools/nervix-lint/configurations.toml` | The configurations the gate analyzes and the memory admission of their compilations. |
| Runner | `tools/nervix-lint/ratchet`, `nervix-ratchet analyze` (`just typed-ratchet`) | Runs bounded concurrent Cargo children from one thread, computes the report identity, reuses complete evidence and refuses missing, partial, stale or foreign reports. Aggregation calls the report crate in-process. |
| Workspace wrapper | `nervix-ratchet wrap` | Runs the driver as a child beneath the compiler wrapper the host configures, records every compilation and admits it against host memory through the shared advisory-lock queue. |
| Gate | `nervix-ratchet gate` (`just ratchet`) | Requires the complete diagnostic gate, reads the product's dependency graph with `cargo tree`, compares the six structural counts with `debt-baseline.json`, and refuses authored cryptography outside AWS-LC and a second AWS-LC module. |
| Complexity analyzer | `nervix-ratchet crap` | Pins and runs the analyzer behind `functions_over_complexity_30`. |
| Audit | `tools/nervix-lint/ratchet/src/audit` (`nervix-ratchet audit`, `just lint-audit`) | Consumes one in-process matrix report and attributes review candidates to the history that produced them. |
| Diagnostic owner applicability | `nervix-ratchet applicability` (`just validate-deloxide-applicability`) | Reads the typed matrix report and compares diagnostic tracked-lock owners with the workload inventory's owner declarations. Its projection uses the shared matrix schema and findings without materializing unused completion payloads. The Python lane validates its inventory and delegates this comparison without opening compiler evidence. |

Compiler evidence has one Rust owner in this workspace. The driver writes compiler side reports;
the report crate defines and aggregates them; the ratchet owns the matrix, compilation and
completion records and the audit. Enforcement consumes those shared types in-process, including
the diagnostic owner comparison, rather than decoding their JSON in a Python script. A new
structural count or gate rule joins the binary, and every tooling encode/decode pair has a
registered bounded Bolero property.

This boundary does not move the source validators for primitives, clocks, typed errors or mode
dependencies, or the coverage, Bolero and CI runners. They own their distinct declarations,
profiles, test results and workflow evidence. They may execute the Rust binary and use its exit
status; they do not read or write its compiler reports or reconstruct its types.

Product source owns the policy: the [source contracts](#source-contracts) and the reason-bearing
expectations at the operations they cover. The tooling owns recognition and evidence, and nothing it
generates is read back as policy. `just validate-typed-errors` is a separate source rule without a
count: it rejects `Result<_, String>` in product code outright, and
[Errors And Diagnostics](errors-and-diagnostics.md) owns it. `just validate-panic-boundaries` is
another: it reads every product source file as text, code behind an inactive `cfg` and the bodies
of `macro_rules!` included, and rejects a panic catch, rethrow or hook outside a declared panic
boundary. [Panics End The Process](errors-and-diagnostics.md#panics-end-the-process) owns it.

Connector declaration checks are separate from the Rust source and compiler rules.
`just validate-connector-matrix` compares generated manual regions with the vocabulary's compiled
entity and client declarations; `just validate-connector-capabilities` checks each declared runtime
capability against a named public scenario. Both run in `just validate`, and neither changes the
six structural counts or treats documentation prose as product policy. [Entity
declarations](connector-contract.md#entity-declarations) owns their inputs and limits.

## Rule Contracts

The rule families below have one implementation each. The family name remains useful
for describing its purpose; a compiler family can emit more than one diagnostic where a missing
contract and a violated contract require different corrections.

| Family | Purpose and owning fact | Allowed example | Rejected example | Enforcement and qualification |
| --- | --- | --- | --- | --- |
| `hidden_tunables` | Numeric policy belongs to a class-typed setting, a derivation from typed input or an explicitly fixed constant, and no time limit is a ratio of another setting or duration. [Node Settings](node-settings.md) owns the classification. | One definition default; a constant with its fixed-format reason; a capacity or duration derived from typed input. | A numeric constant, literal policy call or literal ratio of a duration outside that boundary, however its type or callee is spelled. | Compiler `hidden_tunable`; governed and ungoverned types, aliases, glob imports, reexported renames and associated types, policy calls and same-named lookalikes, setting, group and fixed-contract exclusions, exact sorted spans, and fulfilled, unfulfilled, widened and invalid expectation fixtures. |
| `declared_timers` | Every product wait on a clock declares why time matters. | A timer with a reviewed kind and reason, or one pinned expectation naming the task that removes the poll. | A resolved timer operation without a declaration or expectation, or a contract with the wrong scope. | Compiler `undeclared_timer` and `invalid_contract` with resolved call, callback, macro, browser and metadata fixtures, plus the checked compiler-matrix ratchet. |
| `data_plane_lock_acquisitions` | Resolve synchronization APIs and the execution contract of their callers. [Concurrency](data-plane-concurrency.md#source-contracts) owns contexts, effects and bounds. | A task-local `HashMap::entry`; a registry acquisition with a lifecycle contract. | A recurring callback reaching a DashMap shard or a lifecycle-only helper. | Compiler `sync_acquisition`, `lifecycle_call`, `unknown_effect`; resolved receiver, helper, callback, trait, foreign item, macro and expectation fixtures. |
| `bare_error_signatures` | A Nervix failure contract carries its complete contextual report. [Errors](errors-and-diagnostics.md) owns outcome, library and foreign-interface classifications. | `Result<T, Report<DomainError>>`; an exact reason-bearing outcome contract. | An owned failure in an alias, inferred future or stream without its report. | Compiler `bare_error_signature`; associated-output, alias, inference, metadata and report-carrier fixtures. |
| `discarded_results` | Preserve a failure or classify recovery at its consuming operation; a replacement retains an informative cause. | A propagated failure, contextualized cause or the recovery owner's explicit `Discarded` operation. | A failed outcome discarded through a binding, projection or `drop`, or replaced with a fresh error that loses its cause. | Compiler `discarded_outcome` and `replaced_error`; complete and partial-discard, replacement, outcome, alias, macro and metadata fixtures. |
| `partial_report_fields` | A report recorded as a tracing field renders its whole context chain. [Errors](errors-and-diagnostics.md#rendering) owns the rendering contract. | `error = %format_args!("{error:#}")`; a debug field; `%error` over an error that is not a report. | `%error`, `%self.error` or a written-out `display` field over a report, directly or through a borrow, box or shared owner. | Compiler `partial_report_field`; assigned, shorthand, owner-field, explicit and renamed `display`, alias, authored-macro, unrelated same-named type and function, and exact-expectation fixtures. |
| `caught_panics` | A panic ends the process where it starts; only a function declaring its own panic boundary observes one, and only as its kind allows. [Errors](errors-and-diagnostics.md#panics-end-the-process) owns the kinds. | The executable's endpoint setting the panic hook; a client binding's entry catching a panic to raise the fatal client error; the task join re-raising a task's panic in its awaiting task. | `catch_unwind`, directly or through an alias, a qualified path, a function value or a future's adapter; `resume_unwind`; a panic hook; a task join error's panic accessors; a boundary of another kind or on a module. | Compiler `caught_panic`; alias, qualified-path, function-value, future-adapter, catch-and-rethrow, join-recovery, hook, and wide and malformed boundary fixtures; `just validate-panic-boundaries` for inactive `cfg` code and macro bodies. |
| `bare_unwrap_and_expect` | A canonical Option/Result panic needs a construction or checked guarantee, expressed through meticulous. | `verified` after checking the condition; an unrelated object's method named `expect`. | Canonical `unwrap` or `expect`, including aliases and UFCS. | Compiler `bare_panic`; canonical/custom methods, dereference and call-form fixtures. |
| `model_matches_in_data_plane` | Configuration Models stay inside their owning boundary; data plane and connector engines consume plans. | A vocabulary Model or a typed connector plan. | A forbidden Model in a body, normalized interface or nested aggregate. | Compiler `model_in_data_plane`; source `layer`, `value` and `input` contracts, cross-crate and projection fixtures. |
| `connector_dependencies_in_decisions` | Connector declarations, vocabulary, language and planning read driver-free connector declarations, vocabulary and the shared connector contract. The server's composition code converts the decided plan for the implementation. | Vocabulary, parser or planning reading a `connector(declaration)` crate, or composition naming a concrete connector plan. | A connector declaration, vocabulary, language or decision owner importing a `connector(implementation)` crate or carrying one of its types, or a connector declaration crate referencing an engine crate. | Compiler `connector_dependency`; cross-crate declaration and implementation metadata, renamed imports, qualified references, resolved types, misplaced `connector(declaration)` contracts, and composition and harness controls. |
| `undeclared_client_config_reads` | A connector implementation reads client settings only through `ClientConfigReader` and declared `ClientConfigKey` constants from its declaration crate, applying declared defaults in one place. [Entity declarations](connector-contract.md#entity-declarations) owns the declaration contract. | Reading through `ClientConfigReader` with a declared `ClientConfigKey` constant, inspecting `.name` or `.validate`, reading `entry.value`, an unrelated struct's `.key` field, a `harness` test module, or a single narrow reviewed expectation. | Inspecting `entry.key` (directly or through deref), destructuring `ClientConfigEntry { key, .. }`, constructing a `ClientConfigKey` struct literal, or calling/referencing a `ClientConfigKey` builder/mutator inside non-harness `connector(implementation)` code. | Compiler `undeclared_client_config_read`; field, deref, struct-pattern, struct-literal, builder-call, alias, method-mutator, authored-macro, unrelated-type, harness, and fulfilled, unfulfilled and widened-expectation fixtures. |
| `undeclared_host_services` | An ingestor or an emitter reaches the node only through the services of its host handle, and code reaches only the host services its owner declares. [Connector Crates And The Connector Contract](connector-contract.md#host-handles-and-declared-services) owns the handles and their services. | A module that declares `dns` and `executor` and calls both accessors; a nested module that inherits the declaration; an unrelated type's method of the same name; a harness that asserts what a handle hands over. | A call, a qualified call or a function reference to an accessor whose service the narrowest `host_services` contract of its owner does not list, or that no contract covers, a product layer included. | Compiler `undeclared_host_service`; method, qualified, alias and function-reference forms, an authored macro, narrower and inherited declarations, a same-named unrelated method, a harness and a product layer without a contract, metadata across crates, exact spans, and fulfilled, unfulfilled, widened and invalid contract fixtures. |
| `parser_imports_outside_edges` | Language dependencies belong to the language and its declared edges. | The session adapter consuming public parsing; a runtime consuming Models. | A language reference outside its authorized layer, including aliases. | Compiler `parser_dependency` plus disjoint inactive import/manifest provenance; qualified names, reexports, foreign items and dependency fixtures. |
| `data_plane_cluster_awaits` | Recurring processing retains observations instead of awaiting cluster control access. | A lifecycle observation; reading an installed immutable publication. | Recurring work awaiting a declared cluster-access capability. | Compiler `cluster_await`; direct, bound-future, helper and trait fixtures. |
| `string_node_ids` | Declared node identities use the shared typed vocabulary. [Typed States](typed-states.md#source-owned-identity-and-installation-contracts) owns the identity contract. | `ClusterNodeId`; an ordinary string unrelated to node identity. | A declared identity interface or field represented by a string. | Compiler `node_identity`; alias, interface, aggregate, field and metadata fixtures. |
| `write_once_rwlock_fields` | Installation-only state is an installed value rather than replaceable locked absence. | An installed value; a genuinely mutable field with its lifetime reason. | An installed field containing an RwLock, or an unclassified candidate requiring review. | Compiler `installed_state` and `state_contract`; normalized representation, lifetime, review and exception fixtures. |
| `branch_inversions` | The parametrizer partition owns branch membership and each branch holds its own runtime parts. [Branch-Owned Runtime](branch-owned-runtime.md) owns the rule. | One bound handle, branch identifiers carried in record payloads or beside a reference to a payload a store holds, and the parametrizer partition's registry, published table and local table view. | A processor's map from a branch key, or from the bytes a partition's table sorts it by, to its timers, a set of branch fingerprints, or a vector of branch tasks. | Compiler `branch_inversion`; normalized types, named collection declarations, wrapper and alias controls, exact candidate sites and narrow expectations; the gate checks source expectations before configuration selection and pins the existing sites. |
| `clamped_arithmetic` | The resolved primitive integer or Duration API chooses saturation or wrapping instead of checked overflow. | Checked arithmetic; pointer wrapping; an Instant elapsed-time query; a specifically justified retry ceiling or modular mixer. | An integer/Duration saturating or wrapping operation without its actual arithmetic meaning. | Compiler `clamped_arithmetic`; integral and Duration owners, aliases, UFCS, callbacks, authored macros and narrow-expectation fixtures. |
| `combinator_control_flow` | Canonical Option/Result adapters must not hide a branch or a sequence. | One transformation, an iterator pipeline, or an unrelated custom method. | `map_or`/`map_or_else`, successive governed adapters, or a governed adapter with a closure containing statements. | Compiler `combinator_control_flow`; canonical/custom receiver pairs, UFCS, closure structure, diagnostic cardinality and source spans. |
| `as_casts` | Count actual Rust cast expressions, not words in imports, attributes or qualified paths. | `use Value as Alias`; `r#as`; `<Type as Trait>::item`; ordinary literals. | An expression using `as`, including a const expression nested in a qualified type. | Stable source parser; inactive cfg, raw identifiers, nested syntax, macro fragments and bounded source properties. Clippy independently denies conversions in its broader build scope. |
| `testing_feature_struct_fields` | A product struct has one field shape rather than a shape selected by `testing`. | A test-only item, an API gate or a conditional documentation attribute. | A named or tuple struct field whose presence depends on `testing`, including a conditional `cfg` attribute. | Stable source parser; field ownership, tuple, inactive, compound-predicate and `cfg_attr` controls. Enum fields are outside this specific struct rule. |
| `files_over_3000_lines` | Keep product and in-crate test files within a source-size bound. | At most 3,000 lines, counting a final line without a newline. | An eligible file with more than 3,000 lines. | Source discovery and physical line count; exact boundary and newly authored source tests. |
| `non_aws_lc_crypto` | Nervix-authored cryptography comes from the AWS-LC boundary, and no change brings other cryptography into the product graph. [Cryptography](cryptography.md#the-check-and-the-count) owns what the check refuses and what the count counts. | AWS-LC through the boundary; a classified non-security hash; a non-cryptographic checksum. | An authored use of a listed crate, `OsRng`, `getrandom` or a direct provider install, which the gate refuses outright under the source rule `authored_non_aws_lc_crypto`; a product dependency edge onto a crate implementing cryptography outside AWS-LC, which the count records. A product graph linking a second AWS-LC module is refused outright too. | Stable source parser; import, rename, glob, `self`/`super`, inactive, `nervix_lint`, macro, boundary and look-alike controls, the gate's refusal and graph-only count tests, and the registered bounded `typed-non-aws-lc-crypto` property; the product graph through `cargo tree` for both release targets, with recorded-tree, malformed-graph, added-dependency and second-AWS-LC-module gate tests. |
| `functions_over_complexity_30` | Keep each function's decisions within a cyclomatic complexity of 30. At full coverage a function's CRAP score equals its complexity, so a function above 30 exceeds a CRAP threshold of 30 at any coverage. [Function complexity](#function-complexity) owns the analyzer and its limits. | A function the pinned analyzer scores at most 30; an existing function above 30 that grows, which keeps the count. | A function newly scored above 30, including one in an inactive configuration or an in-crate test file. | Pinned cargo-crap analysis over source discovery; exact 30/31 boundary, inactive configuration, macro, trait and nesting limits, eligibility, and missing, failing, other-version, skipped-source, empty, configured, undiscovered and unreadable-file fixtures. |

The Option/Result adapter catalog covers `and_then`, `filter`, `map`, `map_err`, `map_or`,
`map_or_else`, `ok_or`, `ok_or_else`, `or_else`, `unwrap_or`, `unwrap_or_default` and
`unwrap_or_else`. It resolves their inherent owner. A custom `map_or` is not a canonical branch,
and an Iterator's `map` is not an Option/Result adapter. A chain is diagnosed once at its outer
governed call; a later binding separates steps. A closure's statement structure is a source
fact, not a claim that the compiler understands the business meaning of its transformation.

Arithmetic recognition uses the defining crate and inherent primitive integer/Duration owner.
Type aliases and UFCS preserve that identity. A function reference retains the arithmetic
diagnostic before a callback or function-pointer type can erase its definition. A wrapper's
authored body is checked when its configuration compiles; matching words on the wrapper do not
grant it permission or make it a canonical API. Instant's saturating elapsed-time query is a
query with a defined zero result, and pointer wrapping is pointer arithmetic. Neither is the
integer/Duration overflow choice this family enforces.

## Source Contracts

The connector dependency and client read rules keep the declaration reachable from the parser and
the registry, and keep connector implementations reading settings through declared keys. Plexus
conformance tests check the [option-name contract](architecture.md#names-inside-option-blocks)
against those declarations. They exercise the spelling, owning block and offered completions of
each key, including the case-sensitive names that use shared lexer tokens.

What the compiler cannot infer is stated once, at its owner, in one of twelve annotations. Each is
gated as `#[cfg_attr(nervix_lint, nervix::...)]`: only the analysis driver registers the `nervix`
tool and sets that cfg, so stable product and browser builds never see an annotation. Every
annotation carries a reason. An unknown `nervix::` annotation, a duplicated or misplaced one, or a
kind its annotation does not accept fails as `nervix::invalid_contract`.

| Annotation | Placed on | States | Owner |
| --- | --- | --- | --- |
| `context(recurring\|lifecycle\|observer\|outside\|bounded)` | function, closure, trait, type, impl, module, crate, or a binding whose initializer owns one anonymous body | The execution context the synchronization and cluster-await rules judge; `bounded` also names its key and bound | [Source contracts](data-plane-concurrency.md#source-contracts) |
| `dispatch` | callable | The external driver or callback boundary that recurring execution enters through generic, dynamic-trait or function-pointer dispatch | [Source contracts](data-plane-concurrency.md#source-contracts) |
| `layer(primitives\|connector_declarations\|vocabulary\|language\|engine\|decisions\|data_plane\|control_plane\|edge\|harness)` | crate, module, type, trait, impl or callable | The layer that owns the code | [Resolved architecture boundaries](data-plane-concurrency.md#resolved-architecture-boundaries) |
| `input(plans)` | crate, module, type, trait or callable | An engine that receives validated plans, which its layer alone does not grant | [Resolved architecture boundaries](data-plane-concurrency.md#resolved-architecture-boundaries) |
| `connector(declaration\|implementation)` | connector crate | A driver-free declaration crate (`connector_declarations`) or a concrete implementation crate (`engine` + `input(plans)`) named by the composition root | [Plans and the composition root](connector-contract.md#plans-and-the-composition-root) |
| `value(model\|name\|cluster_access\|host_handle\|client_config_entry\|client_config_key)` | type or trait | The configuration Model union, the shared name vocabulary, the cluster observation capability, a connector's host handle, and the client-configuration entry and declared-key types | [Resolved architecture boundaries](data-plane-concurrency.md#resolved-architecture-boundaries); a host handle: [Host handles and declared services](connector-contract.md#host-handles-and-declared-services) |
| `host_service(<service>)` | callable | The one host service this method of a host handle hands to its caller | [Host handles and declared services](connector-contract.md#host-handles-and-declared-services) |
| `host_services(<service>, ...)` | crate, module, type, trait, impl or callable | The host services the owner's code reaches through a host handle | [Host handles and declared services](connector-contract.md#host-handles-and-declared-services) |
| `identity(node)` | vocabulary type, field, parameter, type alias or callable return | A node identity | [Typed States](typed-states.md#source-owned-identity-and-installation-contracts) |
| `state(installed\|mutable)` | field | An installation-only field, or a genuinely replaceable one with its lifetime | [Typed States](typed-states.md#source-owned-identity-and-installation-contracts) |
| `error_boundary(outcome\|library)` | exact error type or function return contract | An ordinary outcome or a modeled library error contract | [Errors And Diagnostics](errors-and-diagnostics.md) |
| `panic_boundary(process\|client\|guest\|join)` | callable | The one function that observes a panic for its kind: the endpoint, a client binding's entry, the WASM guest SDK's export wrapper or the task join | [Panics End The Process](errors-and-diagnostics.md#panics-end-the-process) |
| `constant(fixed)` | `const` item | A constant fixed by a wire format, RFC, persisted layout, ABI or invariant | [Hidden Tunables](#hidden-tunables) and [Node Settings](node-settings.md) |
| `timer(<kind>)` | one timer operation or its binding | Why time is an input to the wait, and the operation's retry setting when needed | [Declared timers](#declared-timers) |
| `timer(caller)` | callable or timer trait method | The caller supplies the interval or deadline and declares the purpose at each call | [Declared timers](#declared-timers) |

The host-service contracts name services from the finite list in the rule catalog
(`report/src/rules.rs`): `batch_failures`, `cancellation`, `dns`, `domain_offsets`, `executor`,
`metrics`, `pool`, `readiness`, `session_retirement`, `signaling`, `staging`, `status` and
`tls_policy`. A new service
joins that list in the change that adds the accessor handing it over. `host_services` lists at
least one service, each once. The narrowest contracted owner of a call decides: a function's
contract replaces its module's, a module's replaces its parent's, and a type's contract covers
every implementation written for that type. A narrower contract never extends a wider one, so each
owner's list reads as everything its code reaches. Every public method with a receiver on a type
marked `value(host_handle)` carries `host_service`, so a handle offers nothing a declaration cannot
name; a constructor, which has no receiver, hands nothing over. A harness is outside the rule: an
owner whose nearest `layer` contract is `harness` declares no services, because a test asserts what
a handle hands over and a scripted connector stands in for any real one.

A contract is a reviewed assertion, not a proof. The compiler checks its placement, its kind and the
effects it supports, and a contract moves with its source owner and crosses crate metadata. It does
not prove that a lifecycle function never runs per record, that a bounded protocol's wait ends, that
a fixed constant could not be a setting or that an outcome hides no failure; review owns those.

## Scope And Configuration

Compiler coverage is precisely `tools/nervix-lint/configurations.toml`: the ordinary workspace's
libraries and binaries, browser root, testing library and separate legal Shuttle, Loom, Turmoil
and Deloxide configurations. The diagnostic variants have their own library and binary
invocations. The focused `deloxide-connector-harness` configuration also compiles the fake connector
library with diagnostic primitives: product library targets do not compile that test dependency,
and its tracked observation locks need their own catalogue evidence. They are never combined with
`--all-features`. Every expected target and report
must be present, current and complete. Authored macro expansion and captured caller tokens retain
provenance; generated build-directory code and external definitions are explicit exclusions.
The compiler does not infer the APIs of code that no declared configuration compiles.

Cargo runs the driver for each workspace target through `nervix-ratchet wrap`, below the
compiler wrapper the host configures. That compiler wrapper reports a compiler ended by a signal with
the exit status of a compile error, so the driver runs as the workspace wrapper's child instead of
replacing it. It inherits the wrapper's descriptors, Cargo's jobserver among them, and ends when the
wrapper ends, so a compiler wrapper that stops a compilation still stops the driver. Every
compilation leaves a compilation record in a `compilations` directory beside the reports: its exit
status or signal, its start, duration and peak resident size, the out-of-memory kills the kernel
counted in its cgroup while it ran, and its [host memory admission](#host-memory-admission). When
Cargo fails, the gate names each compilation whose record holds a failure as terminated by a signal,
failed with compiler errors, or exited without a compiler error, which means the driver itself
failed, for example while publishing its report. A Cargo failure with no failed compilation happened
outside them, in Cargo, a build script or the compiler wrapper. Records of an earlier run are
discarded before Cargo starts. The kernel's out-of-memory killer ends a compilation with a signal and
no message, which the gate reports as such instead of as a missing report. Cargo's workspace-wrapper
setting accepts an executable path: when Cargo supplies a compiler path as the first argument, the
binary enters the same `wrap` owner. Signal forwarding and child-exit observation use OS signal
events, with no additional thread. The driver inherits the preceding signal mask and receives
`SIGKILL` if its wrapper dies on Linux.

### Report Identity And Reuse

A run's identity is a digest of everything that can change a finding: the analysis mode, the
worktree root, the pinned compiler's `rustc -vV`, the driver and runner binaries, every tracked or
new unignored `.rs`, `.toml`, `.lock`, `.fbs`, `.proto` and `.json` file, the Cargo configuration,
and the compiler environment (`RUSTFLAGS` and
`CARGO_ENCODED_RUSTFLAGS`, `RUSTC`, `RUSTC_WRAPPER`, `KACHE_KEY_SALT` and Cargo's build, target and
profile variables). Every side report carries that identity and states whether it is complete. A
partial report, a report of another identity, and so of another worktree or source state, or a
declared target without its report fails the configuration; a configuration with zero sites still
needs every report. Authored macro-invocation provenance is computed from Rust tokens and source
byte offsets by `nervix-lint-report::origin`, preserving nested qualified invocations and Unicode
source positions before aggregation.

Each configuration builds in a directory of its own and records its completion under
`target/typed-ratchet/evidence/<identity>/<configuration>/`. A later run reuses that completion only
while it is complete, its declared targets are unchanged, every file it recorded keeps its digest
and its reports still validate against its Cargo log; `--fresh` runs Cargo regardless. A source
change during the run fails it. The compiler wrapper's cache is keyed through `KACHE_KEY_SALT`
extended with the identity, so cached outputs never cross identities. When the wrapper restores
compiler outputs without their side reports, the runner removes that configuration's authored
artifacts and analyzes again in a fresh cache namespace. `RUSTC_WRAPPER` stays configured
throughout, and missing analysis never reads as zero findings.

## Pinned Toolchain

Product code and the `nervix-ratchet` orchestration binary build with the stable toolchain
`rust-toolchain.toml` declares. Everything that needs a nightly uses one pinned nightly,
`nightly-2026-11-21`:

- the analysis driver, which links rustc's internal crates, and the isolated tooling workspace,
  which declares the toolchain with `rustc-dev`, `rust-src`, `rustfmt` and `llvm-tools`;
- the formatter, because `rustfmt.toml` enables unstable options that only a nightly rustfmt reads;
- Miri;
- Bolero's sanitizer campaigns, whose toolchain the `[tool]` table of `tests/bolero-targets.toml`
  declares.

The justfile names the nightly once, as `nightly_toolchain`, and nothing names the floating
`nightly` channel: no recipe (`+nightly`, `rustup run nightly`, `RUSTUP_TOOLCHAIN=nightly`),
manifest, script or workflow step. `just toolchains-install` installs both toolchains, the nightly
with every component a recipe uses, and CI installs no other nightly. The driver refuses any other
analysis compiler: it locates the pinned compiler through rustup and checks the commit that
`rustc -vV` reports. Native coverage of the typed-ratchet qualification builds both the runner and
driver with that toolchain's own LLVM tools, so profiles and exporters match the compiler that
produced them. `scripts/native_coverage.py exec` records the runner's and driver's profiles within
the existing producer; ordinary builds retain the stable runner and pinned analysis compiler.

Compilation on the nightly solves trait goals the way the product compiler does. A nightly build of
rustc uses the next-generation trait solver for every goal by default, because rustc's bootstrap
sets that default for the nightly and dev channels only, while a stable build uses it for coherence
alone. Under the nightly default, the server library's analysis needs about four times the memory.
Each owner of a nightly compilation therefore passes `-Znext-solver=coherence` to rustc and rustdoc,
after the caller's own flags:

- The justfile declares it as `nightly_flags`, which `nightly_rustflags` and `nightly_rustdocflags`
  carry into every recipe that compiles on the nightly: Miri, and the tooling workspace's builds,
  tests, documentation tests and Clippy lane.
- The analysis runner adds its `configuration::TOOLCHAIN_RUSTFLAGS` to the `RUSTFLAGS`, or the
  `CARGO_ENCODED_RUSTFLAGS` a caller set, of every Cargo command it starts on the nightly. The
  dependencies compile with these, because the workspace wrapper hands only workspace crates to the
  driver. A command that selects its own compiler receives the caller's flags without them: a `just`
  recipe the cache qualification runs adds them to its nightly compilations itself and leaves its
  stable ones the caller's flags, and a nested runner selects them once, so it keeps the identity of
  the runner that started it.
- The driver passes it for every crate it analyzes, the contract fixtures the runner compiles
  without Cargo included, so the analysis checks the code with the product compiler's solver.
- `scripts/native_coverage.py` declares it as `NIGHTLY_RUSTFLAGS` and starts the instrumented build
  of a producer that selects the nightly from it, so the Cargo commands that recipe runs without
  naming a toolchain take it too.
- `scripts/bolero.py` puts the same flags in the `RUSTFLAGS` that cargo-bolero inherits and appends
  to its sanitizer flags.

Formatting compiles nothing and takes no flag. Cargo gives `RUSTFLAGS` to the target's crates alone
when a command names `--target`, as the browser configuration, cargo-bolero and Miri do, so the
build scripts and procedural macros of those builds still compile with the nightly default. No
stable compiler receives the flag, which it refuses. A stable toolchain upgrade that changes the
product compiler's solver changes these four declarations in the same change.

Upgrading the pinned nightly is one change that moves every declaration together: the tooling
`rust-toolchain.toml`, the driver's compiler check, the runner's `configuration::TOOLCHAIN`, the
justfile's `nightly_toolchain`, `NIGHTLY_TOOLCHAIN` in `scripts/native_coverage.py`, the Bolero
inventory and the sanitizer workflow's toolchain step, and the chapters and `AGENTS.md` that name
it. It adapts the driver to rustc's changed internal APIs while every compiler fixture keeps its
allowed and rejected result; a recognition the new compiler changes is a rule change and ships its
fixtures. It commits whatever `just fmt` changes under the new formatter, and qualifies with
`just test-typed-ratchet`, `just qualify-typed-ratchet-cache`, the complete `just ratchet` gate, the
Miri recipes and a `fuzz`-labeled run of the sanitizer campaigns. The new compiler identity
re-establishes every report, so no evidence from the previous compiler is reused.

Source discovery includes tracked Rust and newly authored Rust not ignored by Git. The source
counts retain their product-debt scope: directory components named `tests`, `benches` or
`examples` are excluded. In-crate `tests.rs`, `*_tests.rs` and `test_fixtures.rs` count toward
file size and function complexity but are excluded from cast/field debt. Test-only items are excluded from those two
syntax counts. Other inactive configuration branches remain visible. These exclusions belong
to these counts; they do not exempt a file from the primitive, manifest, clock or language
provenance validators, which own their broader authored-source contracts.

The stable source parser reads original Rust text and walks cast expressions and attributes
attached to actual struct fields, retaining token locations even beside Unicode comments.
It also parses Rust fragments in authored macro groups after replacing metavariable markers with
their identifiers, preserving token locations. Repetition bodies are visited independently.
Opaque macro DSL words and invalid fragments are not reinterpreted as Rust expressions. An
invalid top-level Rust file fails with its owning path and location. This does not expand a macro
or prove which tokens an external procedural macro would generate.

The parser requires no rustc internals or analysis driver. `just typed-ratchet-source-build`
builds it on the stable toolchain. Native compiler coverage builds it on that producer's pinned
toolchain so LLVM profiles and exporters match. The tooling workspace stays outside product
dependencies, including browser and ordinary release graphs.

## Hidden Tunables

`nervix::hidden_tunable` refuses numeric policy outside its declared owners. It diagnoses three
kinds of site in every declared configuration the gate compiles.

A constant is a site when its normalized type is `u8`, `u16`, `u32`, `u64`, `usize`, `i32`, `i64`,
`f64`, `core::time::Duration`, `core::num::NonZero<_>` or `ubyte::ByteUnit`. Free and associated
constants count, and so does a trait constant that supplies its own value; a trait constant
without a value decides nothing. Normalization resolves type aliases, glob imports, reexported
renames and associated-type projections, so a governed type is found however it is spelled. A
constant is diagnosed once, at its name, together with its whole initializer.

A call is a site when a numeric literal appears anywhere in its arguments, arithmetic included,
and its resolved callee constructs a `Duration` (`Duration::new` or a `Duration::from_*`
constructor), chooses a `with_capacity*` capacity, constructs a `channel` (not a watch
channel, whose argument is its initial value), `bounded` or `sync_channel` channel through its
channel module's function, constructs a `Semaphore` or an `ArrayQueue`, or calls `add_permits`. A capacity supplied entirely by a named
value or computed from typed input, such as `header.len() + size_of::<u32>()`, is not a site. A
call is diagnosed at its callee's token. The same names on an unrelated owner choose nothing.

A ratio is a site when a numeric literal divides or multiplies a `core::time::Duration` and the
result is a duration: the `/` and `*` operators with the factor on either side, `/=` and `*=`, and
the duration's `checked_div`, `checked_mul`, `saturating_mul`, `div_f32`, `div_f64`, `mul_f32` and
`mul_f64`, whose numeric arguments hold the literal anywhere, arithmetic included. A time limit is
a setting of the operation that owns it or a derivation its contract fixes, never a ratio of
another setting or duration, so the literal that picks the ratio is the policy the rule refuses.
A chain such as `heartbeat * 4 / 5` is one ratio, diagnosed once at its outermost operator, and a
ratio inside a larger expression, such as `timeout - timeout / 6`, is diagnosed at its own operator.
A factor supplied entirely by a named value or computed from typed input without a literal, such as
`timeout / workers`, is not a site, and neither is arithmetic whose result is not a duration, such
as `timeout.as_secs() / 2` or a duration divided by a duration. The same method names on another
owner choose nothing.

These are outside the rule:

- An exact `SettingDefinition::default_value` implementation, which owns its setting's one
  default, a derivation it states included, and an associated constant of the definition's own type that this implementation
  reads, which writes that one default beside the definition so a constant context can name it.
  The definition's other constants, such as its bounds, and another type's constants stay sites.
- `Default` for a nonempty struct whose every field is a `Setting<D>`, which owns its group's
  defaults through those definitions.
- A constant carrying exactly one valid
  `#[cfg_attr(nervix_lint, nervix::constant(fixed, reason = "..."))]` contract. The contract
  validation refuses a missing or empty reason, another kind, a duplicate and any placement but a
  constant, as `nervix::invalid_contract`.
- Every target of the `arbitrary`, `benchmark`, `model-harness` and `test-environment` packages
  and of the `paced-simulation` example, whose numbers shape test inputs, measurements and a
  demonstration, the benchmark's load binaries included.
- Code the matrix does not compile: test targets and `cfg(test)` modules, and any configuration
  that `configurations.toml` does not declare, as for every compiler rule.
- Items a derive or attribute macro generates, which are the macro's rather than authored, also
  when the macro names one with an authored token, as bytecheck names each enum variant's
  discriminant constant after the variant. Authored `macro_rules!` bodies are checked in every
  expansion, also where the caller supplies the name of the constant one declares.

A reason is reviewed justification, not a proof that the literal is fixed; review owns it, as it
owns every source contract. An exception for one retained value is a narrow, reason-bearing
`expect(nervix::hidden_tunable, reason = "...")` on that constant's declaration or that one
operation, naming its repair task. An expectation without a meaningful reason, covering two
operations, or unfulfilled fails like any other Nervix expectation.

The `tunables_*` compiler fixtures qualify the rule: governed and ungoverned types, the policy
calls and their same-named lookalikes, the ratios of a duration with every operator and method, the
outermost operator of a chain, factors from typed input and arithmetic that produces no duration, the exact sorted span of every site, the resolution-only
cases a spelling cannot follow, the setting, group and fixed-contract exclusions, a derive's
discriminant constants beside a `macro_rules!` constant its caller names, and the fulfilled,
unfulfilled, widened and invalid expectations. [Node Settings](node-settings.md) owns the
classification a site takes: a setting of its class, a derivation, or a fixed value.

## Declared timers

`nervix::undeclared_timer` checks each operation that creates or performs a timed wait.
It follows compiler definitions through re-exports, renamed imports, qualified calls and
function references. It diagnoses the authored operation, including operations inside
`select!` and authored macros. Merely reading a clock, computing a duration or calling a
similarly named method on a different owner creates no timer site.

The finite catalog in `tools/nervix-lint/report/src/rules.rs` covers the following APIs:

- The async primitive families `sleep`, `sleep_until`, `interval`, `interval_at`, `timeout` and
  `timeout_at` on the ordinary and model timer backends. The interval's creation owns its
  purpose. Reading a tick from that interval uses the schedule it already declared.
- The thread families `sleep` and `park_timeout`, timed channel receives and timed condition
  waits, including their timeout and absolute-deadline forms.
- Browser `Window::set_timeout_*` and `Window::set_interval_*` methods and Leptos
  `set_interval_with_handle`.
- Driver operations that receive a timeout from their caller. These include Kafka and terminal
  event polls, SQS long-poll receives and JetStream pull requests. A library's internal timer
  belongs to its owner when Nervix invokes an untimed interface.
- `RuntimeWake::after` schedules the next wake of a relay or processor. Its caller declares why
  the runtime needs to wake, even when other input can interrupt the wait.

Use `#[cfg_attr(nervix_lint, nervix::timer(deadline, reason = "..."))]` on the operation or
on the binding that owns it. `nervix_primitives::declare_timer!` supplies the same binding in
an expression position and expands to the original expression in ordinary builds. The kinds
are `silence`, `deadline`, `cadence`, `measurement`, `outside`, `pacing` and `retry`. Supply
`setting = "..."` for `retry`. The reason names the event or operation whose timing the timer
serves. Put the attribute on the original binding where its expression borrows a temporary
that must survive until the end of the statement.

A helper may declare one kind on its internal operation when all callers share that purpose.
A helper with different purposes declares `timer(caller, reason = "...")`. Its callers
classify each resolved use. The contract crosses crate metadata and may be declared on a trait
method to reach callers through the trait. A callable implementation with a `timer(caller)`
contract owns exactly one timer operation. Ordinary builds strip the attributes before code
generation.

For an existing poll, keep one `expect(nervix::undeclared_timer, reason = "...")` on the
operation or use `expect_lint!` in an expression. Explain what the poll observes and
name its ClickUp repair task. The compiler refuses an invalid, empty, duplicate or misplaced
contract, an expectation that covers multiple operations, and an expectation with no timer.
The `timer_expectations` ratchet pins the count and each reviewed site's source file, owner,
resolved operation and reason across configurations. `just ratchet --show timer_expectations`
lists the remaining sites. Removing a poll also removes its expectation and updates the
baseline.

When an existing expected wait moves with its owner, or its expectation passes to another repair
task, record its old and new identities in `timer_expectation_renames` in `debt-baseline.json`.
The gate requires a one-for-one replacement with the same resolved operation and the same reason,
apart from the ClickUp task the reason names; neither adds a wait or raises the count. An
expectation passes to another task only with the approval of the human directing the session,
recorded on both tasks.

The check runs for each declared compiler configuration, including the browser and `testing`.
Test targets, `cfg(test)` modules and harness packages are outside the rule. A fault delay
compiled with `testing` in a product owner declares what it simulates.

## Host Memory Admission

An analysis compilation needs about the memory of rustc's own check of its target, and the server
library's dwarfs every other. Its analysis peaks between 4.6 and 5.03 GiB in CI, highest in the
testing configuration, while other crates stay below the 4 GiB threshold. Its 6 GiB reservation, the
smallest whole reservation above that peak, accounts for it when the host admits compilations. Every
configuration builds in a directory of its own. The ratchet's recipes ask the sizing owner,
`scripts/build_parallelism.py`, how many CPUs the run may use right before the analysis starts, and
one configuration analyzes at once for every four CPUs it grants, rounded up, which keeps four on
the idle 16-CPU validation runner. `--jobs` or `NERVIX_TYPED_RATCHET_JOBS` sets the count explicitly
instead. The evidence keeps the declared order whatever order they end in, and once one analysis
fails no configuration starts another. Configurations at once, and validations in several worktrees
of one host, would hold several server analyses at a time, and nothing else admits them against the
host's memory: kache, the compiler wrapper the host configures, runs a chain with a workspace
wrapper directly, outside its own memory-weighted scheduler. Each worktree analyzes several
configurations at once, so the validations of several worktrees together can fill a host's memory,
and the kernel's out-of-memory killer then ends one of them.

`tools/nervix-lint/configurations.toml` declares the admission: a threshold, a wait limit and a
reservation for every compilation, by crate and target kind, that peaks above the threshold. The
runner hands the policy to every compilation through the workspace wrapper. A compilation with a
reservation takes a place in one queue, `/tmp/nervix-analysis-admission-<uid>`, which every worktree
of the user shares on the host, before its driver starts, and holds it until the driver ends:

- It waits while an older waiter is ahead of it. A waiter that has not decided for ten polls, such
  as a stopped wrapper, keeps its place but no longer holds back the waiters behind it.
- It is admitted when its reservation fits in what each memory domain it runs in has left after the
  growth still to come of every compilation admitted in that domain. The domains are the host, with
  the kernel's estimate of its available memory, and each ancestor cgroup with a memory limit, with
  its limit less its usage plus its inactive file pages. An admitted compilation's growth still to
  come is its reservation less its driver's resident size.
- It is admitted when no other compilation is admitted, whether or not its reservation fits, so the
  queue always progresses: with too little memory the declared compilations run one at a time. A
  compilation admitted alone into too little memory can still be killed, and its record names the
  kill as before.
- It starts at the wait limit when neither happens first, so every wait is bounded. Admission never
  fails a compilation.

A place is an exclusive advisory lock on the compilation's lease file, so the kernel releases the
place of a wrapper that ends without releasing it, and the next decision deletes its lease. Every
decision holds the queue's lock. A waiter reports what it waits for when it starts waiting and every
minute after: its reservation, the waiters ahead of it, each admitted compilation by crate,
configuration, worktree and process, and the memory left. A queue that cannot be used admits
nothing: the compilation starts at once, and its report and record name the failure. A platform
that does not report its memory, such as one without `/proc`, runs the declared compilations one at
a time.

The admission lands in each compilation record: the reservation, the outcome (`fit`, `alone`,
`wait_limit`, `queue_locked` when the queue's lock stayed held through the wait limit, or
`unavailable`), the seconds waited, the memory left at the decision and the number of admitted
compilations. The runner requires a record for every expected target Cargo compiled in the run and
holds every record of the run to the declaration, including those of the workspace libraries a
binary configuration compiles for its binaries: a compilation that peaks above its reservation, or
above the threshold without one, fails the gate and names the declaration to change, so the
reservations keep covering what the compilations use. Such a failure also discards the configuration's analysis, because Cargo
would find the compilation fresh and the next run would measure nothing. The completion evidence
keeps the measurements, and the runner prints each configuration's largest compilation and every
admission that waited or did not fit.

Admission covers the declared analysis compilations only. Clippy's compilations are steps of the
[sizing owner](build-and-test-parallelism.md), which holds a memory share for each step that
compiles the server, and kache's own scheduler weighs each compile. The owner sizes each test run as
it starts. None of that work waits in this queue, so each decision sees the memory it uses, not the
memory it will use. The queue belongs to one user on one host, so separate users, containers and
machines have queues of their own.

The Rust queue uses the existing lease directory, lease fields, exclusive advisory locks and
decision semantics, so every worktree of this user shares one admission protocol. Its decision
owner takes typed leases and memory-domain observations, independently of filesystem access or
real time. Declared-order evidence, the configuration concurrency limit, responsive-waiter rule,
wait limit, unavailable-queue outcome and compilation measurements are qualified through focused
unit and process tests in `tools/nervix-lint/ratchet`.

## Function Complexity

`functions_over_complexity_30` counts the functions whose cyclomatic complexity exceeds 30, as one
pinned analyzer measures it: cargo-crap at the version `nervix-ratchet crap` declares, the same
build the advisory CRAP report of `just check-coverage` runs. `just install-cargo-crap` builds that
version with `cargo install --locked` into `target/tools/cargo-crap-<version>/`, through the
compiler wrapper the host configures, and keeps a build that is already there. `just ratchet`,
`just test-ratchet-units`, `just check-coverage`, `just test-crap-report` and
`just coverage-crap-report-runner` depend on it, and the CI `checks`, `coverage` and `extra-tests`
jobs build it through kache. A binary that reports another version is refused with
the command that installs the pinned one; a different version in `PATH` is never used.

The complexity is classical McCabe: one, plus one for every `if`, `for`, `while`, `loop`, `match`
arm, `&&`, `||` and `?`. A function at exactly 30 is not counted and one at 31 is. Growing a
function that already exceeds 30 leaves the count unchanged; a new function above 30, or one that
crosses it, raises the count.

The analyzer walks the repository root with the eligibility above. It reads syntax and expands
nothing, so these are outside the count:

- a `#[test]` function and everything inside a `#[cfg(test)]` module;
- a function inside a macro, whether an authored `macro_rules!` body or an invoked item macro such
  as `cfg_if!`;
- the body of a trait's provided method;
- a function nested in another function's body, and the decisions of a closure, which belong to
  no reported function.

Fixtures pin each limit, so a new analyzer version that changes one fails a test. Inactive
configuration branches stay visible.

The fake analyzer used to check refusal messages executes a checked-in script. Each test supplies
its version, report and diagnostics as separate data files. A different test's subprocess can
briefly inherit a writable handle to one of those files. The version probe and analysis command
still run because the script itself is never written during the tests.

Missing analysis never reads as zero debt. The count fails, naming the cause, when the pinned
binary is missing or reports another version; when the analyzer exits with an error or writes a
warning, which it does only for a source it could not read or parse; when it measures no function;
when its report has another version or a `?` weight other than one; when a `.cargo-crap.toml`
in the repository root or above it could change the analysis; when it measures a file source
discovery does not govern, such as one in a nested repository; and when a discovered file is
hidden, a symbolic link or tracked but ignored by Git, which the analyzer's walk would skip.

`just ratchet --show functions_over_complexity_30` lists each function's file, line, name and
complexity. The baseline holds counts rather than sites, so when a count rises the gate lists every
site of that count and the function a change added is named among them. Decomposing a function is
the repair. Extracting a forwarding wrapper only to move the number is the workaround
`just lint-audit` attributes to a lowering of this count.

## Exceptions And Ownership Review

A semantic exception is a reason-bearing `expect` at one operation, binding or declaration that
its rule names, gated through `cfg_attr(nervix_lint, ...)` or `nervix_primitives::expect_lint!`. A
module or function allowance, blanket warning suppression, missing reason, unused expectation or
expectation covering another operation fails. Arithmetic reasons state the actual ceiling, capacity or modular computation;
“cannot overflow” does not justify wrapping. A retained defect names its repair task.

A retained hidden tunable carries its expectation on the constant's declaration or on its one
policy call, and its reason names the repair task.

A retained branch ownership defect carries its expectation on the field or binding that declares
the collection. The compiler reports the resolved declaration and the reason even when its
expectation is fulfilled. The gate uses the complete checked compiler matrix. It counts one
declaration across build configurations, requires a repair task link, and compares each declaration
with the recorded sites in `debt-baseline.json`. Replacing a recorded site with a different one
fails even at the same total. Declarations are compared without the compiler's impl
disambiguators and counted: adding or removing an impl block earlier in a module renumbers the
declarations after it, `{impl#14}` becoming `{impl#13}`, without changing which declaration each
is, so a renumbered declaration keeps its pin, while one more declaration under an equal stable
form is still new. `just ratchet --show branch_inversions` lists the current sites and their repair
references. `just ratchet --update` drops the retired declarations from the baseline with their
count and records a renumbered declaration under its current identity.

Source counts and refusals have no semantic exception channel. A current structural occurrence
remains counted, or refused, until its owner changes it; a compiler expectation cannot hide its
inactive source. Likewise, source provenance cannot be waived by declaring a lifecycle or error
contract.

The authored-cryptography check's source-owned non-security purpose is part of that rule's
definition, not a compiler expectation. The [classification
register](cryptography.md#classification-register) specifies its Rustdoc form and lexical scope.
It classifies only the operation's BLAKE3 uses; containers, empty reasons, purposes stated only
under `cfg_attr(nervix_lint, ...)`, neighboring operations and other algorithms remain refused.
Source fixtures and the bounded `typed-non-aws-lc-crypto` property qualify those distinctions.

Review still owns the truth of reasons, lifetime classifications, architectural roles and bounds.
The compiler checks their placement, shape and supported effects, not arbitrary whole-program
ownership. Finite API recognition does not establish business semantics for an unrelated custom
method, an erased indirect transformation or an opaque dependency. A paired rejection fixture
proves the specified route; it does not prove every possible alternative absent.

## Authoring And Qualification

Add a semantic rule in Rust beside its owner. Qualify an allowed/rejected pair that differs in the
semantic fact being enforced, not just a name. Include aliases, call forms, macro origin, caller
or metadata effects when applicable, exact diagnostics and source locations, and invalid,
unfulfilled and widened expectations. Change the receiver or definition to an unrelated object
as a false-positive control; restore the canonical API through an alias or UFCS as a
false-negative control. Source rules also qualify inactive branches and lexical distractions.

Use `just test-ratchet-units`, `just test-typed-ratchet-reports`,
`just test-typed-ratchet-compiler`, `just test-typed-ratchet-contracts` and
`just test-typed-ratchet` for the source, report, ordinary and separate mode qualification.
`just typed-ratchet --inventory --show` displays a calibration without claiming the diagnostic
gate passed. `just ratchet` requires the gate. Cache qualification remains
`just qualify-typed-ratchet-cache`; changed source, annotations, rules, dependencies and
configuration invalidate evidence. The recipe invokes `nervix-ratchet qualify-cache`, which checks
the complete evidence and cache behavior in two isolated worktrees. The second worktree receives
the compiler driver and the ratchet runner at the same build paths. Both inputs are required; a
failed copy keeps its typed I/O cause and input path beneath the qualification context.
Compiler-fixture preparation runs before the Rust assertions read its outputs; tests do not start
a compiler or Cargo.

The registered `typed-source-syntax` Bolero property uses bounded current Rust syntax, complete
source input/site equality and deliberate cast/field counts. Its ordinary corpus/randomized test
runs in `just test-typed-ratchet`, and CI's randomized Bolero job runs it only for a PR labeled
`bolero-random`. `just fuzz typed-source-syntax` is actual sanitizer-backed fuzzing, the preferred
Bolero evidence, and CI runs that mode only for a PR labeled `fuzz`. A skip supplies no evidence of
its mode.
Compiler mode qualification checks analysis, not execution of the runtime's concurrency models.
The sanitizer compiler adapter preserves the source parser's span contract as described in
[Property Testing And Fuzzing](property-testing-and-fuzzing.md).
The [concurrency](data-plane-concurrency.md), [error](errors-and-diagnostics.md) and
[state](typed-states.md) chapters retain those operational owners.

CI runs the complete gate for every pull request: the `checks` job's two shards run
`just validate-ci 1/2` and `just validate-ci 2/2` on runners of their own, through kache, each step
sized by the [build sizing owner](build-and-test-parallelism.md) from its runner.
The second lints the Shuttle and Loom modes and the compiler tooling and runs
`just ratchet` after its lints, and the first runs every other source and lint check.
`ValidationEntrypointTests` in `scripts/tests/test_validation_entrypoint.py`, part of `just test-ratchet-units`,
hold the job to that split. Through just's own evaluation of the job's shard matrix, exactly one
shard names the gate itself and runs `nervix-ratchet gate`, with no argument, on the
checked-out revision once its lints have finished, and the Validate step that runs it is neither
skipped nor allowed to fail. Together the shards run every check `just validate` runs, with
formatting checked instead of applied, so a shard that dropped the gate, a lane or a validation
fails them.
The tooling's own qualification is selected by labels in the `extra-tests` job. A pull request
labeled `extra-compiler` runs `just coverage-native-extras test-typed-ratchet`, which runs
`just test-typed-ratchet` with its ordinary part under native coverage and its product doctests and
modeled fixture configurations after it, then `just qualify-typed-ratchet-cache` and
`just coverage-typed-ratchet-python`; one labeled `extra-doctests` runs `just test-capability-docs`.
Compiler qualification installs uv before the product doctests prepare their Python driver
fixtures, as well as before the later Python coverage collection.
A pull request that changes a compiler rule or fixture carries `extra-compiler`, and one that changes
an API with paired doctests carries `extra-doctests`.

## What The Evidence Establishes

Each form of evidence establishes its own claim, and none substitutes for another:

| Evidence | Establishes | Does not establish |
| --- | --- | --- |
| Compiler fixtures and diagnostics | That a rule recognizes the resolved facts its allowed and rejected cases differ in | That analyzed code is free of races or deadlocks, or that no unrecognized route exists |
| Paired API doctests | That one current API compiles and its rejected form does not, in the build's configuration | Execution of any model or runtime path |
| Bolero properties | Serial semantics: round trips, operation sequences and reference models over bounded inputs | Interleavings or memory ordering |
| Shuttle checks | Interleavings of a production owner's protocol under its declared exploration | Memory-ordering claims, which its sequentially consistent scheduler cannot establish, or network behavior |
| Loom models | A memory-ordering claim of a synchronous production owner, with a registered weakening that must fail | Operations inside opaque dependencies |
| Turmoil simulations | Network and distributed-recovery claims within the supported simulation | Real-process recovery |
| Deloxide lanes | Active deadlocks and potential order cycles among tracked blocking locks in the runs they make | Untracked synchronization, or interleavings the runs did not take |
| Cucumber scenarios | Public behavior through the product's interfaces | Interleavings the suite did not reach |
| External Chaos | Runtime fault and recovery against immutable product images | Paths its scenarios do not reach |

Compiling a configuration under a mode is analysis, not execution: a mode's evidence comes only from
its own runner, which reports the checks it discovered, selected, executed and completed. A change
confined to an exclusively owned collection, or to the compiler's analysis, makes no concurrency
claim and needs no invented model; its owner's unit tests, properties and compiler fixtures verify
it. A change that alters a protocol, a memory-ordering claim or a tracked lock brings that method's
evidence over its production owner, as [Data-Plane Concurrency](data-plane-concurrency.md) and
[Execution Primitives](execution-primitives.md) require.

## Auditing Lint Workarounds

A rule that misjudges code invites code shaped around the rule. The textual counters this gate
replaced matched method spellings inside named files, so lowering a count sometimes meant
respelling an operation or moving it rather than changing what the rule was about. `just
lint-audit` finds code shaped like such a workaround and attributes it to the history that
produced it.

The compiler pass records review candidates beside its acquisition findings in every complete
analysis, so the audit reads the evidence `just ratchet` uses and runs no second analysis.
`just lint-audit --inventory` audits with warning levels while the gate still has open
diagnostics, and `--configuration` selects declared configurations as an inventory. Each
candidate carries its owning body, that body's execution contract (declared, or recurring by
reachability from a recurring caller), its spans and macro origins, and the configurations that
compiled it.

The command calls the matrix runner once and refuses an incomplete report before reading history
or publishing an audit. Without inventory flags it uses the complete gate; `--inventory` or any
`--configuration` selects warning levels. Git provenance is parsed into typed records and cached:
blame metadata is shared by the lines that use it, and attribution borrows cached hunks and line
histories. Independent blame and line-history reads use at most eight scoped workers and eight Git
children, with no dispatch lock held while waiting for a child. Every worker joins before return.

| Kind | Resolved pattern | Controls that are not candidates |
| --- | --- | --- |
| `repeated_lookup` | Keyed operations (`get`, `get_mut`, `contains_key`, `insert`, `remove`, `entry`, indexing and their IndexMap forms) of a standard, hashbrown, IndexMap, DashMap or JSON map collection, on one receiver place with one key value, where a later operation can run after an earlier one. `guarded` marks a later operation in a branch the earlier result selected. | Exclusive branches, a receiver or key assigned between the operations, different keys or collections, and another type with map-like method names. |
| `key_allocation` | A borrowed lookup handed an owned copy of its key, or an `entry` handed a copy that a hit discards. | Borrowed keys, owned insertion keys, `Copy` values, shared-handle clones and formatted keys. |
| `borrowed_copy` | An owned copy whose only use is a borrow, such as `&value.clone()` or `text.to_string().len()`. | Copies that are moved, `Copy` values, shared-handle clones and text formatted from another value. |
| `duplicated_branch` | A call or assignment that every branch of one exhaustive `if` chain or `match` repeats, with the same resolved callees, generic arguments and type. | An `if` without `else`, exits, constructed values, and arms that dispatch one spelling over differently typed bindings. |
| `forwarding_wrapper` | A synchronous function whose whole body passes its parameters unchanged and in order to one local function, with its caller count and whether it carries a source contract, implements a trait method or calls into another file. | Transformed, reordered or partial arguments, library callees and constructors. |
| `discarded_error` | `Result::ok`, `unwrap_or`, `unwrap_or_default`, `is_ok`, `is_err`, an `unwrap_or_else`, `map_err` or `or_else` closure that ignores its failure, an `Err(_)` arm, `if let Ok` without `else` and `let Ok(..) = .. else`, when the failure carries information. | Unit, uninhabited and zero-sized failures, and failures handed on. |
| `disguised_clamp` | Checked primitive-integer or `Duration` arithmetic, or a checked integer conversion, whose absence falls back through `unwrap_or`, `unwrap_or_default` or `unwrap_or_else`. | Overflow decided by its own statement. |
| `relocated_acquisition` | A synchronization acquisition outside the files the textual lock counter read, written by a commit that lowered that count. | Acquisitions in the counter's files, and ones no lowering commit wrote. |

Attribution blames each candidate's lines in the working tree, reads the diff hunk of the commit
that completed them, and replays the history of `debt-baseline.json`. For every count the
candidate's kind could have worked around, it records whether that commit introduced or lowered the
count, whether its hunk, the rest of the candidate's file or the commit's other files removed the
counter's governed spelling (such as `.entry(` for the lock counter, counted only in the files that
counter read at the time), and whether the code predates the count. The report keeps the hunk's
removed and added lines around the candidate's line. When several candidate lines share the
completing commit, the first line anchors the hunk and its excerpt. When the completing commit only
carried the pattern forward, the earlier commits of the same lines are read for that evidence and
the one found is recorded as the origin. `--pull-requests` also reads, through `gh`, the commits a squash merge
folded away, finding its pull request by the number the subject names or, for a subject without one,
by the merged commit, and records a commit that removed the spelling while writing one of the
candidate's own lines. A read that ends with a server error or a dropped connection is attempted up
to four times with a doubling backoff; a failure that persists, or any other failure, ends the audit
without a report.

The suggestion is `suspected` when a count event coincides with a spelling removed from the
candidate's own hunk or file, or a folded commit rewrote the candidate's lines away from it. A
removal in another file explains the candidate only for the lock counter, which read named files, so
moving an operation out of them lowered it. The suggestion is `possible` when only an event or a
removal is present, or when the code was written into a file the lock counter read before the
compiler resolved that count, since such code could avoid the spelling without changing the count;
`unattributed` when the code was written while a count existed without any of these; `pre-existing`
when it predates every plausible count; and `uncommitted` for lines not yet committed. A suggestion
is evidence for review, never a classification: chronology alone proves nothing.

Candidate identities hash the kind, file, owner, primary source and pattern facts without byte
offsets, so an unrelated edit keeps them, and a repeat within one owner takes an ordinal. Identity
preimages use sorted JSON keys, ASCII escaping (including DEL and UTF-16 surrogate pairs), and a
space after separators. Report JSON uses the same escaping and ordering with compact separators.
`audit.json` and `audit.md` land in `target/lint-audit/<first 16 of source identity>/`, or
`--output-dir`. JSON is atomically replaced after a complete audit; Markdown and the per-kind
total, recurring and suspected summary describe that same report. An analysis, history, GitHub or
output failure exits nonzero. Captured Git and GitHub diagnostics remain causes beneath the audit's
typed operation context, so the CLI renders their complete text, including every exhausted read.
The outputs are generated
evidence: review dispositions, inventories and measurements belong on the owning task, and nothing
reads them back as policy.

Review classifies each candidate as confirmed lint-caused, suspected, unrelated, pre-existing or
intentional, recording the source revision, owning rule, before and after code, reason and
disposition. A repair keeps lazy and fallible initialization, side-effect counts, borrowed-key hit
behavior, exact equality, lifetimes, reentrancy, error and acknowledgement semantics and ordering.
An `entry` is not a repair where a hit would discard an allocated key, where a callback runs between
the lookup and the insertion, or where the miss path needs the whole collection. Fewer searches do
not make an `entry` faster either: on a small ordered map whose hits dominate, a lookup can cost
less than building the entry, so the measurement covers hit-heavy and miss-heavy key
distributions. A performance claim needs measured lookup, comparison and allocation counts and
same-host Criterion or `just benchmark-ab` evidence; a shorter function or a lower count is not a
speedup.

### Audit Results

The audit ran over the complete gate at revision `cd03e1bc`, with squashed pull-request history, and
review classified all 1,461 candidates: 26 confirmed lint-caused, 146 suspected, 1,026 unrelated, 202
pre-existing and 61 intentional. Chronology alone confirmed none; the review read each squashed
rewrite the audit associated with a candidate.

- Four candidates in window pane-sketch admission were repaired: one `entry` per pane replaced a
  lookup followed by an insertion. It is the only measured runtime improvement. New-pane admission
  became 16 to 18 percent faster for the distinct, quantile and top-k sketches when every row opens
  a new pane; at 16 and 1,024 rows per pane the difference stayed within run-to-run variance. A
  realistic end-to-end comparison showed no difference the host's variance could resolve, and none
  is attributed to the repair.
- Two confirmed Kafka partition folds keep their lookup-then-insert shape. Measured, `entry` was
  slower for the batches acknowledgements carry and faster only when every position named a new
  partition.
- The 411 sites that replaced or probed a failure and dropped its informative cause, and 33 rendered
  backup causes, were repaired, and replacing a failure without keeping it beneath became the
  compiler diagnostic `nervix::replaced_error`.
- No forwarding wrapper, moved scope or relocated acquisition was lint-caused damage, and no rule
  needed a semantic recalibration.

The per-candidate record, the measurements and the raw reports are on
[Typed Ratchet 09](https://app.clickup.com/t/86bc9etee) and
[Typed Ratchet 09A](https://app.clickup.com/t/86bchy23u).
