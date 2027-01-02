# Architecture And Internals

*Plexus, the Nervix graph definition language.*

This section explains how Nervix is built and how it behaves internally.

Use it for:

- control-plane and data-plane structure
- [coverage reports: producer scopes, source mapping, integrity verdicts, advisory scores and the complexity gate](./coverage-reports.md)
- [build and test parallelism: the sizing owner, its readings and modes, the start gate and memory
  shares, its decision record, test runners' counts, the contract register and its validator, and
  the evidence behind each value](./build-and-test-parallelism.md)
- [execution primitives: backend selection, native and browser capabilities, permissions, and verification boundaries](./execution-primitives.md)
- [data-plane concurrency: publication, ownership, ordering, production-owner models, and diagnostic locks](./data-plane-concurrency.md)
- [execution plans: the committed schedule, typed revisions, local binding, publication, and recovery](./execution-plans.md)
- [typed failure ownership, the report model, fixed outcome boundaries, sensitivity, recovery, enforcement, and public diagnostics](./errors-and-diagnostics.md)
- [typed absence, semantic states, validation boundaries, state identity, and boundary encodings](./typed-states.md)
- [node file reload: the files a node reads at startup and again only on SIGHUP, one round of
  checks and an all-or-nothing apply, outcomes and secret-free logs, overlapping signals and the
  stop, the Kubernetes operator's managed renewal, and the checklist for a new node-local file
  input](./node-file-reload.md)
- [connector and entity kinds through statement heads and Models](./connector-contract.md#connector-and-entity-kinds)
- [connector crate ownership, the shared ingestor and emitter contract, and host execution](./connector-contract.md#ownership-and-dependency-direction)
- [one lifecycle on both sides, host handles, declared host policy, plans converted at the composition root and the shared request intake](./connector-contract.md#one-lifecycle-on-both-sides)
- [emitter batching: compatible membership, exact byte bounds, native containers, retry, lifecycle
  and measured tuning evidence](./emitter-batching.md)
- [HTTP emitter request preparation, delivery, lifecycle, and qualification](./http-emitter-architecture.md)
- [client ingestors and emitters: native batches, application ACKs, credits, forwarding,
  restoration, buffered ALTER and paced workflows](./client-io-architecture.md)
- domain-clock mapping, authority, lifecycle, progress, and execution-time semantics
- cluster interconnect security, traffic isolation, and delivery semantics
- [host name resolution: the node's asynchronous DNS resolver, its configuration, cache and bounds,
  the client-library hooks and every call site, residual driver and browser resolution, deployment
  limits, and the evidence behind them](./name-resolution.md)
- [cryptography: the AWS-LC boundary, the algorithm policy, the register of non-security hashes,
  the inventory of cryptography outside AWS-LC and the count that holds it
  down](./cryptography.md)
- [cluster user management: directory authority, canonical names versus immutable account
  identities, single-decision bootstrap, password profile and admission, atomic local session
  cutoff, redaction boundaries, restore safety, and FIPS claim limits](./cluster-user-management.md)
- [client-to-node communication: the FlatBuffers session protocol, request correlation and
  dispositions, exact recovery, redirect and reconnection, Row subscriptions and
  uploads](./client-session-protocol.md)
- [client host bindings: the shared runtime, threads, cancellation, host lifetimes, failures,
  Arrow exchange, packaging, qualification, and the host suites and guides](./client-host-bindings.md)
- [transaction impact planning, scoped quiescence, inspection, and retained outcomes](./transaction-quiescence.md)
- [state inspection: the `SHOW ... STATE` family, owner-side bounded reads, the typed envelope,
  continuations and their fences, refusals, bounds, sensitivity and the guest's own description of
  its state](./state-inspection.md)
- [visual creation and shared completion: browser drafts and canonical submission, text completion
  and typed choices, the console's request ownership and fencing, recovery, and the evidence behind
  them](./visual-creation.md)
- [entity labels: plain values owned by their entity, typed owners and inspection, the captured
  limit policy, what a label-only change leaves alone, persistence and archives, and the facts a
  future authorization design can use](./entity-labels-architecture.md)
- [consensus durability, replication pacing, log retention, and snapshot recovery](./consensus-storage-and-replication.md)
- [resource versions, pinned bindings, `LATEST` resolution, rebinding, and the HTTPS listener refresh](./resource-versions.md)
- [WASM guest state: checkpoints, generations, resets, rejected-state recovery, and replay](./wasm-state.md)
- [inferencer state: model-carried tensors per branch, their identity, publication and snapshot
  cadence, restore, eviction, handoff, forced recovery, backup, rebinding, and replay](./inferencer-state.md)
- [backup and restore: the archive contract, quiesced cuts and owner capture, transfer and
  retention, durable restore progress, complete-generation publication, staging maintenance, and
  the evidence behind them](./backup-and-restore-architecture.md)
- shutdown phases, drain guarantees, and crash recovery
- [integration-test lifecycle: harness deadlines, node startup, teardown, and the suite watchdog](./integration-test-lifecycle.md)
- [deterministic interconnect simulation: the Turmoil build mode, fault model, seeded replay,
  failure records, scenario matrix, and CI budget](./interconnect-simulation.md)
- [external cluster chaos: the packaged image under real process, pause and network faults, proven
  fault injection, scenarios and verdicts, seeded replay, artifacts, suites and their CI](./cluster-chaos.md)
- [property testing and fuzzing: registered Bolero targets, current-domain corpora, ordinary
  regressions, sanitizer libFuzzer runs and exact failure replay](./property-testing-and-fuzzing.md)
- [Kani proofs: when a decision needs one, proof domains and assumptions, full-width and
  bounded-sequence claims, required witnesses, negative qualification, the pinned verifier and
  its upgrade, CI selection, release records and proof evidence beside coverage](./kani-proofs.md)
- [the expression VM: compilation, columnar execution, kernels and SIMD, function families, window
  aggregates and sketches, and adding a function](./vm-functions.md)
- [SIMD kernels: typed buffer ownership, dispatch and build targets, exact results, caller
  catalog, qualification, and measured evidence](./simd-kernels.md)
- [wire schema binding: each format's wire types, the binding rule and its matrix, `ENCODE` rules,
  arrays, modes, the value models of the schemaful codecs, value fidelity, stored shapes and
  failures](./wire-schema-binding.md)
- runtime semantics that are easier to understand from the implementation side
- relay/state internals

If you are looking for Plexus usage, setup, or feature-level guidance, start in the [Manual](./manual.md).
