# WASM state qualification ledger

This ledger is the acceptance record of the state a WASM processor's guest keeps. It names the
executable evidence for every guarantee [WASM State And
Recovery](../docs/src/wasm-state.md#guarantees-and-limits) advertises, what each failure leaves of a
branch's state, and the limits of the contract. [State Replication
05](https://app.clickup.com/t/1k5v1m77hg0) set the contract: a guest's newest save lives in its
owner's memory, and the disk and the replicas copy it afterwards. That task retains the
qualification results: the tested revisions, the commands, the packaged image digests, the chaos
runs and the benchmark measurements. [WASM State 11](https://app.clickup.com/t/86bc22g2q) retains
the earlier results on resets, recovery and rebinding.

Run the public selection with:

```console
just test-scenarios --input tests/features/runtime/wasm_state_qualification.feature
just test-scenarios --input tests/features/runtime/wasm_checkpoint_durability.feature
just test-scenarios --input tests/features/runtime/branch_replica_catch_up.feature
just test-scenarios --input tests/features/runtime/large_wasm_state_replication.feature
just test-scenarios --input tests/features/runtime/wasm_state_reset.feature
just test-scenarios --input tests/features/runtime/wasm_state_changes.feature
just test-scenarios --input tests/features/runtime/wasm_state_recovery.feature
just test-scenarios --input tests/features/runtime/wasm_processor.feature
just test-scenarios --input tests/features/cluster/backup_guest_saves.feature
just test-scenarios --input tests/features/cluster/process_crash_recovery.feature
just test-shuttle wasm_checkpoint
just test-shuttle wasm_state
just test-shuttle state_change
just test-shuttle published_generation
just test-shuttle _a_reset
just test-turmoil-nodes whole_nodes_count_on_through_a_partition_of_a_guests_replica
just test-turmoil-nodes whole_nodes_change_wasm_guest_state_while_owner_cut_off
just test-bolero wasm
just bench-wasm-state-cluster
just chaos run wasm-replica-loss --image <image>
just chaos run wasm-reset-owner-loss --image <image>
just chaos run wasm-state-delete --image <image>
just chaos run reset-moving-keys --image <image>
```

## What each failure leaves

A disk that holds every write back and a replica that declines every offer are harness-only faults.
The snapshot interval of these scenarios is ten minutes unless the periodic write is their subject,
so a copy that a scenario finds was made for the reason the scenario names.

| What fails | What happens to the inputs | What the branch continues from | Evidence |
| --- | --- | --- | --- |
| A replica declines, is cut off or is lost | Each is answered once its callback is saved in memory. None waits, is refused or is repeated | The owner's memory; the replica catches up once it takes copies again | `wasm_checkpoint_durability.feature`: "A replica and a disk that take no copies hold up no answer on <cluster_size> nodes with <replica_count> replicas" and "Losing the only replica holds up and refuses no message of a source that cannot send again"; `branch_replica_catch_up.feature`: "A replica that declines a WASM guest's saves holds up no answer and catches up once it is ready again"; the Turmoil check `whole_nodes_count_on_through_a_partition_of_a_guests_replica`; the chaos scenario `wasm-replica-loss` |
| The owner's disk holds every write back | The same | The owner's memory; the newest save reaches the disk once it takes writes again | "A replica and a disk that take no copies hold up no answer on <cluster_size> nodes with <replica_count> replicas" |
| A callback fails, or the guest cannot save | The inputs of that callback are refused, and a source that can sends them again | The newest save, which holds everything answered before | `wasm_state_qualification.feature`: "A guest that traps continues from the state after its last successful callback on <cluster_size> nodes"; `wasm_processor.feature`: "WASM processor restarts each branch from its last saved guest state after a failed save and a guest error" and "WASM processor reports failed guest callbacks and state snapshots for one branch" |
| The process is killed and the same node goes on | Answered ones are not sent again | The last periodic write | `process_crash_recovery.feature`: "SIGKILL continues each WASM branch from its last periodic write" |
| The owner's database fails a write or a synchronization | Those answered are not sent again. The node stops at once, so those in hand are not answered, and a source that can sends them again | The newest copy: a replica's when one takes over, and otherwise the last periodic write of the same node | `local_database_failure.feature`: "A failed checkpoint sync stops the node and leaves the saved row uncertain" and "A checkpoint write that fails while the node saves its work ends the save at once", for every kind of state; the chaos scenario `database-failure` with `--fault node-volume`, whose graph runs a WASM guest |
| The owner is lost and a replica takes over | Answered ones are not sent again | The last copy the replica holds | `wasm_state_qualification.feature`: "A promoted replica continues each branch from the last copy it holds"; `large_wasm_state_replication.feature`: "A promoted replica continues both large guest saves"; `forced_recovery_schedule.feature`: "A promoted replica retains its guest saves when recovery precedes schedule installation"; `partition_placement.feature`: "Recovering one partition preserves the healthy WASM partition's saved state" |
| The owner was only out of reach, and another node has taken its work over | From the moment it learns of the recovery it saves the guest no more, so it refuses the inputs that are still on their way, and a source that can sends them to the new owner. Their results still go out | The copy the new owner went on from | The owner tests `rows_are_sent_back_while_the_state_they_end_in_is_left_behind`, `a_guest_passes_on_what_it_made_of_a_row_that_goes_back`, `a_guest_that_was_reset_sends_rows_back_too` and `a_swap_that_fails_has_the_parts_here_take_rows_again` |
| The owner is lost right after an unparametrized or every-branch reset became ready (or after a one-branch reset's partition entry reached a replica) | Those of the new lifetime are in it from then on | The new lifetime, which is empty when none of it was copied | `wasm_state_reset.feature`: "A reset whose owner is lost before its first copy starts the new lifetime empty" |
| The owner is lost after saves of the new lifetime were copied | Answered ones are not sent again | The last copy of the new lifetime the replica holds, however many saves of the ended lifetime it holds | `wasm_state_reset.feature`: "A promoted replica continues a reset branch from the saves of its new lifetime"; the chaos scenario `wasm-reset-owner-loss`; the unit tests `a_new_state_is_fetched_although_its_revisions_start_over` and `an_announced_new_state_is_never_acknowledged_with_what_is_held_of_the_ended_one`; the Bolero target `replica-catch-up` |
| A replica's node installs a reset later than the owner's | Input of its scope that a relay had accepted waits until the reset is ready, as in every reset | The new lifetime in the owner's memory; the replica copies its newest save once its node has installed the reset, without a further message of the branch | `wasm_state_reset.feature`: "A replica that installs a reset later than its owner still copies the new lifetime"; the unit tests `a_state_the_schedule_does_not_name_yet_waits_for_the_next_schedule`, `a_replica_task_whose_branch_waits_for_a_schedule_follows_the_schedule` and `a_schedule_installed_while_a_round_runs_starts_the_next_one`; the Shuttle check `shuttle_a_schedule_racing_a_replicas_round_is_never_missed`; the Bolero target `replica-catch-up` |
| A committed reset is not published as ready | Input of its scope is refused once the reset's gate opened, until the reset completes | The published generation, which a retry of the same request completes without starting another one | `wasm_state_reset.feature`: "A committed reset that did not become ready is retried without starting another lifetime"; `wasm_state_qualification.feature`: "A reset committed but not usable when the cluster stops resumes its one lifetime"; the owner test `a_unit_refuses_the_rows_of_a_reset_that_stopped_before_it_was_ready` |

## Guarantees and evidence

The public outlines run on one node and on three nodes unless their subject is a topology, such as a
move or an owner loss. The state scenarios interleave the records of two branches, so they also
prove branch isolation.

| Guarantee | Evidence |
| --- | --- |
| No answer before the save | The four Shuttle checks `shuttle_a_held_input_*`: an input resolves exactly once, succeeds only when both its guest was saved and its deliveries succeeded, and never before its hold is released; the check suite of `runtime_ack.rs` for the terminal transition |
| No message waits for a copy | The scenarios of the first two rows above. The chaos scenario kills the only replica's container under load, with one source that cannot send again and one that can, and its verdict admits no missing record, no duplicate, no refusal, no count that goes back and no pause |
| A failure undoes nothing answered | The scenarios of the third row above; `wasm_processor.feature`: "A guest's global error that no arm of the processor handles is reported outside the ack sidecar", "A guest trap that no arm of the processor handles is reported" and "Malformed WASM processor output reports a runtime error" |
| Planned operations lose nothing | `wasm_state_qualification.feature`: "An orderly restart keeps the guest state that only memory held on <cluster_size> nodes", "A stopped domain starts again with the guest state that only memory held on <cluster_size> nodes", "A stopped cut taken as soon as STOP returns holds the guest saves whose last writes are slow on <cluster_size> nodes" and "A planned move carries the newest guest state that only memory held"; `backup_guest_saves.feature`: "Guest saves above the bulk budget stream, retry and resume on <cluster_size> nodes with <replicas> replicas"; `full_queue_waits.feature`: "A STOP waits for Bulk memory to write a guest's newest save on a <cluster_size> node cluster"; `large_wasm_state_replication.feature`: "Draining a large-state owner prepares its successor through bulk checkpoint streams" |
| Branch isolation | "A guest that traps continues from the state after its last successful callback on <cluster_size> nodes" traps one branch while its sibling counts on; the single-branch and guest-requested resets of `wasm_state_reset.feature` and the per-branch `DELETE` and `UPDATE` statements of `wasm_state_changes.feature` leave siblings counting |
| Operator changes run through the guest between callbacks without refusing or losing input | `wasm_state_changes.feature`: Rust and Go guests apply `DELETE` and `UPDATE … SET …` on 1 and 3 nodes while sibling branches stay untouched, read-only tables refuse before touching any branch, guest refusals and traps restore from the newest save while healthy branches change, and `MODE NO ACK` / `REQUIRED WAIT` inputs are preserved; the Shuttle checks `shuttle_a_wasm_state_change_between_callbacks_and_saves_keeps_every_callback_and_newest_save`, `shuttle_a_trapping_wasm_state_change_restores_the_newest_save_without_refusing_callbacks` and `shuttle_a_wasm_state_change_beside_eviction_and_a_cancelling_transaction_ends_truthfully`; the Turmoil check `whole_nodes_change_wasm_guest_state_while_owner_cut_off`; the Bolero target `wasm-protocol-state-change`; the chaos scenarios `wasm-state-delete` and `reset-moving-keys` |
| One lifetime per request | `wasm_state_reset.feature`: "A committed reset that did not become ready is retried without starting another lifetime"; `wasm_state_qualification.feature`: "A reset committed but not usable when the cluster stops resumes its one lifetime"; the owner test `a_unit_refuses_the_rows_of_a_reset_that_stopped_before_it_was_ready` |
| A reset is ready without a copy | `wasm_state_reset.feature`: "A reset is ready while neither a disk nor a replica takes its first state on <cluster_size> nodes"; the owner test `a_lifetime_a_reset_ended_writes_nothing_more_and_leaves_memory` |
| A reset replaces the guest, not the branch | `wasm_state_reset.feature`: "A branch keeps running after its reset when another branch leaves its partition on <cluster_size> nodes" |
| A reset or state delete covers a branch that is moving to another partition | `wasm_state_reset.feature`: guest-requested and rebind resets cover moving branches; the chaos scenario `reset-moving-keys`, which deletes every branch's guest state table while customers move between 4 and 6 partitions under load, and whose verdict admits no count that was kept, no missing record, no duplicate and no refusal; the owner tests of `src/runtime/processor_claim_reset_tests.rs`, among them `a_claim_that_reports_between_a_resets_preparation_and_its_commit_starts_its_key_afresh`, `a_claim_takes_no_state_over_while_its_node_applies_a_reset`, `a_key_released_before_a_reset_leaves_its_replaced_state_behind`, `a_claim_waits_for_a_reset_that_only_its_holders_node_applied`, `a_holder_gives_no_moved_key_away_between_a_resets_preparation_and_its_commit` and `a_claimed_branch_that_waits_for_memory_gives_way_to_a_reset`; the Shuttle checks of a claim beside a reset below |
| A branch that moves keeps its state, whatever lifetimes its two partitions count | `wasm_state_reset.feature`: "A branch keeps its count since a WASM reset when the partition count grows, shrinks and grows again" and "A branch that began in a partition added after a WASM reset keeps its count when that partition goes away"; the chaos scenario `reset-moving-keys`, which changes the partition count again after each reset; the owner tests `a_moving_key_keeps_its_state_whichever_lifetimes_its_two_units_are_in` and `a_key_released_before_its_holders_recovery_keeps_the_state_the_next_owner_has` |
| What a branch saves after a move is newer than the state it arrived with | `parametrizer_repartition.feature`: "A branch keeps its count when the partition count grows, shrinks and grows again" and "A branch that came back to its first partition keeps its count when the cluster restarts"; the chaos scenario `reset-moving-keys`, whose customers come back to partitions that are older than the ones they leave; the owner tests `a_unit_goes_on_from_what_it_saved_since_it_took_a_key_over_from_a_later_history` and `the_state_of_a_key_that_comes_back_is_newer_than_the_state_it_left`; the Kani proof `taken-over-revision` |
| A reset ends although an owner is behind | `wasm_state_reset.feature`: "A WASM reset ends although its gate opens before the owner's node applies it" |
| Input a relay accepted waits for a reset | `wasm_state_reset.feature`: "A record its relay accepted before a WASM reset runs once in the fresh branch" and "A record that waits for a WASM reset runs once although its node applies the reset's <entry> late"; the chaos scenario `reset-moving-keys`, whose verdict also admits no missing record, no duplicate and no refusal, with one source that can send again and one that cannot; the owner tests `an_aborted_reset_leaves_every_key_its_state_and_its_rows` and `a_sibling_branch_takes_its_rows_in_every_phase_of_a_reset`; the unit tests of `src/runtime/processor_branch_task/reset_backlog_tests.rs` for the order and the bound of what waits, and the Bolero target `wasm-reset-backlog` for any sequence of resets, claims and input |
| No resurrection by transition | `wasm_state_reset.feature`: "A reset survives owner failover and cannot be resurrected by the former owner"; the chaos scenario `wasm-reset-owner-loss`, whose verdict names a count of the ended lifetime as its own symptom; `wasm_processor.feature`: "WASM guest state reset by owner loss is not resurrected when the former owner returns"; the Shuttle check `shuttle_a_reset_never_shows_an_ended_lifetimes_save`; the owner test `a_save_of_a_replaced_generation_is_refused_before_the_guest_is_asked` |
| The recovery budget is spent once | `wasm_state_recovery.feature`: "A rejected snapshot stays intact under the preserve policy", "Opt-in recovery replaces a rejected lifetime once and resumes the branch" and "A failed fresh initialization spends the one recovery attempt for good" |
| A refused rebinding destroys nothing | `wasm_state_reset.feature`: "A rebind rejected by an unusable module keeps the previous binding and its guest lifetimes" and "A rebinding of two usages resets guest lifetimes only when the whole batch activates" |
| A copy is the save, whole | `large_wasm_state_replication.feature`: "<save_mib> MiB saves of interleaved branches reach the disk and <replicas> replicas", with saves beyond the replication message limit; the owner tests of `src/runtime/state_store/shared_snapshot_tests.rs`, which cut a write short; the Bolero targets `wasm-stored-checkpoints`, `wasm-stored-checkpoints-malformed`, `runtime-state-store-checkpoints` and `checkpoint-owner-history-sequences` |
| Eviction deletes guest state | `wasm_state_qualification.feature`: "A key that returns after its eviction starts empty on <cluster_size> nodes"; the Shuttle check `shuttle_an_evicted_branch_ends_its_save_and_returns_empty` |
| One checkpoint is stored for each branch | `wasm_checkpoint_durability.feature`: "Repeated guest checkpoints keep one revision-index entry for each stored checkpoint on <cluster_size> nodes" |
| A `SYNC` covers every callback whose output has left | The owner tests `a_sync_stores_the_save_of_the_callback_it_finds_running` and `a_branch_cut_off_in_a_callback_answers_no_sync`; the Shuttle check `shuttle_a_sync_behind_a_guests_rows_leaves_their_save_on_the_disk`; `domain_sync_crash.feature`, which kills every server right after the statement |
| A branch holds its newest save and at most the one being written | The Shuttle check `shuttle_a_branch_holds_its_newest_save_and_at_most_the_one_being_written`; the owner test `a_node_counts_the_newest_save_and_those_still_read` for the state line of the node's memory |
| Operators read `header` and guest-declared state tables from any node, with guest-declared sensitive columns redacted and per-branch scan failures reported | `wasm_state_inspection.feature` and `wasm_state_description.feature`; the Turmoil check `whole_nodes_read_wasm_guest_state_table_from_remote_owner`; the Shuttle check `runtime::wasm_state::shuttle_tests::shuttle_scratch_state_read_sees_whole_newest_save_beside_live_callbacks_and_saves`; the Bolero targets `wasm-state-tables`, `wasm-host-state-tables`, `wasm-guest-checked-batch-malformed`, `interconnect-state-table-page`, `interconnect-state-table-page-malformed`, `interconnect-wasm-state-inspection`, `interconnect-wasm-state-inspection-malformed`, `client-state-inspection`, `client-replies` and `client-frame-corruption`; client conformance through `crates/client-wire/conformance/server_command_wasm_state_table.nxsm` |
| Guest module interface | The tests `rust_guest_interoperates_with_host_flatbuffer_format` and `go_guest_interoperates_with_host_flatbuffer_format` check the compiled examples' function exports and instantiate both through the host; `wasm_processor.feature`: "Rust and Go WASM processors run in sequence"; `just test-chaos-wasm-fixture` checks the branch counter against its generator and exercises it through the host |

## Deterministic race checks

| Check | Production types | Invariant |
| --- | --- | --- |
| `runtime::wasm_checkpoint::shuttle_tests::shuttle_a_held_input_*` (four) | `WasmCallbackHolds`, `AckSet` | An input resolves exactly once, succeeds only when both its guest was saved and its delivery succeeded, and never before its hold is released |
| `runtime::wasm_state::shuttle_tests::shuttle_guest_saves_reach_the_disk_whole_and_in_order` | `ReplicatedWasmProcessorState`, its snapshot task, the state store | Whatever the order of saves, offers and writes, the stored checkpoint is always one whole save, never older than the one before, and at the end the newest |
| `runtime::wasm_state::shuttle_tests::shuttle_replicas_fetch_the_save_they_were_described_while_the_guest_goes_on` | The same, with the owner's answer to two replicas | A replica fetches exactly the save it was described while the guest goes on saving |
| `runtime::wasm_state::shuttle_tests::shuttle_scratch_state_read_sees_whole_newest_save_beside_live_callbacks_and_saves` | `ReplicatedWasmProcessorState`, `visit_wasm_processor_checkpoints`, its snapshot task | Scratch state-table readers always observe one complete, untorn save matching its revision while live callbacks save concurrently, never move backwards, and never disturb the live branch's newest save |
| `runtime::state_change::shuttle_tests::shuttle_a_wasm_state_change_between_callbacks_and_saves_keeps_every_callback_and_newest_save` | `WasmStateChange`, `apply_wasm_state_change`, `ReplicatedWasmProcessorState`, `ScheduledNodeTask` | A `DELETE` on a live guest runs atomically between callbacks alongside concurrent saves without refusing any input or disturbing sibling branches |
| `runtime::state_change::shuttle_tests::shuttle_a_trapping_wasm_state_change_restores_the_newest_save_without_refusing_callbacks` | `WasmStateChange`, `apply_wasm_state_change`, `WasmLiveInstance` | A trapping guest change reports `GuestTrapped`, restores the next callback from the newest save, and never refuses arriving inputs |
| `runtime::state_change::shuttle_tests::shuttle_a_wasm_state_change_beside_eviction_and_a_cancelling_transaction_ends_truthfully` | `WasmStateChange`, `EntityGate`, `TestBranchPartition` | A guest state change racing a branch eviction or a cancelling transaction never fails for an evicted branch, admits no new branch once draining, and counts every changed branch truthfully |
| `runtime::wasm_state::shuttle_tests::shuttle_a_branch_holds_its_newest_save_and_at_most_the_one_being_written` | `ReplicatedWasmProcessorState` | The saves a branch holds never exceed the newest one and the one being written |
| `runtime::wasm_state::shuttle_tests::shuttle_an_evicted_branch_ends_its_save_and_returns_empty` | The same, with the branch's eviction and return | An evicted branch ends its save in memory, withdraws its route and stored checkpoint, and leaves a returning key starting empty |
| `runtime::wasm_state::shuttle_tests::shuttle_a_reset_never_shows_an_ended_lifetimes_save` | The same, with a reset's commit | Once a reset is committed, no reader and no copy sees a save of the lifetime it ended as the current one, and no write of that lifetime lands behind the removal of its checkpoint |
| `runtime::wasm_state::shuttle_tests::shuttle_a_sync_behind_a_guests_rows_leaves_their_save_on_the_disk` | The same, with the saves a `SYNC` asks for | A sync that asks once a callback's output has left is told that the branch is saved only when the disk holds that callback's save |
| `runtime::wasm_state::shuttle_tests::shuttle_an_ownership_move_takes_the_last_save_beside_the_snapshot_task` | The same, with the capture of an ownership move | The copy an ownership move describes is the newest save, although the snapshot task offers and writes at the same time |
| `runtime::processor_partition_moves::shuttle_tests::shuttle_a_claimed_branchs_build_gives_way_to_a_reset_and_is_asked_for_again` | `ProcessorPartitionMoves` and the builds of its claims | A reset that covers a claimed key can begin and end at any moment of the build of the key's branch: the claim is never lost, and the input that waits for it runs once |
| `runtime::processor_partition_moves::shuttle_tests::shuttle_a_release_refused_during_a_reset_is_answered_once_the_reset_let_go` | The same in the unit that holds the key, with its published holdings | A claimant refused while a reset replaces the key's guest always hears of the reset's end, and its next request is answered |
| `runtime::partition_claims::shuttle_tests::shuttle_a_claim_step_waits_for_its_own_node_to_apply_a_reset` | `Runtime::until_partition_step`, `Runtime::check_released_lifetime`, the published state assignments and the installed revision | A claim that meets state of a newer lifetime than its node knows goes on once the node has applied that lifetime, whenever that happens, and the state goes on in the lifetime the reset began |
| `runtime::partition_claims::shuttle_tests::shuttle_state_from_before_a_reset_never_goes_on_in_the_lifetime_the_reset_begins` | `Runtime::check_released_lifetime`, the published state assignments and the installed revision | Whenever the claimant's node applies a reset, state from before it goes on in the lifetime the reset ends, or not at all |
| `runtime::published_generation::shuttle_tests::shuttle_a_generation_published_ahead_of_its_offer_is_always_offered` | `PublishedGenerations` | A save made while an offer is under way is covered by that offer or by the next one |
| `runtime::published_generation::shuttle_tests::shuttle_an_offer_beside_another_covers_what_was_published_before_it` | `PublishedGenerations` | Of two offers made at once, each returns only when everything published before it is offered |

`just test-shuttle` runs each check over random, PCT and, where the check bounds its schedules,
depth-first schedules, and again under the nondeterminism detector. A failing schedule is written
under `target/shuttle-failures/<package>/<test>` and replays with
`just test-shuttle-replay <schedule>`. The checks of `state_store_shuttle_tests.rs` cover the state
assignment's own fence, and those of the `DurabilityBarrier` the synchronized writes of a replica's
installation and of a move, which a guest's own saves do not use.

## Limits

The evidence above proves these limits as the contract states them, not stronger guarantees:

- A crash or a lost owner takes the changes made since the copy a branch continues from. Their
  inputs were answered and are not sent again. A copy that could not be made for a longer time is
  that much older.
- Without replicas, only the owner's storage holds a branch's checkpoints: losing that node starts
  the branch over.
- A node whose database fails a write or a synchronization stops at once, as for every kind of
  state. Its branches go on from their newest copy.
- If a single-branch reset's owner and partition owner are lost after `READY` and before the
  partition's replicas hold the updated branch entry, the promoted replica still lists the branch's
  earlier generation and can continue from its last save of that generation.
- Redelivery after a crash is at least once and can be more than once while a source redelivers with
  no owner accepting; a guest applies a redelivered input again unless it recognizes it.
- A whole-cluster restart keeps ownership only for owners that answer the new leader's health
  probes within the node-unavailability timeout, ten seconds by default.

## What the methods do not establish

- Loom: no model is added. A save is published as every other snapshotted state is, by one atomic
  exchange of a shared reference and one notification, and guest state makes no memory-ordering
  claim of its own.
- Turmoil: the simulated nodes run the real engine and the real store, but a simulated crash is no
  evidence of what a disk keeps. `process_crash_recovery.feature` kills a real process for that.
- The benchmark is descriptive. It compares cases of one run on one host, not hosts.
