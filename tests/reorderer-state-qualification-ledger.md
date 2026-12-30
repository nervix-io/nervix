# Reorderer state qualification ledger

This ledger is the acceptance record for the copies Nervix keeps of the rows a reorderer holds,
added by [State Replication 03](https://app.clickup.com/t/1k5v1m77hfx) under the [state replication
epic](https://app.clickup.com/t/1k5v1m77hft). It names the executable evidence for every guarantee
[Held Rows When A Node Is Lost](../docs/src/processors.md#held-rows-when-a-node-is-lost) gives, and
what that evidence does not establish. The task retains the results: the tested revisions, the
commands, the selection and completion counts, the packaged image digests, the chaos evidence and
the benchmark measurements.

Run the public selection with:

```console
just test-scenarios --input tests/features/cluster/reorderer_rows_recovery.feature
just test-scenarios --input tests/features/cluster/unreplicated_state_failover.feature
just test-scenarios --input tests/features/runtime/graceful_stop.feature
just test-scenarios --input tests/features/runtime/processor_state_inspection.feature
just test-shuttle held_copy
just test-turmoil-simulation transport::materialized::rows_a_reorderer_holds_survive_partition_and_owner_replacement
just test-bolero runtime-reorderer-snapshots
just bench-processor-branches
just chaos run held-rows --image IMAGE
```

## Guarantees and evidence

The public scenarios interleave the rows of two branches, so they also prove that a branch never
continues with another branch's rows.

| Guarantee | Executable evidence |
| --- | --- |
| After its owner is lost, a promoted replica holds every row of the last copy, and each branch releases them once, in key order, each by its own deadline. The source of a restored row is not needed: a `MODE NO ACK` source loses nothing that was copied. | `reorderer_rows_recovery.feature`: "A promoted replica releases in each branch's order every row its lost owner held"; `unreplicated_state_failover.feature`, whose reorderer reports no reset while the correlator beside it names `correlator_records`; the packaged [`held-rows` chaos scenario](../docs/src/cluster-chaos.md#held-rows), which failed on the image of the base revision, and the [state inspection chaos scenario](../docs/src/cluster-chaos.md#state-inspection-during-failover), whose failover read must show every row of the milestone. |
| A node that crashes and comes back continues from the last copy on its own disk, with and without replicas. | `reorderer_rows_recovery.feature`: "A crash of every node leaves each reorderer the rows it had saved, which leave in order by their own deadline", on one node and on three. |
| A row of the copy that its source also sends again leaves twice, in order, and no other row does. | `reorderer_rows_recovery.feature`: "After its owner is lost, a reorderer passes on twice, in order, the rows an acknowledged source sends again"; the `held-rows` chaos verdict, which counts every duplicate and admits one only for a row Kafka sent again. |
| A restored row starts an acknowledgement root of its own, so a pause, a stop and a backup treat it like any other held row. | The owner test `a_restored_row_is_in_motion_until_every_route_released_it` in `src/runtime/reorderer/held_copy_tests.rs`. |
| Planned operations stay as they are: a graceful stop, a relocation, a repartition or an alteration cuts the held rows, their sources send them again, and none is both refused and restored. An abandoned move loses nothing. | `reorderer_rows_recovery.feature`: "A planned STOP and START or RELOCATE cuts the held rows, their source sends them again, and each leaves once"; `graceful_stop.feature`: "A STOP does not wait for rows a reorderer holds; it lists them as cut and the source sends them again after START", on one and three nodes, with and without a replica; the owner tests `a_branch_that_ends_leaves_no_row_behind` and `a_planned_move_carries_no_row_and_an_abandoned_one_loses_none`, `a_reorderer_hands_over_no_row_once_its_batch_finished` in `src/runtime/processor_branch_task_tests.rs`, and those of `src/runtime/state_replication/held_rows_handoff_tests.rs`; the Shuttle check `shuttle_no_copy_holds_a_row_a_graceful_end_refused`. |
| An abandoned move takes no row out of a copy that a `SYNC` saved after it, however long the unit's branches still hand over to it. | The owner tests `a_checkpoint_that_outlasts_its_move_has_no_branch_hand_over` in `src/runtime/processor_unit_steps_loop_tests.rs`, `a_sync_waits_for_branches_that_still_hand_over_to_a_move_that_was_given_up` in `src/runtime/unit_sync/owner_tests.rs` and `a_branch_asked_right_after_its_move_was_given_up_publishes_its_rows` in `src/runtime/reorderer/held_copy_tests.rs`; the Shuttle check `shuttle_a_sync_saves_the_rows_a_unit_keeps_from_a_move_that_is_given_up`. |
| An enforced stop leaves the last copy, whose rows continue after `START`, whichever ends a branch first, the teardown or the stopped clock, and also on a node that learns of the stop only after its report was committed. | `reorderer_rows_recovery.feature`: "An enforced STOP leaves the rows of the last copy, which continue after START", on one node and on three; the owner test `only_an_enforced_stop_leaves_the_rows_of_the_last_copy`. |
| A domain that starts again at an earlier time releases the restored rows, and those that arrive behind them, no later than the reorderer's bounds counted from the start. | The owner test `rows_of_a_later_time_hold_nothing_back_after_a_start_at_an_earlier_one`. |
| The rows of an evicted branch never return, whichever of the copy and the list of branches is the older one, and a later lifetime of the key never sees an earlier one's rows. | `reorderer_rows_recovery.feature`: "A promoted replica ends a branch its list of branches lacks and never releases the rows its copy holds" and "A promoted replica never releases the rows of a branch evicted after its last copy"; the owner tests `a_restored_branch_of_a_key_holds_its_rows_until_its_partition_lists_it`, `a_listed_branch_releases_its_rows_to_the_end_of_their_key_at_once`, `only_a_restored_branch_with_rows_waits_and_input_ends_the_wait` and `rows_belong_to_one_lifetime_of_their_key`; the Kani proofs `branch-lifetime-own`, `branch-lifetime-order` and `branch-lifetime-creation` over the lifetime decisions the state shares with the other kinds. |
| A copy shows what every route held at the end of one event, never part of one, and the last event is always copied. | The Shuttle check `shuttle_a_stored_copy_of_held_rows_shows_the_end_of_one_event`; the owner tests `a_branch_publishes_what_it_holds_and_then_once_that_it_holds_nothing` and `the_next_branch_of_a_key_continues_every_route_with_the_rows_it_held`. |
| The stored form returns every row, key, watermark, arrival, received time and route deadline unchanged, for every type an order key can have, and refuses anything else with a typed error. | The Bolero targets `runtime-reorderer-snapshots` and `runtime-reorderer-snapshots-malformed`; the owner test `a_copy_of_another_order_key_is_refused` in `src/runtime/reorderer_state/tests.rs`. |
| A branch can hold more rows than one snapshot section or one memory class and is still saved and copied. | The owner tests `rows_beyond_one_section_are_saved_in_pieces_however_they_arrived`, `a_batch_larger_than_a_section_divides_into_parts_of_its_rows` and `a_branch_larger_than_its_nodes_bulk_memory_is_saved`. |
| A node stores a copy before it offers it to another node, and a replica cut off from the owner receives the newest copy once the link returns, also from a replacement owner. | The owner tests `the_newest_generation_is_saved_once_before_another_node_reads_it` and `a_replica_is_answered_with_the_newest_rows_once_they_are_saved`; the Turmoil scenario `transport::materialized::rows_a_reorderer_holds_survive_partition_and_owner_replacement`. |
| Another order key or input schema never opens the rows. | `another_ordering_changes_its_reorderers_state_fingerprint` in `src/registry/graph.rs` and the owner test `a_copy_of_another_layout_fails_its_branch`. |
| Reading the state is unchanged, and `DESCRIBE` names the state as persistent and replicated. | `processor_state_inspection.feature`; the owner test `only_a_reorderer_describes_what_it_holds_as_persisted_and_replicated` in `src/application/describe_output.rs`. |
| A backup leaves the rows out and answers at once. | The owner tests `a_backup_archives_every_replicated_state_but_branch_metrics_and_held_rows` in `crates/models/src/node_state_tests.rs` and `a_reorderer_answers_inspections_and_a_backup_while_its_batch_waits_for_a_permit`. |
| The record path gains only the mark that the branch changed. | `just bench-processor-branches`, compared with the base revision on one host. |

## Limits

The evidence proves these limits as the contract states them, not stronger guarantees:

- Rows a branch took in after its newest surviving copy are lost with their owner unless their
  source sends them again.
- A row its route released after the copy was taken leaves again.
- An owner lost without a replica takes the rows with it, unless it comes back before another node
  has taken over.
- Planned operations and backups carry no held row until [Graceful Lifecycle
  05](https://app.clickup.com/t/86bd1jrzn). Until then a move cuts rows a `MODE NO ACK` source does
  not send again, as it did before.
- Opening a copy needs room for all of it at once in the node's state-read memory, as opening a
  window does.

## What the methods do not establish

- Deloxide: the state adds no thread-blocking lock of its own and takes those of the state store and
  the branch task that the other branch states take. The scenarios tagged
  `@reorderer_rows_persistence` reach them with a reorderer's rows, as workloads of the four lanes
  in `tests/deloxide-inventory.toml`. The lanes establish only the coverage those records declare.
- Fuzzing: the bounded random cases and the corpus replay ran; no sanitizer campaign did.
- Loom: no model is added. The state makes no memory-ordering claim beyond the publication primitive
  and the dirty mark it shares with the other kinds.
- Kani: no proof is added. The decisions about lifetimes are the ones the existing proofs cover, and
  the state makes no new decision at a numeric boundary.
