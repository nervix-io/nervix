# Correlator state qualification ledger

This ledger is the acceptance record for
[State Replication 04](https://app.clickup.com/t/1k5v1m77hfz) under the
[state replication epic](https://app.clickup.com/t/1k5v1m77hft). It names the executable evidence
for every guarantee [Held Records And
Recovery](../docs/src/processors.md#held-records-and-recovery) states about the records a
correlator holds, and the limits of that evidence. State Replication 04 retains the qualification
results: the tested revisions, the commands, the counts, the packaged image digests and the
artifacts of the chaos runs.

Run the public selection with:

```console
just test-correlator-recovery
just test-scenarios --input tests/features/runtime/processor_state_inspection.feature
just test-scenarios --input tests/features/cluster/unreplicated_state_failover.feature
just test-lib runtime::correlator_state
just test-bolero runtime-correlator-snapshots
just test-shuttle correlator_state
just test-shuttle branch_confirmation
just test-turmoil-simulation transport::materialized::correlator_branch_state_transfers_reconnect_to_the_replacement_owner
just test-turmoil-nodes whole_nodes_keep_the_records_a_correlator_holds_across_a_partition_and_failover
just chaos run correlator-takeover --image <image>
just bench-processor-branches processor_branches/correlator
```

`just test-correlator-recovery` runs `tests/features/cluster/correlator_copy_recovery.feature` and
`tests/features/cluster/correlator_restart.feature`.

## Guarantees and evidence

The scenarios run on one node and on three nodes unless their subject is a topology, such as an
owner loss or the crash of a single server. They interleave the records of two branches, so they
also prove branch isolation. Their orders come from a `MODE NO ACK` source, which never sends a
record again, except where the subject is a record that its source does send again.

| Guarantee | Executable evidence |
| --- | --- |
| After the loss of a server whose correlator has a replica, every record of the newest copy continues on the server that takes over. A later partner still pairs with it, `MATCH EARLIEST` and `MATCH LATEST` choose the partner they would have chosen, and a record without a partner gets its `ON CORRELATION TIMEOUT` action. | `correlator_copy_recovery.feature`: "A promoted replica pairs every held order as MATCH <match_policy> chooses and times out the unpaid ones"; the Turmoil scenario `whole_nodes_keep_the_records_a_correlator_holds_across_a_partition_and_failover`, whose replica misses a save behind a partition first; the packaged `correlator-takeover` chaos scenario, whose verdict counts every pair and every reminder and allows a second match only for a record that its source sent again; the owner test `a_restored_branch_pairs_and_times_out_its_records_as_the_running_one_would`. |
| A pair's output reads the materialized values its record read on arrival, after a failover as without one. | `correlator_copy_recovery.feature`: "A held payment keeps the discount it read when it arrived, after the loss of its server as before it". |
| A single server that crashes and starts again continues from the copy on its own disk. | `correlator_restart.feature`: "A server that crashed pairs every saved order as MATCH <match_policy> chooses and times out the unpaid ones", which kills a real server process with SIGKILL. |
| A copy holds each waiting record completely: its row, its place in the arrival order, its arrival time, its key and the values it observed, with every null, type and bit. A copy that is damaged, or that belongs to another branch, lifetime or definition, is refused whole and changes nothing. | The Bolero targets `runtime-correlator-snapshots` and `runtime-correlator-snapshots-malformed`; the owner tests `a_copy_that_is_not_the_branchs_own_is_refused_whole` and `a_record_of_another_shape_fails_the_save`; the registry tests `a_correlators_state_fingerprint_binds_what_gives_its_waiting_records_their_meaning` and `a_redefined_correlator_swaps_the_entity_despite_its_fingerprint`; the redefinition examples of the planned-change outline in `correlator_restart.feature`, whose correlator starts to wait for records of another schema. |
| A branch whose records exceed one snapshot section is saved, restored and stored again in pieces. A record whose row, key or observed values alone exceed a section fails the save by name and leaves the older copy. | The owner tests `a_branch_beyond_one_section_is_saved_in_pieces_and_stored_again_as_it_is`, `a_small_branch_is_saved_as_one_value` and `a_record_beyond_one_section_is_refused_by_the_part_that_is_too_large`; the round-trip target, which draws the section bound. |
| A copy never splits an event: it holds the records as they were between two events of the branch, however its saves and requests interleave with arrivals and pairs. A branch saves again only once its records changed, and a branch whose last record left says so. | The Shuttle check `shuttle_saved_copies_hold_whole_events_and_an_orderly_end_leaves_no_record`; the owner tests `a_restored_branch_publishes_again_only_once_its_records_change` and `a_branch_that_holds_no_record_publishes_that_once`. |
| A planned ending gives the records back to their source and empties the copy, so no record both comes back and is sent again. A partition count change waits for the records instead. | `correlator_restart.feature`: "An order that a planned change gives back to its source waits once more, and only once, after <operation> on <cluster_size> nodes" and "An order that was reported before its branch moved to another partition is reported only once on <cluster_size> nodes"; `graceful_stop.feature`: "A STOP does not wait for records a correlator holds; it lists them as cut on <cluster_size> nodes"; the same Shuttle check; the owner tests `a_branch_takes_its_copy_back_as_it_ends_and_saves_it_again_when_it_keeps_running`, `a_unit_that_stopped_in_order_leaves_no_order_for_the_next_one` and `a_frozen_correlator_branch_publishes_a_waiting_order_only_once_it_thaws`. |
| After an enforced stop, a `START` continues from the last copy. | `correlator_restart.feature`: "An enforced STOP leaves the orders of the last copy, which continue after START on <cluster_size> nodes"; the owner test `only_an_enforced_stop_leaves_the_orders_of_the_last_copy`, whose branch also ends by itself as the domain's clock stops. |
| After a start at an earlier time, a restored record waits for its partner no longer than a record that arrives at the start. | The owner test `records_of_a_later_time_wait_no_longer_than_new_ones_after_a_start_at_an_earlier_one`. |
| The records of a branch that ended never return. A branch that continues from a copy delivers nothing until its partition's list names it, and every branch the list names is released. | `correlator_copy_recovery.feature`: "An order of an evicted branch never returns with the copy the promoted replica continues from"; `correlator_restart.feature`: "An order of an evicted branch never returns when its server crashes and starts again"; the Shuttle checks `shuttle_a_restored_branch_never_misses_the_confirmation_it_waits_for`, `shuttle_input_and_a_confirmation_may_reach_a_restored_branch_in_any_order` and `shuttle_a_restored_branch_its_unit_ends_releases_nothing`; the owner tests `overdue_orders_leave_a_unit_that_takes_over_only_once_a_list_names_their_branch`, `a_branch_continues_only_from_a_copy_of_its_own_lifetime` and `an_ending_branch_leaves_the_copy_of_a_later_lifetime_alone`. |
| A replica that misses a copy behind a broken link receives it once the link is back, and a copy interrupted half way is fetched again whole. | The two Turmoil scenarios above. |
| A restored branch counts the same memory as the branch that was lost, and recording a change costs the record path one mark. | The owner test `a_restored_branch_counts_its_memory_as_the_running_one_did`; the `processor_branches/correlator` and `processor_branches/correlator_one_key` benchmarks, which also report the held bytes. |
| `DESCRIBE CORRELATOR` reports the state as persistent and replicated, `SHOW CORRELATOR ... STATE` reads the records a promoted replica continues with, and a failover names no state without a replica for a correlator. | `processor_state_inspection.feature`; the held-row steps of both recovery features; `unreplicated_state_failover.feature`; the Turmoil scenario `whole_nodes_name_the_state_no_replica_keeps_when_its_owner_is_lost`. |

## Limits

The evidence above proves these limits as the contract states them, not stronger guarantees:

- A record that arrived after the newest surviving copy is lost, unless its source sends it again.
- A record that the copy holds and its source also sends again waits twice and can match twice.
- A pair that formed after the copy can form again when its other record is sent again, and a
  timeout action that ran after the copy runs again.
- An owner lost without a replica takes its records with it, with the resets reported.
- A backup leaves the records out. A pausing backup waits until none is held.

## What the methods do not establish

- Loom: no model is added. One branch task owns the records, and a saved copy leaves it through
  the publication the other kinds use, so the state adds no memory-ordering claim of its own.
- Fuzzing: both properties are registered fuzz targets. Their bounded random cases and seed files
  run as ordinary tests; no sanitizer campaign ran for this change.
- Deloxide: no diagnostic campaign ran for this change. The one blocking primitive it adds is the
  one-time cell in a key that holds the key's memory charge.
- The benchmark is descriptive. It compares cases and revisions on one shared host, not across
  hosts.
