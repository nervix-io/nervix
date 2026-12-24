# The records one burst of the wasm-replica-loss scenario sends from SOURCE: COUNT records for each of
# the branches a and b, in turn, with sequences $first .. $first + $count - 1. The n-th record of a
# branch has sequence n.
range($first; $first + $count) as $sequence
| (["a", "b"] | to_entries[]) as $branch
| "\($run_id)-replica-loss-\($source)-\($branch.value)-\($sequence)" as $event_id
| {event_id: $event_id, branch_name: "\($source)-\($branch.value)", sequence: $sequence,
   branch_index: $branch.key, dedup_key: $event_id, content: "replica-loss-\($source)-\($sequence)"}
