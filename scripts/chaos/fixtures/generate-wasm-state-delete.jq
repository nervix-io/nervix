# Generates one burst of records for SOURCE across the two branches target and sibling.
range($first; $first + $count) as $sequence
| (["target", "sibling"] | to_entries[]) as $branch
| "\($run_id)-wasm-delete-\($source)-\($branch.value)-\($sequence)" as $event_id
| {event_id: $event_id, branch_name: $branch.value, sequence: $sequence,
   branch_index: $branch.key, dedup_key: $event_id, content: "wasm-delete-\($source)-\($sequence)"}
