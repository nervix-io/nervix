# Stand in for the CLI's JSON Lines renderer at the verifier's command boundary.
if .outcome == "rejected" then .
else
    . as $page
    | {type: "read", statement: 0, entity: $page.entity, unit_count: ($page.units | length)},
      ($page.units | to_entries[]
       | . as {$key, value: $unit}
       | {Partition: $key} as $position
       | {type: "unit", unit: ($unit | .unit = $position | .wasm.branches = [])},
         ($unit.wasm.branches[] | {type: "branch", unit: $position, entry: ., continuation: "branch-position"})),
      {type: "complete", counts: $page.counts, continuation: $page.continuation}
end
