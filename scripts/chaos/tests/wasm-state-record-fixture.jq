# Stand in for the CLI's `SHOW WASM PROCESSOR ... STATE header FORMAT JSON` output from a
# simplified unit/branch fixture in the chaos self-tests.
if .outcome == "rejected" then .
else
    . as $page
    | [
        ($page.units | to_entries[]
         | .key as $part
         | .value.wasm.branches[]?
         | . as $entry
         | ($entry.checkpoint // null) as $cp
         | [
             {type: "u32", value: $part},
             {type: "string", value: ($entry.branch // "alpha")},
             {type: "u64", value: 1},
             {type: "u64", value: (if $cp == null then 1 else ($cp.generation // 1) end)},
             (if $cp == null or $cp.published_revision == null then {type: "null"} else {type: "u64", value: $cp.published_revision} end),
             (if $cp == null or $cp.persisted_revision == null then {type: "null"} else {type: "u64", value: $cp.persisted_revision} end),
             {type: "string", value: (
                 if $cp == null or (($cp.replicas // []) | length) == 0 then "-"
                 else [$cp.replicas[] | "\(.node):\(if .replicated_revision == null then "none" else (.replicated_revision | tostring) end)"] | join(",")
                 end
             )},
             {type: "bool", value: (if $cp == null then false else ($cp.latest_save_failed // false) end)}
           ])
      ] as $rows
    | {
        scope: "domain_node",
        entity: ($page.entity // {domain: "chaos_baseline", kind: "WasmProcessor", name: "chaos_counter"}),
        outcome: "table",
        table: "header",
        columns: [
            {scope: "partition", name: "partition", display_name: "partition", type: "U32", optional: false, sensitive: false},
            {scope: "branch", name: "branch_name", display_name: "branch.branch_name", type: "String", optional: false, sensitive: false},
            {scope: "state", name: "default_generation", display_name: "state.default_generation", type: "U64", optional: false, sensitive: false},
            {scope: "state", name: "generation", display_name: "state.generation", type: "U64", optional: false, sensitive: false},
            {scope: "state", name: "published_revision", display_name: "state.published_revision", type: "U64", optional: true, sensitive: false},
            {scope: "state", name: "persisted_revision", display_name: "state.persisted_revision", type: "U64", optional: true, sensitive: false},
            {scope: "state", name: "replicated_revisions", display_name: "state.replicated_revisions", type: "String", optional: false, sensitive: false},
            {scope: "state", name: "latest_save_failed", display_name: "state.latest_save_failed", type: "Bool", optional: false, sensitive: false}
        ],
        frames: (if ($rows | length) == 0 then [] else [{branch_key: null, rows: $rows}] end),
        rows: ($rows | length),
        continuation: ($page.continuation // null)
      }
end
