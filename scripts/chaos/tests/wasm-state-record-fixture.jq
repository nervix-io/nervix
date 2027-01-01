# Prints what the packaged CLI prints for `SHOW WASM PROCESSOR ... STATE header FORMAT JSON`, for the
# self-tests of the scenarios that read it. $branches lists the table's rows, each with the columns
# its case is about, and $columns holds the columns of wasm-state-header-columns.json. A Rust test
# compares those with the server's, so a case that names any other column ends the program.
def usual:
    {partition: 0, generation: 1, confirmed_replicas: 0, replica_count: 1, latest_save_failed: false,
     state_bytes: 8};
def cell($branch):
    $branch[.name] as $value
    | if $value != null then {type: (.type | ascii_downcase), value: $value}
      elif .optional then {type: "null"}
      else error("a row of the header table has no \(.name)") end;

$columns[0] as $columns
| ([$branches[] | keys[]] - ($columns | map(.name)) | unique) as $unknown
| if $unknown != [] then error("the header table has no column \($unknown | join(", "))") else . end
| {scope: "domain_node",
   entity: {domain: "chaos_baseline", kind: "WasmProcessor", name: "chaos_counter"},
   outcome: "table",
   table: "header",
   columns: $columns,
   frames: [$branches[] | (usual + .) as $branch
            | {branch_key: null, rows: [[$columns[] | cell($branch)]]}],
   rows: ($branches | length),
   continuation: null}
