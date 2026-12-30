# Parses one flat `SHOW WASM PROCESSOR ... STATE header FORMAT JSON` table page into
# normalized checkpoint rows for the chaos verifiers.
def wasm_cell_value:
    if type != "object" then .
    elif .type == "null" then null
    elif .type == "redacted" then "<redacted>"
    elif has("value") then .value
    else . end;

def wasm_parse_replicas:
    if . == null or . == "" or . == "-" then []
    else split(",") | map(split(":") | {
        node: .[0],
        replicated_revision: (if (.[1] // "none") == "none" then null else (.[1] | tonumber) end)
    }) end;

def wasm_header_rows:
    if (.outcome // null) != "table" or (.table // null) != "header" then []
    else
        .columns as $cols
        | ([range(0; $cols | length) | select($cols[.].scope == "partition")] | first // null) as $part_idx
        | ([range(0; $cols | length) | select($cols[.].scope == "branch")] | first // null) as $branch_idx
        | ([$cols | to_entries[] | select(.value.scope == "state") | {key: .value.name, value: .key}] | from_entries) as $idx
        | [ .frames[]?.rows[]? as $row
            | {
                partition: (if $part_idx == null then null else ($row[$part_idx] | wasm_cell_value) end),
                branch: (if $branch_idx == null then null else ($row[$branch_idx] | wasm_cell_value) end),
                default_generation: ($row[$idx.default_generation] | wasm_cell_value),
                generation: ($row[$idx.generation] | wasm_cell_value),
                published_revision: ($row[$idx.published_revision] | wasm_cell_value),
                persisted_revision: ($row[$idx.persisted_revision] | wasm_cell_value),
                replicas: ($row[$idx.replicated_revisions] | wasm_cell_value | wasm_parse_replicas),
                latest_save_failed: ($row[$idx.latest_save_failed] | wasm_cell_value)
              } ]
    end;

# True when this `header` table page lists the state of BRANCHES branches, with none left unread,
# and the newest save of each is on its owner's disk and on every one of its REPLICAS replicas.
def wasm_saves_copied($branches; $replicas):
    (wasm_header_rows) as $saves
    | .outcome == "table" and .table == "header" and .continuation == null
      and ((.branch_failures // []) | length) == 0
      and ($saves | length) == $branches
      and all($saves[]; .published_revision as $newest
              | $newest != null and (.latest_save_failed | not)
                and .persisted_revision == $newest
                and (.replicas | length) == $replicas
                and all(.replicas[]; .replicated_revision == $newest));
