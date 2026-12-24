# A public StateInspection answer, as the packaged CLI prints it with FORMAT JSON, for the
# inspection self-test. $spec names the family, the answer and its units:
#   {family, error?, rejection?, continuation?, units: [{unit, owner, replicas, origin: {node,
#    incarnation, stage}, rows: [{section, branch, fields}], wasm?: {total, failed, checkpoints}}]}
# WASM produces a unit-page (`outcome: "page"`); the six non-WASM state-table families produce a
# flat state table (`outcome: "table"`). The reorderer's table ends with the key each row is ordered
# by, an `ordering_key` column `sequence`, and the correlator's with the key each record waits under,
# a `correlation_key` column `sequence`; each holds the negated `sequence` of the row, so a reader
# that took a column by its name alone would report the key in place of the row's own value.
def entity:
    {relay: {kind: "Relay", name: "chaos_profiles"},
     deduplicator: {kind: "Deduplicator", name: "chaos_dedup"},
     window: {kind: "WindowProcessor", name: "chaos_window"},
     reorderer: {kind: "Reorderer", name: "chaos_reorderer"},
     correlator: {kind: "Correlator", name: "chaos_correlator"},
     wasm: {kind: "WasmProcessor", name: "chaos_counter"},
     inferencer: {kind: "Inferencer", name: "chaos_running"}}[$spec.family]
    | {domain: "chaos_baseline"} + .;
def table_name:
    {relay: "record", deduplicator: "keys", window: "rows",
     reorderer: "pending", correlator: "left", inferencer: "header"}[$spec.family];
def cell: if type == "string" then {type: "string", value: .} else {type: "i64", value: .} end;
def field($name; $value): {name: $name, ty: (if ($value | type) == "string" then "String" else "I64" end),
                           optional: false, sensitive: false};
def table_col($scope; $name; $ty):
    {scope: $scope, name: $name,
     display_name: (if $scope == "partition" then "partition"
                    elif $scope == "branch" then "branch.\($name)"
                    elif $scope == "ordering_key" then "ordering_key.\($name)"
                    elif $scope == "correlation_key" then "correlation_key.\($name)"
                    else "state.\($name)" end),
     type: $ty, optional: false, sensitive: false};
def unit_value: if . == "single" then "Single" else {Partition: (ltrimstr("partition-") | tonumber)} end;
def partition_num: if . == "single" then 0 else (ltrimstr("partition-") | tonumber) end;
def section($name; $rows):
    ($rows[0].fields | to_entries) as $schema
    | {name: $name,
       schema: {fields: [$schema[] | field(.key; .value)],
                parametrization: {parametrizer: "chaos_state_branch", fields: [field("branch_name"; "alpha")]}},
       frames: [$rows | group_by(.branch)[] | {branch_key: [(.[0].branch | cell)],
                rows: [.[] | [.fields | to_entries[] | .value | cell]]}],
       omitted_rows: 0, watermarks: null};
def unit_answer:
    (.rows // []) as $rows
    | {unit: (.unit | unit_value), owner, replicas,
       origin: {node: {node_id: .origin.node, incarnation: .origin.incarnation},
                fingerprint: [range(0; 32) | 7], generation: 3, revision: 17, stage: .origin.stage},
       counts: {branches: ([$rows[].branch] | unique | length), rows: ($rows | length), bytes: (($rows | length) * 64)},
       sections: [$rows | group_by(.section)[] | section(.[0].section; .)]}
    + (if .wasm == null then {} else
         {wasm: {default_generation: 1, reset: null, entries: (.wasm.checkpoints | length),
                 checkpoints: {total: .wasm.total, failed: .wasm.failed},
                 recoveries: {total: 0},
                 branches: [.wasm.checkpoints[] | {branch: [range(0; 32) | 9],
                            checkpoint: {generation: 1, published_revision: ., persisted_revision: .,
                                         replicas: [{node: "node-2", replicated_revision: .}],
                                         latest_save_failed: false}}]}} end);
# The scope of the key the family's rows carry after their state columns, if any.
def key_scope: {reorderer: "ordering_key", correlator: "correlation_key"}[$spec.family];
def table_answer:
    [$spec.units[] as $unit | ($unit.rows // [])[] | . + {partition: ($unit.unit | partition_num)}] as $rows
    | (if ($rows | length) > 0 then ($rows[0].fields | to_entries) else [{key: "placeholder", value: 0}] end) as $state_fields
    | {outcome: "table",
       table: table_name,
       columns: ([table_col("partition"; "partition"; "U32"), table_col("branch"; "branch_name"; "String")]
                 + [$state_fields[] | table_col("state"; .key; (if (.value | type) == "string" then "String" else "I64" end))]
                 + (if key_scope != null then [table_col(key_scope; "sequence"; "I64")] else [] end)),
       frames: (if ($rows | length) == 0 then [] else
           [{branch_key: null,
             rows: [$rows[] | [{type: "u32", value: .partition}, {type: "string", value: .branch}]
                              + [.fields | to_entries[] | .value | cell]
                              + (if key_scope != null then [{type: "i64", value: (0 - .fields.sequence)}] else [] end)]}]
           end),
       rows: ($rows | length),
       continuation: ($spec.continuation // null)};

if $spec.error != null then {error: $spec.error}
else {scope: "domain_node", entity: entity}
+ if $spec.rejection != null then {outcome: "rejected", rejection: $spec.rejection}
  elif $spec.family == "wasm" then
    [$spec.units[] | unit_answer] as $units
    | {outcome: "page",
       counts: {branches: ([$units[].counts.branches] | add // 0), rows: ([$units[].counts.rows] | add // 0),
                bytes: ([$units[].counts.bytes] | add // 0)},
       unit_count: ($units | length), units: $units, continuation: ($spec.continuation // null)}
  else table_answer
  end
end
