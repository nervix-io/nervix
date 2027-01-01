# A public StateInspection answer, as the packaged CLI prints it with FORMAT JSON, for the
# inspection self-test. $spec names the family and its answer:
#   {family, error?, rejection?, continuation?, rows: [{branch, fields}]}
# The table of a WASM processor comes from wasm-state-record-fixture.jq; this file gives the
# refusals of every family and the tables of the others. The reorderer's table ends with the key each
# row is ordered by, an `ordering_key` column `sequence`, and the correlator's with the key each
# record waits under, a `correlation_key` column `sequence`; each holds the negated `sequence` of the
# row, so a reader that took a column by its name alone would report the key in place of the row's
# own value.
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
def cell:
    if type == "string" then {type: "string", value: .}
    elif type == "boolean" then {type: "bool", value: .}
    elif . == null then {type: "null"}
    else {type: "i64", value: .} end;
def table_col($scope; $name; $ty):
    {scope: $scope, name: $name,
     display_name: (if $scope == "partition" then "partition" else "\($scope).\($name)" end),
     type: $ty, optional: false, sensitive: false};
# The scope of the key the family's rows carry after their state columns, if any.
def key_scope: {reorderer: "ordering_key", correlator: "correlation_key"}[$spec.family];
def table_answer:
    $spec.rows as $rows
    | (if ($rows | length) > 0 then ($rows[0].fields | to_entries) else [{key: "placeholder", value: 0}] end) as $state_fields
    | {outcome: "table",
       table: table_name,
       columns: ([table_col("partition"; "partition"; "U32"), table_col("branch"; "branch_name"; "String")]
                 + [$state_fields[] | table_col("state"; .key; (if (.value | type) == "string" then "String" else "I64" end))]
                 + (if key_scope != null then [table_col(key_scope; "sequence"; "I64")] else [] end)),
       frames: (if ($rows | length) == 0 then [] else
           [{branch_key: null,
             rows: [$rows[] | [{type: "u32", value: 0}, {type: "string", value: .branch}]
                              + [.fields | to_entries[] | .value | cell]
                              + (if key_scope != null then [{type: "i64", value: (0 - .fields.sequence)}] else [] end)]}]
           end),
       rows: ($rows | length),
       continuation: ($spec.continuation // null)};

if $spec.error != null then {error: $spec.error}
else {scope: "domain_node", entity: entity}
+ if $spec.rejection != null then {outcome: "rejected", rejection: $spec.rejection}
  else table_answer
  end
end
