# The document that `SHOW RELAY $relay MATERIALIZED STATE record … FORMAT JSON` answers with in the
# domain $domain for $rows, each {partition, record}. The rows are those of a relay keyed by
# branch_name whose schema has the fields of the first record, in its order: its strings are STRING
# and its numbers I64.
def column($scope; $name; $type):
    {scope: $scope, name: $name,
     display_name: (if $scope == "partition" then $name else "\($scope).\($name)" end),
     type: $type, optional: false, sensitive: false};
def cell($type; $value): {type: $type, value: $value};
def field_cell: if type == "string" then cell("string"; .) else cell("i64"; .) end;

($rows[0].record // {} | to_entries) as $fields
| {scope: "domain_node", entity: {domain: $domain, kind: "Relay", name: $relay},
   outcome: "table", table: "record",
   columns: ([column("partition"; "partition"; "U32"), column("branch"; "branch_name"; "String")]
             + [$fields[] | column("state"; .key; if .value | type == "string" then "String" else "I64" end)]
             + [column("state"; "ingested_at_low_watermark"; "Datetime"),
                column("state"; "ingested_at_high_watermark"; "Datetime")]),
   frames: (if ($rows | length) == 0 then [] else
            [{branch_key: null,
              rows: [$rows[]
                     | [cell("u32"; .partition), cell("string"; .record.branch_name)]
                       + [.record[$fields[].key] | field_cell]
                       + [cell("datetime"; 1), cell("datetime"; 1)]]}] end),
   rows: ($rows | length), continuation: null}
