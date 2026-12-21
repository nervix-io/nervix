# Current public StateInspection flat-table JSON for the two profile fixtures.
def col($scope; $name; $ty):
    {scope: $scope, name: $name,
     display_name: (if $scope == "partition" then "partition"
                    elif $scope == "branch" then "branch.\($name)"
                    else "state.\($name)" end),
     type: $ty, optional: false, sensitive: false};
def cell($type; $value): {type: $type, value: $value};
def profile_row($partition; $branch):
    [cell("u32"; $partition), cell("string"; $branch), cell("string"; $branch), cell("i64"; 1)]
    + (if $lifetime then [cell("string"; "\($branch)-v1"), cell("datetime"; 1794183779000000001)] else [] end)
    + [cell("datetime"; 1794183779000000001), cell("datetime"; 1794183779000000002)];
def columns:
    [col("partition"; "partition"; "U32"),
     col("branch"; "branch_name"; "String"),
     col("state"; "branch_name"; "String"),
     col("state"; "profile_version"; "I64")]
    + (if $lifetime then [col("state"; "label"; "String"), col("state"; "updated_at"; "Datetime")] else [] end)
    + [col("state"; "ingested_at_low_watermark"; "Datetime"),
       col("state"; "ingested_at_high_watermark"; "Datetime")];

{scope: "domain_node",
 entity: {domain: "chaos_baseline", kind: "Relay", name: $relay},
 outcome: "table",
 table: "record",
 columns: columns,
 frames: (if ($branches | length) == 0 then [] else
     [{branch_key: null,
       rows: [range(0; $branches | length) as $i
              | profile_row((if $partitions == 1 then 0 else ($i * 2) % $partitions end); $branches[$i])]}]
     end),
 rows: ($branches | length),
 continuation: null}
