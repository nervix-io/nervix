# Read the current public StateInspection flat-table envelope for the chaos profile schemas. A page
# that omits anything cannot establish either a profile version or the absence of a branch.
def require($condition; $message): if $condition then . else error($message) end;
def count: type == "number" and . >= 0 and floor == .;
def valid_column:
    type == "object"
    and (.scope == "partition" or .scope == "branch" or .scope == "state")
    and (.name | type == "string" and length > 0)
    and (.display_name | type == "string" and length > 0)
    and .optional == false and .sensitive == false;
def expected_display_name:
    if .scope == "partition" then "partition"
    elif .scope == "branch" then "branch.\(.name)"
    else "state.\(.name)" end;
def valid_columns:
    type == "array" and length >= 6
    and all(.[]; valid_column and .display_name == expected_display_name)
    and .[0].scope == "partition" and .[0].name == "partition" and .[0].type == "U32"
    and .[1].scope == "branch" and .[1].name == "branch_name" and .[1].type == "String"
    and all(.[2:][]; .scope == "state"
        and (.type == "String" or .type == "I64" or .type == "Datetime"))
    and ((.[2:] | map(.name) | unique | length) == (.[2:] | length))
    and any(.[2:][]; .name == "branch_name" and .type == "String")
    and any(.[2:][]; .name == "profile_version" and .type == "I64")
    and any(.[2:][]; .name == "ingested_at_low_watermark" and .type == "Datetime")
    and any(.[2:][]; .name == "ingested_at_high_watermark" and .type == "Datetime");
def cell_matches($col):
    type == "object" and has("value")
    and .type == ($col.type | ascii_downcase)
    and (if $col.type == "String" then (.value | type) == "string"
         else (.value | type) == "number" and (.value | floor) == .value end);
def decode_row($cols):
    . as $cells
    | require(type == "array" and length == ($cols | length); "row/column count mismatch")
    | require(all(range(0; $cols | length); . as $i | $cells[$i] | cell_matches($cols[$i]));
        "profile cell does not conform to its schema")
    | {key: {branch_name: $cells[1].value},
       payload: ([range(2; $cols | length) as $i | {key: $cols[$i].name, value: $cells[$i].value}] | from_entries)};

require(length == 1; "expected one inspection document") | .[0]
| require(.entity == {domain: "chaos_baseline", kind: "Relay", name: $relay}; "wrong inspected entity")
| require(.outcome == "table"; "inspection did not return a state table")
| require(.table == "record"; "wrong inspected state table")
| require(has("continuation") and .continuation == null; "inspection page has unread state")
| require((.rows | count) and (.columns | valid_columns) and (.frames | type == "array");
    "invalid profile table columns, row count or frames")
| .columns as $cols
| .rows as $expected_rows
| [.frames[]
   | require(.branch_key == null and (.rows | type == "array"); "invalid flat state-table frame")
   | .rows[] | decode_row($cols)] as $rows
| require(($rows | length) == $expected_rows
    and ($rows | map(.key) | unique | length) == $expected_rows;
    "incomplete table observation")
| $rows
