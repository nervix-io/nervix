# Normalizes one public state-inspection answer into the observation that
# verify-inspection-evidence.sh judges. $document holds the first JSON document of the packaged
# CLI's stdout, or nothing when that transcript held none. A state table and a typed refusal are both
# observations of the product; only a transcript without the typed envelope is unreadable.
def cell_value:
    if type != "object" then .
    elif .type == "null" then null
    elif .type == "redacted" then "<redacted>"
    elif has("value") then .value
    else . end;
def table_rows:
    .table as $table
    | .columns as $cols
    | ([range(0; $cols | length) | select($cols[.].scope == "partition")] | first // null) as $part_idx
    | ([range(0; $cols | length) | select($cols[.].scope == "branch")] | first // null) as $branch_idx
    | [range(0; $cols | length) | select($cols[.].scope == "state")] as $state_idxs
    | .frames[] as $frame
    | $frame.rows[] as $row
    | {unit: (if $part_idx == null then "single" else "partition-\($row[$part_idx] | cell_value)" end),
       section: $table,
       branch: (if $branch_idx == null then null else ($row[$branch_idx] | cell_value) end),
       fields: ([$state_idxs[] as $index
                 | {key: $cols[$index].name, value: ($row[$index] | cell_value)}] | from_entries)};

($document | first // null) as $answer
| {family: $family, phase: $phase, host: $host, statement: $statement,
   started_ms: ($started | tonumber), finished_ms: ($finished | tonumber),
   cli_status: ($status | tonumber)}
+ if ($answer | type) != "object" then
    {status: "unreadable", error: "the transcript holds no JSON document"}
  elif ($answer | has("outcome") | not) then
    {status: "unreadable",
     error: ((($answer.error.code // "unknown") | tostring) + ": "
             + (($answer.error.message // "no message") | tostring))}
  elif $answer.outcome == "rejected" then
    {status: "rejected", rejection: $answer.rejection, detail: ($answer.detail // null), entity: $answer.entity}
  elif $answer.outcome == "table" then
    {status: "table", rejection: null, entity: $answer.entity, table: $answer.table,
     rows_count: $answer.rows, continuation: $answer.continuation,
     rows: [$answer | table_rows]}
  else
    {status: "unreadable", error: "unknown inspection outcome \($answer.outcome | tojson)"}
  end
