# The rows SHOW RELAY staging_rows MATERIALIZED STATE reports, one record a line, from the documents
# its JSON answer holds. An answer that refuses the read, describes another table or leaves rows out
# is an error, so what cannot be read is never taken for rows the relay lost.
def require($condition; $message): if $condition then . else error($message) end;
require(length == 1; "expected one inspection document")
| .[0]
| require(.entity == {domain: "chaos_staging", kind: "Relay", name: "staging_rows"}; "wrong inspected entity")
| require(.outcome == "table" and .table == "record"; "the answer is not the relay's table of rows")
| require(has("continuation") and .continuation == null; "the page leaves rows out")
| .columns as $columns
| .rows as $counted
| [.frames[].rows[]
   | . as $cells
   | require(length == ($columns | length); "a row does not match the columns")
   | [range(0; $columns | length) as $index
      | select($columns[$index].scope == "state")
      | {key: $columns[$index].name, value: $cells[$index].value}]
   | from_entries
   | {event_id, branch_name, sequence, content}] as $rows
| require(($rows | length) == $counted; "the page does not hold the rows it counts")
| $rows[]
