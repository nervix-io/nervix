# Reads the answer of `SHOW RELAY $relay MATERIALIZED STATE record … FORMAT JSON` in the domain $domain as
# {answered, rows}: each row with the partition it lies in, its branch, and the fields of its record.
# A refused read is no answer. An answer that leaves rows for another page, or does not hold the rows
# it counts, ends the program: a row it leaves out must not pass for one that is gone.
def table_rows:
    .columns as $columns
    | [.frames[].rows[]
       | . as $cells
       | [range(0; $columns | length)
          | {scope: $columns[.].scope, name: $columns[.].name, value: $cells[.].value}]
       | {partition: (first(.[] | select(.scope == "partition")).value),
          branch_name: (first(.[] | select(.scope == "branch")).value),
          record: (map(select(.scope == "state") | {key: .name, value}) | from_entries)}];

if length != 1 then error("the answer is not one document") else .[0] end
| if .outcome == "rejected" then {answered: false, rejection, rows: []}
  elif .outcome != "table" or .table != "record"
      or .entity != {domain: $domain, kind: "Relay", name: $relay} then
      error("the answer is not the relay's table")
  elif (has("continuation") | not) or .continuation != null then error("the answer leaves rows for another page")
  else
      .rows as $count
      | table_rows
      | if length == $count then {answered: true, rows: .} else error("the answer does not hold the rows it counts") end
  end
