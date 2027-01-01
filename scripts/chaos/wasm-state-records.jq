# Reads what `SHOW WASM PROCESSOR ... STATE header FORMAT JSON` printed in a domain whose branches are
# keyed by branch_name, and prints one object for each branch with the columns the scenarios judge.
# Prints null for a table that left branches unread. Anything but one whole header table with these
# columns ends the program: a column that is not there must never read as a save that is missing.
["partition", "branch_name", "published_revision", "persisted_revision", "confirmed_replicas",
 "replica_count", "latest_save_failed"] as $needed
| if length == 1 then .[0] else error("the answer is not one document") end
| if .outcome == "table" and .table == "header" then . else error("the answer is not the header table") end
| (.columns | map(.name)) as $columns
| ($needed - $columns) as $absent
| if $absent == [] then . else error("the header table has no column \($absent | join(", "))") end
| [.frames[].rows[] | . as $row
   | [$needed[] | {key: ., value: $row[. as $name | $columns | index($name)].value}] | from_entries] as $saves
| if ($saves | length) == .rows then . else error("the header table does not hold the rows it counts") end
| if .continuation == null then $saves else null end
