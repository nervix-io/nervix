# The branches whose row a materialized relay no longer shows, from the one record each branch sent
# ($sent) and the rows the relay shows ($shown), as materialized-rows.jq reads them. The relay keeps the
# last record of a branch as its row, so a row counts only when every field is that record's.
def record: {event_id, branch_name, kind, sequence, value};
[$shown[0].rows[] | {branch: .branch_name, record: (.record | record)}] as $rows
| [$sent[] | {branch: .branch_name, record: record} | select(IN($rows[]) | not) | {branch}]
