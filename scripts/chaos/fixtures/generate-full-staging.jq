# The records the full-staging scenario sends in step $step, in branch order: the rows its materialized
# relay keeps ($kind row), or the lookups its junction answers with them ($kind lookup). A step sends
# its rows before its lookups, and both carry its number as their sequence, so a lookup must be
# answered with the newest row whose sequence is at most its own. The last step sends a row for one
# branch only: every other branch must still have the row of before the restart.
{first: 1, update: 2, after: 3}[$step] as $sequence
| (if $kind == "row" and $step == "after" then 1 else 32 end) as $branches
| range(0; $branches)
| "branch-\(if . < 10 then "0" else "" end)\(.)" as $branch
| {event_id: "\($run_id)-\($kind)-\($branch)-\($sequence)", branch_name: $branch,
   sequence: $sequence, content: $step}
