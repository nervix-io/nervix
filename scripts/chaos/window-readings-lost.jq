# The readings a window passed over, from the accepted readings ($accepted) and the results it
# produced ($totals), each naming its readings: a reading no result counted although a result counted
# a later reading of the same branch. The source heard that such a reading was done. A reading after
# the last one counted is left out, since it may still rest in the open window, and so is a record
# whose kind is touch, which gives the window no row.
def positions($rows; key; value): reduce $rows[] as $row ({}; .[$row | key] = ($row | value));
(reduce ($totals[].readings[]) as $id ({}; .[$id] = true)) as $counted
| positions($accepted; .event_id; .) as $by_id
| (reduce ($counted | keys_unsorted[] | $by_id[.] // empty) as $reading ({};
      .[$reading.branch_name] = ([.[$reading.branch_name] // -1, $reading.sequence] | max))) as $last
| [$accepted[]
   | select(.kind != "touch")
   | select($counted[.event_id] | not)
   | select(.sequence < ($last[.branch_name] // -1))
   | .event_id]
