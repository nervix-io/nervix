# One table of a snowflake-appends run, against the records the client could post ($records) and the
# endpoint's answers to those it did ($answers). The table's rows are the input, read with -n.
#
# A record whose post was completed has exactly one row with the record's values. A record whose post
# was refused has none. What a table holds of a post that failed, that ended without an answer or
# whose outcome nobody knows is not judged here, since the answer itself is the symptom. The client
# posts each record once, so a second row of any record is one that Nervix wrote again.
def numbered: map({key: tostring, value: true}) | from_entries;
($answers[0].completed | numbered) as $completed
| ($answers[0].refused | numbered) as $refused
| (reduce $records[] as $record ({}; .[$record.event_id] = $record)) as $posted
# The service answers a decimal as text with every digit of its scale.
| [inputs | .reading |= tonumber] as $rows
| ($rows | map({key: .event_id, value: true}) | from_entries) as $held
| {held: ($rows | length),
   missing: [$records[] | select($completed[.sequence | tostring] and ($held[.event_id] | not)) | .sequence],
   duplicate: [$rows | group_by(.event_id)[] | select(length > 1) | .[0].sequence],
   changed: [$rows[] | . as $row | $posted[.event_id] | select(. != null and . != $row) | .sequence],
   unexpected: [$rows[] | select($posted[.event_id] == null
                                 or $refused[$posted[.event_id].sequence | tostring]) | .sequence]}
