# The held-rows verdict. $ack and $no_ack are the verify-ledger results of the output records of each
# source against the notifications it accepted: the acknowledged source's allows a repeated
# delivery, because that source sends again what the lost node had not confirmed, and the source
# without acknowledgements' allows none. $observed is the whole output in its order and $unattributed
# the output records no source accepted.
#
# A branch keeps its order when the first deliveries of its notifications, whichever source they came
# from, leave in the order of their sequences. A repeated delivery comes from a notification sent
# again, which may leave with the first one or after it, and is counted apart for each source.
def first_deliveries:
  reduce .[] as $record ({seen: {}, rows: []};
    if .seen[$record.event_id] then .
    else .seen[$record.event_id] = true | .rows += [$record] end)
  | .rows;

([$observed[] | .branch_name] | unique) as $branches
| ([$branches[] as $branch
    | ([$observed[] | select(.branch_name == $branch)] | first_deliveries) as $rows
    | [range(1; $rows | length) as $index
       | select($rows[$index].sequence < $rows[$index - 1].sequence)
       | {after: $rows[$index - 1].sequence, sequence: $rows[$index].sequence}] as $inversions
    | {branch: $branch, delivered: ($rows | length), inversions: ($inversions | length),
       first_inversion: ($inversions[0] // null)}]) as $order
| ({ack: $ack[0], no_ack: $no_ack[0]}) as $ledgers
| def per_source(f): [$ledgers | to_entries[] | {source: .key, count: (.value | f)} | select(.count > 0)];
  per_source(.missing_ids | length) as $missing
| per_source(.incorrect_content | length) as $changed
| ([$order[] | select(.inversions > 0)]) as $unordered
| [
    if ($missing | length) > 0 then {name: "missing-records", sources: $missing} else empty end,
    if $no_ack[0].duplicate_records > 0
    then {name: "duplicate-records", sources: [{source: "no_ack", count: $no_ack[0].duplicate_records}]}
    else empty end,
    if ($changed | length) > 0 then {name: "changed-records", sources: $changed} else empty end,
    if ($unattributed | length) > 0
    then {name: "unexpected-records", count: ($unattributed | length)} else empty end,
    if ($unordered | length) > 0 then {name: "order-broken", branches: $unordered} else empty end
  ] as $symptoms
| {scenario: "held-rows", verdict_file: "held-rows/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms,
   order: $order,
   # What the acknowledged source sent again and the output holds a second time.
   sent_again: {records: ($ack[0].duplicates | length), repeated_deliveries: $ack[0].duplicate_records}}
