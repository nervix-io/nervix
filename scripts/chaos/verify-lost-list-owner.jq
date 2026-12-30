# The lost-list-owner verdict. A relay keeps the last reading of a branch as its row, so the
# accepted readings ($readings) say which rows there are. It judges the rows the relay showed after
# partition 4 failed over without delta ($told) and once everything had settled ($left), what the
# DELETE answered ($delete), and whether the partition change finished ($change).
def record: {event_id, branch_name, sequence, value};
def named: map({branch: .});
def symptom($name; $branches): if ($branches | length) == 0 then empty else {name: $name, branches: ($branches | named)} end;

($readings | group_by(.branch_name) | map({key: .[0].branch_name, value: (max_by(.sequence) | record)})
 | from_entries) as $expected
| ($told[0].rows | group_by(.branch_name) | map({key: .[0].branch_name, value: map(.record | record)})
   | from_entries) as $shown
| [
    if $told[0].answered then
        symptom("rows-hidden"; ($expected | keys) - ($shown | keys)),
        symptom("rows-changed"; [$shown | to_entries[] | select(.value != [$expected[.key]]) | .key])
    else {name: "read-failed"} end,
    symptom("rows-left"; [$left[0].rows[].branch_name] | unique),
    if $delete[0].finished | not then {name: "delete-failed"}
    elif $delete[0].rows != ($expected | length) then
        {name: "report-differs", deleted: $delete[0].rows, rows: ($expected | length)}
    else empty end,
    if $change[0].finished | not then {name: "change-unfinished"} else empty end
] as $symptoms
| {scenario: "lost-list-owner", verdict_file: "lost-list-owner/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
