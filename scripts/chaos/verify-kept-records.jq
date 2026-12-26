# The kept-records verdict from the strict delivery verdict of the output over the records the broker
# took ($delivery), the records of the output in its order ($delivered), the record of every alteration
# the run made ($alterations), and the pauses that ended while the ingestor's node had no copy of it with
# the records each had kept ($pauses).
#
# The ingestor exists throughout, its pause buffer always has room, and the broker sends a record again
# only until it is acknowledged. So every record arrives exactly once, and the records of a branch
# arrive in the order they were published, those a pause kept before those published after it.
#
# An alteration may be refused because the limit the run gave its pause passed while the domain still
# drained. Nothing changed then.
def listed($name; $sequences):
    if ($sequences | length) > 0
    then {name: $name, count: ($sequences | length), sequences: $sequences[:20]}
    else empty end;
# Where each record arrived first, and its branch, in the order the load published them.
(reduce ($delivered | to_entries[]) as $record ({};
    ($record.value.sequence | tostring) as $sequence
    | if has($sequence) then . else .[$sequence] = {at: $record.key} + $record.value end)) as $arrived
| [$arrived[]] | sort_by(.sequence)
| [group_by(.branch_name)[] | . as $records
   | range(1; length) | select($records[. - 1].at > $records[.].at) | $records[.].sequence] as $overtaking
| [
    ($alterations[] | select(.exit_code != 0 and (.expired | not)) | {name: "alteration-refused", statement: .statement}),
    listed("reordered-records"; $overtaking | sort),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "kept-records", verdict_file: "kept-records/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms,
   pauses: [$pauses[0][] | {statement, host, limit_ms, kept: (.kept | length),
                            missing: ([.kept[] | select($arrived[tostring] == null)] | length),
                            between_copies: ((.between_copies // []) | length),
                            missing_between_copies: ([(.between_copies // [])[]
                                                       | select($arrived[tostring] == null)] | length)}]}
