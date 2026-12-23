# What the accepted rows ($rows) and lookups ($lookups) of the full-staging scenario call for, one
# record a line: with $ledger rows, the newest accepted row of every branch, which the relay must hold
# at the end, and with $ledger answers, every accepted lookup with the event id of the newest row its
# branch had when the lookup was sent.
if $ledger == "rows" then
    $rows | group_by(.branch_name)[] | max_by(.sequence)
else
    $lookups[]
    | . as $lookup
    | .content = ([$rows[]
        | select(.branch_name == $lookup.branch_name and .sequence <= $lookup.sequence)]
        | max_by(.sequence).event_id)
end
