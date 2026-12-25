# The moved-rows verdict from the record of the drain ($drain), which says whether DRAIN NODE moved
# every partition it had to; from what the run waited for ($waits); and from the strict delivery verdict of
# the output ($delivery) and the orders it holds ($delivered). A customer whose row was lost on the way
# has no first order any more, so the second one leaves with the relay's default.
(($delivered | map(select(.content == "forgotten") | .branch_name)) | unique) as $forgotten
| [
    if ($forgotten | length) > 0 then
        {name: "forgotten-rows", count: ($forgotten | length), branches: $forgotten[:20]}
    else empty end,
    ($drain[] | select(.answer == "failed")
     | {name: "drains-refused", count: (.stayed | length), partitions: .stayed}),
    ($waits[] | select(.reached | not)
     | {name: (if .step == "change-ended" then "change-not-ended" else "records-stalled" end)}),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "moved-rows", verdict_file: "moved-rows/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
