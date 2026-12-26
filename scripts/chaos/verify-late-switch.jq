# The late-switch verdict from the repeated payments the output holds ($repeats), the strict
# delivery verdict of the rest of the output against the accepted first payments ($delivery), the
# HTTP answers of both the first and repeat waves ($answers, $repeat_answers), and the record of
# each partition-count change ($changes). Every repeated payment belongs to a customer whose branch
# was forgotten when one server switched to the new partition count later than the others.
($repeats | map(.branch_name) | unique) as $forgotten
| [
    if ($forgotten | length) > 0 then
        {name: "branches-forgotten", count: ($forgotten | length), branches: $forgotten[:20]}
    else empty end,
    ($changes[] | select(.exit_code != 0) | {name: "statement-refused", round: .round, count: .partitions}),
    ($changes[] | select(.exit_code == 0 and (.ended | not)) | {name: "change-not-ended", round: .round, count: .partitions}),
    if ($answers[0].not_found | length) > 0 then
        {name: "refused-not-found", count: ($answers[0].not_found | length)}
    else empty end,
    if ($answers[0].unavailable | length) > 0 then
        {name: "refused-unavailable", count: ($answers[0].unavailable | length)}
    else empty end,
    if ($answers[0].unanswered | length) > 0 then
        {name: "unanswered-posts", count: ($answers[0].unanswered | length)}
    else empty end,
    if ($answers[0].unexpected | length) > 0 then
        {name: "unexpected-answers", count: ($answers[0].unexpected | length),
         statuses: ([$answers[0].unexpected[].status] | unique)}
    else empty end,
    if ($repeat_answers[0].not_found | length) > 0 then
        {name: "refused-not-found", phase: "repeat", count: ($repeat_answers[0].not_found | length)}
    else empty end,
    if ($repeat_answers[0].unavailable | length) > 0 then
        {name: "refused-unavailable", phase: "repeat", count: ($repeat_answers[0].unavailable | length)}
    else empty end,
    if ($repeat_answers[0].unanswered | length) > 0 then
        {name: "unanswered-posts", phase: "repeat", count: ($repeat_answers[0].unanswered | length)}
    else empty end,
    if ($repeat_answers[0].unexpected | length) > 0 then
        {name: "unexpected-answers", phase: "repeat", count: ($repeat_answers[0].unexpected | length),
         statuses: ([$repeat_answers[0].unexpected[].status] | unique)}
    else empty end,
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "late-switch", verdict_file: "late-switch/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
