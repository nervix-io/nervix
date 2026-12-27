# The verdict of the reset-moving-keys scenario, from its rounds as judge-reset-rounds.jq judged them
# ($judged) and the strict delivery verdict of its readings and greetings ($delivery). A symptom of a
# round names it, and those of its customers list every one of them with the counts they show.
[
    ($judged[0][]
     | . as $round
     | ("kept-state", "lost-state") as $name
     | [.customers[] | select(.symptom == $name) | {customer, before, counts}]
     | select(length > 0)
     | {name: $name, round: $round.round, customers: .}),
    ($judged[0][] | select(.reset == false) | {name: "reset-failed", round: .round}),
    ($judged[0][] | select(.delivered == false) | {name: "records-stalled", round: .round}),
    ($judged[0][] | select(.ended == false) | {name: "change-not-ended", round: .round}),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "reset-moving-keys", verdict_file: "reset-moving-keys/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms,
   rounds: ($judged[0] | map(del(.customers)))}
