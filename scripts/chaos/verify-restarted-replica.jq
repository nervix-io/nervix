# The restarted-replica verdict. It judges the window by its results alone, from the result ledger's
# verify-ledger result ($totals) and the readings the window passed over ($lost), and the source
# whose position the domain keeps by what it passed on: whether each step's readings arrived in time
# ($steps), and the strict delivery verdict of all of them ($delivery).
include "window-readings-symptoms";

[
    window_symptoms($totals[0]; $lost[0]),
    ($steps[] | select(.delivered | not) | {name: "records-stalled", step: .step}),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "restarted-replica", verdict_file: "restarted-replica/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
