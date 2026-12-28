# The stopped-owner verdict. It judges the stop by what the node reported its moves came to ($stop),
# and the window by its results alone, from the result ledger's verify-ledger result ($totals) and the
# readings the window passed over ($lost).
include "window-readings-symptoms";

[
    (if $stop[0].moves != "Moved" then {name: "stop-disrupted", moves: $stop[0].moves} else empty end),
    window_symptoms($totals[0]; $lost[0])
] as $symptoms
| {scenario: "stopped-owner", verdict_file: "stopped-owner/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
