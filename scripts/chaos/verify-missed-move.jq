# The missed-move verdict from the result ledger's verify-ledger result ($totals), the readings the
# window passed over ($lost), and whether the partition change finished once the window node was back
# ($change).
include "window-readings-symptoms";

[
    window_symptoms($totals[0]; $lost[0]),
    if $change[0].finished | not then {name: "change-unfinished"} else empty end
] as $symptoms
| {scenario: "missed-move", verdict_file: "missed-move/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
