# The verdict of a scenario ($scenario) that judges a window by its results alone: the result
# ledger's verify-ledger result ($totals), and the readings the window passed over ($lost).
include "window-readings-symptoms";

[window_symptoms($totals[0]; $lost[0])] as $symptoms
| {scenario: $scenario, verdict_file: "\($scenario)/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
