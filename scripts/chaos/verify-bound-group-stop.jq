# The bound-group-stop verdict. It judges the stop by what the node reported its moves came to and
# its exit code ($stop), and the window by its results alone, from the result ledger's verify-ledger
# result ($totals) and the readings the window passed over ($lost).
include "window-readings-symptoms";

[
    (if $stop[0].moves != "NowhereToMove" or $stop[0].exit_code != 0
     then {name: "stop-outcome", moves: $stop[0].moves, exit_code: $stop[0].exit_code}
     else empty end),
    window_symptoms($totals[0]; $lost[0])
] as $symptoms
| {scenario: "bound-group-stop", verdict_file: "bound-group-stop/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
