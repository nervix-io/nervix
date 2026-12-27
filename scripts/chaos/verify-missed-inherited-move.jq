# The missed-inherited-move verdict from the verify-ledger results of the window's results ($totals)
# and of the notes ($notes), the readings the window passed over ($lost), and whether the partition
# change finished once the window node was back ($change).
include "window-readings-symptoms";

[
    window_symptoms($totals[0]; $lost[0]),
    if $notes[0].verdict != "pass" then {name: "note-results"} else empty end,
    if $change[0].finished | not then {name: "change-unfinished"} else empty end
] as $symptoms
| {scenario: "missed-inherited-move", verdict_file: "missed-inherited-move/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
