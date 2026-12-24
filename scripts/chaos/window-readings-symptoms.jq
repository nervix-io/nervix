# What is wrong with a window that is judged by its results alone, as the symptoms of a verdict: from
# the result ledger's verify-ledger result ($totals), which compares every field of every result, and
# the event ids of the readings the window passed over ($lost).
def window_symptoms($totals; $lost):
    (if $totals.verdict != "pass" then {name: "window-results"} else empty end),
    (if ($lost | length) > 0 then {name: "readings-lost", readings: $lost} else empty end);
