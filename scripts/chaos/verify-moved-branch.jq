# The moved-branch verdict from the result ledger's verify-ledger result ($totals), which compares
# every field of every result, the readings the window passed over ($lost), the branches every
# partition said it holds right before the crash and at any time after it ($holdings), whether the
# partition change finished after every moving branch had sent a reading ($change), how many times a
# leader recorded a node's run lost, beside how many nodes the run itself lost for good ($losses), and
# the branches whose row the relay no longer showed once the run had lost a node ($lost_rows).

# The counts of every partition that answered at MOMENT, over every description read then.
def answers($moment):
    [$holdings[] | select(.moment == $moment) | .units[] | select(.held != null)]
    | if length == 0 then error("no partition said what it holds \($moment)") else . end;

# The partitions that held more branches after the crash than right before it. They count only the
# branches the changed count places elsewhere, which a partition gives up and never takes back, so
# each of these brought one back that it had given up.
def returned:
    answers("before-crash") as $before
    | answers("after-crash")
    | group_by([.kind, .name, .unit])
    | map(max_by(.held) as $after
          | $before[]
          | select([.kind, .name, .unit] == ($after | [.kind, .name, .unit]) and .held < $after.held)
          | "\(.kind) \(.name) partition \(.unit): held=\(.held) before the crash, held=\($after.held) after it");

returned as $returned
| [
    if $totals[0].verdict != "pass" then {name: "window-results"} else empty end,
    if ($lost[0] | length) > 0 then {name: "readings-lost", readings: $lost[0]} else empty end,
    if ($returned | length) > 0 then {name: "branches-returned", partitions: $returned} else empty end,
    if ($lost_rows[0] | length) > 0 then {name: "rows-lost", branches: $lost_rows[0]} else empty end,
    if $change[0].finished | not then {name: "change-unfinished"} else empty end,
    if $losses[0].recorded > $losses[0].meant
    then {name: "node-recorded-lost", recorded: ($losses[0].recorded - $losses[0].meant)}
    else empty end
] as $symptoms
| {scenario: "moved-branch", verdict_file: "moved-branch/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
