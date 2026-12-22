# The relocated-chain verdict from the result ledgers of both windows ($chain and $direct, each a
# verify-ledger result that compares every field of every result), the readings each window passed
# over ($chain_lost and $direct_lost), the moves of a round that were refused ($refused) and the
# negative-outcome comparison of the whole scenario ($outcomes), during which no node restarts.
($chain_lost[0] | length) as $chain_count
| ($direct_lost[0] | length) as $direct_count
| [
    if $chain_count > 0 then {name: "chain-readings-lost", count: $chain_count,
        readings: $chain_lost[0][:20]} else empty end,
    if $direct_count > 0 then {name: "direct-readings-lost", count: $direct_count,
        readings: $direct_lost[0][:20]} else empty end,
    if ($refused | length) > 0 then {name: "moves-refused", count: ($refused | length),
        moves: ($refused | map(.step))} else empty end,
    if $chain[0].verdict != "pass" then {name: "chain-results"} else empty end,
    if $direct[0].verdict != "pass" then {name: "direct-results"} else empty end,
    if $outcomes[0].negative_acknowledgements > 0 then {name: "negative-acknowledgements"}
        else empty end,
    if $outcomes[0].emitter_failures > 0 then {name: "emitter-failures"} else empty end
] as $symptoms
| {scenario: "relocated-chain", verdict_file: "relocated-chain/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
