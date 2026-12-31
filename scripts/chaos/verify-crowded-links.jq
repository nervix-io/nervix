# The crowded-links verdict from the client's ledger ($ledger) and the strict delivery verdict of the
# records it submitted and received ($delivery). Nothing fails in this run: the crowded server only
# waits for memory. So a confirmation has one right answer, confirmed, and a submission has one,
# completed. One that got another answer, or none, is lost to the client that sent it, and a symptom.
#
# The verdict also says how the client pressed. A run can judge the product only if the crowded
# server's Data memory was crowded in at least half of the observations made during the press,
# confirmations were sent during it (they run on Transfer and are designed to keep moving while
# arriving batches wait), and a forwarded submission made during it waited for its answer across a
# heartbeat of its link ($heartbeat_ms), or never got one.
def sent($kind): [$ledger[] | select(.kind == $kind)];
def lost($name; $kind; $right):
    [sent($kind)[] | select(.answer != $right)] as $lost
    | if ($lost | length) > 0
      then {name: $name, count: ($lost | length),
            by_answer: ($lost | group_by(.answer) | map({answer: .[0].answer, count: length})),
            answers: ($lost[:20] | map({event_ids, answer, waited_ms: (.answered_ms - .sent_ms)}))}
      else empty end;
([$ledger[] | select(.kind == "pressed")] | if length == 1 then .[0] else error("the client pressed \(length) times") end) as $pressed
| (if any($ledger[]; .kind == "finished") then . else error("the client did not finish") end)
| def waited($kind):
      [sent($kind)[]
       | select(.source == "observed" and .sent_ms >= $pressed.started_ms and .sent_ms <= $pressed.released_ms)
       | {waited_ms: (.answered_ms - .sent_ms), answered: (.answer != null)}]
      | {sent: length, answered: (map(select(.answered)) | length),
         longest_ms: (map(.waited_ms) | max // 0)};
  [$ledger[] | select(.kind == "memory" and .phase == "pressing")] as $memory
| {started_ms: $pressed.started_ms, released_ms: $pressed.released_ms,
   memory: {data_limit: ($memory[0].data_limit // 0), observations: ($memory | length),
            full: ($memory | map(select(.waiting > 0 or .held >= .data_limit)) | length),
            waits: (($memory | map(.waits // 0) | max) // 0),
            refused: (($memory | map(.refused // 0) | max) // 0)},
   confirmations: waited("confirmation"), submissions: waited("submission")}
| .exercised = (.memory.observations > 0 and .memory.full * 2 >= .memory.observations
                and .confirmations.sent > 0 and .submissions.longest_ms >= $heartbeat_ms)
| . as $press
| [lost("lost-confirmations"; "confirmation"; "confirmed"),
   lost("lost-submissions"; "submission"; "completed"),
   $delivery[0].symptoms[]] as $symptoms
| {scenario: "crowded-links", verdict_file: "crowded-links/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms,
   confirmations: (sent("confirmation") | length), submissions: (sent("submission") | length),
   press: $press}
