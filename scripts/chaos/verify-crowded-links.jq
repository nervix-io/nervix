# The crowded-links verdict from the client's ledger ($ledger) and the strict delivery verdict of the
# records it submitted and received ($delivery). Nothing fails in this run: the crowded server only
# waits for memory. So a confirmation has one right answer, confirmed, and a submission has one,
# completed. One that got another answer, or none, is lost to the client that sent it, and a symptom.
#
# The verdict also says how the client pressed. A run can judge the product only if the crowded
# server's memory was full in at least half of the observations made during the press, and if a
# confirmation and a submission made during it waited for their answers across a heartbeat of their
# link ($heartbeat_ms), or never got them.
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
   memory: {capacity: ($memory[0].capacity // 0), observations: ($memory | length),
            full: ($memory | map(select(.reserved == .capacity)) | length)},
   confirmations: waited("confirmation"), submissions: waited("submission")}
| .exercised = (.memory.observations > 0 and .memory.full * 2 >= .memory.observations
                and .confirmations.longest_ms >= $heartbeat_ms and .submissions.longest_ms >= $heartbeat_ms)
| . as $press
| [lost("lost-confirmations"; "confirmation"; "confirmed"),
   lost("lost-submissions"; "submission"; "completed"),
   $delivery[0].symptoms[]] as $symptoms
| {scenario: "crowded-links", verdict_file: "crowded-links/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms,
   confirmations: (sent("confirmation") | length), submissions: (sent("submission") | length),
   press: $press}
