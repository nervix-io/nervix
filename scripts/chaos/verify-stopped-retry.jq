# The stopped-retry verdict from the strict delivery verdict ($delivery), every STOP and START
# ($statements), and each round's record of the retry-STOP and post-START positions ($rounds).
# A retry-STOP that delivers a record during teardown or reports nothing cut while the source still
# has unconfirmed records means the emitter delivered without telling the already-closed source,
# which START then repeats.
[
    ($statements[] | select(.exit_code != 0) | {name: "statement-refused", statement: .statement}),
    ($rounds[] | select(.retry_stop_exit == 0 and (.after_retry_stop_committed // 0) < .end
                        and ((.retry_stop_cut == false) or ((.delivered_during_stop // 0) > 0)))
     | {name: "unconfirmed-stop-delivery", round: .round, end: .end,
        committed: .after_retry_stop_committed, delivered_during_stop: (.delivered_during_stop // 0)}),
    ($rounds[] | select((.after_start_committed // 0) != .end)
     | {name: "unconfirmed-positions", round: .round, end: .end, committed: .after_start_committed}),
    $delivery[0].symptoms[]
] as $symptoms
| {scenario: "stopped-retry", verdict_file: "stopped-retry/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms}
