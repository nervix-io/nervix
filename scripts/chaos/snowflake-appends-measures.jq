# What a snowflake-appends run measured, which no verdict judges: how many posts and inserts went
# through in each steady window and how long a post took, how long the emitters waited for a request
# place, what the nodes held in memory, and how long each planned step took and held up a post. The
# inputs are the client's ledger ($posts), the front's ledger ($requests), the steady windows
# ($windows), the samples of the nodes at their borders ($samples), the planned steps ($steps) and the
# inserts with broken answers ($writes).
def rounded: (. * 100 | round) / 100;
def spread:
    if length == 0 then null
    else sort | {p50: .[(length - 1) * 0.5 | round], p95: .[(length - 1) * 0.95 | round], max: .[-1]} end;

[$posts[] | select(.kind == "post" and .status == 200) | {started_ms, at_ms, took_ms: (.at_ms - .started_ms)}]
    as $completed
| ([$requests[] | select(.status == 200 and .appended_rows != null and .ending == "sent")] | unique_by(.handle))
    as $inserts
| ($samples | map({key: .sample, value: .}) | from_entries) as $sample
| {windows: [$windows[] | . as $window
             | ((.until_ms - .from_ms) / 1000) as $seconds
             | $sample[.window + "-before"] as $before
             | $sample[.window + "-after"] as $after
             | [$completed[] | select(.at_ms >= $window.from_ms and .at_ms < $window.until_ms) | .took_ms] as $took
             | [$inserts[] | select(.ended_ms >= $window.from_ms and .ended_ms < $window.until_ms)] as $made
             | {window, seconds: ($seconds | rounded),
                posts: ($took | length), posts_per_second: (($took | length) / $seconds | rounded),
                post_ms: ($took | spread),
                inserts: ($made | length),
                rows_per_insert: (if $made == [] then null
                                  else ($made | map(.appended_rows) | add / length | rounded) end),
                place_waits: ($after.place_waits - $before.place_waits),
                place_wait_seconds: ($after.place_wait_seconds - $before.place_wait_seconds | rounded),
                memory_bytes: $after.memory_bytes}],
   steps: [$steps[] | . as $step
           | {step, kind, text, level, duration_ms, exit_code,
              longest_post_ms: ([$completed[]
                                 | select(.started_ms <= $step.answered_ms and .at_ms >= $step.requested_ms)
                                 | .took_ms] | max),
              broken_answers_met: ([$writes[0].broken[]
                                    | select(.received_ms <= $step.answered_ms
                                             and (.settled_ms == null or .settled_ms >= $step.requested_ms))
                                    | .kind] | unique)}],
   broken_answers: $writes[0].broken_by_kind,
   tables: $writes[0].tables,
   unanswered_rows: ([$samples[].unanswered_rows] | max)}
