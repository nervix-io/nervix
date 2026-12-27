# The pauses of a kept-records run that their limit ended while the ingestor's node had no copy of it,
# out of all that pause-limits.jq read ($holds), each with the records it had kept by then. The input is
# the observer's ledger, one line for every record the broker took: when it arrived, in seconds of the
# epoch, and the record.
#
# A paused ingestor reads on, puts each record aside and acknowledges it at once. So a pause kept the
# records that arrived between its beginning and the moment its copy stopped taking them, which is up to
# $stop_margin_ms before the node logs the stop. The clean-session variant also counts records that
# came between the copies, with that same margin at each end.
[inputs | {at_ms: (.arrived_s * 1000), sequence: .record.sequence}] as $arrivals
| [$holds[] | select(.outlasted) | . as $hold
   | {statement, host, limit_ms, entered_ms, stopped_ms, left_ms, started_ms,
      kept: [$arrivals[] | select(.at_ms > $hold.entered_ms and .at_ms < $hold.stopped_ms - $stop_margin_ms)
                         | .sequence],
      between_copies: [$arrivals[] | select(.at_ms > $hold.stopped_ms + $stop_margin_ms
                                            and .at_ms < $hold.started_ms - $stop_margin_ms)
                                   | .sequence]}]
