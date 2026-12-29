# The burst of one source of the crowded-sender scenario: $payloads payloads for each relay in $lanes,
# the relays in turn, every payload one Kafka message holding $per_payload records of one relay as a
# JSON array. A record names its relay in lane, which selects the ingestor's route, and carries
# $content_bytes characters of content, so the records of one relay make one large batch. The n-th
# record of a relay has sequence n, counted from zero.
range($payloads) as $payload
| $lanes[] as $lane
| [range($per_payload) as $index
   | ($payload * $per_payload + $index) as $sequence
   | "record \($sequence) of relay \($lane) from the \($source) source " as $head
   | {event_id: "\($run_id)-sender-\($source)-\($lane)-\($sequence)", source: $source, lane: $lane,
      branch_name: "\($source)-\($lane)", sequence: $sequence,
      content: ($head + ("." * ($content_bytes - ($head | length))))}]
