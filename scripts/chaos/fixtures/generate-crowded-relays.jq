# The burst of one source of the crowded-relays scenario: $rounds records for each of $relays relays,
# in turn, one Kafka message each. A record names its relay in lane, which selects the ingestor's
# route. The n-th record of a relay has sequence n, counted from zero.
range($rounds) as $round
| range(1; $relays + 1) as $lane
| {event_id: "\($run_id)-crowded-\($source)-\($lane)-\($round)", source: $source, lane: $lane,
   branch_name: "\($source)-\($lane)", sequence: $round,
   content: "record \($round) of relay \($lane) from the \($source) source"}
