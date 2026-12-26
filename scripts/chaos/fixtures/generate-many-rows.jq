# The burst of one source of the many-rows scenario: $records records in payloads of $payload, one
# Kafka message each, which the source's codec unfolds. A record is about as small as the ledger
# verifiers allow, and each source's codec decides what a row keeps of it: the whole record, only its
# sequence, or a list counted up from its sequence. The n-th record has sequence n, counted from zero.
range(0; $records; $payload) as $first
| [range($first; [$first + $payload, $records] | min) as $sequence
   | {event_id: "\($source)-\($sequence)", branch_name: $source, sequence: $sequence, content: "r"}]
