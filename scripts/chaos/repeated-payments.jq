# Splits what the output of a scenario with a deduplicator holds ($delivered) into the payments the
# deduplicator may let through and the ones it must drop, by the accepted payments ($accepted) and
# the first of each (first-payments.jq, $first). A repeat is an accepted payment that is not the
# first of its kind: the deduplicator forgot that it had seen the first one. $keep selects what is
# printed: "repeats", or "rest" for everything else, records no source accepted included.
INDEX($accepted[]; .event_id) as $known
| INDEX($first[]; .event_id) as $firsts
| $delivered[]
| (.event_id | in($known) and (in($firsts) | not)) as $repeat
| select($repeat == ($keep == "repeats"))
