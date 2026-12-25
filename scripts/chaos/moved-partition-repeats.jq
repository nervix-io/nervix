# Splits what the moved-partition scenario's output holds ($delivered) into the payments the
# deduplicator may let through and the ones it must drop, by the accepted payments ($accepted) and
# the first of each ($first). A repeat is an accepted payment that is not the first of its kind: the
# branch that took the first one was forgotten. $keep selects what is printed: "repeats", or "rest"
# for everything else, records no source accepted included.
INDEX($accepted[]; .event_id) as $known
| INDEX($first[]; .event_id) as $firsts
| $delivered[]
| (.event_id | in($known) and (in($firsts) | not)) as $repeat
| select($repeat == ($keep == "repeats"))
