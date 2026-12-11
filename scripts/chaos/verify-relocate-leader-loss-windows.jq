# The window verdict of the relocate-leader-loss scenario. $produced holds every record both sources
# accepted, and $windows every result the window processor's emitter wrote: one per pair of records
# of a branch, naming the first record of the pair as its content and the second as its event id.
# The window takes every record once and pairs each branch's records two by two, so the results
# must name every produced record exactly once, never the same pair twice, no record that was not
# produced, and only pairs of records of the branch the result names. A row the window held and a
# move lost, or one it held twice, breaks that.
#
# The result counts each kind of violation with at most $limit of its examples, and matched says
# whether there were none.
def examples: .[:$limit];
($produced | map({key: .event_id, value: .branch_name}) | from_entries) as $branches
| (reduce ($windows[] | .content, .event_id) as $id ({}; .[$id] += 1)) as $seen
| [$produced[].event_id | select($seen[.] == null)] as $missing
| [$seen | to_entries[] | select(.value > 1) | {id: .key, appearances: .value}] as $repeated
| [$seen | keys[] | select($branches[.] == null)] as $unknown
| (reduce $windows[] as $window ({}; .[[$window.content, $window.event_id] | tojson] += 1)) as $pairs
| [$pairs | to_entries[] | select(.value > 1) | {pair: (.key | fromjson), results: .value}] as $repeated_pairs
| [$windows[] | . as $window
   | select(([$window.content, $window.event_id] | all($branches[.] != null))
            and ($branches[$window.content] != $window.branch_name
                 or $branches[$window.event_id] != $window.branch_name))
   | {pair: [$window.content, $window.event_id], branch_name: $window.branch_name,
      branches: [$branches[$window.content], $branches[$window.event_id]]}] as $crossed
| {produced: ($produced | length), results: ($windows | length),
   named: ($seen | length),
   missing: {count: ($missing | length), examples: ($missing | examples)},
   repeated: {count: ($repeated | length), examples: ($repeated | examples)},
   unknown: {count: ($unknown | length), examples: ($unknown | examples)},
   repeated_pairs: {count: ($repeated_pairs | length), examples: ($repeated_pairs | examples)},
   crossed_branches: {count: ($crossed | length), examples: ($crossed | examples)},
   matched: (($missing | length) == 0 and ($repeated | length) == 0 and ($unknown | length) == 0
             and ($repeated_pairs | length) == 0 and ($crossed | length) == 0)}
