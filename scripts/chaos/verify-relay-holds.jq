# The relay-holds verdict from the strict delivery verdicts of the deduplicator's output ($output)
# and of the busy relay's other reader ($copy), each a one-element array. A symptom either names
# stands, with the outputs that name it, and one that belongs to the whole graph keeps its count.
#
# $steps holds what each step produced, its operations and how often each node logged a refusal in
# it, and $delivered when each record of the deduplicator's output was published. A record's sequence
# tells its step. So each step also gets the records it lost and repeated, by source, and each
# operation the records of either source that were on their way when it was requested: produced before
# it and published after. Neither changes the verdict.
def record_of: capture("-holds-(?<source>[a-z]+)-(?<sequence>[0-9]+)$") | .sequence |= tonumber;
def by_source: group_by(.source) | map({key: .[0].source, value: (map(.count) | add)}) | from_entries;
def within($step): .sequence >= $step.first_sequence and .sequence < $step.end_sequence;

{chaos_holds_output: $output[0], chaos_holds_copy: $copy[0]} as $deliveries
| [$deliveries | to_entries[] | .key as $topic | .value.symptoms[] | {topic: $topic, symptom: .}] as $named
| ($deliveries | map_values({
      missing: [.sources[].missing_ids[] | record_of + {count: 1}],
      repeated: [.sources[].duplicates[] | (.event_id | record_of) + {count: (.count - 1)}]})) as $broken
| {scenario: "relay-holds", verdict_file: "relay-holds/verdict.json",
   verdict: (if ($named | length) == 0 then "pass" else "fail" end),
   symptoms: ($named | group_by(.symptom.name) | map(
       {name: .[0].symptom.name,
        deliveries: (map(select(.symptom.sources != null) | {key: .topic, value: .symptom.sources}) | from_entries
                     | if . == {} then null else . end),
        count: (map(.symptom.count | values) | add)}
       | with_entries(select(.value != null)))),
   steps: ($steps | map(. as $step
       | [$delivered[] | select(within($step))] as $published
       | . + {missing: ($broken | map_values(.missing | map(select(within($step))) | by_source)),
              repeated: ($broken | map_values(.repeated | map(select(within($step))) | by_source)),
              operations: [.operations[] | . as $operation
                  | . + {on_their_way: ({acked: 0, unacked: 0}
                      + ([$published[] | select(.sequence < $operation.end_sequence
                              and .at_ms > $operation.requested_ms) | {source, count: 1}] | by_source))}]}))}
