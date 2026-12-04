# Derive the expected two-reading windows from the order in each accepted Kafka ledger.
# Every output identifies both contributors, so a correct sum in the wrong window fails.
def pairs:
    if length == 0 or length % 2 != 0 then
        error("each source must have accepted a positive even number of readings")
    else
        . as $rows
        | range(0; length; 2) as $first
        | $rows[$first] as $left
        | $rows[$first + 1] as $right
        | $right
        | {event_id, branch_name, sequence, content: $left.event_id, total: ($left.value + $right.value)}
    end;

def ratio:
    (100 / .total | if . < 0 then ceil else floor end) as $ratio
    | {event_id, branch_name, sequence, content, ratio: $ratio};

[($acked | pairs), ($unacked | pairs)] as $windows
| {
    totals: $windows,
    ratios: [$windows[] | select(.total != 0) | ratio],
    failures: ([$windows[] | select(.total == 0)] | length)
  }
