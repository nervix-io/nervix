# Drained-expiry chaos input. $lanes lists the lanes of one source's backlog in order, $records
# is how many records each lane holds, and $source names the source.
#
# With $step "backlog", one Kafka payload: a JSON array of the records of every lane, which the
# ingestor's JAQ codec unfolds. One payload carries every lane, so an acknowledged source sends all
# of them again when one lane is refused, and a lane already delivered shows as duplicates.
#
# With $step "release", one payload for each branch of the lane "waiting": the state its records
# wait for.
#
# Each lane of each source has two branches of its own, alpha and beta, and its records alternate
# between them, so no lane's records keep another lane's branch alive.
def branch_name($lane; $sequence): "\($source)-\($lane)-\(["alpha", "beta"][$sequence % 2])";

if $step == "backlog" then
    [$lanes | to_entries[] | .value as $lane
     | range(.key * $records; (.key + 1) * $records) as $sequence
     | {event_id: "\($run_id)-\($source)-\($sequence)",
        source: $source,
        lane: $lane,
        branch_name: branch_name($lane; $sequence),
        sequence: $sequence,
        content: "chaos-drained-\($source)-\($lane)-payload-\($sequence)"}]
elif $step == "release" then
    range(2) as $branch
    | {branch_name: branch_name("waiting"; $branch), released_by: $run_id}
else
    error("the step is backlog or release, not \($step)")
end
