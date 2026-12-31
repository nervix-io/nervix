# Independent comparisons of the producer input, its replies and the contents of both indices.
($posts | map(select(.kind == "post"))) as $answers
| ($rollover[0]) as $indices
| ($search[0].hits.hits) as $documents
| ($move[0]) as $placement
| ([$rollover_start, $placement.requested_ms] | max) as $joint_start
| ([$rollover_end, $placement.answered_ms] | min) as $joint_end
| ([$answers[] | select($joint_start <= $joint_end
                         and .started_ms <= $joint_end and .ended_ms >= $joint_start)] | length) as $in_flight
| ($requests | map({id: .event_id, source: {"@timestamp": .observed_at, sequence}}) | sort_by(.id)) as $expected
| ($documents | map({id: ._id, source: ._source}) | sort_by(.id)) as $actual
| ($answers | map(select(.status == 200) | .sequence) | sort) as $acknowledged
| ($documents | map(select(._index == $indices.old_index)) | length) as $before
| ($documents | map(select(._index == $indices.new_index)) | length) as $after
| {scenario: "elasticsearch-rollover", requested: ($requests | length),
   answered: ($answers | length), acknowledged: ($acknowledged | length),
   before: $before, after: $after, in_flight_during_move_and_rollover: $in_flight,
   acknowledgement_match: ($acknowledged == ($requests | map(.sequence) | sort)),
   document_match: ($actual == $expected),
   unexpected_indices: ($documents | length) - $before - $after,
   total_documents: $search[0].hits.total.value}
| .passed = (.requested > 0 and .requested == .answered and .requested == .total_documents
             and .acknowledgement_match and .document_match and .unexpected_indices == 0
             and .before > 0 and .after > 0 and .in_flight_during_move_and_rollover > 0)
| .verdict_file = "elasticsearch-rollover/verdict.json"
| .symptoms = if .passed then [] else [{name: "elasticsearch-ledger-mismatch"}] end
