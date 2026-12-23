# Stopped-poll chaos input: one answer file of the scenario's Prometheus server, prometheus-answers.py,
# which gives it to one poll. It holds $count samples whose sequences run on from $first, so the answers
# of a run never share a sequence. Samples alternate between the branches alpha and beta. A sample's
# labels are the record that must arrive, with its sequence as a number.
#
# With $crowd_passes above zero, the first sample's label set also writes $crowd_labels further labels
# that many times over, which the ingestor decodes for seconds. The codec reads none of them.
{
    samples: [range($first; $first + $count)
        | {
            event_id: ($run_id + "-poll-" + tostring),
            branch_name: ["alpha", "beta"][. % 2],
            sequence: tostring,
            content: ("chaos-poll-sample-" + tostring)
          }]
}
+ if $crowd_passes > 0 then {crowd_labels: $crowd_labels, crowd_passes: $crowd_passes} else {} end
