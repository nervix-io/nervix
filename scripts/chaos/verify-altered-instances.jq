# The altered-instances verdict from the strict delivery verdict of the output over the records the
# broker took ($delivery) and the record of every INSTANCES alteration the run executed
# ($alterations).
#
# Multiple instances share one MQTT shared subscription concurrently, so cross-instance arrival
# order is not fixed; what the contract promises is that every published record arrives exactly once
# with zero losses, zero duplicates, and every ALTER succeeding.
[
    ($alterations[] | select(.exit_code != 0) | {name: "alteration-refused", statement: .statement}),
    $delivery[0].symptoms[]
] as $symptoms
| {
    scenario: "altered-instances",
    verdict_file: "altered-instances/verdict.json",
    verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
    symptoms: $symptoms,
    alterations: [$alterations[] | {instances, statement, duration_ms, exit_code}]
  }
