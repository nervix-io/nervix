# The unplaced-reader verdict from the strict delivery verdict of both Kafka sources ($delivery).
# Any record swallowed and falsely acknowledged while the emitter had no owner appears as
# missing-records.
[$delivery[0].symptoms[]] as $symptoms
| {
    scenario: "unplaced-reader",
    verdict_file: "unplaced-reader/verdict.json",
    verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
    symptoms: $symptoms
  }
