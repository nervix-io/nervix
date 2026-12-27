range($offset; $offset + $count)
| {
    event_id: ($run_id + "-prom-" + $phase + "-" + (. | tostring)),
    region: $region,
    count: 1
  }
