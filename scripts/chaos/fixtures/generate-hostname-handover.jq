# Hostname-handover chaos input: $count records, one per line, each one HTTP post. Records are
# numbered from $first, and a record's sequence is its number. They take turns over $routes, and each
# names the node, the hostname and the path it is posted to, so an output record tells where its post
# went. branch_name and content complete the record contract of the ledger verifier.
range(0; $count) as $index
| $routes[$index % ($routes | length)] as $route
| {
    event_id: ($run_id + "-handover-" + ($first + $index | tostring)),
    branch_name: $route.host,
    sequence: ($first + $index),
    content: ("record " + ($first + $index | tostring) + " for " + $route.path)
  } + $route
