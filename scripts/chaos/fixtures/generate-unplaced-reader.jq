# Records of one phase ($phase) and source ($source) of the unplaced-reader scenario, one JSON
# object per line, numbered consecutively from $offset.
range($count) as $i
| ($offset + $i) as $sequence
| {
    event_id: "\($run_id)-unplaced-\($source)-\($sequence)",
    branch_name: "unplaced-\($source)",
    source: $source,
    sequence: $sequence,
    content: "\($phase)-\($source)-\($sequence)"
  }
