# The results claimed_window produces from the accepted readings it is given as one slurped array:
# one complete window per branch (two readings for every claimed moving branch, one reading for
# every silent branch), carrying the first reading's note as content, the last reading's event_id
# and sequence, the sample count, the sum of values, and the ordered reading event_ids.
group_by(.branch_name)[]
| sort_by(.sequence)
| {
    event_id: .[-1].event_id,
    branch_name: .[-1].branch_name,
    sequence: .[-1].sequence,
    content: .[0].note,
    samples: length,
    total: (map(.value) | add),
    readings: map(.event_id)
  }
