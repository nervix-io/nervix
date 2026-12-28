# What the output of fixtures/blocked-replica.plexus must hold, derived from every accepted input
# record (a slurped ledger): each recall record (sequence 0) must carry the event_id of the newest
# written row (highest sequence > 0) of its branch.
(map(select(.sequence > 0))
 | group_by(.branch_name)
 | map({(.[0].branch_name): (max_by(.sequence).event_id)})
 | add) as $latest
| .[]
| select(.sequence == 0)
| .content = $latest[.branch_name]
