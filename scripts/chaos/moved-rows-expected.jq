# What the output of fixtures/moved-rows.plexus must hold, from every order the source took (a slurped
# ledger): the second order of each customer, named after that customer's first one.
(map(select(.sequence == 0) | {(.branch_name): .event_id}) | add) as $first
| .[]
| select(.sequence == 1)
| .content = $first[.branch_name]
