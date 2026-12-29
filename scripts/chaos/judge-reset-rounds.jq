# Judges the rounds of the reset-moving-keys scenario so far, from the record of each round ($rounds)
# and every reading the counter counted with its customer's count, in the order they left the domain
# ($counts).
#
# In a round with a successful reset a customer's count begins again at one exactly once, and
# otherwise goes up by one with every reading. In a round without a reset, whose reset is null, it only
# goes up by one. A customer's symptom is how it failed to:
#
#   kept-state  it did not begin again, although a reading sent after the reset was counted, or it
#               fell back to an older count
#   lost-state  it began again, and later did so once more or fell back, so what was counted after
#               the reset is gone; or it did one of the two in a round without a reset
#
# Each round with a reset also says when that came, by the customers the round moved: "while-moving"
# when it found some of their readings counted and others not, "too-early" when none was counted before
# it, and "too-late" when all of them were. A round without one says how many customers it moved.

# One customer's outputs of a round, each with the output that left before it.
def outputs_of($round):
    [range(0; length) as $at
     | .[$at] + {previous: (if $at == 0 then null else .[$at - 1] end)}
     | select(.sequence == $round.crossing or .sequence == $round.after)];
def begins_again: .branch_count == 1;
def falls_back: (begins_again | not) and .branch_count != (.previous.branch_count // 0) + 1;
def symptom($round):
    (map(select(begins_again)) | length) as $begins
    | (map(select(falls_back)) | length) as $falls
    | if $round.reset == null then (if $begins + $falls > 0 then "lost-state" else null end)
      elif $round.reset == false then null
      elif $begins == 0 and ($falls > 0 or any(.[]; .sequence == $round.after)) then "kept-state"
      elif $begins > 1 or ($begins == 1 and $falls > 0) then "lost-state"
      else null end;

($counts | group_by(.branch_name)) as $customers
| [$rounds[] as $round
   | [$customers[]
      | outputs_of($round) as $outputs
      | select($outputs | length > 0)
      | {customer: .[0].branch_name,
         before: $outputs[0].previous.branch_count,
         counts: ($outputs | map(.branch_count)),
         moved: ($outputs[0].placed_in != $outputs[0].previous.placed_in),
         crossed: ($outputs[0].sequence == $round.crossing),
         symptom: ($outputs | symptom($round))}] as $judged
   | [$judged[] | select(.moved and .crossed)] as $moved
   | ([$moved[] | select(.counts[0] == 1)] | length) as $after
   | $round
     + (if $round.reset == null then {moved: ([$judged[] | select(.moved)] | length)}
        else {moved_before_reset: (($moved | length) - $after), moved_after_reset: $after,
              reset_came: (if $after == 0 then "too-late"
                           elif $after == ($moved | length) then "too-early"
                           else "while-moving" end)} end)
     + {customers: $judged}]
