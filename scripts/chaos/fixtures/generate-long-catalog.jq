# The payments one step of the long-catalog scenario sends: $count distinct customers starting at
# $first, each with sequence $sequence. With $again they are the same payments sent a second time,
# each under an event id of its own. The graph pads branch_name to 4 KiB as the branch key so one
# 2 MiB catalog page holds 15 branches and 64 customers span 5 catalog pages.
def pad4:
  tostring | if length < 4 then ("0" * (4 - length)) + . else . end;

range($count) as $index
| ($first + $index) as $number
| {event_id: ("\($run_id)-catalog-\($number)-s\($sequence)" + (if $again then "-again" else "" end)),
   branch_name: "customer-\($number | pad4)", sequence: $sequence,
   content: "payment \($number) seq \($sequence)"}
