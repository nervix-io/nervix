# Readings for the claimed-timers scenario, one JSON record a line.
#
# A key lies in partition `seed mod n` of n partitions. The digits below are `seed mod 8` for
# `claimed-0` through `claimed-599`: digits 4..7 move from partition (d - 4) to d when the
# parametrizer grows from 4 to 8 partitions, while digits 0..3 stay in partition d.
#
# - `first` sends reading 0 (value 10) for 60 moving branches (15 per partition 4..7), 12 silent
#   moving branches (3 per partition 4..7), and 12 silent staying branches (3 per partition 0..3),
#   with a deterministic pseudo-random `note` of $note_bytes bytes so the captured window state has
#   substantive size when streamed across the shaped follower-to-follower link.
# - `claim` sends reading 1 (value 20) only for the 60 moving branches, so their new partitions
#   4..7 claim them while old partitions 0..3 are moving, while the 12 silent moving and 12 silent
#   staying branches receive no second reading and must still emit their single-reading windows.
def digits:
    "130256632305505653553172525412704055477306167274712210570107441554102165773"
  + "260241420172274353623125122324074053004176607421446051107453166170022601263"
  + "505453730020074534251675213341430677650211234007177670014425633651126264662"
  + "542325562677754404126030323271255372406510203334126050007170766247054310132"
  + "424024733273450003262561560732011502705315323515367501314456641043225223116"
  + "144537251116765332773554347764207012341032356273516643511510700177030661567"
  + "444067516157742313207132043227533741472067521274466350640544367474341365667"
  + "461154135200315103506352257744306435715163425104573442563750177230405405374";

def alphabet: "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_";

def lcg_note($seed; $len):
  if $len <= 0 then ""
  else
    alphabet as $a
    | (($len + 3) / 4 | floor) as $steps
    | reduce range(0; $steps) as $i (
        {s: (($seed * 2654435761 + 1013904223) % 4294967296), out: []};
        ((.s * 1664525 + 1013904223) % 4294967296) as $s1
        | {
            s: $s1,
            out: (.out + [
              ($a[(($s1 / 16777216) | floor) % 64 : (($s1 / 16777216) | floor) % 64 + 1]),
              ($a[(($s1 / 262144) | floor) % 64 : (($s1 / 262144) | floor) % 64 + 1]),
              ($a[(($s1 / 4096) | floor) % 64 : (($s1 / 4096) | floor) % 64 + 1]),
              ($a[(($s1 / 64) | floor) % 64 : (($s1 / 64) | floor) % 64 + 1])
            ])
          }
      )
    | (.out | add)[:$len]
  end;

(digits | explode | to_entries | map({number: .key, part: (.value - 48)})) as $all
| ([range(4; 8) as $p | [$all[] | select(.part == $p)][:15]] | flatten | sort_by(.number)) as $claimed
| ([range(4; 8) as $p | [$all[] | select(.part == $p)][15:18]] | flatten | sort_by(.number)) as $silent_moving
| ([range(0; 4) as $p | [$all[] | select(.part == $p)][:3]] | flatten | sort_by(.number)) as $silent_staying
| if $step == "first" then
    ($claimed + $silent_moving + $silent_staying | sort_by(.number))[]
    | "claimed-\(.number)" as $branch
    | {
        event_id: "\($run_id)-\($branch)-0",
        branch_name: $branch,
        sequence: 0,
        value: 10,
        note: lcg_note(.number + 1; $note_bytes)
      }
  elif $step == "claim" then
    $claimed[]
    | "claimed-\(.number)" as $branch
    | {
        event_id: "\($run_id)-\($branch)-1",
        branch_name: $branch,
        sequence: 1,
        value: 20,
        note: "claim-\(.number)"
      }
  else
    error("unknown claimed-timers step: \($step)")
  end
