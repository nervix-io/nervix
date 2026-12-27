# Lifetimes chaos input. Records are numbered from 1 and a record's sequence is its number. With
# `$kind` `life`, four branches interleave strictly, red, blue, gold and green in turn, so
# after 4n records each branch has n; branch_index counts a record's position within its branch
# from 1. Every other kind names one branch for all its records: `expiring` the green branch of
# the expiring relay, `late` and `flush` their unparametrized pipelines. `$first` is the first number,
# so one kind's records produced in several runs of this generator stay distinct. A caller that names
# `$content_bytes` gets records whose content repeats its own text up to exactly that length.
def branch_name($sequence):
  if $kind == "life" then ["red", "blue", "gold", "green"][($sequence - 1) % 4]
  elif $kind == "expiring" then "green"
  else $kind
  end;
def branch_index($sequence):
  if $kind == "life" then (($sequence - 1) - (($sequence - 1) % 4)) / 4 + 1
  else $sequence
  end;
def content($sequence):
  ("chaos-" + $kind + "-payload-" + ($sequence | tostring)) as $payload
  | $ARGS.named.content_bytes as $bytes
  | if $bytes == null then $payload
    else ($payload + " ") * ($bytes / ($payload | length) | ceil) | .[0:$bytes]
    end;

range($first; $first + $count) as $sequence
| {
    event_id: ($run_id + "-" + $kind + "-" + ($sequence | tostring)),
    branch_name: branch_name($sequence),
    sequence: $sequence,
    branch_index: branch_index($sequence),
    content: content($sequence)
  }
