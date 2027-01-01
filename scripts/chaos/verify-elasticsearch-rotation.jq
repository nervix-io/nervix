# Each submitted event must have one successful answer. Elasticsearch chooses the document IDs,
# so an accidental replay of one reading shows up as a second document in the independent readback.
($posts | map(select(.kind == "post"))) as $sent
| ($posts | map(select(.kind == "posts_finished"))) as $finished
| ($sent | map(.sequence) | sort) as $sequences
| ($input | INDEX(.sequence | tostring)) as $generated
| ($sequences | map($generated[tostring])) as $expected
| ($readback[0] | sort_by(.sequence)) as $actual
| if ($finished | map(.worker) | sort) == [range($workers)]
    and ($finished | map(.posted) | add) == ($sent | length)
    and ($sent | length) >= 32
    and all($sent[]; (.status | type) == "number" and .status >= 200 and .status < 300)
    and ($sequences | unique) == $sequences
    and all($expected[]; . != null)
    and $actual == $expected
  then {accepted: ($expected | length), stored: ($actual | length)}
  else false
  end
