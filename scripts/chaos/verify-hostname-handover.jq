# The hostname-handover verdict. Each hostname passes from a giver, whose route set is /shared and
# /given, to a taker, whose set is /shared and /claimed. A node publishes one whole set at a time, so
# one instant has to explain every answer the held node gave for all names of a hostname: each post
# that ended before it met the giver's set, each one that started after it met the taker's, and only a
# post under way at that instant may meet either, or be refused undelivered because it reached the
# giver as its intake ended. The nodes that installed the release before the claim have to show the
# hostname gone in between. Nothing else is tolerated.
#
# $plan[0]        {held, survivors, hostnames: [{name, hosts, giver, taker}],
#                  paths: {shared, given, claimed}}
# $statements     the release, the taker's declarations and the claim of every hostname, with when
#                 each was requested and answered and its exit status
# $posts          the client's ledger lines of kind "post"
# $delivered      one {sequence, domain} for every output record
# $strict[0]      the strict delivery verdict over all outputs and the records answered 200
#
# "switches" records, for every hostname on the held node, the window the answers leave for that one
# instant, the instant the verdict judged with and the posts refused around it.
$plan[0] as $plan
| $plan.paths as $paths
| (reduce $delivered[] as $record ({}; .[$record.sequence | tostring] += [$record.domain])) as $domains
| [$posts[] | . + {domains: ($domains[.sequence | tostring] // [])}] as $answered

# The route set one answer proves: a delivery names its owner, and a path only one owner has is
# absent only from the other's set. An answer that proves neither prints nothing.
| def proves($hostname):
      if .status == 200 and .domains == [$hostname.giver] then "giver"
      elif .status == 200 and .domains == [$hostname.taker] then "taker"
      elif .status == 404 and .path == $paths.claimed then "giver"
      elif .status == 404 and .path == $paths.given then "taker"
      else "neither" end;
  def refused: .status == 503 or (.status == 404 and .path == $paths.shared);
  def under_way($instant): .started_ms <= $instant and .ended_ms >= $instant;
  # The instant of the window that the most refused posts were under way at.
  def judged_instant($refused; $low; $high):
      [$refused[] | select(.status == 503 and .started_ms <= $high and .ended_ms >= $low)] as $near
      | ([$near[] | [.ended_ms, $high] | min] | unique
         | map(. as $instant | {instant: $instant, posts: ([$near[] | select(under_way($instant))] | length)})
         | max_by(.posts).instant) // $low;
  def switch_of($hostname):
      [$answered[] | select(.target == $plan.held and (.host as $host | $hostname.hosts | index([$host])))] as $held
      | [$held[] | select(proves($hostname) == "giver")] as $before
      | [$held[] | select(proves($hostname) == "taker")] as $after
      | [$held[] | select(refused)] as $refused
      | ($before | map(.started_ms) | max) as $low
      | ($after | map(.ended_ms) | min) as $high
      | (if $high == null then null
         elif $low == null or $low > $high then $high
         else judged_instant($refused; $low; $high) end) as $instant
      | [$refused[] | select(.status != 503 or $instant == null or (under_way($instant) | not))] as $unexcused
      | {hostname: $hostname.name, posts: ($held | length), last_giver_start_ms: $low,
         first_taker_end_ms: $high, instant_ms: $instant,
         window_ms: (if $low == null or $high == null then null else $high - $low end),
         refused_in_window: (if $low == null or $high == null then 0
                             else [$refused[] | select(.started_ms <= $high and .ended_ms >= $low)] | length end),
         # How close to the instant each route was asked, on either side. A post under way at the
         # instant counts on both.
         routes: ($held | group_by([.host, .path]) | map({
             host: .[0].host, path: .[0].path,
             last_before_ms: (if $instant == null then null
                              else [.[] | select(.started_ms <= $instant) | $instant - .started_ms] | min end),
             first_after_ms: (if $instant == null then null
                              else [.[] | select(.ended_ms >= $instant) | .ended_ms - $instant] | min end)})),
         mixed: (if $instant == null then []
                 else [$before[] | select(.started_ms > $instant)]
                      + [$after[] | select(.ended_ms < $instant)]
                      + [$unexcused[] | select((.path == $paths.given and .started_ms > $instant)
                                               or (.path == $paths.claimed and .ended_ms < $instant))] end),
         gap: (if $instant == null then $unexcused
               else [$unexcused[] | select(((.path == $paths.given and .started_ms > $instant)
                                            or (.path == $paths.claimed and .ended_ms < $instant)) | not)] end)};
  def statement($hostname; $kind): first($statements[] | select(.hostname == $hostname.name and .kind == $kind));
  # What the nodes that installed the release and the claim apart answered while neither ran: no
  # route at all after the release, then the taker's set after the claim.
  def survivors_of($hostname):
      statement($hostname; "release") as $release
      | statement($hostname; "claim") as $claim
      | [$answered[] | select((.target as $target | $plan.survivors | index([$target]))
                              and (.host as $host | $hostname.hosts | index([$host])))] as $survivors
      | [$survivors[] | select(.started_ms > $release.answered_ms and .ended_ms < $claim.requested_ms)] as $absent
      | [$survivors[] | select(.started_ms > $claim.answered_ms)] as $claimed
      | {hostname: $hostname.name, absent: ($absent | length), claimed: ($claimed | length),
         absent_routes: ($absent | map([.target, .host, .path]) | unique | length),
         kept: ([$absent[] | select(.status != 404)]
                + [$claimed[] | select(.path == $paths.given and .status != 404)]),
         gap: [$claimed[] | select(.path != $paths.given and refused)]};
  def listed($symptom; $hostname; $found):
      if ($found | length) > 0
      then {name: $symptom, hostname: $hostname, count: ($found | length),
            statuses: ([$found[] | {path, status}] | group_by([.path, .status])
                       | map({key: "\(.[0].path) \(.[0].status)", value: length}) | from_entries),
            sequences: [$found[:20][].sequence]}
      else empty end;

  [$plan.hostnames[] | switch_of(.)] as $switches
| [$plan.hostnames[] | survivors_of(.)] as $survivors
| [
    ($statements[] | select(.exit_code != 0) | {name: "statement-refused", hostname, kind}),
    ($switches[] | select(.first_taker_end_ms == null) | {name: "hostname-not-taken-over", hostname}),
    ($switches[] | listed("mixed-routes"; .hostname; .mixed)),
    ($switches[] | listed("hostname-gap"; .hostname; .gap)),
    ($survivors[] | listed("released-routes-kept"; .hostname; .kept)),
    ($survivors[] | listed("hostname-gap"; .hostname; .gap)),
    ($plan.hostnames[] as $hostname
     | listed("cross-delivery"; $hostname.name;
              [$answered[] | select(.host as $host | $hostname.hosts | index([$host]))
               | select(.path as $path | .domains
                        | any(.[]; . != $hostname.giver and . != $hostname.taker
                                   or ($path == $paths.given and . != $hostname.giver)
                                   or ($path == $paths.claimed and . != $hostname.taker)))])),
    listed("unanswered-posts"; null; [$answered[] | select(.status == null)]),
    listed("unexpected-answers"; null;
           [$answered[] | select(.status != null and .status != 200 and .status != 404 and .status != 503)]),
    $strict[0].symptoms[]
  ] as $symptoms
| {scenario: "hostname-handover", verdict_file: "hostname-handover/verdict.json",
   verdict: (if ($symptoms | length) == 0 then "pass" else "fail" end),
   symptoms: $symptoms,
   switches: [$switches[] | del(.mixed, .gap)],
   survivors: [$survivors[] | del(.kept, .gap)]}
