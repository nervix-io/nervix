#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

usage() {
    cat <<'EOF'
Usage:
  just chaos list
  just chaos run baseline --image IMAGE [--nodes 1|3] [--records N]
  just chaos run rolling-restart --image IMAGE [--nodes 1|3] [--records N]
  just chaos run leader-crash --image IMAGE [--nodes 1|3] [--records N]
  just chaos run follower-crash|ingestor-owner-crash|ingestor-instances-owner-crash|emitter-owner-crash --image IMAGE [--records N]
  just chaos run pause-resume --image IMAGE [--records N]
  just chaos run partition-recovery --image IMAGE [--case CASE] [--partition-seconds N] [--records N]
  just chaos run degraded-links --image IMAGE [--profile PROFILE] [--records N]
  just chaos run backup --image IMAGE [--nodes 1|3] [--records N]
  just chaos run backup-cycles --image IMAGE [--nodes 1|3] [--records N]
  just chaos run backup-fault --image IMAGE --fault FAULT [--outage-seconds N] [--records N]
  just chaos run restore-fresh-cluster --image IMAGE [--records N]
  just chaos run restore-fault --image IMAGE --fault FAULT [--outage-seconds N] [--records N]
  just chaos run restore-volume --image IMAGE [--records N]
  just chaos run stale-follower --image IMAGE [--records N]
  just chaos run former-owner-restart --image IMAGE [--isolation-seconds N] [--records N]
  just chaos run cluster-restart --image IMAGE [--nodes 1|3] [--outage-seconds N] [--records N]
  just chaos run capability-roll|parameter-return|parameter-live|prerequisite-refusal --image IMAGE
      [--records N]
  just chaos run credential-renewal --image IMAGE [--records N] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run stateful --image IMAGE [--nodes 1|3] [--fault FAULT] [--outage-seconds N] [--inspect-state]
  just chaos run database-failure --image IMAGE [--fault node-volume|consensus-volume] [--outage-seconds N]
      [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run node-file-failure --image IMAGE [--records N]
  just chaos run endpoints --image IMAGE [--nodes 1|3] [--fault FAULT] [--outage-seconds N]
  just chaos run binding-endpoints --image IMAGE --binding-image IMAGE [--nodes 1|3] [--fault FAULT]
  just chaos run lifetimes --image IMAGE [--nodes 1|3] [--fault FAULT] [--outage-seconds N] [--fill-data]
  just chaos run domain-time --image IMAGE [--nodes 1|3] [--fault FAULT] [--outage-seconds N]
  just chaos run graceful-stop --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run stopped-intake --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run stopped-rate-limit --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run rate-limit-skip --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run rate-limit-pause --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run stopped-poll --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run alteration-handover --image IMAGE [--nodes 1|3] [--replaces KIND]
      [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run key-failures --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run correlator-comparison --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run correlator-takeover --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run inferencer-errors --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run state-defaults --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run slow-replica --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run window-result --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run cbor-decimal --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run relocate-leader-loss --image IMAGE [--seed N] [--outage-seconds N]
      [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run window-terminal --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run returning-branch --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run drained-expiry --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run moved-branch --image IMAGE [--nodes 1|3]
      [--fault cluster-restart|holder-crash|claimant-loss|row-claimant-loss]
      [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run full-staging --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run missed-move --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run missed-inherited-move --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run missed-rows --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run lost-list-owner --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run replaced-owner --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run returned-replica --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run restarted-replica --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run blocked-replica --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run stopped-owner --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run bound-group-stop --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run replaced-state --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run surviving-copy --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run missing-copy --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run equal-copies --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run replaced-replica --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run wasm-replica-loss --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run wasm-reset-owner-loss --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run wasm-change-before-failover --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run wasm-state-delete --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run held-rows --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run resumed-owner --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run lost-relay-owner --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run moved-relay-order --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run relocated-chain --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run relay-holds --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run moved-timers --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run claimed-timers --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run unplaced-reader --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run prometheus-exposition --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run observed-handoff --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run moved-partition --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run moved-rows --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run interrupted-copy --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run stale-claim --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run interrupted-takeover --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run long-catalog --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run traded-keys --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run new-keys --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run late-switch --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run failed-swap --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run grown-topic --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run grown-topic-timers --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run second-growth --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run twice-grown-topic --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run grown-timers --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run restarted-partition --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run reset-moving-keys --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run backup-moving-keys --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run paused-endpoint --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run stopped-requests --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run stopped-confirmations --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run stopped-timers --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run stopped-retry --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run iceberg-commit-drop --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run snowflake-appends --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run elasticsearch-rollover --image IMAGE [--nodes 3] [--expect-failure elasticsearch-ledger-mismatch]
  just chaos run elasticsearch-rotation --image IMAGE
  just chaos run bigquery-renewal --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run paused-subscriber --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run kept-connections --image IMAGE [--nodes 1|3] [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run kept-records --image IMAGE [--kept-records-session persistent|clean]
      [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run altered-instances --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run crowded-relays --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run many-rows --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run crowded-links --image IMAGE --binding-image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run crowded-sender --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run hostname-handover --image IMAGE [--expect-failure SYMPTOM[,SYMPTOM...]]
  just chaos run mixed-instability --image IMAGE [--seed N] [--duration 30m] [--policy POLICY]
      [--coverage LIST] [--plan FILE] [--max-memory-bytes N] [--max-recovery-backlog N] [--max-pending N]
  just chaos replay RUN_DIRECTORY [--artifacts DIR] [--run-id ID] [--timeout SECONDS]
      [--verifier-self-check RECORD] [--keep]
  just chaos suite list
  just chaos suite smoke|soak --image IMAGE [--image-kind KIND] [--image-revision REVISION] [--shard N]
      [--binding-image IMAGE] [--entry ID]... [--artifacts DIR] [--suite-id ID]
  just chaos suite shards SUITE
  just chaos suite cleanup [--wait SECONDS] SUITE_DIRECTORY
  just chaos suite report [--expect-shards N] SUITE_JSON...
  just chaos cleanup --run-id RUN_ID [--evidence DIR]
  just chaos self-test

Run `just chaos run baseline --help` for all baseline options.
Run `just chaos run rolling-restart --help` for rolling-restart options.
Run `just chaos run pause-resume --help` for pause-resume options.
Run `just chaos run partition-recovery --help` for partition-recovery options.
Run `just chaos run degraded-links --help` for degradation profiles and thresholds.
Run `just chaos run stateful --help` for stateful, endpoints, lifetimes and domain-time faults.
Run `just chaos run alteration-handover --help` for the symptoms an expected failure can name.
Run `just chaos run correlator-comparison --help` for the symptoms an expected failure can name.
Run `just chaos run database-failure --help` for the symptoms an expected failure can name.
Run `just chaos run mixed-instability --help` for seeded plans, quorum policies and coverage.
Run `just chaos run graceful-stop --help` for the symptoms an expected failure can name.
Run `just chaos run stopped-intake --help` for the symptoms an expected failure can name.
Run `just chaos run drained-expiry --help` for the symptoms an expected failure can name.
Run `just chaos run stopped-poll --help` for the symptoms an expected failure can name.
Run `just chaos run key-failures --help` for the symptoms an expected failure can name.
Run `just chaos run relocate-leader-loss --help` for its seed, its rounds and the symptoms an expected
failure can name.
Run `just chaos run credential-renewal --help` for the symptoms an expected failure can name.
Run `just chaos suite --help` for the smoke and soak suites that CI runs.

An image whose io.nervix.diagnostic.selection label declares a Deloxide selection runs every node as
a diagnostic node, and every run fails unless the deadlock evidence of each process it started
qualifies; see the README's section on diagnostic images.
EOF
}

list_scenarios() {
    cat <<'EOF'
acknowledgements  A remote relay refuses an oversized row while a separate small row still reaches Kafka
                  topology: three-node (--nodes 3)
baseline  Kafka-to-Kafka delivery baseline using the supplied Nervix image
          topologies: one-node (--nodes 1), three-node (--nodes 3, default)
rolling-restart  Graceful Pumba stops and Docker restarts under Kafka traffic
                 topologies: one-node (--nodes 1), three-node (--nodes 3, default)
leader-crash  Observed leader SIGKILL, failover, and explicit Docker restart; on three nodes also an
              outward TLS policy change committed during the failover, probed on every node
              topologies: one-node (--nodes 1), three-node (--nodes 3, default)
follower-crash  Observed follower SIGKILL and recovery (three-node)
ingestor-owner-crash  Observed ingestor owner SIGKILL and placement recovery (three-node)
ingestor-instances-owner-crash  SIGKILL of one of three spread intake owners; sibling units retain their owners (three-node)
emitter-owner-crash  Observed emitter owner SIGKILL and placement recovery (three-node)
pause-resume  Short and failover-length Pumba pauses of the observed leader and execution owner (three-node)
partition-recovery  Verified Pumba network partitions, healing and quorum recovery (three-node)
                    cases: follower, asymmetric, leader, quorum-loss (--case, default all)
degraded-links  Measured delay, jitter, random and burst loss, rate limits, and combined effects
                against one directed cluster link (three-node; --profile, default all)
backup  Quiesced domain backup during acknowledged Kafka traffic, verified offline
        topologies: one-node (--nodes 1), three-node (--nodes 3, default)
backup-cycles  Eight quiesced backups during acknowledged Kafka traffic, each verified offline,
               restored as a new domain and compared, with archived offsets that never move back
               topologies: one-node (--nodes 1), three-node (--nodes 3, default)
backup-fault  One fault against a quiesced backup under acknowledged Kafka traffic: a SIGKILL of the
              state owner or the leader, or an isolation of the state owner, while a delayed emitter
              link holds the cut, or a rolling restart while the archive streams, then the domain's
              recovery and a fresh backup restored and compared (three-node)
              faults: owner-crash, leader-crash, owner-partition, rolling-restart (--fault, required)
restore-fresh-cluster  A quiesced backup taken under acknowledged Kafka traffic restored with RESUME
                       into a fresh three-node Compose project with other node names, which must
                       resume consumption at the archived offset while the original domain stays
                       stopped (three-node)
restore-fault  One fault against a restore whose guest saves a delay on the leader's links holds in
               staging: a SIGKILL of the leader, an isolation of the leader from its peers and the
               client, a SIGKILL of a state owner of the target domain, or a SIGKILL of a state owner
               while a failed restore's staging awaits reclamation; then a restore under a new name
               where one failed, the restored domain compared with the archive or, after RESUME,
               judged by its traffic, and staging back to zero on every node (three-node)
               faults: leader-crash, leader-partition, owner-crash, reclamation-owner-crash
               (--fault, required)
restore-volume  Three concurrent restores of an archive holding 40 MiB guest saves,
                with each node's staging, storage and memory sampled every two seconds, every
                restored domain compared with the archive, and staging back to zero (three-node)
stale-follower  Offline follower, survivor log compaction and snapshot catch-up (three-node)
former-owner-restart  Former owner restarted behind peer-side isolation before startup admission (three-node)
cluster-restart  Every node SIGKILLed and started from its own volume
                 topologies: one-node (--nodes 1), three-node (--nodes 3, default)
capability-roll  Every node gracefully restarted in turn, leader first, with a lower interconnect
                 relay receive bound, so for a while its peers honour different claims of one
                 negotiated bound, judged by an exact ledger. The memory every node shows of
                 every other is judged against the kernel's figures of its container (three-node)
parameter-return  A follower stopped while ALTER CLUSTER SET commits a parameter change, refused when
                  it names the parameter as its own setting, then returning to run the committed
                  record it takes from the live cluster, never its stale log (three-node)
parameter-live  Two ALTER CLUSTER SET changes applied live under load, each installed by every node,
                judged strictly: no restart, ownership or leadership change, negative
                acknowledgement or error event (three-node)
prerequisite-refusal  A follower restarted with a Raft heartbeat outside the compatibility bound,
                      refused at join with the prerequisite and both values while the other nodes
                      keep serving, then restored (three-node)
credential-renewal  SIGHUP file reloads under load: unchanged files, interconnect credentials renewed
password-rotation   An election and account password replacement under continuous traffic
user-access         An election, account suspension, and re-enablement under continuous traffic
user-deletion       An election, permanent user deletion (including the initial bootstrap user),
                    and recreation under the same name under continuous traffic
                    in place from the run's authority, held until the signal and then presented to
                    new handshakes, and a key that does not match its certificate, refused while the
                    node keeps its files, then corrected; judged strictly: no restart, leadership or
                    ownership change, negative acknowledgement or error event (three-node)
stateful  Interleaved branches through a deduplicator, a window, materialized relay state, a
          counting WASM processor and a stateful inferencer, held at an observed durability
          milestone, then one fault
          faults: none (default), owner-crash, owner-pause, owner-partition, cluster-restart
          topologies: one-node (--nodes 1: none, cluster-restart), three-node (--nodes 3, default)
          --inspect-state with --fault owner-crash also reads every state inspection family,
          beside a reorderer and a correlator, before, during and after the owner crash
database-failure  While the stateful graph advances on node-3, node-3's node database volume, a held
                  tmpfs volume of its own, is filled until it refuses another byte; the node must
                  end its process at once and recover from what reached the volume, judged by
                  its exit and fatal report, the processor verdicts and its recovery (three-node)
                  faults: node-volume (default), consensus-volume (the consensus database's
                  volume instead, under committed control-plane changes)
node-file-failure  A full volume interrupts a resource upload, a replica fetch and a restore
                   archive upload, one at a time. After each failed write, the node must exit
                   with status 1, its peers must keep serving, and it must recover when the
                   volume has room again (three-node).
repartition  The stateful graph's partition count changes while every moving key still lies in its
             previous partition, then the node holding those keys or the node claiming them is
             killed and restarted before the change retires; judged by the processor verdicts, a
             per-partition emitter's order, the recovery report and the retirement (three-node)
             faults: none (default), holder-crash, holder-crash-after-claim (declared partitions
             with one replica), claimant-crash, leader-crash (with --growth sequential)
             --partitioning declared (default, 4 to 8), inherited or inherited-group (12 to 16 Kafka
             partitions); --state-replicas 0 with a declared holder-crash loses the holders' state
             --growth together (default) grows both Kafka sources at once; sequential grows them one
             after the other, and the fault and its restart land while their counts disagree
endpoints  HTTP intake under MODE ACK through every node's listener into one domain's endpoint, a
           WebSocket kept open across the replacement of its source, then one fault while intake
           continues
           faults: none (default), owner-crash, owner-partition, cluster-restart
           topologies: one-node (--nodes 1: none, cluster-restart), three-node (--nodes 3, default)
binding-endpoints  Typed Python-package producer/consumer through node faults
                   requires --binding-image of the product source revision
                   faults: none, owner-crash, owner-stop, cluster-restart
                   topologies: one or three nodes; one node supports none and cluster-restart
lifetimes  Interleaved branches through a junction that waits for materialized state, a generator, a
           window of sketches and an LRU-bounded relay; materialized rows replaced by higher, lower and
           equal timestamps; an expiring branch expired and recreated; buffered route output
           force-flushed by an alteration; an emitter recovering from a missing topic; then one fault
           faults: none (default), owner-crash, owner-partition, cluster-restart
           topologies: one-node (--nodes 1: none, cluster-restart), three-node (--nodes 3, default)
           --fill-data with --fault owner-crash also fills the node of the ingestors before the
           crash and holds it full through it: its sources wait for room, then read on
domain-time  A paced domain's clock, authority and logical deadlines followed by independent
             observers through faults of every voter in turn
             faults: none (default), voter-crash, voter-pause, voter-partition, voter-stop,
             cluster-restart
             topologies: one-node (--nodes 1: none, cluster-restart), three-node (--nodes 3, default)
mixed-instability  A seeded, finite plan of restarts, crashes, pauses, partitions and link degradation,
                   some combined, against public roles under a quorum policy, with continuous
                   traffic and resource samples (three-node)
                   policies: preserve-quorum (default), temporary-quorum-loss
graceful-stop  A domain STOP while burst loads from an acknowledged and an unacknowledged Kafka
               source rest in an ingestor's route buffer, a junction's collector and route buffer
               and an emitter's buffer, and a slow destination holds a publish on the wire, then a
               START, judged strictly: every record exactly once, no negative acknowledgement, no
               error event, and a STOP answer that reports no cut (three-node)
stopped-intake  A domain STOP while an unacknowledged Kafka source has read a payload whose route
                it still computes, and nothing else is in motion, then a START, judged strictly:
                every record exactly once, no error event, and a STOP answer that reports no cut
                topologies: one-node (--nodes 1), three-node (--nodes 3, default)
stopped-rate-limit  An excess Kafka payload is refused at intake, and admitted orders survive a domain STOP.
rate-limit-skip  A Kafka reader with a SKIP clause through planned STOP/START, ALTER and owner crash.
rate-limit-pause  A Kafka reader with counting and bytes PAUSE clauses through planned STOP/START, RELOCATE, ALTER and owner crash.
stopped-poll  A domain STOP while an unacknowledged Prometheus source still reads the answer to a
              poll, and nothing else is in motion, then a START, judged strictly: every sample exactly
              once, no error event, and a STOP answer that reports no cut
              topologies: one-node (--nodes 1), three-node (--nodes 3, default)
alteration-handover  An alteration that replaces running nodes while bursts from an acknowledged
                     and an unacknowledged Kafka source are in motion, judged strictly: every
                     record exactly once, no negative acknowledgement, no error event, an
                     acknowledged alteration and no domain rebuild standing in for the swap
                     replaces: deduplicator (default), which holds thousands of branches;
                     error-arm, a junction and the reader of the relay its own error arm sends to
                     topologies: one-node (--nodes 1), three-node (--nodes 3, default)
key-failures  A deduplicator and a reorderer whose keys cannot be computed for every third record of
              a Kafka source without acknowledgements, beside an acknowledged Kafka source whose
              records all have a key, each output judged strictly with expected failures: every
              other record exactly once, no failing record delivered, each reported once as a
              message error, and no other negative acknowledgement or error event (three-node)
correlator-comparison  Burst loads of orders from an acknowledged and an unacknowledged Kafka
                       source, waiting in a correlator, and of payments from an unacknowledged
                       one, some of whose correlation keys cannot be computed, judged strictly:
                       every expected pair exactly once, no other pair, no negative
                       acknowledgement, no error event but the reported key failures, and one
                       reported EVALUATION error for each payment whose key fails
                       topologies: one-node (--nodes 1), three-node (--nodes 3, default)
correlator-takeover  Orders from an acknowledged and an unacknowledged Kafka source waiting in a
                     correlator whose owner is killed, paid once another node holds the correlator,
                     and unpaid orders that wait for their timeout action, judged strictly: every
                     order meets its payment exactly once, every unpaid order is forwarded exactly
                     once, and a second payment meets only an order its source sent again
                     topologies: one-node (--nodes 1), three-node (--nodes 3, default)
window-result  A failed window calculation beside a good result, with exact output ledgers
               and source replay checks for acknowledged and unacknowledged Kafka input (three-node)
cbor-decimal   A CBOR payment and its float readings cross a Kafka relay unchanged
inferencer-errors  Good and invalid model inputs from two Kafka sources on three nodes.
                   Both score destinations and the inferencer's own error ledger are exact.
relocate-leader-loss  A deduplicator and a window processor relocated between two followers,
                      round after round, while bursts from an acknowledged and an unacknowledged
                      Kafka source are in motion and the leader that executes each move is killed at
                      a seeded point of it, judged strictly: every record exactly once, every record
                      named once by the window results, no negative acknowledgement, no error event,
                      and every RELOCATE answered once with an answer that matches where its units
                      ended (three-node)
state-defaults  Readings from an acknowledged and an unacknowledged Kafka source that take the
                defaults two junctions declare for a materialized state: numbers that fill U8 and F32
                fields, and unreadable text that leaves a null, judged strictly: both results of
                every reading delivered exactly once with the default's values, no negative
                acknowledgement and no error event (three-node)
slow-replica  Rows a WASM guest holds without a decision while the checkpoint of its callback waits
              for a replica whose database is frozen, for three times the ACK TIMEOUT of the Kafka
              source on the same node, judged strictly: every row delivered exactly once with its
              place in its branch, and no negative acknowledgement (three-node)
window-terminal  Burst loads from an acknowledged and an unacknowledged Kafka source into an
                 attached window through RELOCATE, DRAIN NODE, a graceful restart, a quiesced
                 backup and restore, and failing results, judged by an exact result ledger
                 (three-node)
returning-branch  A window branch that returns after its key's former branch ended, and a crash of
                  every node that leaves a list of branches older than the returning branch's saved
                  window, judged by an exact result ledger (one-node, three-node by default)
drained-expiry  Branches whose TTL passes several times while they still hold records of burst loads
                from an acknowledged and an unacknowledged Kafka source: in buffers, in a
                collector, in a reorderer, on REQUIRED WAIT and at emitters whose destination is
                down. Judged strictly: every record exactly once, no negative acknowledgement, no
                error event, and every branch expires one TTL after its last record was answered,
                never earlier (three-node)
moved-branch  Branches that a partition count change moves to new partitions, and a crash of every
              node, after which the last of three starts late, or of the former partitions' node
              alone, before the partitions' next regular save, or the loss of a new partition's
              node and its volume before that partition told its replica of the branch, or its replica
              saved the relay's rows, by itself, judged by an exact result ledger, by the branches
              every partition says it holds, by the rows the relay still shows and by the nodes a
              leader gave up without cause (one-node, three-node by default)
full-staging  A materialized relay whose saved copies need more room than its node's snapshot staging
              area has, lookups that read its rows, and a restart of that node in order, judged
              strictly: the newest row of every branch still held, and every lookup answered once
              with the newest row (one-node, three-node by default)
missed-move  Branches that a partition count change moves while the node that keeps their windows is
             cut off from the cluster, and that node's return, judged by an exact result ledger
             (three-node)
missed-inherited-move  Branches that their producer writes to other partitions once their Kafka topic
                       has grown, while the node that keeps their windows is cut off from the
                       cluster, and that node's return, judged by exact result ledgers (three-node)
missed-rows  A SHOW and a DELETE of a relay's materialized rows while the node with the rows has not
             heard where a branch went, judged by the exact rows shown, deleted and left (three-node)
lost-list-owner  A SHOW and a DELETE of a relay's materialized rows after the server with a new
                 partition's list is lost for good before its replica has a moved branch, while the
                 next owner's periodic scan is an hour away, judged by the exact rows shown, deleted
                 and left (three-node)
replaced-owner  A window whose node is paused until another one replaces it, which returns as the
                replica of its successor and takes over again once that one is lost, judged by an
                exact result ledger (three-node)
returned-replica  The same pause, return and loss of a window's node while another node keeps the
                  parametrizer's list of branches all along, so the returned node takes over a branch
                  that began while it was away, judged by an exact result ledger (three-node)
restarted-replica  A replica that starts without a link to the leader, tells the owner of a window
                   and of a source's position that it can't take their copies yet, and is
                   restarted before it can take that back, and the loss of the owner after that,
                   judged by exact ledgers of the window and of the source (three-node)
blocked-replica  A materialized relay with two replicas whose link to one replica is cut while the
                 other replica still reaches both, followed by new rows and SIGKILL of the owner,
                 judged strictly on the newest row recalled after failover (three-node)
stopped-owner  A graceful stop of the node that runs a window and a placement group, whose copies
               another node keeps, while readings go on arriving, judged by what the node reported
               of its moves and by an exact result ledger (three-node)
bound-group-stop  A graceful stop of the node that runs a node-rule-bound placement group and an
                  unrestricted window beside it, whose copy another node keeps, while readings go on
                  arriving, judged by NowhereToMove and an exact result ledger (three-node)
replaced-state  A window whose readings get a field and lose it again while the domain runs, a
                deduplicator that gets another key, an inferencer bound to another version of its
                model and a guest whose state is reset, whose node is killed after that, so their
                copies go on, judged by exact result ledgers (three-node)
surviving-copy  The loss of an owner whose two replicas saved its state at different versions,
                after the owner and one replica restarted, judged by the complete rows of a
                materialized relay and an exact delivery ledger, each beside a control domain
                (three-node)
missing-copy  The loss of an owner whose graph was installed while no other node could take copies
              of its state, judged by the copies the cluster made once both others could, the
              complete rows of a materialized relay and an exact delivery ledger, beside a control
              domain installed after that (three-node)
equal-copies      The loss of an owner whose two replicas both saved its newest rows, one of which
                  joined later than the other, judged by the complete rows of a materialized relay
                  and an exact delivery ledger, each beside a control domain whose replicas joined
                  together (three-node)
replaced-replica  The loss of an owner that had restarted before its replica was lost and replaced,
                  judged by the exact results of a window that must go on from what the new
                  replica was given, beside a control domain installed after the restart
                  (three-node)
wasm-replica-loss  SIGKILL of the only server that holds a copy of a WASM processor's state, while no
                   other server can take its place, under bursts from an unacknowledged and an
                   acknowledged Kafka source, judged strictly: every record once, no negative
                   acknowledgement, no pause, and a guest count that rises by one with every record
                   (three-node)
wasm-reset-owner-loss  SIGKILL of the server that runs a WASM processor, ten seconds after an operator
                       reset two of its branches and more records followed, judged strictly: every
                       record once, no negative acknowledgement, and a guest count that goes on on
                       the server with the copy from what it was, or from the reset (three-node)
wasm-change-before-failover  SIGKILL of the server that runs an ungrouped WASM processor while a loop
                             commits unrelated schema changes before failover, judged strictly: every
                             record once, no negative acknowledgement, and a guest count that goes on
                             from its replica instead of resetting (three-node)
wasm-state-delete      Emptying one branch's WASM guest state table under steady no-ack and ack load
                       with input parked on REQUIRED WAIT, judged strictly: zero loss, zero duplicates,
                       zero negative acknowledgements, sibling untouched (three-node)
held-rows  A burst of notifications out of order from an acknowledged and an unacknowledged Kafka
           source, held by a reorderer whose server is killed before they are due, judged strictly:
           each delivered in its branch's order, twice only when the acknowledged source sent it
           again, which the verdict counts (three-node)
resumed-owner  A server that is paused until the cluster takes it for lost and moves its work, while it
               holds the records an error arm collected. It resumes and hands them over, judged
               strictly: every record delivered exactly once (three-node)
lost-relay-owner  A server that owns a relay and a consumer of the upstream relay is killed while
                  orders flow through a staying junction into the dead relay. Failover moves both in
                  one swap; judged strictly: every record delivered exactly once (three-node)
moved-relay-order  Numbered records flow through a relay that RELOCATE and DRAIN NODE move while a
                   reader on a third server is held up with a full queue, judged strictly: every
                   record delivered exactly once in per-branch sequence order (three-node)
relocated-chain  Planned moves while readings are on their way to a window: a collecting junction
                 together with the window it feeds, from two servers, and a window alone under a
                 flood, judged by the exact result ledger of each window (three-node)
relay-holds  RELOCATE of a full partitioned relay, DRAIN NODE of its owner, a graceful stop that moves
             a state replica of its reader, and ALTER DEDUPLICATOR, while an acknowledged and an
             unacknowledged Kafka source wait in front of the relay, judged strictly (three-node)
moved-timers  Planned moves of a window while its results fall due, one after another, judged by an
              exact result ledger: each result once, whichever server sends it (three-node)
claimed-timers  Keys changing partition while their old window partitions move to another server
                over shaped links, judged by an exact result ledger: each combined window once,
                zero stale partial results, and every silent branch still emitting (three-node)
unplaced-reader  Records arrive from acknowledged and unacknowledged Kafka sources while no node may
                 run the relay's emitter (survivors cordoned and emitter node stopped), then a node
                 is uncordoned and every record must arrive exactly once (three-node)
prometheus-exposition  Kafka rows drive a PROMETHEUS EXPOSITION EMITTER while an interval scraper
                       queries every node's Prometheus endpoint across a Pumba SIGKILL and restart
                       of the emitter owner; verifies the family moves to a survivor, the counter
                       resets exactly once, no node exposes two copies, and no live scrape fails
                       (three-node)
observed-handoff  A committed change that moves a running Kafka reader to other nodes over slow links
                  while the leader observes the reader's topic again, judged by an exact delivery
                  ledger (three-node)
moved-partition  New customers whose branches begin while DRAIN NODE moves the parametrizer's
                 partition over slow links, three times, and then every payment a second time, judged
                 strictly: the first payment of every customer exactly once and no second one
                 (three-node)
moved-rows  The rows of a materialized relay move to the partitions a new count adds, while DRAIN NODE
            moves those partitions over a slow link, judged strictly: the relay still knows every
            customer, every order is delivered exactly once, the drain is not refused, and the
            change ends (three-node)
interrupted-copy  A deduplicator's first copy to its replica, cut again and again while a part of it
                  is on its way and no payment comes in, then a SIGKILL of the deduplicator's node
                  and every payment a second time, judged strictly: the first payment of each number
                  exactly once and no second one (three-node)
stale-claim       A partition claim whose checkpoint fetch outlives a forced takeover of its own
                  partition while its node returns as a replica of the new owner, then a SIGKILL of
                  that new owner and every takeover payment a second time, judged strictly: no stale
                  claim overwrites the newer replica copy (three-node)
interrupted-takeover  A deduplicator's owner dies via SIGKILL and a fourth node without a local copy
                      takes over from the surviving cordoned replica over a slowed link that is cut
                      mid-transfer inside OWNERSHIP_FORCED_RECOVERY_BUDGET, then every payment a
                      second time, judged strictly: no state reset, the first payment of each number
                      exactly once and no second one (four-node)
long-catalog      A quiet branch-keyed deduplicator whose branch checkpoint catalog spans five pages
                  loses its replica, a third node replaces it at one catalog page per catch-up round
                  with no new input, then a SIGKILL of the owner and every payment a second time,
                  judged strictly: each customer's first payment and new sentinels once, no repeat
                  (three-node)
traded-keys  Changes of a partition count in which two partitions take keys over from each other,
             fed by an acknowledged and an unacknowledged Kafka source, judged strictly: every
             reading delivered exactly once from its own partition, every window whole across a
             change, and every change ended (one-node, three-node by default)
new-keys  New customers after a change of a partition count ended and DRAIN NODE moved the partitions
          that would have held them before, with the graph, sources and strict verdict of traded-keys
          (three-node)
late-switch  New customers whose first payments arrive at a server that switches to a new partition
             count later than the partition owners, then every accepted payment repeated, judged
             strictly: every first payment once, no repeated payment, and every change ended
             (three-node)
failed-swap  Moving customers whose windows span a partition-count shrink while the claimant
             server's swap fails once on a stalled emitter drain and retries, judged strictly:
             every customer's window completes with the exact total and the transition ends
             (three-node)
grown-topic  A Kafka topic that gets more partitions, and then the orders of 64 customers from their
             former and their new partition side by side, judged strictly: Nervix still remembers the
             first order and the row of every customer, every new order is delivered exactly once and
             the change of the partition count ends (one-node, three-node by default)
grown-topic-timers  A Kafka topic that gets more partitions while a window processor holds open
                    30-second windows for 64 customers and a waiting order moves half of them to a
                    new partition, judged strictly: every owed window total arrives once and promptly
                    without further orders and the change of the partition count ends (one-node,
                    three-node by default)
second-growth  A Kafka topic that grows twice (4 -> 8 -> 12) while 64 customers are active in both
             their former and their new partition after the first growth, judged strictly: the third
             partition goes on at once from the new-partitioning branch without waiting for TTL,
             drops repeated orders, reads its materialized row, and ends the change (one-node,
             three-node by default)
twice-grown-topic  A Kafka topic that grows twice (4 -> 8 -> 16) while 64 customers move to a second
                   partition and a third partition overtakes them, judged strictly: the second
                   partition keeps each customer's first order and row, every new order is delivered
                   once and the partition transition ends (one-node, three-node by default)
grown-timers  A Kafka topic that gets more partitions while pre-growth windows close on their own
              timer in the former partitions, judged strictly: moving customers keep their deduplicator
              state and materialized window totals in their new partitions, quiet timer-only customers
              still expire, and the change of the partition count ends (one-node, three-node by default)
restarted-partition  A Kafka topic that grows, moves 64 customers to new partitions while quiet anchors
                     keep the transition open, restarts every node gracefully, and then reads older
                     orders in the former partitions before repeated orders in the new ones, judged
                     strictly: settled new partitions report zero held after restart, Nervix keeps
                     every customer's remembered orders and rows, and the transition ends (one-node,
                     three-node by default)
reset-moving-keys  Resets of a WASM processor's state while the partitions of a changed count take
                   customers over, and changes without a reset that bring customers back, fed by an
                   acknowledged and an unacknowledged Kafka source, judged strictly: every customer's
                   count begins again exactly once with each reset and never without one, every reading
                   counted exactly once, and every change ended (one-node, three-node by default)
backup-moving-keys  A backup with a pause while the partitions of a changed count take customers over
                    from each other, one node long before the others, and a copy restored from it,
                    judged strictly: the copy still knows every customer, both domains deliver every
                    order exactly once, and the change ends (three-node)
paused-endpoint  Posts to an HTTP endpoint that keeps its records during a pause, each sent once,
                 while statements pause and rebuild its domain thirty times, judged strictly: every
                 post answered, none with 404 or 503, and every record answered 202 delivered
                 exactly once (one-node, three-node by default)
stopped-requests  Twelve domain STOPs, each while every node decodes an HTTP request whose sender waits
                  for its outcome, judged strictly: every request the endpoint admitted answered
                  completed and its record delivered exactly once (one-node, three-node by default)
stopped-confirmations  Four domain STOPs, each of which delivers the records an emitter holds while the
                       Kafka source that waits for their delivery runs on another node, behind a slow
                       link, judged strictly: the source has confirmed everything once the STOP
                       answers, and every record is delivered exactly once (three-node)
stopped-timers  Eight domain STOPs while open windows behind a slow-flushing junction fall due
                between the stop's confirmation and teardown on another node behind a slow link,
                judged strictly: no cut reported, every result once after START (three-node)
stopped-retry  Three domain STOPs while an HTTP emitter on a delayed node retries against a down
               destination that recovers during teardown, after the Kafka source on another node
               has already closed, judged strictly: every record is delivered exactly once after
               START with no unconfirmed teardown delivery (three-node)
iceberg-commit-drop  Drops an Iceberg emitter while the filesystem of its staging is frozen, so the
                     commit its catalog applied waits there to remove its staging file, judged
                     by the answer to every post that waited for the commit: each must be 200, the
                     table must hold each record once and the drop must discard nothing
                     (one-node, three-node by default)
snowflake-appends  Two Snowflake emitters append every record of a client that waits for each answer,
                   while the answers of their inserts break and the emitters are moved, altered,
                   given another access token, stopped and carried through the orderly restart of
                   their node, judged by what both tables hold: the record of every completed post
                   once and unchanged, and none of a refused one (one-node, three-node by default)
elasticsearch-rollover  Moves an attached emitter while real Elasticsearch rolls over its stream.
                        Each producer acknowledgement has one exact stored event (three-node).
elasticsearch-rotation  An Elasticsearch emitter switches its mounted bearer token, moves to another
                        node and continues after that node drains, with one stored document for
                        every acknowledged reading (three-node)
bigquery-renewal  Two BigQuery emitters share a client that names a Google service account and renew
                  its access every fifteen seconds under load, through an outage of the service that
                  grants it, a withdrawn permission, a move and the drain of their node, judged
                  strictly: both tables hold every answered reading once, and every token went only
                  where Google documents it (three-node)
paused-subscriber  A freeze of the node a client subscribes through, longer than gossip takes to give
                   a silent node up and shorter than the cluster's node-unavailability timeout,
                   while the relay it follows runs on another node, judged by an exact ledger of the
                   rows the client received (three-node)
kept-connections  WebSocket and HTTP clients that send through every node while alterations replace the
                 ingestors they use and outlast their pause, on three nodes, and while thirty
                 statements pause and rebuild their domain or drop some of the ingestors that answer
                 them, judged strictly: every connection open until its client closes it, every
                 upgrade and post accepted, every frame answered as completed, and every record
                 delivered exactly once and in order (one-node, three-node by default)
kept-records  Alterations of an ingestor that reads an MQTT broker, while one node answers late and a
              time limit ends each pause before the ingestor's next copy runs, judged strictly:
              every record the broker took delivered exactly once and in order (three-node)
altered-instances  Alterations that change INSTANCES up and down on a clean-session QoS 0 MQTT
                   ingestor with ON QUIESCE BUFFER under steady load, judged strictly: every record
                   the broker took delivered exactly once (three-node)
crowded-relays  A small server that owns sixteen relays takes a burst for all of them at once from an
                acknowledged and an unacknowledged Kafka source on two other nodes, judged strictly:
                every record exactly once and no negative acknowledgement (three-node)
many-rows  A small server hands on a batch of 800,000 small records, more than it can follow at once,
           and takes one of 260,000, longer to describe than it can read at once, and one of 16,000
           records with lists, larger than it can take at once, from an unacknowledged, an
           acknowledged and another unacknowledged Kafka source, judged strictly: every record
           exactly once and no negative acknowledgement (three-node)
crowded-links  A client on another node confirms deliveries and submits batches to a server whose memory
               for what other servers send is taken, judged strictly: every confirmation and every
               submission answered, and every record exactly once (three-node)
               requires --binding-image of the product source revision
binding-rate-limit-pause  The Python binding producer against a CLIENT PRODUCER INGESTOR with PAUSE
                          through owner stop, planned relocate and owner crash, judged strictly:
                          every row delivered, exactly once through planned operations and repeated
                          only where resent after an unknown crash outcome (three-node)
                          requires --binding-image of the product source revision
crowded-sender  A small server sends a large batch to each of sixteen relays on another small server
                at once over a link held to 32 Mbit/s, from an acknowledged and an unacknowledged Kafka
                source, more than its memory for deliveries holds while the receiver takes two at a
                time, judged strictly: every record exactly once and no negative acknowledgement
                (three-node)
hostname-handover  Two hostnames pass to another domain while one node is cut off, which then
                   catches up on the release and the claim at once with every path under traffic,
                   judged strictly: the whole set of the former owner up to one instant and the
                   whole set of the new one after it, with no gap, and every record answered 200
                   delivered exactly once by the domain that owned its path (three-node)
EOF
}

if [[ "$#" -eq 0 ]]; then
    usage >&2
    exit 2
fi

command_name="$1"
shift
case "${command_name}" in
    list)
        [[ "$#" -eq 0 ]] || { usage >&2; exit 2; }
        list_scenarios
        ;;
    run)
        if [[ "$#" -eq 0 ]]; then
            printf '%s\n' 'a chaos scenario is required' >&2
            usage >&2
            exit 2
        fi
        scenario="$1"
        shift
        case "${scenario}" in
            baseline)
                exec "${script_dir}/run-baseline.sh" "$@"
                ;;
            rolling-restart)
                exec "${script_dir}/run-rolling-restart.sh" "$@"
                ;;
            leader-crash | follower-crash | ingestor-owner-crash | ingestor-instances-owner-crash | emitter-owner-crash)
                exec "${script_dir}/run-crash.sh" --scenario "${scenario}" "$@"
                ;;
            pause-resume)
                exec "${script_dir}/run-pause-resume.sh" "$@"
                ;;
            partition-recovery)
                exec "${script_dir}/run-partition-recovery.sh" "$@"
                ;;
            degraded-links)
                exec "${script_dir}/run-degraded-links.sh" "$@"
                ;;
            backup)
                exec "${script_dir}/run-backup.sh" "$@"
                ;;
            kept-connections | kept-records | altered-instances | node-file-failure)
                exec "${script_dir}/run-baseline.sh" --scenario "${scenario}" "$@"
                ;;
            stale-follower | former-owner-restart | cluster-restart)
                exec "${script_dir}/run-recovery.sh" --scenario "${scenario}" "$@"
                ;;
            stateful | repartition | database-failure | endpoints | binding-endpoints | binding-rate-limit-pause | lifetimes | domain-time | mixed-instability | backup-cycles | backup-fault | restore-fresh-cluster | restore-fault | restore-volume | graceful-stop | stopped-intake | stopped-rate-limit | rate-limit-skip | rate-limit-pause | stopped-poll | alteration-handover | key-failures | correlator-comparison | correlator-takeover | window-result | cbor-decimal | window-terminal | returning-branch | relocate-leader-loss | moved-branch | full-staging | replaced-owner | returned-replica | replaced-state | surviving-copy | missing-copy | equal-copies | replaced-replica | observed-handoff | moved-partition | moved-rows | relocated-chain | relay-holds | traded-keys | new-keys | late-switch | failed-swap | grown-topic | grown-topic-timers | second-growth | twice-grown-topic | grown-timers | restarted-partition | paused-endpoint | stopped-requests | stopped-confirmations | stopped-retry | iceberg-commit-drop | paused-subscriber | acknowledgements | inferencer-errors | state-defaults | wasm-replica-loss | wasm-reset-owner-loss | wasm-change-before-failover | wasm-state-delete | crowded-relays | many-rows | crowded-links | crowded-sender)
                exec "${script_dir}/run-baseline.sh" --scenario "${scenario}" "$@"
                ;;
            slow-replica | interrupted-copy | stale-claim | interrupted-takeover | long-catalog | snowflake-appends | elasticsearch-rollover | elasticsearch-rotation | bigquery-renewal)
                exec "${script_dir}/run-baseline.sh" --scenario "${scenario}" "$@"
                ;;
            restarted-replica | blocked-replica | stopped-owner | bound-group-stop)
                exec "${script_dir}/run-baseline.sh" --scenario "${scenario}" "$@"
                ;;
            hostname-handover | drained-expiry)
                exec "${script_dir}/run-baseline.sh" --scenario "${scenario}" "$@"
                ;;
            capability-roll | parameter-return | parameter-live | prerequisite-refusal | credential-renewal | password-rotation | user-access | user-deletion \
                | held-rows | resumed-owner | lost-relay-owner | moved-relay-order | reset-moving-keys | backup-moving-keys | missed-move | missed-inherited-move | missed-rows | lost-list-owner)
                exec "${script_dir}/run-baseline.sh" --scenario "${scenario}" "$@"
                ;;
            moved-timers | claimed-timers | stopped-timers | unplaced-reader | prometheus-exposition)
                exec "${script_dir}/run-baseline.sh" --scenario "${scenario}" "$@"
                ;;
            *)
                printf 'unknown chaos scenario: %s\n' "${scenario}" >&2
                list_scenarios >&2
                exit 2
                ;;
        esac
        ;;
    replay)
        if [[ "${1:-}" == -h || "${1:-}" == --help ]]; then
            usage
            exit 0
        fi
        if [[ "$#" -eq 0 || "$1" == -* ]]; then
            printf '%s\n' 'a run directory to replay is required' >&2
            usage >&2
            exit 2
        fi
        run_directory="$1"
        shift
        exec "${script_dir}/run-baseline.sh" --scenario mixed-instability --replay "${run_directory}" "$@"
        ;;
    suite)
        exec "${script_dir}/suite.sh" "$@"
        ;;
    cleanup)
        exec "${script_dir}/cleanup.sh" "$@"
        ;;
    self-test)
        [[ "$#" -eq 0 ]] || { usage >&2; exit 2; }
        "${script_dir}/tests/self-test.sh"
        exec "${script_dir}/tests/network-preflight-self-test.sh"
        ;;
    -h | --help | help)
        usage
        ;;
    *)
        printf 'unknown chaos command: %s\n' "${command_name}" >&2
        usage >&2
        exit 2
        ;;
esac
