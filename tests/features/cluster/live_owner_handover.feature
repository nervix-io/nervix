@live_owner_handover
Feature: A live node that was declared gone hands over the work it holds rows for
  A node can answer so late that the other nodes think it is gone and move its work elsewhere,
  although it still runs. Once it learns of the move, it lets go of that work. A processor that
  holds rows, or whose error arm collected some, then delivers them into the relay it writes into,
  although the same move takes that relay from the node too: the node closes the relay only after the
  processor has ended, and gives it up only after the relay has passed the rows on. So the move ends,
  every row arrives once in its own branch, a source that waits for a row's acknowledgement hears
  that it completed, and the domain goes on.

  Scenario Outline: A live node gives up <processor> together with the relay it writes into and delivers the rows it held
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA handover_event ( id STRING, tenant STRING, v I64 );
      CREATE WIRE JSON SCHEMA handover_event_wire MODE STRICT (
        id string,
        tenant string,
        v integer
      );
      CREATE WIRE JSON CODEC handover_event_codec
        FROM WIRE SCHEMA handover_event_wire
        TO SCHEMA handover_event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE SCHEMA event_key ( id STRING );
      CREATE RELAY handover_input SCHEMA handover_event PARAMETRIZED BY by_tenant;
      CREATE RELAY handover_output SCHEMA handover_event PARAMETRIZED BY by_tenant;
      CREATE RELAY handover_other SCHEMA handover_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge handover-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT unacknowledged_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT acknowledged_ingress ON edge PATH '/acknowledged-events';
      CREATE HTTP ENDPOINT INGESTOR unacknowledged_ingestor
        FROM unacknowledged_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING handover_event_codec
        TO handover_input
          INHERIT ALL
          PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR acknowledged_ingestor
        FROM acknowledged_ingress MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING handover_event_codec
        TO handover_input
          INHERIT ALL
          PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE <kind> handover_step FROM handover_input <body>;
      START;
      RELOCATE <kind> handover_step, RELAY handover_input, RELAY handover_output, RELAY handover_other ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "name=handover_step owner=node-3"
    And node "node-1" eventually reports status containing "kind=relay name=handover_input owner=node-3"
    And node "node-1" eventually reports status containing "kind=relay name=handover_output owner=node-3"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION handover_seen TO handover_output;
      """
    # The two sources send rows of the two branches in turn. Each acknowledged post waits for its
    # answer as long as the processor holds its row.
    And http payload is posted to node "node-1" with host "handover-{{test_id}}.example.com" path "/events"
      """
      {"id":"u-1","tenant":"acme","v":0}
      """
    And endpoint request "a-1" is posted on node "node-1" host "handover-{{test_id}}.example.com" path "/acknowledged-events"
      """
      {"id":"a-1","tenant":"beta","v":0}
      """
    And http payload is posted to node "node-1" with host "handover-{{test_id}}.example.com" path "/events"
      """
      {"id":"u-2","tenant":"beta","v":0}
      """
    And endpoint request "a-2" is posted on node "node-1" host "handover-{{test_id}}.example.com" path "/acknowledged-events"
      """
      {"id":"a-2","tenant":"acme","v":0}
      """
    Then node "node-3" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      target_kind="RELAY"
      target="handover_input"
      direction="received"
      relay="handover_input"
      """
    # The other nodes take node-3 for gone and move everything off it, while it runs on.
    When application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-2" to node "node-3" fail
    Then within "60s" node "node-1" reports no scheduled work on "node-3"
    When application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-2" to node "node-3" are restored
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "id":"u-1"
      key={"tenant":"beta"} | "id":"a-1"
      key={"tenant":"beta"} | "id":"u-2"
      key={"tenant":"acme"} | "id":"a-2"
      """
    And the relay subscription does not receive a payload within "2s"
    And endpoint request "a-1" answers HTTP 200 with "completed" cause "none"
    And endpoint request "a-2" answers HTTP 200 with "completed" cause "none"
    # A later change applies, and rows pass through the processor on its new node. The change runs in
    # a session of its own, so the subscription starts again after it.
    And within "60s" these Plexus commands complete on node "node-1"
      """
      ALTER <kind> handover_step <later_change>;
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION handover_seen_later TO handover_output;
      """
    And http payload is accepted within "30s" by node "node-1" with host "handover-{{test_id}}.example.com" path "/events"
      """
      {"id":"u-3","tenant":"acme","v":0}
      """
    And http payload is accepted within "30s" by node "node-1" with host "handover-{{test_id}}.example.com" path "/events"
      """
      {"id":"u-4","tenant":"beta","v":0}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "id":"u-3"
      key={"tenant":"beta"} | "id":"u-4"
      """
    And the relay subscription does not receive a payload within "2s"
    And within "60s" these Plexus commands complete on node "node-1"
      """
      STOP;
      """

    Examples:
      | processor                                        | kind         | body                                                                                                                                                                                                                                       | later_change                                                                                                                                                                |
      | a junction                                       | JUNCTION     | PARAMETRIZED BY by_tenant TO handover_output INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB                                                                                                                                                 | REPLACE ROUTE TO handover_output INHERIT ALL FLUSH IMMEDIATE                                                                                                                |
      | a deduplicator                                   | DEDUPLICATOR | DEDUPLICATE ON SCHEMA event_key INHERIT id MAX TIME 10m PARAMETRIZED BY by_tenant TO handover_output INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB                                                                                         | REPLACE ROUTE TO handover_output INHERIT ALL FLUSH IMMEDIATE                                                                                                                |
      | a junction whose own error arm sends             | JUNCTION     | COLLECT FOR 1h MAX BATCH SIZE 1MiB FILTER WHERE 10 / input.v > 0 PARAMETRIZED BY by_tenant ON EVALUATION ERROR SEND TO handover_output SET id = input.id, tenant = input.tenant, v = input.v TO handover_other INHERIT ALL FLUSH IMMEDIATE | DROP COLLECT                                                                                                                                                                |
      | a junction whose route's error arm collects rows | JUNCTION     | PARAMETRIZED BY by_tenant TO handover_other INHERIT ALL SET v = 10 / input.v FLUSH EACH 1h MAX BATCH SIZE 1MiB ON ANY ERROR SEND TO handover_output SET id = input.id, tenant = input.tenant, v = input.v                                  | REPLACE ROUTE TO handover_other INHERIT ALL SET v = 10 / input.v FLUSH IMMEDIATE ON ANY ERROR SEND TO handover_output SET id = input.id, tenant = input.tenant, v = input.v |

  # The node also gives up the list of the branches, whose next keeper the other nodes follow before
  # this node has made the move, and the relay between the two processors, whose reader stays on a
  # node that has made it already.
  @live_owner_handover_late
  Scenario: A live node that makes the move after the others hands the rows of four branches to a reader on another node
    Given runtime replication is configured with replica count 2 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT mostly_three DOMAIN WIDE PREFER NODES WHERE node.name = 'node-3';
      BEGIN;
      CREATE SCHEMA handover_event ( id STRING, tenant STRING, v I64 );
      CREATE WIRE JSON SCHEMA handover_event_wire MODE STRICT (
        id string,
        tenant string,
        v integer
      );
      CREATE WIRE JSON CODEC handover_event_codec
        FROM WIRE SCHEMA handover_event_wire
        TO SCHEMA handover_event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY delayed_input SCHEMA handover_event UNPARAMETRIZED;
      CREATE RELAY delayed_output SCHEMA handover_event UNPARAMETRIZED;
      CREATE JUNCTION delayed_step FROM delayed_input UNPARAMETRIZED TO delayed_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE RELAY handover_input SCHEMA handover_event PARAMETRIZED BY by_tenant;
      CREATE RELAY handover_output SCHEMA handover_event PARAMETRIZED BY by_tenant;
      CREATE RELAY handover_final SCHEMA handover_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge handover-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT unacknowledged_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT acknowledged_ingress ON edge PATH '/acknowledged-events';
      CREATE HTTP ENDPOINT INGESTOR unacknowledged_ingestor
        FROM unacknowledged_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING handover_event_codec
        TO handover_input
          INHERIT ALL
          PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR acknowledged_ingestor
        FROM acknowledged_ingress MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING handover_event_codec
        TO handover_input
          INHERIT ALL
          PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE JUNCTION handover_step FROM handover_input
        PARAMETRIZED BY by_tenant TO handover_output INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE JUNCTION handover_reader FROM handover_output
        PARAMETRIZED BY by_tenant TO handover_final INHERIT ALL FLUSH IMMEDIATE;
      COMMIT;
      START;
      RELOCATE JUNCTION handover_reader, RELAY handover_final ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "name=handover_reader owner=node-2"
    And node "node-1" eventually reports status containing "name=handover_step owner=node-3 replicas=node-"
    And node "node-1" eventually reports status containing "kind=relay name=handover_input owner=node-3"
    And node "node-1" eventually reports status containing "kind=relay name=handover_output owner=node-3"
    And node "node-1" eventually reports status containing "name=delayed_step owner=node-3 replicas=node-"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION handover_seen TO handover_final;
      """
    And http payload is posted to node "node-1" with host "handover-{{test_id}}.example.com" path "/events"
      """
      {"id":"u-1","tenant":"acme","v":0}
      """
    And endpoint request "a-1" is posted on node "node-1" host "handover-{{test_id}}.example.com" path "/acknowledged-events"
      """
      {"id":"a-1","tenant":"beta","v":0}
      """
    And http payload is posted to node "node-1" with host "handover-{{test_id}}.example.com" path "/events"
      """
      {"id":"u-2","tenant":"coro","v":0}
      """
    And endpoint request "a-2" is posted on node "node-1" host "handover-{{test_id}}.example.com" path "/acknowledged-events"
      """
      {"id":"a-2","tenant":"dune","v":0}
      """
    And http payload is posted to node "node-1" with host "handover-{{test_id}}.example.com" path "/events"
      """
      {"id":"u-3","tenant":"beta","v":0}
      """
    And endpoint request "a-3" is posted on node "node-1" host "handover-{{test_id}}.example.com" path "/acknowledged-events"
      """
      {"id":"a-3","tenant":"acme","v":0}
      """
    Then node "node-3" observability metric "nervix_messages_total" with labels eventually equals 6
      """
      target_kind="RELAY"
      target="handover_input"
      direction="received"
      relay="handover_input"
      """
    # The next keeper of the branch list has to know the branches before the loss.
    Given client "checkpoint" is connected to the leader node
    When client "checkpoint" executes these Plexus commands
      """
      SYNC IN MEMORY TO ALL REPLICAS CANCEL AFTER 60s;
      """
    # The move reaches node-3 at once, but one of its other parts keeps it from making it.
    Given every entity swap in domain "{{domain}}" on node "node-3" fails while replacing junction "delayed_step"
    When application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-2" to node "node-3" fail
    Then within "60s" node "node-1" reports no scheduled work on "node-3"
    When application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-2" to node "node-3" are restored
    Then within "60s" node "node-1" eventually reports status containing "kind=ingestor name=unacknowledged_ingestor owner=- replicas=node-2,node-3"
    When physical time passes for "3s"
    And entity swaps in domain "{{domain}}" on node "node-3" stop failing
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "id":"u-1"
      key={"tenant":"beta"} | "id":"a-1"
      key={"tenant":"coro"} | "id":"u-2"
      key={"tenant":"dune"} | "id":"a-2"
      key={"tenant":"beta"} | "id":"u-3"
      key={"tenant":"acme"} | "id":"a-3"
      """
    And the relay subscription does not receive a payload within "2s"
    And endpoint request "a-1" answers HTTP 200 with "completed" cause "none"
    And endpoint request "a-2" answers HTTP 200 with "completed" cause "none"
    And endpoint request "a-3" answers HTTP 200 with "completed" cause "none"
    And within "60s" these Plexus commands complete on node "node-1"
      """
      STOP;
      """
