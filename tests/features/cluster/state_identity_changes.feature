@state_identity_changes
Feature: A graph node is copied to its replica after a change gives it another identity
  A node keeps a graph node's state under an identity: the graph node, its unit, the schemas it uses
  and, for a deduplicator or a reorderer, its key. A change of a schema or of the key gives the graph
  node another identity, and its state starts anew. A change that is taken back gives it the first
  identity again, and so does a graph node that is dropped and created again with its name and its
  schemas.

  What a node kept under an identity ends with it. The state that starts then is offered to the graph
  node's replica, and the replica takes it, as it takes the state of a graph node the cluster has
  never seen.

  Background:
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"

  Scenario Outline: A window goes on with every row it held when its node is lost after <event>
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (tenant STRING, value I64);
      CREATE SCHEMA summary (tenant STRING, samples I64, total I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, value integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge returned-window-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR summed FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), samples = COUNT(input.value),
          total = SUM(input.value);
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "summed" is saved as placeholder "owner"
    And the first replica for scheduled "window_processor" "summed" in the last cluster status is saved as placeholder "replica"
    # Every window is complete before the change, so no row is lost to the change itself. The copies
    # made by now have higher numbers than the first ones made after the change.
    When http payloads are posted in order to node "node-1" with host "returned-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":1}
      {"tenant":"beta","value":2}
      {"tenant":"acme","value":3}
      {"tenant":"beta","value":4}
      {"tenant":"acme","value":5}
      {"tenant":"beta","value":6}
      """
    Given window processor "summed" has complete checkpoints for both branches on replica "{{replica}}" of owner "{{owner}}"
    When these Plexus commands are executed on the leader node
      """
      <change>
      """
    And these Plexus commands are executed on the leader node
      """
      <return>
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "summed" is saved as placeholder "owner"
    And the first replica for scheduled "window_processor" "summed" in the last cluster status is saved as placeholder "replica"
    When http payloads are posted in order to node "{{replica}}" with host "returned-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":10}
      {"tenant":"beta","value":100}
      {"tenant":"acme","value":20}
      {"tenant":"beta","value":200}
      """
    Then within "30s" a client of every node sees window "summed" hold 4 rows
    Given window processor "summed" has complete checkpoints for both branches on replica "{{replica}}" of owner "{{owner}}"
    When node "{{owner}}" is stopped
    Then within "90s" node "{{replica}}" eventually reports scheduled "window_processor" "summed" owner equals placeholder "replica"
    And node "{{replica}}" eventually observes a stable leader
    # A subscription waits for every node its own node counts as a member, so the stopped owner has
    # to be gone from that count first.
    And within "90s" node "{{replica}}" eventually reports status containing "raft member '{{owner}}' is not currently visible in gossip"
    When these Plexus commands are executed on node "{{replica}}"
      """
      CREATE SUBSCRIPTION continued_summaries TO summaries;
      """
    And http payloads are posted in order to node "{{replica}}" with host "returned-window-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":30}
      {"tenant":"beta","value":300}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "samples":3 | "total":60
      key={"tenant":"beta"} | "samples":3 | "total":600
      """

    Examples:
      | event                                                         | change                                                                                                                                  | return                                                                                                                                                                                                                |
      | its input schema got a field and lost it again                | BEGIN; ALTER WIRE JSON SCHEMA reading_wire ADD FIELD note string OPTIONAL; ALTER SCHEMA reading ADD FIELD note STRING OPTIONAL; COMMIT; | BEGIN; ALTER WIRE JSON SCHEMA reading_wire DROP FIELD note; ALTER SCHEMA reading DROP FIELD note; COMMIT;                                                                                                             |
      | it was dropped and created again while its domain ran         | DROP WINDOW PROCESSOR summed;                                                                                                           | CREATE WINDOW PROCESSOR summed FROM readings WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant TO summaries SET tenant = FIRST(input.tenant), samples = COUNT(input.value), total = SUM(input.value);        |
      | it was dropped and created again while its domain was stopped | STOP; DROP WINDOW PROCESSOR summed;                                                                                                     | CREATE WINDOW PROCESSOR summed FROM readings WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant TO summaries SET tenant = FIRST(input.tenant), samples = COUNT(input.value), total = SUM(input.value); START; |

  # The key of a deduplicator changes while the rest of the graph runs on. The node that runs the
  # deduplicator replaces it, and the node that keeps its copy has to follow the new key too.
  Scenario Outline: A deduplicator goes on suppressing repeats when its node is lost after <event>
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA visit (tenant STRING, visitor I64, device I64, sequence I64);
      CREATE WIRE JSON SCHEMA visit_wire MODE STRICT (
        tenant string, visitor integer, device integer, sequence integer
      );
      CREATE WIRE JSON CODEC visit_codec FROM WIRE SCHEMA visit_wire TO SCHEMA visit;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY visits SCHEMA visit PARAMETRIZED BY by_tenant;
      CREATE RELAY first_visits SCHEMA visit PARAMETRIZED BY by_tenant;
      CREATE VHOST edge changed-key-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/visits';
      CREATE HTTP ENDPOINT INGESTOR visit_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING visit_codec
        TO visits INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA seen_key (seen I64);
      CREATE DEDUPLICATOR remembered FROM visits
        DEDUPLICATE ON SCHEMA seen_key SET seen = input.visitor MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO first_visits INHERIT ALL FLUSH IMMEDIATE;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "deduplicator" "remembered" is saved as placeholder "owner"
    And the first replica for scheduled "deduplicator" "remembered" in the last cluster status is saved as placeholder "replica"
    When these Plexus commands are executed on node "{{replica}}"
      """
      CREATE SUBSCRIPTION visits_before_loss TO first_visits;
      """
    And http payloads are posted in order to node "{{replica}}" with host "changed-key-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","visitor":1,"device":11,"sequence":1}
      {"tenant":"beta","visitor":1,"device":11,"sequence":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sequence":1
      key={"tenant":"beta"} | "sequence":2
      """
    Given deduplicator "remembered" has complete checkpoints for both branches on replica "{{replica}}" of owner "{{owner}}"
    When these Plexus commands are executed on the leader node
      """
      <change>
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    # The change ran in a session of its own, and the subscription so far ended with the one before.
    When these Plexus commands are executed on node "{{replica}}"
      """
      CREATE SUBSCRIPTION visits_after_change TO first_visits;
      """
    And http payloads are posted in order to node "{{replica}}" with host "changed-key-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","visitor":2,"device":12,"sequence":3}
      {"tenant":"beta","visitor":2,"device":12,"sequence":4}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sequence":3
      key={"tenant":"beta"} | "sequence":4
      """
    Given deduplicator "remembered" has complete checkpoints for both branches on replica "{{replica}}" of owner "{{owner}}"
    When node "{{owner}}" is stopped
    Then within "90s" node "{{replica}}" eventually reports scheduled "deduplicator" "remembered" owner equals placeholder "replica"
    And node "{{replica}}" eventually observes a stable leader
    And within "90s" node "{{replica}}" eventually reports status containing "raft member '{{owner}}' is not currently visible in gossip"
    When these Plexus commands are executed on node "{{replica}}"
      """
      CREATE SUBSCRIPTION visits_after_loss TO first_visits;
      """
    # Each tenant's repeat comes before its new visit, so a repeat that was let through would arrive
    # first. It repeats the visitor and the device, so it is a repeat under either key.
    And http payloads are posted in order to node "{{replica}}" with host "changed-key-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","visitor":2,"device":12,"sequence":5}
      {"tenant":"beta","visitor":2,"device":12,"sequence":6}
      {"tenant":"acme","visitor":3,"device":13,"sequence":7}
      {"tenant":"beta","visitor":3,"device":13,"sequence":8}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sequence":7
      key={"tenant":"beta"} | "sequence":8
      """

    Examples:
      | event                                | change                                                                                                                                                                               |
      | its key changed                      | ALTER DEDUPLICATOR remembered SET DEDUPLICATE ON SCHEMA seen_key SET seen = input.device;                                                                                            |
      | its key changed and was changed back | ALTER DEDUPLICATOR remembered SET DEDUPLICATE ON SCHEMA seen_key SET seen = input.device; ALTER DEDUPLICATOR remembered SET DEDUPLICATE ON SCHEMA seen_key SET seen = input.visitor; |

  # A change of the order releases the rows held so far. The rows held after it are the ones the lost
  # node leaves to its replica.
  Scenario: A reorderer goes on holding its rows when its node is lost after its order changed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (tenant STRING, sent I64, rank I64);
      CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge changed-order-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA sent_order (sent I64);
      CREATE SCHEMA rank_order (rank I64);
      CREATE REORDERER held_notifications FROM incoming
        BY SCHEMA sent_order INHERIT sent MAX TIME 1h PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "reorderer" "held_notifications" is saved as placeholder "owner"
    And the first replica for scheduled "reorderer" "held_notifications" in the last cluster status is saved as placeholder "replica"
    When http payload is posted to node "{{replica}}" with host "changed-order-{{test_id}}.example.com" path "/notifications"
      """
      [{"tenant":"acme","sent":1,"rank":9},{"tenant":"beta","sent":1,"rank":9}]
      """
    Then within "30s" a client of every node sees reorderer "held_notifications" hold 2 rows
    Given reorderer "held_notifications" has complete checkpoints for both branches on replica "{{replica}}" of owner "{{owner}}"
    When these Plexus commands are executed on the leader node
      """
      ALTER REORDERER held_notifications SET BY SCHEMA rank_order INHERIT rank;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    And within "30s" a client of every node sees reorderer "held_notifications" hold 0 rows
    # Both rows of a tenant come in one message, so its branch takes them at once and its first copy
    # holds both. After two messages, that copy could still lack the second row.
    When http payload is posted to node "{{replica}}" with host "changed-order-{{test_id}}.example.com" path "/notifications"
      """
      [{"tenant":"acme","sent":2,"rank":8},{"tenant":"beta","sent":2,"rank":6},{"tenant":"acme","sent":3,"rank":7},{"tenant":"beta","sent":3,"rank":5}]
      """
    Then within "30s" a client of every node sees reorderer "held_notifications" hold 4 rows
    Given reorderer "held_notifications" has complete checkpoints for both branches on replica "{{replica}}" of owner "{{owner}}"
    # A node that stops cuts the rows it holds and publishes that too. From here the replica keeps the
    # copies it has, as if its owner had crashed.
    When runtime state replicas stop following their owners
    And node "{{owner}}" is stopped
    Then within "90s" node "{{replica}}" eventually reports scheduled "reorderer" "held_notifications" owner equals placeholder "replica"
    And node "{{replica}}" eventually observes a stable leader
    And within "90s" node "{{replica}}" eventually reports status containing "raft member '{{owner}}' is not currently visible in gossip"
    Given client "reader" is connected to node "{{replica}}" with cluster seeds
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 4 rows
    When these Plexus commands are executed on node "{{replica}}"
      """
      CREATE SUBSCRIPTION released_notifications TO ordered;
      ALTER REORDERER held_notifications SET MAX TIME 1ms;
      """
    Then within "60s" the relay subscription receives payloads keeping the order of each key
      """
      key={"tenant":"acme"} | "sent":3
      key={"tenant":"acme"} | "sent":2
      key={"tenant":"beta"} | "sent":3
      key={"tenant":"beta"} | "sent":2
      """
