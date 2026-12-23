@returned_state_identity
Feature: A graph node that becomes what it was before is copied to its replica again
  A node keeps a graph node's state under an identity: the graph node, its unit and the schemas it
  uses. A schema change gives the graph node another identity, and its state starts anew. A change
  that is taken back gives it the first identity again, and so does a graph node that is dropped and
  created again with its name and its schemas.

  What a node kept under that identity ended with it. The state that starts now is offered to the
  graph node's replica, and the replica takes it, as it takes the state of a graph node the cluster
  has never seen.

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
    # Every window is complete before the change, so no row is lost to the change itself. The nodes
    # hold more of the window now than they will right after the change.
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

  # Each offset the domain keeps for the ingestor counts as committed once the ingestor's replica
  # holds it, and the ingestor reads its next record after that.
  Scenario: A Kafka ingestor goes on committing its domain offsets after it was dropped and created again while its domain was stopped
    Given Kafka is running
    And Kafka topic "returned_offsets_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (value I32, tenant STRING);
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (value integer, tenant string);
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_ingress CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_ingress TOPIC 'returned_offsets_{{test_id}}'
          OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And Kafka message is published to topic "returned_offsets_{{test_id}}"
      """
      {"value":1,"tenant":"acme"}
      """
    Then cluster observability metric "nervix_ingestor_transport_acknowledgements_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      ingestor="metric_ingestor"
      operation="acknowledge"
      outcome="succeeded"
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      DROP INGESTOR metric_ingestor;
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_ingress TOPIC 'returned_offsets_{{test_id}}'
          OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      CREATE SUBSCRIPTION raw_metrics_subscription TO raw_metrics;
      """
    And these Kafka messages are rapidly published to topic "returned_offsets_{{test_id}}"
      """
      {"value":2,"tenant":"acme"}
      {"value":3,"tenant":"beta"}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      "value":2
      "value":3
      """
    When the CLI backs up "domain {{domain}} --timeout 60s" from node "node-1" into "offsets.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "offsets.nvxb" as json
    Then the described backup records Kafka domain offset 3 for ingestor "metric_ingestor"
