@restarted_replica_offers
Feature: A replica that restarted hears about new copies again
  A node that keeps the copy of a graph node's state can't always take a new one. It then answers
  that it is not ready, and the graph node's owner tells it about no newer copy until it says that
  it is ready again. When the replica's node restarts in between, its new run knows nothing of that
  answer, so it has nothing to take back. What the earlier run said must not count for the new one:
  its owner tells it about every newer copy, a window it takes over has every row, and an ingestor
  that waits for the replica to confirm its position reads on.

  # The leader is cordoned and the domain prefers one node, so that node runs the whole graph and
  # keeps the parametrizer's partition, and the third node keeps every copy. The third node is back
  # long before the cluster would give it up, so no schedule leaves it out in between.
  Background:
    Given Kafka is running
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And runtime state replicas decline every offer
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "restarted_replica_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "restarted_replica_out_{{test_id}}" is observed
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "replica"
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 5m;
      CORDON NODE {{leader}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT first_home DOMAIN WIDE PREFER NODES WHERE node.name = '{{owner}}';
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kept_position
        FROM kafka_main TOPIC 'restarted_replica_in_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM events
        TO kafka_main TOPIC 'restarted_replica_out_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE SCHEMA reading ( tenant STRING, value I64 );
      CREATE SCHEMA summary ( tenant STRING, samples I64, total I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge restarted-replica-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR kept_window FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), samples = COUNT(input.value),
          total = SUM(input.value);
      START AT NOW;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=ingestor name=kept_position unit=instance:0 owner={{owner}} replicas={{replica}}
      """
    And the last command output contains
      """
      kind=window_processor name=kept_window owner={{owner}} replicas={{replica}}
      """
    # The owner tells the replica about a copy of each state and hears that it can't take them yet.
    # The replica then restarts, and nothing keeps its new run from taking copies.
    When Kafka message is published to topic "restarted_replica_in_{{test_id}}"
      """
      {"seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "restarted-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":10}
      """
    Then within "60s" the owner of ingestor "kept_position" has heard that node "{{replica}}" can't take its copies yet
    And within "60s" the owner of window processor "kept_window" has heard that node "{{replica}}" can't take its copies yet
    When node "{{replica}}" is stopped
    And runtime state replicas take offers again
    And node "{{replica}}" is started

  Scenario: A window whose replica restarted before it could take a copy goes on with every row once its owner is lost
    Given client "reader" is connected to node "{{leader}}" with cluster seeds
    When http payload is posted to node "{{leader}}" with host "restarted-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":20}
      """
    And http payload is posted to node "{{leader}}" with host "restarted-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":100}
      """
    Then within "60s" client "reader" sees window "kept_window" hold 3 rows
    # A replica that starts fetches what its owner holds by then, whatever its owner tells it. Once
    # that has happened, it learns of a newer copy only from its owner.
    Given window processor "kept_window" has complete checkpoints for both branches on replica "{{replica}}" of owner "{{owner}}"
    When http payload is posted to node "{{leader}}" with host "restarted-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":200}
      """
    Then within "60s" client "reader" sees window "kept_window" hold 4 rows
    Given window processor "kept_window" has complete checkpoints for both branches on replica "{{replica}}" of owner "{{owner}}"
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
      """
    And node "{{owner}}" is stopped
    Then within "90s" node "{{leader}}" eventually reports scheduled "window_processor" "kept_window" owner equals placeholder "replica"
    And within "60s" client "reader" sees window "kept_window" hold 4 rows
    # A subscription waits for every node its own node counts as a member, so the stopped owner has
    # to be gone from that count first.
    And within "90s" node "{{leader}}" eventually reports status containing "raft member '{{owner}}' is not currently visible in gossip"
    When these Plexus commands are executed on node "{{leader}}"
      """
      CREATE SUBSCRIPTION taken_over_summaries TO summaries;
      """
    And http payload is posted to node "{{leader}}" with host "restarted-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":300}
      """
    And http payload is posted to node "{{leader}}" with host "restarted-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":30}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "samples":3 | "total":60
      key={"tenant":"beta"} | "samples":3 | "total":600
      """

  # The ingestor reads a record only once its replica has confirmed the position after the one
  # before. The first record's position is confirmed by what the replica fetches as it starts, and
  # every later one only because its owner tells it about that position.
  Scenario: An ingestor whose replica restarted before it could confirm a position reads on
    When Kafka message is published to topic "restarted_replica_in_{{test_id}}"
      """
      {"seq":2}
      """
    And Kafka message is published to topic "restarted_replica_in_{{test_id}}"
      """
      {"seq":3}
      """
    And Kafka message is published to topic "restarted_replica_in_{{test_id}}"
      """
      {"seq":4}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      {"seq":2}
      {"seq":3}
      {"seq":4}
      """
