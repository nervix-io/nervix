@returned_replica_acknowledgement
Feature: A replica acknowledges its copy again once the owner it lost is back
  A domain can keep how far its Kafka ingestor has read, and a second node keeps a copy of that
  position. After every record the ingestor waits until the second node has acknowledged the new
  position, and only then reads on. When the two nodes lose each other just then, for long enough
  that membership drops the ingestor's node, the acknowledgement ends undelivered. Nothing else
  would bring it back: the ingestor's node offers each position once, and it has no newer one to
  offer while it waits. So the second node acknowledges the newest position it holds again as soon
  as the ingestor's node is back.

  # The leader is cordoned, so the ingestor's node and its replica are the two other nodes. The
  # leader goes on hearing both, so nothing moves while the two are apart. The whole graph runs on
  # the ingestor's node, so the lost link carries nothing but the copy of the position, and the
  # snapshot interval is an hour, so no periodic save takes part either.
  Background:
    Given Kafka is running
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 1 and snapshot interval "1h"
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "kept_position_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "kept_position_out_{{test_id}}" is observed
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "replica"
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE {{leader}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kept_position
        FROM kafka_main TOPIC 'kept_position_in_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM events
        TO kafka_main TOPIC 'kept_position_out_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      RELOCATE INGESTOR kept_position ONTO NODE {{owner}} IGNORE PREFERENCES;
      RELOCATE RELAY events ONTO NODE {{owner}} IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE {{owner}} IGNORE PREFERENCES;
      START AT NOW;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=kept_position unit=instance:0 owner={{owner}} replicas={{replica}}
      """
    # The second record is read only once the first one's position is acknowledged, so from here on
    # the replica follows the ingestor.
    When Kafka message is published to topic "kept_position_in_{{test_id}}"
      """
      {"seq":1}
      """
    And Kafka message is published to topic "kept_position_in_{{test_id}}"
      """
      {"seq":2}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      {"seq":2}
      """
    When every replica acknowledgement node "{{replica}}" returns to node "{{owner}}" is held before it is sent
    And Kafka message is published to topic "kept_position_in_{{test_id}}"
      """
      {"seq":3}
      """
    Then a replica acknowledgement node "{{replica}}" returns to node "{{owner}}" waits before it is sent
    When application health probes from node "{{owner}}" to node "{{replica}}" fail
    And application health probes from node "{{replica}}" to node "{{owner}}" fail
    And gossip exchanges involving node "{{owner}}" are blocked with a "5s" send delay
    Then within "60s" node "{{replica}}" omits node "{{owner}}" from its live interconnect targets
    And within "60s" node "{{owner}}" omits node "{{replica}}" from its live interconnect targets
    When every replica acknowledgement node "{{replica}}" returns to node "{{owner}}" is released to be sent
    Then a replica acknowledgement node "{{replica}}" returned to node "{{owner}}" ended undelivered

  Scenario: A Kafka ingestor reads on after the acknowledgement it waits for was lost with the link to its replica
    When gossip exchanges involving node "{{owner}}" are restored
    And application health probes from node "{{owner}}" to node "{{replica}}" are restored
    And application health probes from node "{{replica}}" to node "{{owner}}" are restored
    And Kafka message is published to topic "kept_position_in_{{test_id}}"
      """
      {"seq":4}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":3}
      {"seq":4}
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then the last command output contains
      """
      every message in motion finished
      """

  Scenario: A STOP ends after the acknowledgement it waits for was lost with the link to the replica
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "60s" DESCRIBE DOMAIN on the leader node contains
      """
      {{owner}}: acknowledgements still on their way to their source (1)
      """
    And the background Plexus execution is still running after "2s"
    When gossip exchanges involving node "{{owner}}" are restored
    And application health probes from node "{{owner}}" to node "{{replica}}" are restored
    And application health probes from node "{{replica}}" to node "{{owner}}" are restored
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      every message in motion finished
      """
    # The position the stop waited for is kept, so no record comes out twice.
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And Kafka message is published to topic "kept_position_in_{{test_id}}"
      """
      {"seq":4}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":3}
      {"seq":4}
      """
