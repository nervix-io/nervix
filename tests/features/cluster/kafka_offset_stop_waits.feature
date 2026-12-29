@kafka_offset_stop_waits
Feature: A server finishes DROP INGESTOR and STOP ENFORCE AFTER while a Kafka ingestor waits for a replica
  A Kafka ingestor with OFFSET BY DOMAIN waits until its state replicas confirm each committed
  reading position. When the ingestor is dropped after a replica already withdrew its copy, or when
  an enforced stop reaches its deadline while the replica is gone, nobody will confirm that
  position. The server must still finish stopping the ingestor so the statement succeeds and later
  cluster changes apply on every node.

  Background:
    Given Kafka is running
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 1 and snapshot interval "1h"
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "offset_stop_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "offset_stop_out_{{test_id}}" is observed
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "replica"
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 15s;
      CORDON NODE {{leader}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      """

  Scenario: DROP INGESTOR finishes on a healthy cluster when the replica applies the drop first
    When these Plexus commands are executed on node "{{leader}}"
      """
      CREATE KAFKA TOPIC INGESTOR kept_position
        FROM kafka_main TOPIC 'offset_stop_in_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM events
        TO kafka_main TOPIC 'offset_stop_out_{{test_id}}'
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
    When Kafka message is published to topic "offset_stop_in_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      """
    And within "30s" node "{{owner}}" observability metric "nervix_ingestor_transport_acknowledgements_total" with labels eventually equals 1
      """
      ingestor="kept_position"
      connector="KAFKA"
      entity="TOPIC"
      operation="acknowledge"
      outcome="succeeded"
      """
    # Hold the owner's runtime installation so the replica applies DROP INGESTOR and withdraws its
    # state copy first, then publish another record whose offset commit waits for that replica.
    When runtime installation on node "{{owner}}" is paused
    And these Plexus commands begin executing in the background on node "{{leader}}" as "drop"
      """
      DROP INGESTOR kept_position;
      """
    Then node "{{owner}}" reaches its runtime installation pause
    And within "30s" node "{{replica}}" applied the authoritative revision node "{{leader}}" applied
    When Kafka message is published to topic "offset_stop_in_{{test_id}}"
      """
      {"seq":2}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"seq":2}
      """
    And within "30s" node "{{owner}}" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 2
      """
      domain="{{domain}}"
      ingestor="kept_position"
      connector="KAFKA"
      entity="TOPIC"
      outcome="acknowledged"
      """
    When runtime installation on node "{{owner}}" is released
    Then within "30s" background Plexus execution "drop" reaches a successful outcome
    And within "30s" these Plexus commands complete on node "{{leader}}"
      """
      CREATE RELAY created_after_drop SCHEMA event UNPARAMETRIZED;
      """
    And within "30s" node "{{owner}}" answers node "{{leader}}" the revisions node "{{leader}}" made ready
    And within "30s" node "{{replica}}" answers node "{{leader}}" the revisions node "{{leader}}" made ready

  Scenario: DROP INGESTOR finishes on a returning former owner after takeover and drop
    When these Plexus commands are executed on node "{{leader}}"
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
      CREATE KAFKA TOPIC INGESTOR kept_position
        FROM kafka_main TOPIC 'offset_stop_in_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM events
        TO kafka_main TOPIC 'offset_stop_out_{{test_id}}'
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
    When Kafka message is published to topic "offset_stop_in_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      """
    When runtime installation on node "{{owner}}" is paused
    And application health probes from node "{{leader}}" to node "{{owner}}" fail
    And application health probes from node "{{owner}}" to node "{{leader}}" fail
    And application health probes from node "{{replica}}" to node "{{owner}}" fail
    And application health probes from node "{{owner}}" to node "{{replica}}" fail
    And gossip exchanges involving node "{{owner}}" are blocked with a "0s" send delay
    And consensus connectivity for node "{{owner}}" is blocked
    Then within "60s" node "{{owner}}" omits node "{{replica}}" from its live interconnect targets
    When Kafka message is published to topic "offset_stop_in_{{test_id}}"
      """
      {"seq":2}
      """
    Then within "60s" node "{{leader}}" eventually reports scheduled "ingestor" "kept_position" owner "{{replica}}"
    And within "60s" the observed broker receives exactly these payloads
      """
      {"seq":2}
      {"seq":2}
      """
    When these Plexus commands are executed on node "{{leader}}"
      """
      DROP INGESTOR kept_position;
      """
    And gossip exchanges involving node "{{owner}}" are restored
    And consensus connectivity for node "{{owner}}" is restored
    And application health probes from node "{{leader}}" to node "{{owner}}" are restored
    And application health probes from node "{{owner}}" to node "{{leader}}" are restored
    And application health probes from node "{{replica}}" to node "{{owner}}" are restored
    And application health probes from node "{{owner}}" to node "{{replica}}" are restored
    Then within "60s" node "{{owner}}" applied the authoritative revision node "{{leader}}" applied
    When runtime installation on node "{{owner}}" is released
    Then within "60s" node "{{owner}}" answers node "{{leader}}" the revisions node "{{leader}}" made ready
    And within "60s" these Plexus commands complete on node "{{leader}}"
      """
      CREATE RELAY created_after_return_drop SCHEMA event UNPARAMETRIZED;
      """
    And within "30s" node "{{owner}}" answers node "{{leader}}" the revisions node "{{leader}}" made ready

  Scenario Outline: STOP ENFORCE AFTER finishes while a lost replica confirms nothing (<mode_name>)
    When these Plexus commands are executed on node "{{leader}}"
      """
      CREATE KAFKA TOPIC INGESTOR kept_position
        FROM kafka_main TOPIC 'offset_stop_in_{{test_id}}'
        OFFSET BY DOMAIN <ack_clause>
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM events
        TO kafka_main TOPIC 'offset_stop_out_{{test_id}}'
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
    When Kafka message is published to topic "offset_stop_in_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      """
    And within "30s" node "{{owner}}" observability metric "nervix_ingestor_transport_acknowledgements_total" with labels eventually equals 1
      """
      ingestor="kept_position"
      connector="KAFKA"
      entity="TOPIC"
      operation="acknowledge"
      outcome="succeeded"
      """
    # Hold replica acknowledgements until the owner is waiting on seq=2's replica confirmation,
    # then stop the replica and start STOP ENFORCE AFTER 2s before NODE_UNAVAILABILITY_TIMEOUT
    # (15s) can drop the replica from the schedule.
    When every replica acknowledgement node "{{replica}}" returns to node "{{owner}}" is held before it is sent
    And Kafka message is published to topic "offset_stop_in_{{test_id}}"
      """
      {"seq":2}
      """
    Then a replica acknowledgement node "{{replica}}" returns to node "{{owner}}" waits before it is sent
    When node "{{replica}}" is stopped
    And these Plexus commands begin executing in the background on node "{{leader}}" as "enforced_stop"
      """
      STOP ENFORCE AFTER 2s;
      """
    Then within "30s" background Plexus execution "enforced_stop" reaches a successful outcome
    And within "30s" these Plexus commands complete on node "{{leader}}"
      """
      CREATE RELAY created_after_enforced_stop SCHEMA event UNPARAMETRIZED;
      """
    And within "30s" node "{{owner}}" answers node "{{leader}}" the revisions node "{{leader}}" made ready
    # Bring the lost replica back and verify every node converges on the stopped domain and later change.
    When every replica acknowledgement node "{{replica}}" returns to node "{{owner}}" is released to be sent
    And node "{{replica}}" is started
    Then within "60s" node "{{replica}}" answers node "{{leader}}" the revisions node "{{leader}}" made ready

    Examples:
      | mode_name           | ack_clause                                                            |
      | MODE NO ACK         | MODE NO ACK                                                           |
      | MODE ACK SEQUENTIAL | MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s |
