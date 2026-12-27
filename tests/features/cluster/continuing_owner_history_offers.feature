@continuing_owner_history_offers
Feature: A Kafka ingestor reads on after its owner goes on with a new numbering
  A domain can keep how far its Kafka ingestor has read, and a second node keeps a copy of that
  position. After every record the ingestor waits until the second node has confirmed the new
  position, and only then reads on. When the cluster takes the ingestor away from its owner and
  gives it right back while the owner skipped the schedule in between, the owner keeps running the
  ingestor in a later copy numbering. Earlier confirmations no longer count, so the owner offers
  its current position again under the new numbering and the ingestor reads on.

  Background:
    Given Kafka is running
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 1 and snapshot interval "1h"
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "continuing_owner_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "continuing_owner_out_{{test_id}}" is observed
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "replica"
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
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
        FROM kafka_main TOPIC 'continuing_owner_in_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM events
        TO kafka_main TOPIC 'continuing_owner_out_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT ingestor_with_events FROM kept_position TO events REQUIRE COLOCATION;
      RELOCATE INGESTOR kept_position ONTO NODE {{owner}} IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE {{owner}} IGNORE PREFERENCES;
      START AT NOW;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=kept_position unit=instance:0 owner={{owner}} replicas={{replica}}
      """
    # Confirm that the replica follows the ingestor before cordoning it from taking over ownership.
    When Kafka message is published to topic "continuing_owner_in_{{test_id}}"
      """
      {"seq":1}
      """
    And Kafka message is published to topic "continuing_owner_in_{{test_id}}"
      """
      {"seq":2}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      {"seq":2}
      """
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE {{replica}};
      """

  Scenario: A Kafka ingestor reads on after its unit went away and came back while its server skipped the schedule in between
    # Hold the replica's confirmation of record 3 so the ingestor waits for replica quorum.
    When every replica acknowledgement node "{{replica}}" returns to node "{{owner}}" is held before it is sent
    And Kafka message is published to topic "continuing_owner_in_{{test_id}}"
      """
      {"seq":3}
      """
    Then a replica acknowledgement node "{{replica}}" returns to node "{{owner}}" waits before it is sent
    # Pause runtime installation on the owner and replica so neither installs the intermediate
    # unplaced schedule, then cut the owner off from the leader and replica so the cluster marks
    # it unavailable (unplacing the ingestor). Restore the link so the ingestor comes back on the
    # owner with a new copy numbering, and uncordon the replica so the final schedule gives the
    # ingestor back the exact same owner and replica before either node resumes installing
    # schedules.
    When runtime installation on node "{{owner}}" is paused
    And runtime installation on node "{{replica}}" is paused
    And application health probes from node "{{leader}}" to node "{{owner}}" fail
    And application health probes from node "{{replica}}" to node "{{owner}}" fail
    And gossip exchanges involving node "{{owner}}" are blocked with a "5s" send delay
    Then within "60s" node "{{leader}}" eventually reports scheduled "ingestor" "kept_position" with "owner=-"
    When gossip exchanges involving node "{{owner}}" are restored
    And application health probes from node "{{leader}}" to node "{{owner}}" are restored
    And application health probes from node "{{replica}}" to node "{{owner}}" are restored
    Then within "60s" node "{{leader}}" eventually reports scheduled "ingestor" "kept_position" owner equals placeholder "owner"
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE {{replica}};
      """
    Then within "60s" node "{{leader}}" eventually reports scheduled "ingestor" "kept_position" owner equals placeholder "owner"
    And within "60s" node "{{leader}}" eventually reports scheduled "ingestor" "kept_position" with "replicas={{replica}}"
    # Release runtime installation on the replica and owner so both jump straight into the new
    # copy numbering with the same placement, then release the held confirmation from the earlier
    # numbering (which no longer counts).
    When runtime installation on node "{{replica}}" is released
    And runtime installation on node "{{owner}}" is released
    And every replica acknowledgement node "{{replica}}" returns to node "{{owner}}" is released to be sent
    And Kafka message is published to topic "continuing_owner_in_{{test_id}}"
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
