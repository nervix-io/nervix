@returning_ingestor_owner
Feature: A server that lost its Kafka ingestor while it was cut off takes part in the cluster again
  A domain can keep how far its Kafka ingestor has read, and a second server keeps a copy of that
  position. After every record the ingestor waits until the second server has the new position. A
  server that loses the others may still reach Kafka. Its ingestor then reads one more record, hands
  it on and waits. When the cluster takes the ingestor from it in the meantime, nobody confirms that
  position any more. Once the server is back it stops its ingestor all the same, runs the cluster's
  schedule and holds up no later change.

  # The leader is cordoned, so the ingestor's server and its replica are the two others. The whole
  # graph runs on the ingestor's server, so a server that is cut off still hands its records on. The
  # snapshot interval is an hour, so no periodic save takes part.
  Background:
    Given Kafka is running
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 1 and snapshot interval "1h"
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "lost_ingestor_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "lost_ingestor_out_{{test_id}}" is observed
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
        FROM kafka_main TOPIC 'lost_ingestor_in_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM events
        TO kafka_main TOPIC 'lost_ingestor_out_{{test_id}}'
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
    When Kafka message is published to topic "lost_ingestor_in_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      """

  Scenario Outline: The former owner of an ingestor that waits for a confirmation stops it after <missed>
    # A server that is cut off learns of no schedule. The pause makes sure of it for one that a
    # connection opened before the cut still carries.
    When runtime installation on node "{{owner}}" is paused
    And application health probes from node "{{leader}}" to node "{{owner}}" fail
    And application health probes from node "{{owner}}" to node "{{leader}}" fail
    And application health probes from node "{{replica}}" to node "{{owner}}" fail
    And application health probes from node "{{owner}}" to node "{{replica}}" fail
    And gossip exchanges involving node "{{owner}}" are blocked with a "0s" send delay
    And consensus connectivity for node "{{owner}}" is blocked
    Then within "60s" node "{{owner}}" omits node "{{replica}}" from its live interconnect targets
    # The server that is cut off hands the second record on and waits for its replica. The new owner
    # has no copy of that position, so it reads the record again.
    When Kafka message is published to topic "lost_ingestor_in_{{test_id}}"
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
      <statement>
      """
    And gossip exchanges involving node "{{owner}}" are restored
    And consensus connectivity for node "{{owner}}" is restored
    And application health probes from node "{{leader}}" to node "{{owner}}" are restored
    And application health probes from node "{{owner}}" to node "{{leader}}" are restored
    And application health probes from node "{{replica}}" to node "{{owner}}" are restored
    And application health probes from node "{{owner}}" to node "{{replica}}" are restored
    # It installs everything it missed at once.
    Then within "60s" node "{{owner}}" applied the authoritative revision node "{{leader}}" applied
    When runtime installation on node "{{owner}}" is released
    Then within "60s" node "{{owner}}" answers node "{{leader}}" the revisions node "{{leader}}" made ready
    And within "60s" these Plexus commands complete on node "{{leader}}"
      """
      CREATE RELAY created_after_the_return SCHEMA event UNPARAMETRIZED;
      """
    # The former owner reads nothing any more, and its successor reads on from the second record.
    When Kafka message is published to topic "lost_ingestor_in_{{test_id}}"
      """
      {"seq":3}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":3}
      """

    Examples:
      | missed                          | statement                                                   |
      | the takeover alone              | SHOW CLUSTER STATUS;                                        |
      | the takeover and a later change | CREATE RELAY created_meanwhile SCHEMA event UNPARAMETRIZED; |

  # With every server cordoned, no other server may take the ingestor, and its owner keeps it only
  # until the cluster loses that server. The ingestor then has no server until one is uncordoned.
  Scenario: The former owner of an ingestor that waits for a confirmation stops it although no server took it over
    When these Plexus commands are executed on node "{{leader}}"
      """
      CORDON NODE {{replica}};
      CORDON NODE {{owner}};
      """
    And runtime installation on node "{{owner}}" is paused
    And application health probes from node "{{leader}}" to node "{{owner}}" fail
    And application health probes from node "{{owner}}" to node "{{leader}}" fail
    And application health probes from node "{{replica}}" to node "{{owner}}" fail
    And application health probes from node "{{owner}}" to node "{{replica}}" fail
    And gossip exchanges involving node "{{owner}}" are blocked with a "0s" send delay
    And consensus connectivity for node "{{owner}}" is blocked
    Then within "60s" node "{{owner}}" omits node "{{replica}}" from its live interconnect targets
    When Kafka message is published to topic "lost_ingestor_in_{{test_id}}"
      """
      {"seq":2}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":2}
      """
    And within "60s" node "{{leader}}" eventually reports scheduled "ingestor" "kept_position" with "owner=-"
    When gossip exchanges involving node "{{owner}}" are restored
    And consensus connectivity for node "{{owner}}" is restored
    And application health probes from node "{{leader}}" to node "{{owner}}" are restored
    And application health probes from node "{{owner}}" to node "{{leader}}" are restored
    And application health probes from node "{{replica}}" to node "{{owner}}" are restored
    And application health probes from node "{{owner}}" to node "{{replica}}" are restored
    Then within "60s" node "{{owner}}" applied the authoritative revision node "{{leader}}" applied
    When runtime installation on node "{{owner}}" is released
    Then within "60s" node "{{owner}}" answers node "{{leader}}" the revisions node "{{leader}}" made ready
    # The server kept the position after the second record itself, so it reads on from there.
    When these Plexus commands are executed on node "{{leader}}"
      """
      UNCORDON NODE {{owner}};
      """
    Then within "60s" node "{{leader}}" eventually reports scheduled "ingestor" "kept_position" owner "{{owner}}"
    When Kafka message is published to topic "lost_ingestor_in_{{test_id}}"
      """
      {"seq":3}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":3}
      """
