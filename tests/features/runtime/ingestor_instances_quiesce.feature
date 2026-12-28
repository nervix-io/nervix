@ingestor_instances_quiesce
Feature: Changing INSTANCES on an ingestor honors ON QUIESCE and loses no arriving messages
  An ALTER that raises or lowers INSTANCES on a NATS SUBJECT or MQTT TOPIC ingestor keeps
  honoring ON QUIESCE on surviving instances while departing instances leave the broker cleanly
  instead of buffering into a retiring unit.

  Scenario Outline: Changing INSTANCES from <before> to <after> on <kind> delivers what arrives while paused on <nodes> nodes
    Given <broker> is running
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE <client>;
      CREATE <kind> INGESTOR source FROM broker
        <before_input> MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO events;
      START;
      """
    Then within "60s" every instance of ingestor "source" reports running and ready on its scheduled owner
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      ALTER <kind> INGESTOR source SET FROM broker
        <after_input> MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When <message> is published to <address> "kept_inst_{{test_id}}"
      """
      {"seq":1}
      """
    And <message> is published to <address> "kept_inst_{{test_id}}"
      """
      {"seq":2}
      """
    And <message> is published to <address> "kept_inst_{{test_id}}"
      """
      {"seq":3}
      """
    And <message> is published to <address> "kept_inst_{{test_id}}"
      """
      {"seq":4}
      """
    And <message> is published to <address> "kept_inst_{{test_id}}"
      """
      {"seq":5}
      """
    And <message> is published to <address> "kept_inst_{{test_id}}"
      """
      {"seq":6}
      """
    And <message> is published to <address> "kept_inst_{{test_id}}"
      """
      {"seq":7}
      """
    And <message> is published to <address> "kept_inst_{{test_id}}"
      """
      {"seq":8}
      """
    Then the relay subscription does not receive a payload within "2s"
    When the entity gate pause for domain "{{domain}}" is released
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "60s" every instance of ingestor "source" reports running and ready on its scheduled owner
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1
      "seq":2
      "seq":3
      "seq":4
      "seq":5
      "seq":6
      "seq":7
      "seq":8
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | nodes | broker | kind         | client                                                                               | before | after | before_input                                                                    | after_input                                                                     | message          | address |
      | 1     | NATS   | NATS SUBJECT | NATS CLIENT broker CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 } | 2      | 1     | SUBJECT 'kept_inst_{{test_id}}' QUEUE GROUP 'kept_inst_{{test_id}}' INSTANCES 2 | SUBJECT 'kept_inst_{{test_id}}' QUEUE GROUP 'kept_inst_{{test_id}}' INSTANCES 1 | One NATS message | subject |
      | 3     | NATS   | NATS SUBJECT | NATS CLIENT broker CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 } | 3      | 2     | SUBJECT 'kept_inst_{{test_id}}' QUEUE GROUP 'kept_inst_{{test_id}}' INSTANCES 3 | SUBJECT 'kept_inst_{{test_id}}' QUEUE GROUP 'kept_inst_{{test_id}}' INSTANCES 2 | One NATS message | subject |
      | 1     | NATS   | NATS SUBJECT | NATS CLIENT broker CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 } | 1      | 2     | SUBJECT 'kept_inst_{{test_id}}' QUEUE GROUP 'kept_inst_{{test_id}}' INSTANCES 1 | SUBJECT 'kept_inst_{{test_id}}' QUEUE GROUP 'kept_inst_{{test_id}}' INSTANCES 2 | One NATS message | subject |
      | 1     | MQTT   | MQTT TOPIC   | MQTT CLIENT broker CONFIG { 'addr' = '{{mqtt_addr}}' }                               | 2      | 1     | TOPIC 'kept_inst_{{test_id}}' INSTANCES 2 SESSION CLEAN QOS 0                   | TOPIC 'kept_inst_{{test_id}}' INSTANCES 1 SESSION CLEAN QOS 0                   | One MQTT message | topic   |
      | 3     | MQTT   | MQTT TOPIC   | MQTT CLIENT broker CONFIG { 'addr' = '{{mqtt_addr}}' }                               | 3      | 2     | TOPIC 'kept_inst_{{test_id}}' INSTANCES 3 SESSION CLEAN QOS 0                   | TOPIC 'kept_inst_{{test_id}}' INSTANCES 2 SESSION CLEAN QOS 0                   | One MQTT message | topic   |
      | 1     | MQTT   | MQTT TOPIC   | MQTT CLIENT broker CONFIG { 'addr' = '{{mqtt_addr}}' }                               | 1      | 2     | TOPIC 'kept_inst_{{test_id}}' INSTANCES 1 SESSION CLEAN QOS 0                   | TOPIC 'kept_inst_{{test_id}}' INSTANCES 2 SESSION CLEAN QOS 0                   | One MQTT message | topic   |

  Scenario Outline: Continuous traffic during INSTANCES changes on <kind> loses nothing on <nodes> nodes
    Given <broker> is running
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE <client>;
      CREATE <kind> INGESTOR source FROM broker
        <initial_input> MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO events;
      START;
      """
    Then within "60s" every instance of ingestor "source" reports running and ready on its scheduled owner
    When <message> is published to <address> "flow_inst_{{test_id}}"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "20s" the relay subscription receives a payload
      """
      "seq":1
      """
    When "<broker>" publishes numbered readings to "flow_inst_{{test_id}}" starting at 2 as these Plexus commands run
      """
      ALTER <kind> INGESTOR source SET FROM broker <step1_input> MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST;
      ALTER <kind> INGESTOR source SET FROM broker <step2_input> MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST;
      ALTER <kind> INGESTOR source SET FROM broker <step3_input> MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST;
      """
    Then within "60s" every instance of ingestor "source" reports running and ready on its scheduled owner
    When <message> is published to <address> "flow_inst_{{test_id}}"
      """
      {"tenant":"acme","seq":{{stream_end}}}
      """
    Then within "60s" the relay receives every reading in the stream from 2 through "{{stream_end}}" exactly once
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | nodes | broker | kind         | client                                                                               | initial_input                                                                   | step1_input                                                                     | step2_input                                                                     | step3_input                                                                     | message          | address |
      | 1     | NATS   | NATS SUBJECT | NATS CLIENT broker CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 } | SUBJECT 'flow_inst_{{test_id}}' QUEUE GROUP 'flow_inst_{{test_id}}' INSTANCES 2 | SUBJECT 'flow_inst_{{test_id}}' QUEUE GROUP 'flow_inst_{{test_id}}' INSTANCES 1 | SUBJECT 'flow_inst_{{test_id}}' QUEUE GROUP 'flow_inst_{{test_id}}' INSTANCES 2 | SUBJECT 'flow_inst_{{test_id}}' QUEUE GROUP 'flow_inst_{{test_id}}' INSTANCES 1 | One NATS message | subject |
      | 3     | NATS   | NATS SUBJECT | NATS CLIENT broker CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 } | SUBJECT 'flow_inst_{{test_id}}' QUEUE GROUP 'flow_inst_{{test_id}}' INSTANCES 3 | SUBJECT 'flow_inst_{{test_id}}' QUEUE GROUP 'flow_inst_{{test_id}}' INSTANCES 2 | SUBJECT 'flow_inst_{{test_id}}' QUEUE GROUP 'flow_inst_{{test_id}}' INSTANCES 1 | SUBJECT 'flow_inst_{{test_id}}' QUEUE GROUP 'flow_inst_{{test_id}}' INSTANCES 3 | One NATS message | subject |
      | 1     | MQTT   | MQTT TOPIC   | MQTT CLIENT broker CONFIG { 'addr' = '{{mqtt_addr}}' }                               | TOPIC 'flow_inst_{{test_id}}' INSTANCES 2 SESSION CLEAN QOS 0                   | TOPIC 'flow_inst_{{test_id}}' INSTANCES 1 SESSION CLEAN QOS 0                   | TOPIC 'flow_inst_{{test_id}}' INSTANCES 2 SESSION CLEAN QOS 0                   | TOPIC 'flow_inst_{{test_id}}' INSTANCES 1 SESSION CLEAN QOS 0                   | MQTT message     | topic   |
      | 3     | MQTT   | MQTT TOPIC   | MQTT CLIENT broker CONFIG { 'addr' = '{{mqtt_addr}}' }                               | TOPIC 'flow_inst_{{test_id}}' INSTANCES 3 SESSION CLEAN QOS 0                   | TOPIC 'flow_inst_{{test_id}}' INSTANCES 2 SESSION CLEAN QOS 0                   | TOPIC 'flow_inst_{{test_id}}' INSTANCES 1 SESSION CLEAN QOS 0                   | TOPIC 'flow_inst_{{test_id}}' INSTANCES 3 SESSION CLEAN QOS 0                   | MQTT message     | topic   |

  Scenario: Changing INSTANCES from 2 to 1 on NATS SUBJECT with ON QUIESCE DROP counts dropped messages
    Given NATS is running
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT broker CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS SUBJECT INGESTOR source FROM broker
        SUBJECT 'drop_inst_{{test_id}}' QUEUE GROUP 'drop_inst_{{test_id}}' INSTANCES 2 MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO events;
      START;
      """
    Then within "60s" every instance of ingestor "source" reports running and ready on its scheduled owner
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      ALTER NATS SUBJECT INGESTOR source SET FROM broker
        SUBJECT 'drop_inst_{{test_id}}' QUEUE GROUP 'drop_inst_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When One NATS message is published to subject "drop_inst_{{test_id}}"
      """
      {"seq":1}
      """
    And One NATS message is published to subject "drop_inst_{{test_id}}"
      """
      {"seq":2}
      """
    And One NATS message is published to subject "drop_inst_{{test_id}}"
      """
      {"seq":3}
      """
    Then within "15s" DESCRIBE INGESTOR "source" on the leader node contains
      """
      nervix_ingestor_quiesce_dropped_total: 3
      """
    When the entity gate pause for domain "{{domain}}" is released
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "60s" every instance of ingestor "source" reports running and ready on its scheduled owner
    And the relay subscription does not receive a payload within "1s"
    When One NATS message is published to subject "drop_inst_{{test_id}}"
      """
      {"seq":4}
      """
    Then within "20s" the relay subscription receives a payload
      """
      "seq":4
      """

  Scenario: Changing INSTANCES from 3 to 2 on MQTT TOPIC with ON QUIESCE SUSPEND keeps persistent broker deliveries
    Given MQTT is running
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE MQTT CLIENT broker CONFIG { 'addr' = '{{mqtt_addr}}' };
      CREATE MQTT TOPIC INGESTOR source FROM broker
        TOPIC 'suspend_inst_{{test_id}}' INSTANCES 3 SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO events;
      START;
      """
    Then within "60s" every instance of ingestor "source" reports running and ready on its scheduled owner
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      ALTER MQTT TOPIC INGESTOR source SET FROM broker
        TOPIC 'suspend_inst_{{test_id}}' INSTANCES 2 SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When MQTT QoS 1 message is published directly to broker topic "suspend_inst_{{test_id}}"
      """
      {"seq":1}
      """
    And MQTT QoS 1 message is published directly to broker topic "suspend_inst_{{test_id}}"
      """
      {"seq":2}
      """
    Then the relay subscription does not receive a payload within "2s"
    When the entity gate pause for domain "{{domain}}" is released
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "60s" every instance of ingestor "source" reports running and ready on its scheduled owner
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1
      "seq":2
      """
