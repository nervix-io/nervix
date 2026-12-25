@client_link_memory_hold
Feature: Client links while a node's relay memory is full
  A client may open a producer through any node. When its ingestor executes on another node, its
  batches cross to that node on a link that stays open, and the node charges each of them to its
  relay memory before it keeps it. While that memory is full, a batch that has arrived waits, and
  the link goes on with its heartbeats meanwhile. The batch keeps its place and gets its answer once
  room returns. See docs/src/interconnect.md#client-producer-links.

  Scenario: Batches that reach a node whose relay memory is full complete once room returns
    Given Kafka is running
    And the production sticky scheduler is configured
    # The memory stays full for longer than one heartbeat and for much less than the five after which
    # a node takes the other end of the link for silent.
    And node-1 starts with client-link-heartbeat-interval = 4s
    And node-2 starts with client-link-heartbeat-interval = 4s
    And a 3 node nervix cluster is started
    And Kafka topic "link_hold_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "link_hold_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA link_hold_event ( event_id STRING );
      CREATE WIRE JSON SCHEMA link_hold_wire MODE STRICT ( event_id string );
      CREATE WIRE JSON CODEC link_hold_codec
        FROM WIRE SCHEMA link_hold_wire TO SCHEMA link_hold_event;
      CREATE RELAY link_hold_submitted SCHEMA link_hold_event UNPARAMETRIZED;
      CREATE RELAY link_hold_sent_on SCHEMA link_hold_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT link_hold_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE CLIENT PRODUCER INGESTOR link_hold_producers
        FROM SCHEMA link_hold_event
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO link_hold_submitted INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER link_hold_submitted_out
        FROM link_hold_submitted
        TO link_hold_kafka TOPIC 'link_hold_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING link_hold_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR link_hold_ingestor
        FROM link_hold_kafka TOPIC 'link_hold_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'link_hold_group_{{test_id}}' START AT EARLIEST
          INSTANCES 1
          MODE NO ACK
          ON QUIESCE SUSPEND DECODE USING link_hold_codec
        TO link_hold_sent_on INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER link_hold_sent_on_out
        FROM link_hold_sent_on
        TO link_hold_kafka TOPIC 'link_hold_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING link_hold_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR link_hold_producers ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY link_hold_submitted ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER link_hold_submitted_out ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE INGESTOR link_hold_ingestor ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY link_hold_sent_on ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE EMITTER link_hold_sent_on_out ONTO NODE node-3 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=link_hold_ingestor unit=instance:0 owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=link_hold_sent_on owner=node-3
      """
    And within "30s" node "node-1" eventually reports scheduled "ingestor" "link_hold_producers" owner "node-2"
    Given client "app" is connected to node "node-1"
    When within "30s" client "app" opens producer "events" on ingestor "link_hold_producers" expecting fields "event_id STRING"
    And producer "events" submits batch "before" with rows
      | event_id |
      | before-1 |
    Then batch "before" completes
    # The delivery node-2 sends to node-3 finds node-2's own relay memory full and waits for room
    # first, so nothing behind it gets any.
    When node "node-2" fills its relay memory before it stores the records of its next delivery
    And these Kafka messages are rapidly published to topic "link_hold_in_{{test_id}}"
      """
      {"event_id":"sent-on-1"}
      """
    Then within "60s" node "node-2" has filled its relay memory
    When producer "events" submits batch "first while full" with rows
      | event_id     |
      | while-full-1 |
    And producer "events" submits batch "second while full" with rows
      | event_id     |
      | while-full-2 |
    And node "node-2" keeps its relay memory filled for "5s" before releasing it
    Then batch "first while full" completes
    And batch "second while full" completes
    When producer "events" submits batch "after" with rows
      | event_id |
      | after-1  |
    Then batch "after" completes
    And within "30s" the observed broker receives exactly these payloads
      """
      {"event_id":"before-1"}
      {"event_id":"sent-on-1"}
      {"event_id":"while-full-1"}
      {"event_id":"while-full-2"}
      {"event_id":"after-1"}
      """
