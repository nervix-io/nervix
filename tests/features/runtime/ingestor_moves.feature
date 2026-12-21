@ingestor_moves
Feature: A planned move of an ingestor finishes while the graph still holds its records
  An ingestor that acknowledges its source keeps every record it read until the graph has finished
  it, and a planned move of the ingestor waits for that. The move also holds each relay that a moved
  graph node reads and a graph node it leaves alone writes into. When the ingestor's records still
  have to pass such a relay, the ingestor stops reading and finishes them first, while every relay is
  open. When they do not, the move holds its relays at once. Either way the move finishes, every
  record arrives exactly once, and the moved ingestor reads on where it stopped.

  # The ingestor reads three records as one batch, and reads no more until all three are
  # acknowledged. The junction upstream collects them for an hour unless a move makes it deliver
  # them, so each move begins while the ingestor still owes its topic these three acknowledgements.
  # The junction outsider stays on node-3 and writes into aside, so every move here holds aside.
  #
  # Only the ingestor's own turn saves the move that leaves upstream where it is: upstream writes
  # into aside and the move drains no other graph node before it closes aside.
  Scenario Outline: A move of a Kafka ingestor finishes and delivers every record once when its records reach <reach> on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "ingestor_move_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY onward SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY outside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'ingestor_move_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'ingestor_move_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 3 BATCH TIMEOUT 1m ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE VHOST edge http-{{test_id}}-ingestor-move.example.com;
      CREATE HTTP ENDPOINT outside_ingress ON edge PATH '/outside';
      CREATE HTTP ENDPOINT INGESTOR outside_source FROM outside_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO outside INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION upstream FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO <output> INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION outsider FROM outside UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION reader FROM <inputs> UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, JUNCTION upstream, JUNCTION reader, RELAY incoming, RELAY onward, RELAY aside, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION outsider, RELAY outside ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE RELOCATION <moved> ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      gated relays: aside
      unit:
      """
    When these Kafka messages are rapidly published to topic "ingestor_move_{{test_id}}"
      """
      {"k":"r-1","v":1}
      {"k":"r-2","v":2}
      {"k":"r-3","v":3}
      """
    # A junction counts a record as received before it collects it.
    Then within "90s" node "node-1" observability metric "nervix_messages_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      target_kind="JUNCTION"
      target="upstream"
      direction="received"
      relay="incoming"
      """
    And within "2s" Kafka consumer group "ingestor_move_{{test_id}}" next offset for topic "ingestor_move_{{test_id}}" partition 0 is "below 1"
    When these Plexus commands begin executing in the background
      """
      RELOCATE <moved> ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1","v":1
      "k":"r-2","v":2
      "k":"r-3","v":3
      """
    And the background Plexus execution succeeds
    And within "30s" Kafka consumer group "ingestor_move_{{test_id}}" next offset for topic "ingestor_move_{{test_id}}" partition 0 is "at least 3"
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=source unit=instance:0 owner=node-2
      """
    # The finished move holds nothing, so aside takes the rows of the junction it left alone.
    When http payload is posted to host "http-{{test_id}}-ingestor-move.example.com" path "/outside"
      """
      {"k":"o-1","v":0}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"o-1","v":0
      """
    # The moved ingestor reads on with the next three records. Had it read one of the first three
    # again, upstream would hold that record for an hour and no one would see it. The move back
    # makes upstream deliver everything it holds, so the record would arrive a second time here.
    When these Kafka messages are rapidly published to topic "ingestor_move_{{test_id}}"
      """
      {"k":"r-4","v":4}
      {"k":"r-5","v":5}
      {"k":"r-6","v":6}
      """
    Then within "90s" node "<upstream_node>" observability metric "nervix_messages_total" with labels eventually equals <upstream_received>
      """
      domain="{{domain}}"
      target_kind="JUNCTION"
      target="upstream"
      direction="received"
      relay="incoming"
      """
    When these Plexus commands begin executing in the background
      """
      RELOCATE <moved> ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-4","v":4
      "k":"r-5","v":5
      "k":"r-6","v":6
      """
    And the background Plexus execution succeeds
    And within "30s" Kafka consumer group "ingestor_move_{{test_id}}" next offset for topic "ingestor_move_{{test_id}}" partition 0 is "at least 6"
    And the relay subscription does not receive a payload within "2s"

    # A junction that moves runs on node-2 after the first move and counts from nothing there. One
    # that stays keeps counting on node-1.
    Examples:
      | reach                                            | output | inputs        | moved                                               | upstream_node | upstream_received |
      | the held relay through a junction that moves too | aside  | aside         | INGESTOR source, JUNCTION upstream, JUNCTION reader | node-2        | 3                 |
      | the held relay through a junction that stays     | aside  | aside         | INGESTOR source, JUNCTION reader                    | node-1        | 6                 |
      | no held relay                                    | onward | onward, aside | INGESTOR source, JUNCTION upstream, JUNCTION reader | node-2        | 3                 |
