@moved_ingestor_records
Feature: A planned move or change of an ingestor finishes wherever its records rest
  A planned move of an ingestor waits until every record the ingestor read is finished, and so does a
  change that replaces it. In each scenario three records rest in a graph node that would keep them for
  minutes or hours, far past the 30 seconds an entity gate may take. So the statement finishes only
  because the server that holds them delivers them while it waits, whether or not that server takes
  part in the move. Every record arrives exactly once, and the consumer group moves past all three.

  Scenario Outline: A moved Kafka ingestor waits for no flush of the emitter on <emitter_node> that holds its records on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "held_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "held_out_{{test_id}}" is observed
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'held_in_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'held_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 3 BATCH TIMEOUT 1m ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM incoming
        ATTACHED
        TO broker TOPIC 'held_out_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5s
          RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING rec_codec
        INHERIT ALL FLUSH EACH 10m MAX BATCH SIZE 1MiB;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE <emitter_node> IGNORE PREFERENCES;
      """
    And these Kafka messages are rapidly published to topic "held_in_{{test_id}}"
      """
      {"k":"r-1","v":1}
      {"k":"r-2","v":2}
      {"k":"r-3","v":3}
      """
    Then within "90s" node "<emitter_node>" observability metric "nervix_messages_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      target_kind="EMITTER"
      target="published"
      direction="received"
      relay="incoming"
      """
    And within "2s" Kafka consumer group "held_{{test_id}}" next offset for topic "held_in_{{test_id}}" partition 0 is "below 1"
    When these Plexus commands begin executing in the background
      """
      RELOCATE INGESTOR source ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the background Plexus execution succeeds
    And node "node-1" eventually reports status containing "kind=ingestor name=source unit=instance:0 owner=node-2"
    And within "60s" the observed broker receives exactly these payloads
      """
      {"k":"r-1","v":1}
      {"k":"r-2","v":2}
      {"k":"r-3","v":3}
      """
    And within "60s" Kafka consumer group "held_{{test_id}}" next offset for topic "held_in_{{test_id}}" partition 0 is "at least 3"
    And the observed broker does not receive a payload within "3s"

    # On node-1 the emitter shares the ingestor's node, which takes part in the move.
    Examples:
      | emitter_node |
      | node-1       |
      | node-3       |

  Scenario Outline: A moved Kafka ingestor waits for no collect time of the junctions on <first_node> and <second_node> that hold its records on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "held_in_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY between SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'held_in_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'held_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 3 BATCH TIMEOUT 1m ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION first FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO between INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION second FROM between COLLECT FOR <second_collect> MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO result INHERIT ALL FLUSH <second_flush>;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION first, RELAY between ONTO NODE <first_node> IGNORE PREFERENCES;
      RELOCATE JUNCTION second, RELAY result ONTO NODE <second_node> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    And these Kafka messages are rapidly published to topic "held_in_{{test_id}}"
      """
      {"k":"r-1","v":1}
      {"k":"r-2","v":2}
      {"k":"r-3","v":3}
      """
    Then within "90s" node "<first_node>" observability metric "nervix_messages_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      target_kind="JUNCTION"
      target="first"
      direction="received"
      relay="incoming"
      """
    And within "2s" Kafka consumer group "held_{{test_id}}" next offset for topic "held_in_{{test_id}}" partition 0 is "below 1"
    When these Plexus commands begin executing in the background
      """
      RELOCATE INGESTOR source ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the background Plexus execution succeeds
    And node "node-1" eventually reports status containing "kind=ingestor name=source unit=instance:0 owner=node-2"
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1","v":1
      "k":"r-2","v":2
      "k":"r-3","v":3
      """
    And within "60s" Kafka consumer group "held_{{test_id}}" next offset for topic "held_in_{{test_id}}" partition 0 is "at least 3"
    And the relay subscription does not receive a payload within "3s"

    # The first two rows hold the records in the first junction alone. In the other two a record that
    # the first junction sends on during the move reaches the second one after that had flushed.
    Examples:
      | first_node | second_node | second_collect | second_flush                |
      | node-1     | node-1      | 1ms            | IMMEDIATE                   |
      | node-3     | node-3      | 1ms            | IMMEDIATE                   |
      | node-1     | node-3      | 1h             | IMMEDIATE                   |
      | node-3     | node-1      | 1h             | EACH 1h MAX BATCH SIZE 1MiB |

  # What an operator sees who empties the server that runs the ingestor.
  Scenario Outline: A drain of a Kafka ingestor's node moves it while a junction on node-3 collects its records for <collect> on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "held_in_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'held_in_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'held_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 3 BATCH TIMEOUT 1m ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION collector FROM incoming COLLECT FOR <collect> MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION collector, RELAY result ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    And these Kafka messages are rapidly published to topic "held_in_{{test_id}}"
      """
      {"k":"r-1","v":1}
      {"k":"r-2","v":2}
      {"k":"r-3","v":3}
      """
    Then within "90s" node "node-3" observability metric "nervix_messages_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      target_kind="JUNCTION"
      target="collector"
      direction="received"
      relay="incoming"
      """
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE node-1;
      """
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      drained node 'node-1' (moved 2 of 2 scheduled graph node(s))
      """
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1","v":1
      "k":"r-2","v":2
      "k":"r-3","v":3
      """
    And within "60s" Kafka consumer group "held_{{test_id}}" next offset for topic "held_in_{{test_id}}" partition 0 is "at least 3"
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | collect |
      | 1ms     |
      | 1h      |

  # The first junction collects on the ingestor's own node and delivers to the second, which collects
  # on node-3. Node-3 takes part in the move, since the second junction writes into the held relay
  # aside, yet its own part drains before a record reaches it.
  Scenario: A moved Kafka ingestor and the reader of a held relay wait for no collect time when the records reach node-3 during the move on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "held_in_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY between SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'held_in_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'held_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 3 BATCH TIMEOUT 1m ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION first FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO between INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION second FROM between COLLECT FOR 1h MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION reader FROM aside UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, JUNCTION first, JUNCTION reader, RELAY incoming, RELAY between, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION second, RELAY aside ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    And these Kafka messages are rapidly published to topic "held_in_{{test_id}}"
      """
      {"k":"r-1","v":1}
      {"k":"r-2","v":2}
      {"k":"r-3","v":3}
      """
    Then within "90s" node "node-1" observability metric "nervix_messages_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      target_kind="JUNCTION"
      target="first"
      direction="received"
      relay="incoming"
      """
    When these Plexus commands begin executing in the background
      """
      RELOCATE INGESTOR source, JUNCTION reader ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the background Plexus execution succeeds
    And node "node-1" eventually reports status containing "kind=ingestor name=source unit=instance:0 owner=node-2"
    And node "node-1" eventually reports status containing "kind=junction name=reader owner=node-2"
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1","v":1
      "k":"r-2","v":2
      "k":"r-3","v":3
      """
    And within "60s" Kafka consumer group "held_{{test_id}}" next offset for topic "held_in_{{test_id}}" partition 0 is "at least 3"
    And the relay subscription does not receive a payload within "3s"

  # Only moved junctions write into the relays between them, so every junction keeps taking in what the
  # one before it sends on. On node-3 the last junction holds nothing when the move begins, and its
  # server would be done with it before the records arrive. Rows from the second junction cross to
  # node-3 there, so the move holds the relay between the two, and the junctions before it hand on
  # what they hold before that relay closes.
  Scenario Outline: A moved Kafka ingestor and the three junctions behind it wait for no collect time with the last junction on <last_node> on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "held_in_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY between SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY onward SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'held_in_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'held_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 3 BATCH TIMEOUT 1m ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION first FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO between INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION second FROM between COLLECT FOR 1h MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO onward INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION last FROM onward UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming, JUNCTION first, RELAY between, JUNCTION second, RELAY onward ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION last, RELAY result ONTO NODE <last_node> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE RELOCATION INGESTOR source, JUNCTION first, JUNCTION second, JUNCTION last ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      gated relays: <gated_relays>
      unit:
      """
    When these Kafka messages are rapidly published to topic "held_in_{{test_id}}"
      """
      {"k":"r-1","v":1}
      {"k":"r-2","v":2}
      {"k":"r-3","v":3}
      """
    Then within "90s" node "node-1" observability metric "nervix_messages_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      target_kind="JUNCTION"
      target="first"
      direction="received"
      relay="incoming"
      """
    And within "2s" Kafka consumer group "held_{{test_id}}" next offset for topic "held_in_{{test_id}}" partition 0 is "below 1"
    When these Plexus commands begin executing in the background
      """
      RELOCATE INGESTOR source, JUNCTION first, JUNCTION second, JUNCTION last ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the background Plexus execution succeeds
    And node "node-1" eventually reports status containing "kind=ingestor name=source unit=instance:0 owner=node-2"
    And node "node-1" eventually reports status containing "kind=junction name=last owner=node-2"
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1","v":1
      "k":"r-2","v":2
      "k":"r-3","v":3
      """
    And within "60s" Kafka consumer group "held_{{test_id}}" next offset for topic "held_in_{{test_id}}" partition 0 is "at least 3"
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | last_node | gated_relays |
      | node-1    | -            |
      | node-3    | onward       |

  # The relay between them runs on node-3, so the records leave the junction during the move and come
  # back to node-1 after the emitter and the reingestor there have flushed. What those two take in
  # shows in other counts than what a junction collects.
  Scenario: A moved Kafka ingestor waits for no cadence of the moved emitter and reingestor that take its records in after they flushed on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "held_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "held_out_{{test_id}}" is observed
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY between SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'held_in_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'held_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 3 BATCH TIMEOUT 1m ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION first FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO between INHERIT ALL FLUSH IMMEDIATE;
      CREATE REINGESTOR regroup FROM between COLLECT FOR 1h MAX BATCH SIZE 1MiB
        TO result INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM between
        ATTACHED
        TO broker TOPIC 'held_out_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5s
          RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING rec_codec
        INHERIT ALL FLUSH EACH 10m MAX BATCH SIZE 1MiB;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming, JUNCTION first, REINGESTOR regroup, RELAY result, EMITTER published ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY between ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    And these Kafka messages are rapidly published to topic "held_in_{{test_id}}"
      """
      {"k":"r-1","v":1}
      {"k":"r-2","v":2}
      {"k":"r-3","v":3}
      """
    Then within "90s" node "node-1" observability metric "nervix_messages_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      target_kind="JUNCTION"
      target="first"
      direction="received"
      relay="incoming"
      """
    And within "2s" Kafka consumer group "held_{{test_id}}" next offset for topic "held_in_{{test_id}}" partition 0 is "below 1"
    When these Plexus commands begin executing in the background
      """
      RELOCATE INGESTOR source, JUNCTION first, REINGESTOR regroup, EMITTER published ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the background Plexus execution succeeds
    And node "node-1" eventually reports status containing "kind=ingestor name=source unit=instance:0 owner=node-2"
    And node "node-1" eventually reports status containing "kind=reingestor name=regroup owner=node-2"
    And node "node-1" eventually reports status containing "kind=emitter name=published"
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1","v":1
      "k":"r-2","v":2
      "k":"r-3","v":3
      """
    And within "60s" the observed broker receives exactly these payloads
      """
      {"k":"r-1","v":1}
      {"k":"r-2","v":2}
      {"k":"r-3","v":3}
      """
    And within "60s" Kafka consumer group "held_{{test_id}}" next offset for topic "held_in_{{test_id}}" partition 0 is "at least 3"
    And the relay subscription does not receive a payload within "3s"
    And the observed broker does not receive a payload within "3s"

  # A change holds its ingestor on every server, and each of them flushes as the hold begins. A record
  # that one junction sends on during the change still reaches the next one after that had flushed.
  Scenario Outline: A changed Kafka ingestor waits for no collect time of the junctions on <first_node>, <second_node> and <third_node> that hold its records on <nodes> nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And Kafka topic "held_in_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE WIRE JSON CODEC other_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY between SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY onward SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'held_in_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'held_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 3 BATCH TIMEOUT 1m ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION first FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO between INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION second FROM between COLLECT FOR 1h MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO onward INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION third FROM onward COLLECT FOR 1h MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION first, RELAY between ONTO NODE <first_node> IGNORE PREFERENCES;
      RELOCATE JUNCTION second, RELAY onward ONTO NODE <second_node> IGNORE PREFERENCES;
      RELOCATE JUNCTION third, RELAY result ONTO NODE <third_node> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    And these Kafka messages are rapidly published to topic "held_in_{{test_id}}"
      """
      {"k":"r-1","v":1}
      {"k":"r-2","v":2}
      {"k":"r-3","v":3}
      """
    Then within "90s" node "<first_node>" observability metric "nervix_messages_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      target_kind="JUNCTION"
      target="first"
      direction="received"
      relay="incoming"
      """
    And within "2s" Kafka consumer group "held_{{test_id}}" next offset for topic "held_in_{{test_id}}" partition 0 is "below 1"
    When these Plexus commands begin executing in the background
      """
      ALTER KAFKA TOPIC INGESTOR source SET DECODE USING other_codec;
      """
    Then the background Plexus execution succeeds
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1","v":1
      "k":"r-2","v":2
      "k":"r-3","v":3
      """
    And within "60s" Kafka consumer group "held_{{test_id}}" next offset for topic "held_in_{{test_id}}" partition 0 is "at least 3"
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | nodes | first_node | second_node | third_node |
      | 1     | node-1     | node-1      | node-1     |
      | 3     | node-1     | node-3      | node-2     |

  # The stopping server ends its ingestor's session before its units move, so it never confirms the
  # three records on the topic, and the server that takes the ingestor over may read them again.
  Scenario: A stopping server's Kafka ingestor moves while a junction on node-3 collects its records for an hour on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "60s"
    And a 3 node nervix cluster is started
    And Kafka topic "held_in_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'held_in_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'held_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 3 BATCH TIMEOUT 1m ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION collector FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION collector, RELAY result ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    And these Kafka messages are rapidly published to topic "held_in_{{test_id}}"
      """
      {"k":"r-1","v":1}
      {"k":"r-2","v":2}
      {"k":"r-3","v":3}
      """
    Then within "90s" node "node-3" observability metric "nervix_messages_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      target_kind="JUNCTION"
      target="collector"
      direction="received"
      relay="incoming"
      """
    When node "node-1" is gracefully stopped
    Then the last shutdown of node "node-1" reports its moves "Moved"
    And within "60s" the relay subscription receives payloads
      """
      "k":"r-1","v":1
      "k":"r-2","v":2
      "k":"r-3","v":3
      """
