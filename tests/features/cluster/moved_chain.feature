@moved_chain
Feature: A planned move keeps every row that is on its way to a graph node it moves
  A planned move copies the state of each graph node it moves once that graph node is frozen, and a
  row that reaches the graph node after its freeze is missing from the copy. So a moved graph node
  freezes only when nothing can still reach it: every moved graph node that feeds it has handed on
  what it held, and every relay it reads has handed on what it accepted, whichever servers they run
  on. The relays here take a second to hand a batch on, as on a busy server, and the moves wait
  three seconds between copying the state and changing the schedule. A row that was still on its way
  when its graph node froze reaches that graph node in between, where its move no longer takes it
  along.

  # The junction still holds six records when one RELOCATE takes it along with the window it feeds.
  # The move makes it send them on, and the window has to count them before its rows are copied.
  @moved_chain_window
  Scenario Outline: A window moved with the junction that feeds it counts every record, the junction on <junction>, the relay between them on <relay> and the window on <window>, on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "chain_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, k STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY between SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'chain_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'chain_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION first FROM incoming COLLECT FOR 20s MAX BATCH SIZE 1MiB
        PARAMETRIZED BY by_tenant TO between INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM between
        WIDTH 4 MESSAGES STEP 4 MESSAGES PARAMETRIZED BY by_tenant
        TO result SET tenant = FIRST(input.tenant), k = FIRST(input.k), v = SUM(input.v);
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION first ONTO NODE <junction> IGNORE PREFERENCES;
      RELOCATE RELAY between ONTO NODE <relay> IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR totals ONTO NODE <window> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    And these Kafka messages are rapidly published to topic "chain_{{test_id}}"
      """
      {"tenant":"acme","k":"a-1","v":1}
      {"tenant":"globex","k":"g-1","v":100}
      {"tenant":"acme","k":"a-2","v":2}
      {"tenant":"globex","k":"g-2","v":200}
      {"tenant":"acme","k":"a-3","v":4}
      {"tenant":"globex","k":"g-3","v":400}
      """
    Then within "90s" node "<junction>" observability metric "nervix_messages_total" with labels eventually equals 6
      """
      domain="{{domain}}"
      target_kind="JUNCTION"
      target="first"
      direction="received"
      relay="incoming"
      """
    Given relay owner fan-out for domain "{{domain}}" waits "1s" before each batch
    And ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION first, WINDOW PROCESSOR totals ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When physical time passes for "3s"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "60s" Kafka consumer group "chain_{{test_id}}" next offset for topic "chain_{{test_id}}" partition 0 is "at least 6"
    When these Kafka messages are rapidly published to topic "chain_{{test_id}}"
      """
      {"tenant":"globex","k":"g-4","v":800}
      {"tenant":"acme","k":"a-4","v":8}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"a-1","tenant":"acme","v":15
      "k":"g-1","tenant":"globex","v":1500
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | junction | relay  | window |
      | node-1   | node-1 | node-3 |
      | node-1   | node-3 | node-3 |
      | node-3   | node-1 | node-3 |
      | node-1   | node-1 | node-1 |

  # The division fails for every record, and the route's error arm sends it on to the window instead.
  # What an error arm sends waits for the route's flush apart from the junction's other rows. Here that
  # flush comes due while the move waits between copying the state and changing the schedule.
  @moved_chain_error_arm
  Scenario Outline: A window moved with the junction whose error arm feeds it counts every record, with <flush>, the junction on <junction> and <partitions> partitions, on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "chain_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, k STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS <partitions> MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY between SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY other SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'chain_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'chain_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION first FROM incoming COLLECT FOR 20s MAX BATCH SIZE 1MiB
        PARAMETRIZED BY by_tenant
        TO other SET tenant = input.tenant, k = input.k, v = 10 / (input.v - input.v) <flush>
          ON ANY ERROR SEND TO between SET tenant = input.tenant, k = input.k, v = input.v;
      CREATE WINDOW PROCESSOR totals FROM between
        WIDTH 4 MESSAGES STEP 4 MESSAGES PARAMETRIZED BY by_tenant
        TO result SET tenant = FIRST(input.tenant), k = FIRST(input.k), v = SUM(input.v);
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming, RELAY between, WINDOW PROCESSOR totals, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION first, RELAY other ONTO NODE <junction> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    And these Kafka messages are rapidly published to topic "chain_{{test_id}}"
      """
      {"tenant":"acme","k":"a-1","v":1}
      {"tenant":"globex","k":"g-1","v":100}
      {"tenant":"acme","k":"a-2","v":2}
      {"tenant":"globex","k":"g-2","v":200}
      {"tenant":"acme","k":"a-3","v":4}
      {"tenant":"globex","k":"g-3","v":400}
      """
    # A partitioned junction counts what each partition received apart.
    Then cluster observability metric "nervix_messages_total" with labels eventually totals 6
      """
      domain="{{domain}}"
      target_kind="JUNCTION"
      target="first"
      direction="received"
      relay="incoming"
      """
    Given relay owner fan-out for domain "{{domain}}" waits "100ms" before each batch
    And ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION first, WINDOW PROCESSOR totals ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When physical time passes for "6s"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "60s" Kafka consumer group "chain_{{test_id}}" next offset for topic "chain_{{test_id}}" partition 0 is "at least 6"
    When these Kafka messages are rapidly published to topic "chain_{{test_id}}"
      """
      {"tenant":"globex","k":"g-4","v":800}
      {"tenant":"acme","k":"a-4","v":8}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"a-1","tenant":"acme","v":15
      "k":"g-1","tenant":"globex","v":1500
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | flush                             | junction | partitions |
      | FLUSH IMMEDIATE                   | node-1   | 1          |
      | FLUSH EACH 3s MAX BATCH SIZE 1MiB | node-1   | 2          |
      | FLUSH EACH 3s MAX BATCH SIZE 1MiB | node-3   | 1          |

  # The move holds the relay between the two unless one server runs all three of them.
  @moved_chain_plan
  Scenario Outline: A relocation plan names the relay between two moved nodes as gated when the junction runs on <junction>, the relay on <relay> and the window on <window>, on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY between SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE JUNCTION first FROM incoming UNPARAMETRIZED TO between INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM between WIDTH 4 MESSAGES STEP 4 MESSAGES UNPARAMETRIZED
        TO result SET k = FIRST(input.k), v = SUM(input.v);
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY incoming, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION first ONTO NODE <junction> IGNORE PREFERENCES;
      RELOCATE RELAY between ONTO NODE <relay> IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR totals ONTO NODE <window> IGNORE PREFERENCES;
      """
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE RELOCATION JUNCTION first, WINDOW PROCESSOR totals ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      gated relays: <gated>
      unit:
      """

    Examples:
      | junction | relay  | window | gated             |
      | node-1   | node-1 | node-3 | between, incoming |
      | node-1   | node-3 | node-1 | between, incoming |
      | node-1   | node-1 | node-1 | incoming          |

  # A deduplicator that lost the keys of rows it already let through lets their repeats through too.
  @moved_chain_deduplicator
  Scenario Outline: A deduplicator moved with the junction that feeds it remembers every key, the junction and the relay between them on node-1 and the deduplicator on <deduplicator>, on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "chain_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, k STRING, v I64 );
      CREATE SCHEMA rec_key ( k STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY between SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'chain_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'chain_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION first FROM incoming COLLECT FOR 20s MAX BATCH SIZE 1MiB
        PARAMETRIZED BY by_tenant TO between INHERIT ALL FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR unique FROM between DEDUPLICATE ON SCHEMA rec_key INHERIT k MAX TIME 1h
        PARAMETRIZED BY by_tenant TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming, JUNCTION first, RELAY between, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR unique ONTO NODE <deduplicator> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    And these Kafka messages are rapidly published to topic "chain_{{test_id}}"
      """
      {"tenant":"acme","k":"a-1","v":1}
      {"tenant":"globex","k":"g-1","v":2}
      {"tenant":"acme","k":"a-2","v":3}
      {"tenant":"globex","k":"g-2","v":4}
      """
    Then within "90s" node "node-1" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      domain="{{domain}}"
      target_kind="JUNCTION"
      target="first"
      direction="received"
      relay="incoming"
      """
    Given relay owner fan-out for domain "{{domain}}" waits "1s" before each batch
    And ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION first, DEDUPLICATOR unique ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When physical time passes for "3s"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"a-1","tenant":"acme","v":1
      "k":"a-2","tenant":"acme","v":3
      "k":"g-1","tenant":"globex","v":2
      "k":"g-2","tenant":"globex","v":4
      """
    # The same keys come again, with one new key after them in each branch.
    When these Kafka messages are rapidly published to topic "chain_{{test_id}}"
      """
      {"tenant":"globex","k":"g-2","v":5}
      {"tenant":"acme","k":"a-1","v":6}
      {"tenant":"globex","k":"g-1","v":7}
      {"tenant":"acme","k":"a-2","v":8}
      {"tenant":"globex","k":"g-3","v":9}
      {"tenant":"acme","k":"a-3","v":10}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"a-3","tenant":"acme","v":10
      "k":"g-3","tenant":"globex","v":9
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | deduplicator |
      | node-3       |
      | node-1       |

  # Nothing that feeds the window moves here. The relay it reads stays where it is and still holds
  # rows it accepted before the move closed it.
  @moved_chain_alone
  Scenario Outline: A window moved alone counts every record its relay on <relay> accepted before the move, on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "chain_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, k STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant CAPACITY 16;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'chain_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'chain_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM incoming
        WIDTH 4 MESSAGES STEP 4 MESSAGES PARAMETRIZED BY by_tenant
        TO result SET tenant = FIRST(input.tenant), k = FIRST(input.k), v = SUM(input.v);
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY incoming ONTO NODE <relay> IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR totals ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given relay owner fan-out for domain "{{domain}}" waits "1s" before each batch
    And ownership handoff for domain "{{domain}}" pauses after preparation
    When these Kafka messages are rapidly published to topic "chain_{{test_id}}"
      """
      {"tenant":"acme","k":"a-1","v":1}
      {"tenant":"globex","k":"g-1","v":100}
      {"tenant":"acme","k":"a-2","v":2}
      {"tenant":"globex","k":"g-2","v":200}
      {"tenant":"acme","k":"a-3","v":4}
      {"tenant":"globex","k":"g-3","v":400}
      """
    Then within "90s" node "node-1" observability metric "nervix_messages_total" with labels eventually equals 6
      """
      domain="{{domain}}"
      target_kind="INGESTOR"
      target="source"
      direction="sent"
      relay="incoming"
      """
    When these Plexus commands begin executing in the background
      """
      RELOCATE WINDOW PROCESSOR totals ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When physical time passes for "3s"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "60s" Kafka consumer group "chain_{{test_id}}" next offset for topic "chain_{{test_id}}" partition 0 is "at least 6"
    When these Kafka messages are rapidly published to topic "chain_{{test_id}}"
      """
      {"tenant":"globex","k":"g-4","v":800}
      {"tenant":"acme","k":"a-4","v":8}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"a-1","tenant":"acme","v":15
      "k":"g-1","tenant":"globex","v":1500
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | relay  |
      | node-1 |
      | node-3 |

  # A WASM guest can keep a row where no count of its server shows it, and gives it out when it is
  # asked to flush. A move asks for that as the guest's server joins it, before the relay closes. Here
  # two records reach the guest right after that. The copy of a guest's state never holds a row, so
  # the move has to ask the guest once more before it takes the copy. The guest passes on every second
  # record of a branch. The domain's time stands almost still, so the guest's own timeout of one
  # second never comes to the rescue.
  @moved_chain_guest
  Scenario: A WASM guest moved alone hands on the records it takes in after its server flushed for the move, on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 10ms;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_filter;
      UPLOAD RESOURCE wasm_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( value I32, tenant STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY even_readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR keeping_even FROM readings
        USING RESOURCE wasm_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO even_readings SET value = value, tenant = tenant;
      START AT '2000-01-01T00:00:00Z' TIME RATE 0.0001;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY readings, RELAY even_readings ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE WASM PROCESSOR keeping_even ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO even_readings;
      """
    # The guest counts these records and drops them.
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","value":101}
      """
    And physical time passes for "2s"
    # A guest passes its first record on only once it is asked to flush, and this move starts new ones.
    And these Plexus commands are executed on the leader node
      """
      RELOCATE WASM PROCESSOR keeping_even ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Given relay owner fan-out for domain "{{domain}}" is paused before dispatch
    And ownership handoff for domain "{{domain}}" pauses after requesting flush
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","value":102}
      """
    Then the relay owner fan-out pause for domain "{{domain}}" is reached
    When these Plexus commands begin executing in the background
      """
      RELOCATE WASM PROCESSOR keeping_even ONTO NODE node-3 IGNORE PREFERENCES;
      """
    # The guest's server joins first, because the relays are on node-1.
    Then the ownership handoff flush pause for domain "{{domain}}" is reached
    When physical time passes for "1s"
    And the relay owner fan-out pause for domain "{{domain}}" is released
    Then relay owner fan-out for domain "{{domain}}" has finished
    When physical time passes for "500ms"
    And the ownership handoff flush pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme","value":2
      "tenant":"globex","value":102
      """
    And the relay subscription does not receive a payload within "2s"

  # A generator makes new records for as long as the relay it samples is open, so a move has to close
  # that relay for the generator to stop, also when only the moved junction writes into it. The test
  # reads its subscription only within its steps, so the subscription drops what finds no room.
  @moved_chain_generator
  Scenario Outline: A generator moved with the junction that feeds the relay it samples goes on sampling, the junction on <junction> and the generator on <generator>, on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "chain_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, k STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant CAPACITY 16;
      CREATE RELAY sampled SCHEMA rec PARAMETRIZED BY by_tenant CAPACITY 16
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'chain_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'chain_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION first FROM incoming PARAMETRIZED BY by_tenant
        TO sampled INHERIT ALL FLUSH IMMEDIATE;
      CREATE GENERATOR synth USING MATERIALIZED STATE sampled EACH 500ms PARAMETRIZED BY by_tenant
        TO result SET tenant = relay_state.sampled.tenant, k = relay_state.sampled.k,
          v = relay_state.sampled.v FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming, RELAY sampled, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION first ONTO NODE <junction> IGNORE PREFERENCES;
      RELOCATE GENERATOR synth ONTO NODE <generator> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result DROPPING;
      """
    And these Kafka messages are rapidly published to topic "chain_{{test_id}}"
      """
      {"tenant":"acme","k":"a-1","v":1}
      {"tenant":"globex","k":"g-1","v":100}
      """
    Then within "90s" the relay subscription receives payloads
      """
      "k":"a-1","tenant":"acme","v":1
      "k":"g-1","tenant":"globex","v":100
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION first, GENERATOR synth ONTO NODE node-2 IGNORE PREFERENCES;
      """
    And these Kafka messages are rapidly published to topic "chain_{{test_id}}"
      """
      {"tenant":"globex","k":"g-2","v":200}
      {"tenant":"acme","k":"a-2","v":2}
      """
    Then within "90s" the relay subscription receives payloads
      """
      "k":"a-2","tenant":"acme","v":2
      "k":"g-2","tenant":"globex","v":200
      """

    Examples:
      | junction | generator |
      | node-1   | node-1    |
      | node-3   | node-1    |

  # `staying` carries the rows of `shared` on into `late`, and the move closes both relays. Once
  # `late` is closed, `staying` soon takes nothing more in, so `shared` has to hand on what it holds
  # before that. A busy generator keeps it full all the time. The test reads its subscription only
  # within its steps, so the subscription drops what finds no room: a blocking one would hold the
  # busy graph back while the move waits for it.
  @moved_chain_staying
  Scenario Outline: A move of <moved> goes through while a junction that stays carries rows from one relay it closes into another, on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "chain_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY seed SCHEMA rec UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY shared SCHEMA rec UNPARAMETRIZED CAPACITY 16;
      CREATE RELAY late SCHEMA rec UNPARAMETRIZED CAPACITY 16;
      CREATE RELAY result_one SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result_two SCHEMA rec UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'chain_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'chain_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO seed INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE GENERATOR busy USING MATERIALIZED STATE seed EACH 50ms UNPARAMETRIZED
        TO shared SET k = relay_state.seed.k, v = relay_state.seed.v FLUSH IMMEDIATE;
      CREATE JUNCTION one FROM shared UNPARAMETRIZED TO result_one INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION staying FROM shared UNPARAMETRIZED TO late INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION two FROM late UNPARAMETRIZED TO result_two INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, GENERATOR busy, RELAY seed, RELAY shared, RELAY late, RELAY result_one, RELAY result_two, JUNCTION one, JUNCTION staying, JUNCTION two ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result_two DROPPING;
      """
    And these Kafka messages are rapidly published to topic "chain_{{test_id}}"
      """
      {"k":"first","v":1}
      """
    Then within "90s" the relay subscription receives payloads
      """
      "k":"first","v":1
      """
    Given relay owner fan-out for domain "{{domain}}" waits "300ms" before each batch
    When physical time passes for "5s"
    And these Plexus commands begin executing in the background
      """
      RELOCATE <moved> ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the background Plexus execution succeeds
    When these Kafka messages are rapidly published to topic "chain_{{test_id}}"
      """
      {"k":"second","v":2}
      """
    Then within "90s" the relay subscription receives payloads
      """
      "k":"second","v":2
      """

    Examples:
      | moved                                      |
      | JUNCTION one, JUNCTION two                 |
      | GENERATOR busy, JUNCTION one, JUNCTION two |

  # `feeder` is partitioned and sits between `arriving` and `carried`. The move takes partition 1 of
  # `feeder` while leaving partition 0 in place, and takes partition 0 of `other` (reading `arriving`)
  # and `changed` (reading `carried`). Partition 0 of `arriving` must close and empty before
  # partition 0 of `carried` closes, or the staying partition 0 of `feeder` fills its queue against
  # closed `carried` and holds `arriving` from emptying until the gate deadline.
  @moved_chain_partial_staying
  Scenario: A move taking only some partitions of a carrying junction finishes under load and delivers every NO ACK record once, on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, kind STRING, k STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, kind string, k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 2 MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY seed SCHEMA rec PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY arriving SCHEMA rec PARAMETRIZED BY by_tenant CAPACITY 4;
      CREATE RELAY carried SCHEMA rec PARAMETRIZED BY by_tenant CAPACITY 4;
      CREATE RELAY orders_out SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE VHOST edge partial-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT seed_ingress ON edge PATH '/seed';
      CREATE HTTP ENDPOINT order_ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR seed_source FROM seed_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO seed INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR order_source FROM order_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO arriving INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE GENERATOR busy USING MATERIALIZED STATE seed EACH 50ms PARAMETRIZED BY by_tenant
        TO arriving SET tenant = relay_state.seed.tenant, kind = 'load', k = relay_state.seed.k,
          v = relay_state.seed.v FLUSH IMMEDIATE;
      CREATE JUNCTION other FROM arriving FILTER WHERE input.kind = 'order' PARAMETRIZED BY by_tenant
        TO orders_out SET tenant = input.tenant, kind = 'other', k = input.k, v = input.v FLUSH IMMEDIATE;
      CREATE JUNCTION feeder FROM arriving PARAMETRIZED BY by_tenant
        TO carried INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION changed FROM carried FILTER WHERE input.kind = 'order' PARAMETRIZED BY by_tenant
        TO orders_out SET tenant = input.tenant, kind = 'changed', k = input.k, v = input.v FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE GENERATOR busy, RELAY seed, RELAY arriving, RELAY carried, RELAY orders_out ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION other PARTITION 0, JUNCTION feeder PARTITION 1, JUNCTION changed PARTITION 0 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION other PARTITION 1, JUNCTION feeder PARTITION 0, JUNCTION changed PARTITION 1 ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO orders_out;
      """
    # Seed both partitions so `busy` keeps partition 0 and partition 1 under continuous load.
    And http payload is posted to node "node-1" with host "partial-{{test_id}}.example.com" path "/seed"
      """
      {"tenant":"acme","kind":"seed","k":"s-a","v":0}
      """
    And http payload is posted to node "node-1" with host "partial-{{test_id}}.example.com" path "/seed"
      """
      {"tenant":"eta","kind":"seed","k":"s-e","v":0}
      """
    And http payload is posted to node "node-1" with host "partial-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","kind":"order","k":"a-1","v":1}
      """
    And http payload is posted to node "node-1" with host "partial-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"eta","kind":"order","k":"e-1","v":10}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"a-1","kind":"other","tenant":"acme","v":1
      "k":"a-1","kind":"changed","tenant":"acme","v":1
      "k":"e-1","kind":"other","tenant":"eta","v":10
      "k":"e-1","kind":"changed","tenant":"eta","v":10
      """
    Given relay owner fan-out for domain "{{domain}}" waits "300ms" before each batch
    When physical time passes for "4s"
    And http payload is posted to node "node-1" with host "partial-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","kind":"order","k":"a-2","v":2}
      """
    And http payload is posted to node "node-1" with host "partial-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"eta","kind":"order","k":"e-2","v":20}
      """
    And these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION other PARTITION 0, JUNCTION feeder PARTITION 1, JUNCTION changed PARTITION 0 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the background Plexus execution succeeds
    When http payload is posted to node "node-1" with host "partial-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","kind":"order","k":"a-3","v":3}
      """
    And http payload is posted to node "node-1" with host "partial-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"eta","kind":"order","k":"e-3","v":30}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"a-2","kind":"other","tenant":"acme","v":2
      "k":"a-2","kind":"changed","tenant":"acme","v":2
      "k":"e-2","kind":"other","tenant":"eta","v":20
      "k":"e-2","kind":"changed","tenant":"eta","v":20
      "k":"a-3","kind":"other","tenant":"acme","v":3
      "k":"a-3","kind":"changed","tenant":"acme","v":3
      "k":"e-3","kind":"other","tenant":"eta","v":30
      "k":"e-3","kind":"changed","tenant":"eta","v":30
      """
    And the relay subscription does not receive a payload within "2s"
