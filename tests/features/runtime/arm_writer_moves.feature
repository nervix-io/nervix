@arm_writer_moves
Feature: Planned moves and repartitions count every relay a graph node writes into
  A graph node writes rows into a relay through its routes, through the error arms of a route,
  through its own error arms, written once before its first route, and through a correlator's
  ON CORRELATION TIMEOUT SEND TO action. A planned move holds the relays its moved graph nodes read,
  except a relay only moved graph nodes write into, and every cluster node that runs a graph node
  writing into a held relay holds its rows back. A repartition replaces every graph node that reads,
  writes or reads the state of a relay its parametrizer divides. Each of them counts every way of
  writing, so a row written through an arm or a timeout action while a move runs arrives exactly
  once, and the move finishes. In each scenario every row fails a filter that divides by zero, or
  waits in vain for its partner, so it reaches the relay only through the arm or the timeout action
  the example names.

  @arm_writer_moves_with_reader
  Scenario Outline: A move of a junction and of the reader of its <case> delivers what the junction holds on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-arm-move.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION upstream FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        <body>;
      CREATE JUNCTION reader FROM aside UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION upstream, JUNCTION reader, RELAY incoming, RELAY aside, RELAY other, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    # Only the moved junction writes into aside, so the move leaves it open.
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE RELOCATION JUNCTION upstream, JUNCTION reader ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      gated relays: incoming
      """
    When http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/in"
      """
      {"k":"r-1","v":0}
      """
    And http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/in"
      """
      {"k":"r-2","v":0}
      """
    And these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION upstream, JUNCTION reader ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1"
      "k":"r-2"
      """
    And the background Plexus execution succeeds
    And the relay subscription does not receive a payload within "2s"
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=reader owner=node-2
      """

    Examples:
      | case              | body                                                                                                                                             |
      | ordinary route    | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              |
      | route's error arm | UNPARAMETRIZED TO other SET k = input.k, v = 10 / input.v FLUSH IMMEDIATE ON ANY ERROR SEND TO aside SET k = input.k, v = input.v                |
      | own error arm     | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE |

  # The writer runs on node-3, which runs nothing else the move moves or holds. It writes its row
  # once the move has captured the deduplicator's keys and prepared them on node-2, so a row that
  # reached the deduplicator on node-1 then would be missing from the keys node-2 starts from.
  @arm_writer_moves_reader_only
  Scenario Outline: A move of a deduplicator keeps the key of a row a junction's <case> writes into its relay while the move prepares on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE SCHEMA rec_key ( k STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-arm-move.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION writer FROM incoming
        <body>;
      CREATE DEDUPLICATOR reader FROM aside DEDUPLICATE ON SCHEMA rec_key INHERIT k MAX TIME 10m
        UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION writer, RELAY incoming, RELAY other ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR reader, RELAY aside, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR reader ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/in"
      """
      {"k":"r-1","v":0}
      """
    And physical time passes for "3s"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1"
      """
    And the background Plexus execution succeeds
    # The deduplicator on node-2 remembers r-1, so its repeat ends there.
    When http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/in"
      """
      {"k":"r-1","v":0}
      """
    Then the relay subscription does not receive a payload within "5s"
    When http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/in"
      """
      {"k":"r-2","v":0}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-2"
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | case              | body                                                                                                                                             |
      | ordinary route    | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              |
      | route's error arm | UNPARAMETRIZED TO other SET k = input.k, v = 10 / input.v FLUSH IMMEDIATE ON ANY ERROR SEND TO aside SET k = input.k, v = input.v                |
      | own error arm     | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE |

  @arm_writer_moves_writer_only
  Scenario Outline: A move of a junction delivers what it holds through its <case> into a relay the move leaves open on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-arm-move.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION upstream FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        <body>;
      CREATE JUNCTION reader FROM aside UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION upstream, RELAY incoming ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION reader, RELAY aside, RELAY other, RELAY result ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    And http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/in"
      """
      {"k":"r-1","v":0}
      """
    And http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/in"
      """
      {"k":"r-2","v":0}
      """
    And these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION upstream ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1"
      "k":"r-2"
      """
    And the background Plexus execution succeeds
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | case              | body                                                                                                                                             |
      | ordinary route    | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              |
      | route's error arm | UNPARAMETRIZED TO other SET k = input.k, v = 10 / input.v FLUSH IMMEDIATE ON ANY ERROR SEND TO aside SET k = input.k, v = input.v                |
      | own error arm     | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE |

  # Each order waits five seconds for a payment that never comes, and the correlator then sends it to
  # aside. The move holds its gate for eight seconds, so the timeout fires while the move holds it.
  @arm_writer_moves_correlation_timeout
  Scenario Outline: A move of <moved> delivers what a correlator's timeout action writes while the move holds its gate on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE SCHEMA rec_key ( k STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY orders SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY payments SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY paired SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-arm-move.example.com;
      CREATE HTTP ENDPOINT order_ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR order_source FROM order_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payment_source FROM payment_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO payments INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CORRELATOR pairing
        LEFT FROM orders
        RIGHT FROM payments
        CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k
        MATCH EARLIEST
        MAX TIME 5s
        ON CORRELATION TIMEOUT SEND TO aside, DROP
        UNPARAMETRIZED
        TO paired SET k = left.k, v = right.v FLUSH IMMEDIATE;
      CREATE JUNCTION reader FROM aside UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE CORRELATOR pairing, RELAY orders, RELAY payments, RELAY paired ONTO NODE <writer_node> IGNORE PREFERENCES;
      RELOCATE JUNCTION reader, RELAY aside, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    # Only the moved correlator writes into aside, so the move leaves it open.
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE RELOCATION <relocated> ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      gated relays: orders, payments
      """
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/orders"
      """
      {"k":"r-1","v":0}
      """
    And these Plexus commands begin executing in the background
      """
      RELOCATE <relocated> ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When physical time passes for "8s"
    And the entity gate pause for domain "{{domain}}" is released
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1"
      """
    And the background Plexus execution succeeds
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | moved                                         | writer_node | relocated                           |
      | the correlator and the reader of its timeouts | node-1      | CORRELATOR pairing, JUNCTION reader |
      | the correlator                                | node-1      | CORRELATOR pairing                  |

  # The correlator runs on node-3, which runs nothing else the move moves or holds. Its order waits
  # five seconds in vain for a payment once the move has captured the deduplicator's keys and
  # prepared them on node-2, so the order it then sends to aside would be missing from the keys
  # node-2 starts from if it reached the deduplicator on node-1.
  @arm_writer_moves_correlation_timeout_reader_only
  Scenario: A move of a deduplicator keeps the key of a row a correlator's timeout action writes into its relay while the move prepares on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE SCHEMA rec_key ( k STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY orders SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY payments SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY paired SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-arm-move.example.com;
      CREATE HTTP ENDPOINT order_ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR order_source FROM order_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payment_source FROM payment_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO payments INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CORRELATOR pairing
        LEFT FROM orders
        RIGHT FROM payments
        CORRELATE BY SCHEMA rec_key LEFT INHERIT k RIGHT INHERIT k
        MATCH EARLIEST
        MAX TIME 5s
        ON CORRELATION TIMEOUT SEND TO aside, DROP
        UNPARAMETRIZED
        TO paired SET k = left.k, v = right.v FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR reader FROM aside DEDUPLICATE ON SCHEMA rec_key INHERIT k MAX TIME 10m
        UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE CORRELATOR pairing, RELAY orders, RELAY payments, RELAY paired ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR reader, RELAY aside, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR reader ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/orders"
      """
      {"k":"r-1","v":0}
      """
    And physical time passes for "8s"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1"
      """
    And the background Plexus execution succeeds
    # The deduplicator on node-2 remembers r-1, so the repeat its timeout sends ends there.
    When http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/orders"
      """
      {"k":"r-1","v":0}
      """
    Then the relay subscription does not receive a payload within "10s"
    When http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/orders"
      """
      {"k":"r-2","v":0}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-2"
      """
    And the relay subscription does not receive a payload within "2s"

  # The junction the move leaves alone runs on node-3 and writes nothing while the move runs; once the
  # move finished, the relay it shares is open to it again.
  @arm_writer_moves_shared_relay
  Scenario Outline: A move of a junction and of its reader delivers what the junction holds for its <way> into a relay another junction's <outside_way> writes into too on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY outside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY outside_other SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-arm-move.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT outside_ingress ON edge PATH '/outside';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR outside_source FROM outside_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO outside INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION upstream FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        <body>;
      CREATE JUNCTION outsider FROM outside
        <outside_body>;
      CREATE JUNCTION reader FROM aside UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION upstream, JUNCTION reader, RELAY incoming, RELAY aside, RELAY other, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION outsider, RELAY outside, RELAY outside_other ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    # The junction the move leaves alone writes into aside, so the move holds it.
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE RELOCATION JUNCTION upstream, JUNCTION reader ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      gated relays: aside, incoming
      """
    When http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/in"
      """
      {"k":"r-1","v":0}
      """
    And http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/in"
      """
      {"k":"r-2","v":0}
      """
    And these Plexus commands begin executing in the background
      """
      RELOCATE JUNCTION upstream, JUNCTION reader ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1"
      "k":"r-2"
      """
    And the background Plexus execution succeeds
    When http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/outside"
      """
      {"k":"o-1","v":0}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"o-1"
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | way            | outside_way    | body                                                                                                                                             | outside_body                                                                                                                                             |
      | ordinary route | ordinary route | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                                      |
      | ordinary route | own error arm  | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO outside_other INHERIT ALL FLUSH IMMEDIATE |
      | own error arm  | ordinary route | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                                      |
      | own error arm  | own error arm  | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO outside_other INHERIT ALL FLUSH IMMEDIATE |

  # An error arm sends into a relay of its node's own parametrizer, so the rows it writes are divided
  # by the new partition count once the repartition begins.
  @arm_writer_moves_repartition
  Scenario Outline: A repartition keeps every row a junction's own error arm writes into a relay its parametrizer divides on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, n I64, v I64 );
      CREATE JAQ JSON CODEC rec_codec TO SCHEMA rec WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA rec_key ( k STRING );
      CREATE PARAMETRIZER by_k SCHEMA rec_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_k;
      CREATE RELAY aside SCHEMA rec PARAMETRIZED BY by_k;
      CREATE RELAY other SCHEMA rec PARAMETRIZED BY by_k;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_k;
      CREATE VHOST edge http-{{test_id}}-arm-move.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_k SET k = message.k FLUSH IMMEDIATE;
      CREATE JUNCTION upstream FROM incoming FILTER WHERE 10 / input.v > 0 PARAMETRIZED BY by_k
        ON EVALUATION ERROR SEND TO aside SET k = input.k, n = input.n, v = input.v
        TO other INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION reader FROM aside PARAMETRIZED BY by_k TO result INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO result;
      START;
      """
    When http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/in"
      """
      [
        {"k":"eta","n":1,"v":0},
        {"k":"gamma","n":1,"v":0},
        {"k":"beta","n":1,"v":0},
        {"k":"lambda","n":1,"v":0},
        {"k":"xi","n":1,"v":0},
        {"k":"kappa","n":1,"v":0}
      ]
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"eta","n":1
      "k":"gamma","n":1
      "k":"beta","n":1
      "k":"lambda","n":1
      "k":"xi","n":1
      "k":"kappa","n":1
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_k SET PARTITIONS 4;
      """
    And http payload is posted to host "http-{{test_id}}-arm-move.example.com" path "/in"
      """
      [
        {"k":"eta","n":2,"v":0},
        {"k":"gamma","n":2,"v":0},
        {"k":"beta","n":2,"v":0},
        {"k":"lambda","n":2,"v":0},
        {"k":"xi","n":2,"v":0},
        {"k":"kappa","n":2,"v":0}
      ]
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"eta","n":2
      "k":"gamma","n":2
      "k":"beta","n":2
      "k":"lambda","n":2
      "k":"xi","n":2
      "k":"kappa","n":2
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
