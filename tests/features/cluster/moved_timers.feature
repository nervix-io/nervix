@moved_timers
Feature: A result that falls due while its graph node moves to another server leaves once
  Some graph nodes send a result because time has passed, not because a record arrived. A planned
  move copies what such a graph node remembers, changes the schedule and then ends the graph node on
  its former server. A result can fall due in between, and exactly one of the two servers sends it:
  the new one when the copy holds what the result is made of, and the former one when only it has the
  records. Every move here waits between the copy and the change of the schedule, for a moment or for
  longer than the result takes to fall due. A graph node that a change replaces on its own server
  goes on from what the replaced one leaves, so what falls due during the change leaves once as well.

  # The window falls due six seconds after the first record of its branch.
  @moved_timers_window
  Scenario Outline: A window result that falls due during the move of <moved> leaves once, the pause <pause>, on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/records';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM incoming
        WIDTH 6s DURATION STEP 6s DURATION PARAMETRIZED BY by_tenant
        TO result SET tenant = FIRST(input.tenant), v = SUM(input.v);
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY incoming, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR totals ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":100}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":4}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":200}
      """
    And these Plexus commands begin executing in the background
      """
      RELOCATE <moved> ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When physical time passes for "<pause>"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme","v":7
      "tenant":"globex","v":300
      """
    And the relay subscription does not receive a payload within "8s"

    Examples:
      | moved                                 | pause |
      | WINDOW PROCESSOR totals               | 1ms   |
      | WINDOW PROCESSOR totals               | 7s    |
      | WINDOW PROCESSOR totals, RELAY result | 7s    |

  # The guest totals six seconds of amounts and keeps the total until they are over, through every
  # flush a move asks for. The move takes the total along, and the guest asks for its timeout again
  # with its next input, so the new server reports the total whose time ran out on the way.
  @moved_timers_guest
  Scenario Outline: A total whose timeout falls due while its WASM guest moves leaves once, the pause <pause>, on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_summary;
      UPLOAD RESOURCE wasm_summary VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA purchase ( tenant STRING, amount I64 );
      CREATE SCHEMA summary ( period_total I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA purchase_wire MODE STRICT ( tenant string, amount integer );
      CREATE WIRE JSON CODEC purchase_codec FROM WIRE SCHEMA purchase_wire TO SCHEMA purchase;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY purchases SCHEMA purchase PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/purchases';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING purchase_codec
        TO purchases INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR summarizing FROM purchases
        USING RESOURCE wasm_summary VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO summaries SET period_total = period_total;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY purchases, RELAY summaries ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE WASM PROCESSOR summarizing ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO summaries;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"acme","amount":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"globex","amount":100}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"acme","amount":4}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"globex","amount":200}
      """
    And these Plexus commands begin executing in the background
      """
      RELOCATE WASM PROCESSOR summarizing ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When physical time passes for "<pause>"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    # The guest on the new server asks for its timeout with its next input. An amount of zero makes it
    # ask and changes no total, so the totals are the same if a period ended before the move began.
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"acme","amount":0}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"globex","amount":0}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "period_total":7
      key={"tenant":"globex"} | "period_total":300
      """
    And the relay subscription does not receive a payload within "8s"

    Examples:
      | pause |
      | 1ms   |
      | 7s    |

  @moved_timers_guest
  Scenario: A total whose timeout falls due while its WASM guest moves leaves once although the guest is one that a state reset started, on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_summary;
      UPLOAD RESOURCE wasm_summary VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA purchase ( tenant STRING, amount I64 );
      CREATE SCHEMA summary ( period_total I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA purchase_wire MODE STRICT ( tenant string, amount integer );
      CREATE WIRE JSON CODEC purchase_codec FROM WIRE SCHEMA purchase_wire TO SCHEMA purchase;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY purchases SCHEMA purchase PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/purchases';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING purchase_codec
        TO purchases INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR summarizing FROM purchases
        USING RESOURCE wasm_summary VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO summaries SET period_total = period_total;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY purchases, RELAY summaries ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE WASM PROCESSOR summarizing ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO summaries;
      """
    # The reset ends the guests that sent these totals and starts fresh ones, which move later.
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"acme","amount":5}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"globex","amount":50}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "period_total":5
      key={"tenant":"globex"} | "period_total":50
      """
    When WASM processor "summarizing" state is reset for branch
      """
      {"tenant":"acme"}
      """
    And WASM processor "summarizing" state is reset for branch
      """
      {"tenant":"globex"}
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"acme","amount":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"globex","amount":100}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"acme","amount":4}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"globex","amount":200}
      """
    And these Plexus commands begin executing in the background
      """
      RELOCATE WASM PROCESSOR summarizing ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When physical time passes for "7s"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    # The guest on the new server asks for its timeout with its next input. An amount of zero makes it
    # ask and changes no total, so the totals are the same if a period ended before the move began.
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"acme","amount":0}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"globex","amount":0}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "period_total":7
      key={"tenant":"globex"} | "period_total":300
      """
    And the relay subscription does not receive a payload within "8s"

  # The copy of a reorderer holds none of its rows, so only the former server can send them. It sends
  # those whose time ran out and gives the others back to their source, which sends them again. A
  # source without acknowledgements has nothing to send again, so its rows leave only because the
  # former server sends them.
  @moved_timers_reorderer
  Scenario Outline: A row whose MAX TIME runs out during the move of <moved> leaves once, its source in MODE <mode>, the pause <pause>, on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "timers_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA held_order ( v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'timers_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'timers_{{test_id}}' START AT EARLIEST
        MODE <mode>
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE REORDERER held FROM incoming BY SCHEMA held_order INHERIT v MAX TIME 6s
        PARAMETRIZED BY by_tenant TO result INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE REORDERER held ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When these Kafka messages are rapidly published to topic "timers_{{test_id}}"
      """
      {"tenant":"acme","v":4}
      {"tenant":"globex","v":200}
      {"tenant":"acme","v":3}
      {"tenant":"globex","v":100}
      """
    Then within "90s" node "node-3" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      domain="{{domain}}"
      target_kind="REORDERER"
      target="held"
      direction="received"
      relay="incoming"
      """
    When these Plexus commands begin executing in the background
      """
      RELOCATE <moved> ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When physical time passes for "<pause>"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme","v":3
      "tenant":"acme","v":4
      "tenant":"globex","v":100
      "tenant":"globex","v":200
      """
    And the relay subscription does not receive a payload within "8s"
    And within "60s" Kafka consumer group "timers_{{test_id}}" next offset for topic "timers_{{test_id}}" partition 0 is "at least 4"

    Examples:
      | moved                        | mode                                                                                      | pause |
      | REORDERER held               | ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s | 1ms   |
      | REORDERER held               | ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s | 7s    |
      | REORDERER held               | NO ACK                                                                                    | 7s    |
      | REORDERER held, RELAY result | NO ACK                                                                                    | 7s    |

  # No payment ever comes, so every order waits its six seconds in vain and the correlator then sends
  # it to aside. The records a correlator holds stay behind on the former server like a reorderer's.
  @moved_timers_correlator
  Scenario Outline: An order whose correlation times out during the move of <moved> leaves once, its source in MODE <mode>, the pause <pause>, on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "timers_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA value_key ( v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY orders SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY payments SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY aside SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY paired SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'timers_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'timers_{{test_id}}' START AT EARLIEST
        MODE <mode>
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE CORRELATOR pairing
        LEFT FROM orders
        RIGHT FROM payments
        CORRELATE BY SCHEMA value_key LEFT INHERIT v RIGHT INHERIT v
        MATCH EARLIEST
        MAX TIME 6s
        ON CORRELATION TIMEOUT SEND TO aside, DROP
        PARAMETRIZED BY by_tenant
        TO paired SET tenant = left.tenant, v = right.v FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY orders, RELAY payments, RELAY aside, RELAY paired ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE CORRELATOR pairing ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO aside;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When these Kafka messages are rapidly published to topic "timers_{{test_id}}"
      """
      {"tenant":"acme","v":3}
      {"tenant":"globex","v":100}
      {"tenant":"acme","v":4}
      {"tenant":"globex","v":200}
      """
    Then within "90s" node "node-3" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      domain="{{domain}}"
      target_kind="CORRELATOR"
      target="pairing"
      direction="received"
      relay="orders"
      """
    When these Plexus commands begin executing in the background
      """
      RELOCATE <moved> ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When physical time passes for "<pause>"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme","v":3
      "tenant":"acme","v":4
      "tenant":"globex","v":100
      "tenant":"globex","v":200
      """
    And the relay subscription does not receive a payload within "8s"
    And within "60s" Kafka consumer group "timers_{{test_id}}" next offset for topic "timers_{{test_id}}" partition 0 is "at least 4"

    Examples:
      | moved                           | mode                                                                                      | pause |
      | CORRELATOR pairing              | ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s | 1ms   |
      | CORRELATOR pairing              | ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s | 7s    |
      | CORRELATOR pairing              | NO ACK                                                                                    | 7s    |
      | CORRELATOR pairing, RELAY aside | NO ACK                                                                                    | 7s    |

  # The new junction completes the corridor of the colocation rule, so the change that creates it also
  # moves the window to node-1, where the other rule keeps the relays, and every server builds the
  # domain anew. The window falls due before its former server learns of the change, or while that
  # server ends the whole graph it ran.
  @moved_timers_rebuild
  Scenario Outline: A window result leaves once when <change> moves its window and rebuilds the domain, <prepared> after the copy and <ending> into the end of the former graph, on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY feeder SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/records';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM incoming
        WIDTH 6s DURATION STEP 6s DURATION PARAMETRIZED BY by_tenant
        TO result SET tenant = FIRST(input.tenant), v = SUM(input.v);
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY feeder, RELAY incoming, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR totals ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE PLACEMENT anchored FOR feeder, incoming, result REQUIRE NODES WHERE node.name = 'node-1';
      CREATE PLACEMENT together FROM feeder TO totals REQUIRE COLOCATION;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    And the teardown of domain "{{domain}}" on node "node-3" holds
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":100}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":4}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":200}
      """
    And these Plexus commands begin executing in the background
      """
      <statements>
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When physical time passes for "<prepared>"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the teardown of domain "{{domain}}" on node "node-3" reaches its hold
    When physical time passes for "<ending>"
    And the teardown of domain "{{domain}}" on node "node-3" leaves its hold
    Then within "90s" the background Plexus execution reaches a successful outcome
    And node "node-1" eventually reports status containing "kind=window_processor name=totals owner=node-1"
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme","v":7
      "tenant":"globex","v":300
      """
    And the relay subscription does not receive a payload within "8s"

    Examples:
      | change                                  | statements                                                                                                                                                                 | prepared | ending |
      | a new graph node                        | CREATE JUNCTION joiner FROM feeder PARAMETRIZED BY by_tenant TO incoming INHERIT ALL FLUSH IMMEDIATE;                                                                      | 7s       | 1ms    |
      | a new graph node                        | CREATE JUNCTION joiner FROM feeder PARAMETRIZED BY by_tenant TO incoming INHERIT ALL FLUSH IMMEDIATE;                                                                      | 1ms      | 7s     |
      | a new graph node with an altered window | BEGIN; ALTER WINDOW PROCESSOR totals ADD ON LIMIT ERROR LOG; CREATE JUNCTION joiner FROM feeder PARAMETRIZED BY by_tenant TO incoming INHERIT ALL FLUSH IMMEDIATE; COMMIT; | 1ms      | 1ms    |

  # The branches of the window take seven seconds to end, so it falls due between the moment they stop
  # and their last flush. The alteration replaces the window alone. The new junction has nothing to do
  # with the window, but every server builds the whole domain anew for it.
  @moved_timers_in_place
  Scenario Outline: A window result that falls due while <change> replaces the window on its server leaves once, on <nodes> nodes
    Given the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY refused SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY reviewed SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/records';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM incoming
        WIDTH 6s DURATION STEP 6s DURATION PARAMETRIZED BY by_tenant
        TO result SET tenant = FIRST(input.tenant), v = SUM(input.v);
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY incoming, RELAY result, RELAY refused, RELAY reviewed, WINDOW PROCESSOR totals ONTO NODE <server> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given every branch of window_processor "totals" takes "7s" to finish its stop
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":100}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":4}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":200}
      """
    And these Plexus commands begin executing in the background
      """
      <statement>
      """
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme","v":7
      "tenant":"globex","v":300
      """
    And the relay subscription does not receive a payload within "8s"

    Examples:
      | change             | statement                                                                                                | nodes | server |
      | its own alteration | ALTER WINDOW PROCESSOR totals ADD ON LIMIT ERROR SEND TO refused SET tenant = input.tenant, v = input.v; | 1     | node-1 |
      | its own alteration | ALTER WINDOW PROCESSOR totals ADD ON LIMIT ERROR SEND TO refused SET tenant = input.tenant, v = input.v; | 3     | node-2 |
      | a new junction     | CREATE JUNCTION review FROM refused PARAMETRIZED BY by_tenant TO reviewed INHERIT ALL FLUSH IMMEDIATE;   | 1     | node-1 |
      | a new junction     | CREATE JUNCTION review FROM refused PARAMETRIZED BY by_tenant TO reviewed INHERIT ALL FLUSH IMMEDIATE;   | 3     | node-2 |

  # The junction behind the window keeps what it takes in for up to twenty seconds. The server that runs
  # both is slow to end the former graph, so the window falls due after the domain came to rest and
  # before that graph is gone. A result it sent then would end with the junction.
  @moved_timers_in_place
  Scenario Outline: A window result that falls due before the former graph ends leaves once through a slow junction, on <nodes> nodes
    Given the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY slow SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY refused SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY reviewed SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/records';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM incoming
        WIDTH 6s DURATION STEP 6s DURATION PARAMETRIZED BY by_tenant
        TO result SET tenant = FIRST(input.tenant), v = SUM(input.v);
      CREATE JUNCTION late FROM result PARAMETRIZED BY by_tenant
        TO slow INHERIT ALL FLUSH EACH 20s MAX BATCH SIZE 1MiB;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY incoming, RELAY result, RELAY slow, WINDOW PROCESSOR totals, JUNCTION late ONTO NODE <server> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO slow;
      """
    Given every branch of junction "late" takes "3s" to finish its stop
    And the teardown of domain "{{domain}}" on node "<server>" holds
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":100}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":4}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":200}
      """
    And these Plexus commands begin executing in the background
      """
      CREATE JUNCTION review FROM refused PARAMETRIZED BY by_tenant TO reviewed INHERIT ALL FLUSH IMMEDIATE;
      """
    Then the teardown of domain "{{domain}}" on node "<server>" reaches its hold
    When physical time passes for "8s"
    And the teardown of domain "{{domain}}" on node "<server>" leaves its hold
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme","v":7
      "tenant":"globex","v":300
      """
    And the relay subscription does not receive a payload within "8s"

    Examples:
      | nodes | server |
      | 1     | node-1 |
      | 3     | node-2 |

  # The branches of the window live for eight seconds after their last record. The domain is built
  # anew and then stays paused for ten seconds, so the lifetime of the branches runs out while the
  # window rests, soon after the window itself. What a branch remembers holds its result, so the
  # branch stays until the domain runs on.
  @moved_timers_in_place
  Scenario Outline: A window result that falls due in a pause leaves once although the pause outlasts its branch, on <nodes> nodes
    Given branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 8s MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY refused SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY reviewed SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/records';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM incoming
        WIDTH 6s DURATION STEP 6s DURATION PARAMETRIZED BY by_tenant
        TO result SET tenant = FIRST(input.tenant), v = SUM(input.v);
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY incoming, RELAY result, RELAY refused, RELAY reviewed, WINDOW PROCESSOR totals ONTO NODE <server> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Then the current leader node is saved as placeholder "leader"
    Given domain resume on node "{{leader}}" pauses at its proposal boundary
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":100}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":4}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":200}
      """
    And these Plexus commands begin executing in the background
      """
      CREATE JUNCTION review FROM refused PARAMETRIZED BY by_tenant TO reviewed INHERIT ALL FLUSH IMMEDIATE;
      """
    Then domain resume on node "{{leader}}" reaches its proposal boundary
    When physical time passes for "10s"
    And domain resume on node "{{leader}}" leaves its proposal boundary
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme","v":7
      "tenant":"globex","v":300
      """
    And the relay subscription does not receive a payload within "8s"

    Examples:
      | nodes | server |
      | 1     | node-1 |
      | 3     | node-2 |

  # The emitter waits for a setting that nobody sends. It holds the first record meanwhile, and the
  # second one waits in its queue. The emitter is DETACHED, so no source waits for these records, and
  # no change of the domain does either.
  @moved_timers_in_place
  Scenario Outline: A change beside a window goes through while a DETACHED emitter waits for a state that nobody sends, on <nodes> nodes
    Given the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY settings SCHEMA rec PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY refused SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY reviewed SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/records';
      CREATE HTTP CLIENT archive_api CONFIG { endpoint = 'http://127.0.0.1:1', timeout_ms = 5000 };
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM incoming
        WIDTH 6s DURATION STEP 6s DURATION PARAMETRIZED BY by_tenant
        TO result SET tenant = FIRST(input.tenant), v = SUM(input.v);
      CREATE HTTP REQUEST EMITTER archive FROM incoming DETACHED
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO archive_api METHOD 'POST' PATH '/records'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY RETRY
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY incoming, RELAY settings, RELAY result, WINDOW PROCESSOR totals, EMITTER archive ONTO NODE <server> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":100}
      """
    And these Plexus commands begin executing in the background
      """
      CREATE JUNCTION review FROM refused PARAMETRIZED BY by_tenant TO reviewed INHERIT ALL FLUSH IMMEDIATE;
      """
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme","v":3
      "tenant":"globex","v":100
      """
    And the relay subscription does not receive a payload within "8s"

    Examples:
      | nodes | server |
      | 1     | node-1 |
      | 3     | node-2 |

  # Every question waits for the sum of its tenant, which the window sends once its six seconds are
  # over. A window rests before the domain is built anew, but not while a record needs what it holds:
  # the change waits for the answers instead.
  @moved_timers_in_place
  Scenario Outline: A change waits for the window whose result a waiting record needs, and every record is answered once, on <nodes> nodes
    Given the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA answer ( tenant STRING, question I64, total I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY sums SCHEMA rec PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY questions SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY answers SCHEMA answer PARAMETRIZED BY by_tenant;
      CREATE RELAY refused SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY reviewed SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/records';
      CREATE HTTP ENDPOINT desk ON edge PATH '/questions';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR asked FROM desk MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO questions INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM incoming
        WIDTH 6s DURATION STEP 6s DURATION PARAMETRIZED BY by_tenant
        TO sums SET tenant = FIRST(input.tenant), v = SUM(input.v);
      CREATE JUNCTION answering FROM questions PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE sums REQUIRED WAIT
        TO answers SET tenant = input.tenant, question = input.v, total = relay_state.sums.v FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY incoming, RELAY sums, WINDOW PROCESSOR totals ONTO NODE <server> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO answers;
      """
    Given junction "answering" takes "1ms" to read its materialized state
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":100}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":4}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":200}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/questions"
      """
      {"tenant":"acme","v":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/questions"
      """
      {"tenant":"globex","v":2}
      """
    Then junction "answering" has parked 2 messages on its materialized state
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/questions"
      """
      {"tenant":"acme","v":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/questions"
      """
      {"tenant":"globex","v":4}
      """
    And these Plexus commands begin executing in the background
      """
      CREATE JUNCTION review FROM refused PARAMETRIZED BY by_tenant TO reviewed INHERIT ALL FLUSH IMMEDIATE;
      """
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "question":1,"tenant":"acme","total":7
      "question":2,"tenant":"globex","total":300
      "question":3,"tenant":"acme","total":7
      "question":4,"tenant":"globex","total":300
      """
    And the relay subscription does not receive a payload within "8s"

    Examples:
      | nodes | server |
      | 1     | node-1 |
      | 3     | node-2 |
