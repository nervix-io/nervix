@relay_branch_moves
Feature: A planned change holds and moves a relay's branches and refuses nothing the relay accepted

  A closed gate makes senders wait. A batch a relay accepted stays in its branch's part through the
  hold, or moves on into its readers, and is read once and in its key's order afterwards. A source
  that acknowledges is never told that such a batch failed, and a source that does not acknowledge
  loses none.

  # Both sources send on through every change, one that reads a record again when it is not
  # acknowledged and one that cannot. The relay, its reader and the ingestors run on different
  # nodes and change places, so records are on their way between nodes when a gate closes and when
  # the nodes open theirs again, each at its own time.
  @relay_branch_moves_traffic
  Scenario Outline: Records of an acknowledging and an unacknowledging source pass <changes> once and in order
    Given Kafka is running
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "acked_{{test_id}}" exists with 1 partitions
    And Kafka topic "unacked_{{test_id}}" exists with 1 partitions
    And Kafka topic "output_{{test_id}}" exists with 1 partitions
    And Kafka topic "output_{{test_id}}" is observed
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY spare_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY passed_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR acked_in FROM broker TOPIC 'acked_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'acked_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 16 BATCH TIMEOUT 10ms ACK TIMEOUT 5m RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING incoming_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR unacked_in FROM broker TOPIC 'unacked_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'unacked_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING incoming_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION pass_on FROM orders PARAMETRIZED BY by_tenant
        TO passed_orders INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER output FROM passed_orders ATTACHED
        TO broker TOPIC 'output_{{test_id}}'
          MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m RETRY POLICY BACKOFF 200ms MAX 5s
          ENCODE USING incoming_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      <placement>
      """
    When interleaved records of tenants "acme, globex" begin streaming to Kafka topic "acked_{{test_id}}" as "acked"
    And interleaved records of tenants "acme, globex" begin streaming to Kafka topic "unacked_{{test_id}}" as "unacked"
    Then node "node-1" observability metric "nervix_ingestor_read_payloads_total" with labels eventually reaches at least 100
      """
      domain="{{domain}}"
      ingestor="unacked_in"
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER JUNCTION pass_on ADD FROM spare_orders;
      <move>
      ALTER JUNCTION pass_on DROP FROM spare_orders;
      <drain>
      ALTER JUNCTION pass_on ADD FROM spare_orders;
      ALTER JUNCTION pass_on DROP FROM spare_orders;
      """
    And the record streams end
    Then the observed broker has every numbered record exactly once and in order, with at most "45s" between two of them
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually totals 0 across the nodes that count it
      """
      domain="{{domain}}"
      outcome="failed"
      """
    And cluster observability metric "nervix_ingestor_transport_acknowledgements_total" with labels eventually totals 0 across the nodes that count it
      """
      domain="{{domain}}"
      operation="reject"
      """
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 0 across the nodes that count it
      """
      domain="{{domain}}"
      """

    Examples:
      | cluster_size | changes                                                  | placement                                                                                                                                                                                                                                           | move                                                                                                                                                                      | drain                                    |
      | 1            | alterations of their reader on 1 node                    | SHOW CLUSTER STATUS;                                                                                                                                                                                                                                | SHOW CLUSTER STATUS;                                                                                                                                                      | SHOW CLUSTER STATUS;                     |
      | 3            | alterations of their reader and moves of their relay     | RELOCATE INGESTOR acked_in, INGESTOR unacked_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES; RELOCATE JUNCTION pass_on, RELAY passed_orders, EMITTER output ONTO NODE node-3 IGNORE PREFERENCES; | RELOCATE RELAY orders ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES;                                                     | DRAIN NODE node-2; UNCORDON NODE node-2; |
      | 3            | alterations and moves of their reader                    | RELOCATE INGESTOR acked_in, INGESTOR unacked_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES; RELOCATE JUNCTION pass_on, RELAY passed_orders, EMITTER output ONTO NODE node-3 IGNORE PREFERENCES; | RELOCATE JUNCTION pass_on ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE JUNCTION pass_on ONTO NODE node-3 IGNORE PREFERENCES;                                             | DRAIN NODE node-3; UNCORDON NODE node-3; |
      | 3            | alterations of their reader and moves of their ingestors | RELOCATE INGESTOR acked_in, INGESTOR unacked_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES; RELOCATE JUNCTION pass_on, RELAY passed_orders, EMITTER output ONTO NODE node-3 IGNORE PREFERENCES; | RELOCATE INGESTOR acked_in, INGESTOR unacked_in ONTO NODE node-3 IGNORE PREFERENCES; RELOCATE INGESTOR acked_in, INGESTOR unacked_in ONTO NODE node-1 IGNORE PREFERENCES; | DRAIN NODE node-1; UNCORDON NODE node-1; |

  # eta and acme belong to different partitions, and their one source reads no record again. The
  # stream pauses longer after each round than the 5 ms of quiet that close an ingest group, so
  # every round is a batch of its own. The receiver holds its answer, so batches of both keys stand
  # inside the relay and more wait for room when its partitions leave their owner. A batch that
  # waited at the owner's node goes on to the new owner, wherever its sender, the owner and the
  # reader run.
  @relay_branch_moves_owner
  Scenario Outline: A partitioned relay's owner moves with batches inside, <placement>
    Given Kafka is running
    And HTTP receiver "orders" is running
    And HTTP receiver "orders" answers unscripted requests with "hold response until released"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And Kafka topic "orders_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR orders_in FROM broker TOPIC 'orders_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'orders_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING incoming_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE HTTP CLIENT orders_api CONFIG { 'endpoint' = '{{http_receiver.orders}}', 'timeout_ms' = 600000 };
      CREATE HTTP REQUEST EMITTER orders_out FROM orders ATTACHED
        TO orders_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE INGESTOR orders_in ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY orders ONTO NODE <from> IGNORE PREFERENCES;
      RELOCATE EMITTER orders_out ONTO NODE <reader_node> IGNORE PREFERENCES;
      """
    And the active domain is "{{domain}}"
    When interleaved records of tenants "eta, acme" begin streaming to Kafka topic "orders_{{test_id}}" as "orders"
    Then HTTP receiver "orders" eventually receives at least 1 request
    And HTTP receiver "orders" eventually receives no further request for "2s"
    When the record streams end
    And these Plexus commands begin executing in the background
      """
      RELOCATE RELAY orders ONTO NODE <to> IGNORE PREFERENCES;
      """
    Then HTTP receiver "orders" eventually receives no further request for "2s"
    When HTTP receiver "orders" answers unscripted requests with "respond 200; after 25ms"
    And HTTP receiver "orders" releases its held responses with "respond 200"
    Then the background Plexus execution succeeds
    And HTTP receiver "orders" eventually has every record of "orders.eta" once and in order
    And HTTP receiver "orders" eventually has every record of "orders.acme" once and in order

    Examples:
      | placement                                                   | from   | to     | reader_node |
      | to its sender's node, read on a third node                  | node-2 | node-1 | node-3      |
      | to its sender's node, read where it leaves                  | node-2 | node-1 | node-2      |
      | away from its sender's node, read on a third node           | node-1 | node-2 | node-3      |
      | away from its sender's node, read where it goes             | node-1 | node-2 | node-2      |
      | between nodes without its sender, read on its sender's node | node-2 | node-3 | node-1      |

  # The receiver takes 50 ms for each record, so batches of both keys stand inside the relay when
  # its owner's node stops. The node stops in good order and starts again, and the records go on. The
  # source brings a record again whose acknowledgement ended with the node, and none overtakes
  # another of its key on its first way through.
  @relay_branch_moves_restart
  Scenario Outline: A relay's owner stops in good order with batches inside and starts again, on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "orders" is running
    And HTTP receiver "orders" answers unscripted requests with "respond 200; after 50ms"
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "60s"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "orders_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR orders_in FROM broker TOPIC 'orders_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'orders_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 16 BATCH TIMEOUT 10ms ACK TIMEOUT 5m RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING incoming_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE HTTP CLIENT orders_api CONFIG { 'endpoint' = '{{http_receiver.orders}}', 'timeout_ms' = 600000 };
      CREATE HTTP REQUEST EMITTER orders_out FROM orders ATTACHED
        TO orders_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      <commands>
      """
    And the active domain is "{{domain}}"
    When interleaved records of tenants "eta, acme" begin streaming to Kafka topic "orders_{{test_id}}" as "orders"
    Then HTTP receiver "orders" eventually receives at least 10 requests
    When the record streams end
    And node "<relay_node>" is gracefully stopped
    And node "<relay_node>" is started
    Then HTTP receiver "orders" eventually has every record of "orders.eta" in order, leaving out repeats
    And HTTP receiver "orders" eventually has every record of "orders.acme" in order, leaving out repeats

    Examples:
      | cluster_size | relay_node | commands                                                                                                                                                                                     |
      | 1            | node-1     | SHOW CLUSTER STATUS;                                                                                                                                                                         |
      | 3            | node-2     | RELOCATE INGESTOR orders_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES; RELOCATE EMITTER orders_out ONTO NODE node-3 IGNORE PREFERENCES; |

  # Each generator runs on the node that owns the other generator's relay, and one altered junction
  # reads both relays, so one step of the hold closes both. The slow receiver keeps both relays
  # full. Whichever node closes its gate first then has the other node's batch waiting at it, while
  # its own next batch may wait at the other node. No order of the two nodes takes that wait away.
  @relay_branch_moves_crossed
  Scenario: An alteration holds two relays whose generators each run on the node that owns the other's relay
    Given HTTP receiver "readings" is running
    And HTTP receiver "readings" answers unscripted requests with "respond 200; after 50ms"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE VHOST edge http-{{test_id}}-crossed.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON edge PATH '/readings';
      CREATE RELAY seed SCHEMA reading PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY east SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY west SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY spare_readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE HTTP ENDPOINT INGESTOR source FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO seed INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE GENERATOR into_east USING MATERIALIZED STATE seed EACH 20ms PARAMETRIZED BY by_tenant
        TO east SET id = 'east', amount = relay_state.seed.amount, tenant = relay_state.seed.tenant
          FLUSH IMMEDIATE;
      CREATE GENERATOR into_west USING MATERIALIZED STATE seed EACH 20ms PARAMETRIZED BY by_tenant
        TO west SET id = 'west', amount = relay_state.seed.amount, tenant = relay_state.seed.tenant
          FLUSH IMMEDIATE;
      CREATE JUNCTION both FROM east, west PARAMETRIZED BY by_tenant
        TO readings INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP CLIENT readings_api CONFIG { 'endpoint' = '{{http_receiver.readings}}', 'timeout_ms' = 600000 };
      CREATE HTTP REQUEST EMITTER readings_out FROM readings ATTACHED
        TO readings_api METHOD 'POST' PATH '/readings'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING reading_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY east, GENERATOR into_west ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY west, GENERATOR into_east ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE JUNCTION both, RELAY readings, EMITTER readings_out ONTO NODE node-3 IGNORE PREFERENCES;
      """
    When http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-crossed.example.com" path "/readings"
      """
      {"id":"seed","amount":1,"tenant":"acme"}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-crossed.example.com" path "/readings"
      """
      {"id":"seed","amount":1,"tenant":"globex"}
      """
    Then HTTP receiver "readings" eventually receives at least 40 requests
    When these Plexus commands are executed on the leader node
      """
      ALTER JUNCTION both ADD FROM spare_readings;
      ALTER JUNCTION both DROP FROM spare_readings;
      ALTER JUNCTION both ADD FROM spare_readings;
      ALTER JUNCTION both DROP FROM spare_readings;
      ALTER JUNCTION both ADD FROM spare_readings;
      ALTER JUNCTION both DROP FROM spare_readings;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION afterwards TO readings DROPPING;
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      "id":"east" | "tenant":"acme"
      "id":"east" | "tenant":"globex"
      "id":"west" | "tenant":"acme"
      "id":"west" | "tenant":"globex"
      """
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 0 across the nodes that count it
      """
      domain="{{domain}}"
      """
