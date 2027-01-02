@relay_branch_parts
Feature: Each branch of a relay holds back only its own senders

  A relay keeps every branch in a part of its own, a hand-over point that holds one batch until every
  reader of the branch took it. A reader that stops on one key makes that key's senders wait and
  leaves every other key's senders and readers running. An entry point reads one message at a time,
  so the message it holds for a waiting key keeps it from reading on. Senders of one key take turns.

  # The receiver answers none of acme's requests, so acme's emitter keeps its first record, the relay
  # before it fills, and acme's part of the junction can hand on nothing more and takes nothing more.
  # acme's ingestor lets in 64 batches without an acknowledgement, far more than there are places on
  # the way, so they wait at the junction's input in the end. globex has its own sender, and the
  # junction reads both keys from the one relay.
  Scenario Outline: A reader that stopped on one key leaves the other key's sender and reader running, <placement>
    Given HTTP receiver "acme" is running
    And HTTP receiver "acme" answers unscripted requests with "hold response until released"
    And HTTP receiver "globex" is running
    And HTTP receiver "globex" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY acme_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY globex_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR acme_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 64 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR globex_in FROM SCHEMA incoming
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION split FROM orders PARAMETRIZED BY by_tenant
        TO acme_orders INHERIT ALL WHERE input.tenant = 'acme' FLUSH IMMEDIATE
        TO globex_orders INHERIT ALL WHERE input.tenant = 'globex' FLUSH IMMEDIATE;
      CREATE HTTP CLIENT acme_api CONFIG { endpoint = '{{http_receiver.acme}}', timeout_ms = 600000 };
      CREATE HTTP CLIENT globex_api CONFIG { endpoint = '{{http_receiver.globex}}', timeout_ms = 600000 };
      CREATE HTTP REQUEST EMITTER acme_out FROM acme_orders ATTACHED
        TO acme_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER globex_out FROM globex_orders ATTACHED
        TO globex_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      <commands>
      """
    Given client "app" is connected to node "node-1"
    When client "app" opens producer "acme" on ingestor "acme_in" expecting fields "id STRING, amount I64, tenant STRING" with a window of 64 batches and "1MiB"
    And client "app" opens producer "globex" on ingestor "globex_in" expecting fields "id STRING, amount I64, tenant STRING"
    And producer "acme" submits 64 batches of tenant "acme" with 16-byte ids at once as "acme"
    Then HTTP receiver "acme" eventually receives at least 1 request
    And HTTP receiver "acme" eventually receives no further request for "2s"
    When producer "globex" submits 12 batches of tenant "globex" with 16-byte ids as "globex"
    Then every batch of "globex" completes
    And HTTP receiver "globex" eventually has every record of "globex" once and in order
    And HTTP receiver "acme" has captured exactly 1 request
    When HTTP receiver "acme" releases its held responses with "respond 200"
    Then every batch of "acme" completes

    Examples:
      | cluster_size | placement            | commands                                                                                                                                                                                                   |
      | 1            | on 1 node            | SHOW CLUSTER STATUS;                                                                                                                                                                                       |
      | 3            | on 3 nodes           | SHOW CLUSTER STATUS;                                                                                                                                                                                       |
      | 3            | read on another node | RELOCATE INGESTOR acme_in, INGESTOR globex_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES; RELOCATE JUNCTION split ONTO NODE node-3 IGNORE PREFERENCES; |

  # One source carries both keys, in turn. The record in the entry point's hand waits for room in
  # acme's part of the relay, so the source keeps what follows it, globex's records included. The
  # source already reads when the stream begins, and the stream pauses longer after each round than
  # the 5 ms of quiet that close an ingest group, so a batch holds few records. The bound lies far
  # above what the places between the source and acme's receiver hold that way and far below what
  # the stream brings meanwhile. The unacknowledged source would read all of it if it could.
  Scenario Outline: An entry point that holds a message for a waiting key reads no further, an ingestor on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "acme" is running
    And HTTP receiver "acme" answers unscripted requests with "hold response until released"
    And HTTP receiver "globex" is running
    And HTTP receiver "globex" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "orders_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY acme_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY globex_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR orders_in FROM broker TOPIC 'orders_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'orders_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING incoming_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION split FROM orders PARAMETRIZED BY by_tenant
        TO acme_orders INHERIT ALL WHERE input.tenant = 'acme' FLUSH IMMEDIATE
        TO globex_orders INHERIT ALL WHERE input.tenant = 'globex' FLUSH IMMEDIATE;
      CREATE HTTP CLIENT acme_api CONFIG { endpoint = '{{http_receiver.acme}}', timeout_ms = 600000 };
      CREATE HTTP CLIENT globex_api CONFIG { endpoint = '{{http_receiver.globex}}', timeout_ms = 600000 };
      CREATE HTTP REQUEST EMITTER acme_out FROM acme_orders ATTACHED
        TO acme_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER globex_out FROM globex_orders ATTACHED
        TO globex_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    When 1 interleaved records of each of the tenants "acme, globex" are published to Kafka topic "orders_{{test_id}}" as "first"
    Then HTTP receiver "acme" eventually receives at least 1 request
    And HTTP receiver "globex" eventually receives at least 1 request
    When interleaved records of tenants "acme, globex" begin streaming to Kafka topic "orders_{{test_id}}" as "orders"
    Then cluster observability metric "nervix_ingestor_read_payloads_total" with labels stays at most 80 for "6s"
      """
      domain="{{domain}}"
      ingestor="orders_in"
      """
    When the record streams end
    And HTTP receiver "acme" releases its held responses with "respond 200"
    Then HTTP receiver "acme" eventually has every record of "orders.acme" once and in order
    And HTTP receiver "globex" eventually has every record of "orders.globex" once and in order

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The reingestor is the entry point here, and its source is the relay before it. When it holds a
  # record for acme, that relay fills and the ingestor before it reads no further either.
  Scenario Outline: An entry point that holds a message for a waiting key reads no further, a reingestor on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "acme" is running
    And HTTP receiver "acme" answers unscripted requests with "hold response until released"
    And HTTP receiver "globex" is running
    And HTTP receiver "globex" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "orders_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY raw_orders SCHEMA incoming UNPARAMETRIZED;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY acme_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY globex_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR orders_in FROM broker TOPIC 'orders_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'orders_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING incoming_codec
        TO raw_orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE REINGESTOR route_orders FROM raw_orders
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = input.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION split FROM orders PARAMETRIZED BY by_tenant
        TO acme_orders INHERIT ALL WHERE input.tenant = 'acme' FLUSH IMMEDIATE
        TO globex_orders INHERIT ALL WHERE input.tenant = 'globex' FLUSH IMMEDIATE;
      CREATE HTTP CLIENT acme_api CONFIG { endpoint = '{{http_receiver.acme}}', timeout_ms = 600000 };
      CREATE HTTP CLIENT globex_api CONFIG { endpoint = '{{http_receiver.globex}}', timeout_ms = 600000 };
      CREATE HTTP REQUEST EMITTER acme_out FROM acme_orders ATTACHED
        TO acme_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER globex_out FROM globex_orders ATTACHED
        TO globex_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    When 1 interleaved records of each of the tenants "acme, globex" are published to Kafka topic "orders_{{test_id}}" as "first"
    Then HTTP receiver "acme" eventually receives at least 1 request
    And HTTP receiver "globex" eventually receives at least 1 request
    When interleaved records of tenants "acme, globex" begin streaming to Kafka topic "orders_{{test_id}}" as "orders"
    Then cluster observability metric "nervix_ingestor_read_payloads_total" with labels stays at most 80 for "6s"
      """
      domain="{{domain}}"
      ingestor="orders_in"
      """
    When the record streams end
    And HTTP receiver "acme" releases its held responses with "respond 200"
    Then HTTP receiver "acme" eventually has every record of "orders.acme" once and in order
    And HTTP receiver "globex" eventually has every record of "orders.globex" once and in order

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Every producer batch holds four rows of acme and four of globex with 4096-byte ids, and
  # MAX BATCH SIZE 1B keeps two of them from joining on their way into the relay. So one batch of
  # each branch is at least 32768 bytes and, with the other fields, at most 36864. The emitter holds
  # one batch that it took from the relay. What the relay holds beside it on the reader's node is
  # what the reader has not taken: one batch of each branch. When that is not the owner's node, the
  # owner has two of each branch: the one on its way there, which waits for the place the batch
  # before it still has, and the one that took the place it left.
  Scenario Outline: A relay without CAPACITY holds one batch of each branch, <placement>
    Given HTTP receiver "orders" is running
    And HTTP receiver "orders" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR orders_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 8 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 1m MAX BATCH SIZE 1B;
      CREATE HTTP CLIENT orders_api CONFIG { endpoint = '{{http_receiver.orders}}', timeout_ms = 600000 };
      CREATE HTTP REQUEST EMITTER orders_out FROM orders ATTACHED
        TO orders_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      <commands>
      """
    Given client "app" is connected to node "node-1"
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "id STRING, amount I64, tenant STRING"
    And producer "orders" submits 8 interleaved rows with 4096-byte ids as batch "first"
    And producer "orders" submits 8 interleaved rows with 4096-byte ids as batch "second"
    And producer "orders" submits 8 interleaved rows with 4096-byte ids as batch "third"
    And producer "orders" submits 8 interleaved rows with 4096-byte ids as batch "fourth"
    And producer "orders" submits 8 interleaved rows with 4096-byte ids as batch "fifth"
    And producer "orders" submits 8 interleaved rows with 4096-byte ids as batch "sixth"
    Then HTTP receiver "orders" eventually receives at least 1 request
    And node "<relay_node>" eventually reports held memory "relays" between <held_at_least> and <held_at_most> bytes
    And node "<relay_node>" keeps reporting held memory "relays" between <held_at_least> and <held_at_most> bytes for "3s"
    And node "<reader_node>" eventually reports held memory "relays" between 32768 and 36864 bytes
    When HTTP receiver "orders" releases its held responses with "respond 200"
    Then batch "first" completes
    And batch "second" completes
    And batch "third" completes
    And batch "fourth" completes
    And batch "fifth" completes
    And batch "sixth" completes
    And node "<relay_node>" eventually reports held memory "relays" between 0 and 0 bytes

    Examples:
      | cluster_size | placement                | relay_node | reader_node | held_at_least | held_at_most | commands                                                                                                                                                                                     |
      | 1            | on 1 node                | node-1     | node-1      | 32768         | 36864        | SHOW CLUSTER STATUS;                                                                                                                                                                         |
      | 3            | read on its owner's node | node-2     | node-2      | 32768         | 36864        | RELOCATE INGESTOR orders_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders, EMITTER orders_out ONTO NODE node-2 IGNORE PREFERENCES;                                              |
      | 3            | read on another node     | node-2     | node-3      | 65536         | 73728        | RELOCATE INGESTOR orders_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES; RELOCATE EMITTER orders_out ONTO NODE node-3 IGNORE PREFERENCES; |

  # The first sender takes every place between the relay and its reader, which holds its answer, so
  # the senders after it all wait in line when the reader goes on, and each has more batches behind
  # the one in line. MAX BATCH SIZE 1B keeps every record a batch of its own, where FLUSH IMMEDIATE
  # joins those that wait together. The reader then takes one record in 250 ms, far longer than a
  # sender needs to bring its next one, so a sender that is passed over was waiting. globex's sender
  # writes beside them through the same relay to the same reader.
  Scenario Outline: Senders of one key take turns at a busy relay, <placement>
    Given HTTP receiver "orders" is running
    And HTTP receiver "orders" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR first_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 1m MAX BATCH SIZE 1B;
      CREATE CLIENT PRODUCER INGESTOR small_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 1m MAX BATCH SIZE 1B;
      CREATE CLIENT PRODUCER INGESTOR large_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 1m MAX BATCH SIZE 1B;
      CREATE CLIENT PRODUCER INGESTOR remote_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 1m MAX BATCH SIZE 1B;
      CREATE CLIENT PRODUCER INGESTOR globex_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 1m MAX BATCH SIZE 1B;
      CREATE HTTP CLIENT orders_api CONFIG { endpoint = '{{http_receiver.orders}}', timeout_ms = 600000 };
      CREATE HTTP REQUEST EMITTER orders_out FROM orders ATTACHED
        TO orders_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      <commands>
      """
    And the active domain is "{{domain}}"
    Given client "app" is connected to node "node-1"
    When client "app" opens producer "first" on ingestor "first_in" expecting fields "id STRING, amount I64, tenant STRING" with a window of 16 batches and "2MiB"
    And client "app" opens producer "small" on ingestor "small_in" expecting fields "id STRING, amount I64, tenant STRING" with a window of 16 batches and "2MiB"
    And client "app" opens producer "large" on ingestor "large_in" expecting fields "id STRING, amount I64, tenant STRING" with a window of 16 batches and "2MiB"
    And client "app" opens producer "remote" on ingestor "remote_in" expecting fields "id STRING, amount I64, tenant STRING" with a window of 16 batches and "2MiB"
    And client "app" opens producer "globex" on ingestor "globex_in" expecting fields "id STRING, amount I64, tenant STRING" with a window of 16 batches and "2MiB"
    And producer "first" submits 12 batches of tenant "acme" with 16-byte ids at once as "first"
    Then HTTP receiver "orders" eventually receives at least 1 request
    And HTTP receiver "orders" eventually receives no further request for "2s"
    When producer "small" submits 16 batches of tenant "acme" with 16-byte ids at once as "small"
    And producer "large" submits 16 batches of tenant "acme" with 65536-byte ids at once as "large"
    And producer "remote" submits 16 batches of tenant "acme" with 16-byte ids at once as "remote"
    And producer "globex" submits 16 batches of tenant "globex" with 16-byte ids at once as "globex"
    Then HTTP receiver "orders" eventually receives no further request for "4s"
    When HTTP receiver "orders" answers unscripted requests with "respond 200; after 250ms"
    And HTTP receiver "orders" releases its held responses with "respond 200"
    Then every batch of "first" completes
    And every batch of "small" completes
    And every batch of "large" completes
    And every batch of "remote" completes
    And every batch of "globex" completes
    And HTTP receiver "orders" shows that none of the senders "small, large, remote" was passed over in line

    Examples:
      | cluster_size | placement                                 | relay_node | remote_node | commands                                                                                                                                                                                                                                                                  |
      | 1            | on 1 node                                 | node-1     | node-1      | SHOW CLUSTER STATUS;                                                                                                                                                                                                                                                      |
      | 3            | one of them on another node               | node-2     | node-1      | RELOCATE INGESTOR first_in, INGESTOR small_in, INGESTOR large_in, INGESTOR globex_in, RELAY orders, EMITTER orders_out ONTO NODE node-2 IGNORE PREFERENCES; RELOCATE INGESTOR remote_in ONTO NODE node-1 IGNORE PREFERENCES;                                              |
      | 3            | one of them and the reader on other nodes | node-2     | node-1      | RELOCATE INGESTOR first_in, INGESTOR small_in, INGESTOR large_in, INGESTOR globex_in, RELAY orders ONTO NODE node-2 IGNORE PREFERENCES; RELOCATE INGESTOR remote_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE EMITTER orders_out ONTO NODE node-3 IGNORE PREFERENCES; |

  # Under four partitions, gamma and beta both live in partition 1 of the deduplicator; under eight,
  # gamma stays in partition 1 while beta moves to partition 5. After interleaved records seed both
  # branches in partition 1 and the parametrizer grows to eight partitions, gamma's receiver holds
  # its responses and 64 single-row batches fill every place back to gamma's input at partition 1.
  # Partition 5 then claims beta from partition 1, which answers the release without waiting for
  # gamma's full branch, and once gamma's receiver responds every record of both branches arrives
  # exactly once.
  Scenario Outline: A processor unit answers a partition move for another branch while one branch is full, on <cluster_size> nodes
    Given the production sticky scheduler is configured
    And HTTP receiver "gamma" is running
    And HTTP receiver "gamma" answers unscripted requests with "respond 200"
    And HTTP receiver "beta" is running
    And HTTP receiver "beta" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA distinct_orders_key (id STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY gamma_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY beta_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR gamma_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 64 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 1m MAX BATCH SIZE 1B;
      CREATE CLIENT PRODUCER INGESTOR beta_in FROM SCHEMA incoming
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR distinct_orders FROM orders
        DEDUPLICATE ON SCHEMA distinct_orders_key INHERIT id MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_orders INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION split FROM unique_orders PARAMETRIZED BY by_tenant
        TO gamma_orders INHERIT ALL WHERE input.tenant = 'gamma' FLUSH IMMEDIATE
        TO beta_orders INHERIT ALL WHERE input.tenant = 'beta' FLUSH IMMEDIATE;
      CREATE HTTP CLIENT gamma_api CONFIG { endpoint = '{{http_receiver.gamma}}', timeout_ms = 600000 };
      CREATE HTTP CLIENT beta_api CONFIG { endpoint = '{{http_receiver.beta}}', timeout_ms = 600000 };
      CREATE HTTP REQUEST EMITTER gamma_out FROM gamma_orders ATTACHED
        TO gamma_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER beta_out FROM beta_orders ATTACHED
        TO beta_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    Given client "app" is connected to node "node-1"
    When client "app" opens producer "gamma" on ingestor "gamma_in" expecting fields "id STRING, amount I64, tenant STRING" with a window of 64 batches and "1MiB"
    And client "app" opens producer "beta" on ingestor "beta_in" expecting fields "id STRING, amount I64, tenant STRING"
    And producer "gamma" submits 1 batch of tenant "gamma" with 16-byte ids as "seed_gamma"
    And producer "beta" submits 1 batch of tenant "beta" with 16-byte ids as "seed_beta"
    And producer "gamma" submits 1 batch of tenant "gamma" with 16-byte ids as "seed_gamma"
    And producer "beta" submits 1 batch of tenant "beta" with 16-byte ids as "seed_beta"
    Then every batch of "seed_gamma" completes
    And every batch of "seed_beta" completes
    And HTTP receiver "gamma" eventually has every record of "seed_gamma" once and in order
    And HTTP receiver "beta" eventually has every record of "seed_beta" once and in order
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: 8
      partition epoch: 2
      previous partitions: 4
      """
    When HTTP receiver "gamma" answers unscripted requests with "hold response until released"
    And producer "gamma" submits 64 batches of tenant "gamma" with 16-byte ids at once as "gamma"
    Then HTTP receiver "gamma" eventually receives at least 3 requests
    And HTTP receiver "gamma" eventually receives no further request for "2s"
    When producer "beta" submits 12 batches of tenant "beta" with 16-byte ids as "beta"
    Then every batch of "beta" completes
    And HTTP receiver "beta" eventually has every record of "beta" once and in order
    And HTTP receiver "gamma" has captured exactly 3 requests
    When HTTP receiver "gamma" releases its held responses with "respond 200"
    Then every batch of "gamma" completes
    And HTTP receiver "gamma" eventually has every record of "gamma" once

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
