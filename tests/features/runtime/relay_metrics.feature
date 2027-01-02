Feature: Relay metrics

  Scenario Outline: DESCRIBE RELAY reports buffer metrics while Prometheus reports relay traffic metrics
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        occurred_at DATETIME
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        occurred_at string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification
        ENCODE occurred_at AS RFC3339;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_relay_metrics_source SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_relay_metrics_source;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT relay_metrics_ingress ON edge PATH '/relay-metrics';
        CREATE HTTP ENDPOINT INGESTOR relay_metrics_ingestor
        FROM relay_metrics_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP AT occurred_at
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_relay_metrics_source
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/relay-metrics"
      """
      {"user_id":42,"occurred_at":"2026-04-07T00:00:00Z"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/relay-metrics"
      """
      {"user_id":43,"occurred_at":"2026-04-07T00:00:02Z"}
      """
    Then within "5s" the relay subscription receives payloads
      """
      "user_id":42
      "user_id":43
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE RELAY notifications;
      """
    Then the last command output contains
      """
      relay: notifications
      """
    And the last command output owner is saved as placeholder "relay_metrics_owner"
    And the last command output contains
      """
      branch fields: user_id
      """
    And the last command output contains
      """
      branch-local describe: use WHERE bindings
      """
    And the last command output does not contain
      """
      requires WHERE bindings
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE RELAY notifications WHERE (user_id = 42);
      """
    Then the last command output contains
      """
      exists
      """
    And the last command output contains
      """
      metrics:
      """
    And the last command output contains
      """
      relay_buffers:
      """
    And the last command output contains
      """
      relay_buffer_len concrete relay=notifications
      """
    And the last command output metric "relay_buffer_len" "concrete" relay "notifications" on any physical node has numeric values
      """
      capacity>=1
      p50_1m>=0
      p90_1m>=0
      p99_1m>=0
      """
    And the last command output does not contain
      """
      messages_total received relay=notifications
      """
    And node "{{relay_metrics_owner}}" observability path "/metrics" eventually responds with 200 and contains "nervix_messages_total"
    And node "{{relay_metrics_owner}}" observability path "/metrics" eventually responds with 200 and contains 'target_kind="RELAY"'
    And node "{{relay_metrics_owner}}" observability path "/metrics" eventually responds with 200 and contains 'target="notifications"'
    And node "{{relay_metrics_owner}}" observability path "/metrics" eventually responds with 200 and contains 'direction="received"'
    And node "{{relay_metrics_owner}}" observability metric "nervix_messages_total" with labels eventually equals 2
      """
      target_kind="RELAY"
      target="notifications"
      direction="received"
      relay="notifications"
      """
    And node "{{relay_metrics_owner}}" observability metric "nervix_batches_total" with labels eventually equals 2
      """
      target_kind="RELAY"
      target="notifications"
      direction="received"
      relay="notifications"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @relay_buffer_statistics
  Scenario Outline: DESCRIBE RELAY reports runtime buffer occupancy percentiles
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );

      CREATE IF NOT EXISTS PARAMETRIZER by_relay_buffer_source SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_relay_buffer_source CAPACITY 3;
      CREATE RELAY forwarded_notifications SCHEMA notification PARAMETRIZED BY by_relay_buffer_source;

      CREATE VHOST edge http-{{test_id}}-buffer.example.com;
      CREATE HTTP ENDPOINT relay_buffer_ingress ON edge PATH '/relay-buffer'; CREATE HTTP ENDPOINT INGESTOR relay_buffer_ingestor
        FROM relay_buffer_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_relay_buffer_source
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE DEDUPLICATOR relay_buffer_forwarder FROM notifications
        DEDUPLICATE ON SCHEMA notification INHERIT ALL
        MAX TIME 10m
        PARAMETRIZED BY by_relay_buffer_source
        TO forwarded_notifications
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE SUBSCRIPTION notifications_subscription TO notifications WHERE user_id = 42;
      START;
      """
    And http payload is posted to host "http-{{test_id}}-buffer.example.com" path "/relay-buffer"
      """
      {"user_id":42}
      """
    Then within "5s" node "node-1" eventually reports describe relay as "relay_buffer_len concrete relay=notifications"
      """
      DESCRIBE RELAY notifications;
      """
    And the last command output metric "relay_buffer_len" "concrete" relay "notifications" on any physical node has numeric values
      """
      capacity=3
      p50_1m>=0
      p90_1m>=0
      p99_1m>=0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The stalled receiver answers none of eta's requests, so eta's first record stays with the
  # emitter, the places behind it fill up, and eta's two sources wait at the relay that all keys
  # share. Each of them is one waiting sender, wherever it waits: next to the relay's owner both
  # stand in its line, and from another node one of them does, while the other waits behind it on
  # its own node. acme's and globex's records go on through the same relay meanwhile, one at a time
  # and at least 25 ms each, so they still flow while the waiting senders are counted. With two
  # partitions eta's records are in partition 0 and acme's in partition 1.
  @relay_wait_statistics
  Scenario Outline: Senders of a stalled key show as waiting while the other keys flow, <placement>
    Given Kafka is running
    And HTTP receiver "stalled" is running
    And HTTP receiver "stalled" answers unscripted requests with "hold response until released"
    And HTTP receiver "flowing" is running
    And HTTP receiver "flowing" answers unscripted requests with "respond 200; after 25ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "orders_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h <partitions> MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY stalled_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY flowing_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR first_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 64 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR second_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 64 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR flowing_in FROM broker TOPIC 'orders_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'orders_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING incoming_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION split FROM orders PARAMETRIZED BY by_tenant
        TO stalled_orders INHERIT ALL WHERE input.tenant = 'eta' FLUSH IMMEDIATE
        TO flowing_orders INHERIT ALL WHERE input.tenant != 'eta' FLUSH IMMEDIATE;
      CREATE HTTP CLIENT stalled_api CONFIG { endpoint = '{{http_receiver.stalled}}', timeout_ms = 600000 };
      CREATE HTTP CLIENT flowing_api CONFIG { endpoint = '{{http_receiver.flowing}}', timeout_ms = 600000 };
      CREATE HTTP REQUEST EMITTER stalled_out FROM stalled_orders ATTACHED
        TO stalled_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER flowing_out FROM flowing_orders ATTACHED
        TO flowing_api METHOD 'POST' PATH '/orders'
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
    When client "app" opens producer "first" on ingestor "first_in" expecting fields "id STRING, amount I64, tenant STRING" with a window of 32 batches and "1MiB"
    And client "app" opens producer "second" on ingestor "second_in" expecting fields "id STRING, amount I64, tenant STRING" with a window of 32 batches and "1MiB"
    And producer "first" submits 32 batches of tenant "eta" with 16-byte ids at once as "first"
    And producer "second" submits 32 batches of tenant "eta" with 16-byte ids at once as "second"
    Then cluster observability metric "nervix_relay_waiting_senders" with labels eventually totals 2
      """
      domain="{{domain}}"
      relay="orders"
      partition="<partition>"
      """
    When 60 interleaved records of each of the tenants "acme, globex" are published to Kafka topic "orders_{{test_id}}" as "flowing"
    Then cluster observability metric "nervix_relay_waiting_senders" with labels totals 2 throughout "2s"
      """
      domain="{{domain}}"
      relay="orders"
      """
    And HTTP receiver "flowing" eventually has every record of "flowing.acme" once and in order
    And HTTP receiver "flowing" eventually has every record of "flowing.globex" once and in order
    And HTTP receiver "stalled" has captured exactly 1 request
    And within "10s" cluster observability metric "nervix_relay_wait_seconds_count" with labels eventually totals at least 60
      """
      domain="{{domain}}"
      relay="orders"
      partition="<flowing_partition>"
      """
    And within "10s" node "node-1" eventually reports describe relay as "relay_wait_seconds concrete relay=<orders> physical_node=node-1 waiting_senders=<at_senders>"
      """
      DESCRIBE RELAY orders;
      """
    And the last command output contains
      """
      relay_wait_seconds concrete relay=<orders> physical_node=<owner> waiting_senders=<at_owner>
      """
    And the last command output metric "relay_wait_seconds" "concrete" relay "<flowing_orders>" on any physical node has numeric values
      """
      p50_1m=0
      """
    # Neither figure names a key: no series of theirs has one as the value of a label.
    And cluster observability metric "nervix_relay_waiting_senders" with labels stays at most 0 for "200ms"
      """
      ="eta"
      """
    And cluster observability metric "nervix_relay_wait_seconds_count" with labels stays at most 0 for "200ms"
      """
      ="acme"
      """
    When HTTP receiver "stalled" releases its held responses with "respond 200"
    Then every batch of "first" completes
    And every batch of "second" completes
    And cluster observability metric "nervix_relay_waiting_senders" with labels eventually totals 0
      """
      domain="{{domain}}"
      """
    # Two senders waited at the relay for more than two seconds each.
    And within "10s" cluster observability metric "nervix_relay_wait_seconds_sum" with labels eventually totals at least 4
      """
      domain="{{domain}}"
      relay="orders"
      partition="<partition>"
      """
    And within "10s" node "node-1" eventually reports describe relay as "relay_wait_seconds concrete relay=<stalled_orders> physical_node="
      """
      DESCRIBE RELAY stalled_orders;
      """
    And the last command output metric "relay_wait_seconds" "concrete" relay "<stalled_orders>" on any physical node has numeric values
      """
      waiting_senders=0
      p99_1m>=1
      """

    Examples:
      | cluster_size | placement                           | partitions   | partition | flowing_partition | orders             | flowing_orders     | stalled_orders             | owner  | at_senders | at_owner | commands                                                                                                                                                                                                                         |
      | 1            | on 1 node                           |              | -         | -                 | orders             | orders             | stalled_orders             | node-1 | 2          | 2        | SHOW CLUSTER STATUS;                                                                                                                                                                                                             |
      | 3            | sent from another node              |              | -         | -                 | orders             | orders             | stalled_orders             | node-2 | 1          | 1        | RELOCATE INGESTOR first_in, INGESTOR second_in, INGESTOR flowing_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES; RELOCATE JUNCTION split ONTO NODE node-3 IGNORE PREFERENCES; |
      | 1            | partitioned, on 1 node              | PARTITIONS 2 | 0         | 1                 | orders partition=0 | orders partition=1 | stalled_orders partition=0 | node-1 | 2          | 2        | SHOW CLUSTER STATUS;                                                                                                                                                                                                             |
      | 3            | partitioned, sent from another node | PARTITIONS 2 | 0         | 1                 | orders partition=0 | orders partition=1 | stalled_orders partition=0 | node-2 | 1          | 1        | RELOCATE INGESTOR first_in, INGESTOR second_in, INGESTOR flowing_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES; RELOCATE JUNCTION split ONTO NODE node-3 IGNORE PREFERENCES; |

  # Nobody is stuck here. An altered junction holds the relay it reads until the new junction is in
  # place, and the swap stands still right before that. The sender of each key waits at the relay as
  # long, and the count says so although the relay is empty.
  @relay_wait_statistics
  Scenario: Senders show as waiting while a planned change holds their relay
    Given HTTP receiver "orders" is running
    And HTTP receiver "orders" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY forwarded_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR acme_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 8 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR globex_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 8 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION forward FROM orders PARAMETRIZED BY by_tenant
        TO forwarded_orders INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP CLIENT orders_api CONFIG { endpoint = '{{http_receiver.orders}}', timeout_ms = 600000 };
      CREATE HTTP REQUEST EMITTER orders_out FROM forwarded_orders ATTACHED
        TO orders_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    And client "app" is connected to node "node-1"
    When client "app" opens producer "acme" on ingestor "acme_in" expecting fields "id STRING, amount I64, tenant STRING" with a window of 8 batches and "1MiB"
    And client "app" opens producer "globex" on ingestor "globex_in" expecting fields "id STRING, amount I64, tenant STRING" with a window of 8 batches and "1MiB"
    Given the entity swap in domain "{{domain}}" on node "node-1" pauses while replacing junction "forward"
    When these Plexus commands begin executing in the background
      """
      ALTER JUNCTION forward SET DETACHED;
      """
    Then the entity swap in domain "{{domain}}" on node "node-1" reaches its replacement pause
    When producer "acme" submits 4 batches of tenant "acme" with 16-byte ids at once as "acme"
    And producer "globex" submits 4 batches of tenant "globex" with 16-byte ids at once as "globex"
    Then cluster observability metric "nervix_relay_waiting_senders" with labels eventually totals 2
      """
      domain="{{domain}}"
      relay="orders"
      """
    And within "10s" node "node-1" eventually reports describe relay as "relay_wait_seconds concrete relay=orders physical_node=node-1 waiting_senders=2"
      """
      DESCRIBE RELAY orders;
      """
    When the entity swap in domain "{{domain}}" on node "node-1" is released from its replacement pause
    Then the background Plexus execution succeeds
    And every batch of "acme" completes
    And every batch of "globex" completes
    And HTTP receiver "orders" eventually has every record of "acme" once and in order
    And HTTP receiver "orders" eventually has every record of "globex" once and in order
    And cluster observability metric "nervix_relay_waiting_senders" with labels eventually totals 0
      """
      domain="{{domain}}"
      """

  # eta's reader is stuck, so eta's two sources wait for the relay, one in the line of its owner on
  # node-2 and the other behind it on node-1. The move to node-3 holds the relay until the batch
  # inside it is read, so the source of the other keys comes to wait as well. Once the reader goes
  # on, the relay moves and every sender gets its turn, on whichever node it waited by then.
  @relay_wait_statistics
  Scenario: A move of the relay's owner shows the senders it holds and leaves none of them counted
    Given Kafka is running
    And HTTP receiver "stalled" is running
    And HTTP receiver "stalled" answers unscripted requests with "hold response until released"
    And HTTP receiver "flowing" is running
    And HTTP receiver "flowing" answers unscripted requests with "respond 200"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And Kafka topic "first_{{test_id}}" exists with 1 partitions
    And Kafka topic "second_{{test_id}}" exists with 1 partitions
    And Kafka topic "flowing_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY stalled_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY flowing_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR first_in FROM broker TOPIC 'first_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'first_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING incoming_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR second_in FROM broker TOPIC 'second_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'second_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING incoming_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR flowing_in FROM broker TOPIC 'flowing_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'flowing_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING incoming_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION split FROM orders PARAMETRIZED BY by_tenant
        TO stalled_orders INHERIT ALL WHERE input.tenant = 'eta' FLUSH IMMEDIATE
        TO flowing_orders INHERIT ALL WHERE input.tenant != 'eta' FLUSH IMMEDIATE;
      CREATE HTTP CLIENT stalled_api CONFIG { endpoint = '{{http_receiver.stalled}}', timeout_ms = 600000 };
      CREATE HTTP CLIENT flowing_api CONFIG { endpoint = '{{http_receiver.flowing}}', timeout_ms = 600000 };
      CREATE HTTP REQUEST EMITTER stalled_out FROM stalled_orders ATTACHED
        TO stalled_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER flowing_out FROM flowing_orders ATTACHED
        TO flowing_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE INGESTOR first_in, INGESTOR second_in, INGESTOR flowing_in ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE JUNCTION split ONTO NODE node-1 IGNORE PREFERENCES;
      """
    And the active domain is "{{domain}}"
    When interleaved records of tenants "eta" begin streaming to Kafka topic "first_{{test_id}}" as "first"
    And interleaved records of tenants "eta" begin streaming to Kafka topic "second_{{test_id}}" as "second"
    Then HTTP receiver "stalled" eventually receives at least 1 request
    And node "node-2" observability metric "nervix_relay_waiting_senders" with labels eventually equals 1
      """
      domain="{{domain}}"
      relay="orders"
      """
    And node "node-1" observability metric "nervix_relay_waiting_senders" with labels eventually equals 1
      """
      domain="{{domain}}"
      relay="orders"
      """
    When interleaved records of tenants "acme, globex" begin streaming to Kafka topic "flowing_{{test_id}}" as "flowing"
    Then HTTP receiver "flowing" eventually receives at least 4 requests
    When these Plexus commands begin executing in the background
      """
      RELOCATE RELAY orders ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then cluster observability metric "nervix_relay_waiting_senders" with labels eventually totals 3
      """
      domain="{{domain}}"
      relay="orders"
      """
    When the record streams end
    And HTTP receiver "stalled" releases its held responses with "respond 200"
    Then the background Plexus execution succeeds
    And HTTP receiver "stalled" eventually has every record of "first.eta" once and in order
    And HTTP receiver "stalled" eventually has every record of "second.eta" once and in order
    And HTTP receiver "flowing" eventually has every record of "flowing.acme" once and in order
    And HTTP receiver "flowing" eventually has every record of "flowing.globex" once and in order
    And cluster observability metric "nervix_relay_waiting_senders" with labels eventually totals 0
      """
      domain="{{domain}}"
      """

  # The emitter tries its first record again for as long as the receiver refuses it, so the places
  # of both keys fill up and both sources wait for the relay. A STOP lets the emitter take what
  # waits. An enforced one ends the senders where they wait. Neither leaves one behind in the count.
  @relay_wait_statistics
  Scenario Outline: <stop> leaves no sender counted as waiting on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "down" is running
    And HTTP receiver "down" answers unscripted requests with "respond 503"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "acme_{{test_id}}" exists with 1 partitions
    And Kafka topic "globex_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR acme_in FROM broker TOPIC 'acme_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'acme_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING incoming_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR globex_in FROM broker TOPIC 'globex_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'globex_{{test_id}}' START AT EARLIEST
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING incoming_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE HTTP CLIENT down_api CONFIG { endpoint = '{{http_receiver.down}}', timeout_ms = 5000 };
      CREATE HTTP REQUEST EMITTER orders_out FROM orders ATTACHED
        TO down_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE 5xx RETRY ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    When interleaved records of tenants "acme" begin streaming to Kafka topic "acme_{{test_id}}" as "orders"
    And interleaved records of tenants "globex" begin streaming to Kafka topic "globex_{{test_id}}" as "orders"
    Then within "60s" cluster observability metric "nervix_relay_waiting_senders" with labels eventually totals at least 2
      """
      domain="{{domain}}"
      relay="orders"
      """
    When the record streams end
    And within "60s" these Plexus commands complete on the leader node
      """
      <stop>;
      """
    Then cluster observability metric "nervix_relay_waiting_senders" with labels stays at most 0 for "1s"
      """
      domain="{{domain}}"
      """

    Examples:
      | stop                  | cluster_size |
      | STOP                  | 1            |
      | STOP                  | 3            |
      | STOP ENFORCE AFTER 0s | 1            |
      | STOP ENFORCE AFTER 0s | 3            |

  Scenario: Relay edge metrics are preserved when the owning node is drained
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      CREATE SCHEMA notification (
        user_id I64,
        occurred_at DATETIME
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        occurred_at string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification
        ENCODE occurred_at AS RFC3339;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_relay_metrics_drain_source SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_relay_metrics_drain_source;
        CREATE VHOST edge http-{{test_id}}-drain.example.com;
        CREATE HTTP ENDPOINT relay_metrics_drain_ingress ON edge PATH '/relay-metrics-drain';
        CREATE HTTP ENDPOINT INGESTOR relay_metrics_drain_ingestor
        FROM relay_metrics_drain_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP AT occurred_at
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_relay_metrics_drain_source
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-drain.example.com" path "/relay-metrics-drain"
      """
      {"user_id":42,"occurred_at":"2026-04-07T00:00:00Z"}
      """
    Then within "5s" node "node-1" eventually reports describe ingestor "relay_metrics_drain_ingestor" as "messages_total sent relay=notifications physical_node=node-1 total=1"
    When http payload is posted to node "node-1" with host "http-{{test_id}}-drain.example.com" path "/relay-metrics-drain"
      """
      {"user_id":42,"occurred_at":"2026-04-07T00:00:02Z"}
      """
    Then within "5s" node "node-1" eventually reports describe ingestor "relay_metrics_drain_ingestor" as "messages_total sent relay=notifications physical_node=node-1 total=2"
    And the last command output metric "messages_total" "sent" relay "notifications" physical node "node-1" has values
      """
      total=2
      domain_rate_per_sec=1
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      DRAIN NODE node-1;
      DESCRIBE INGESTOR relay_metrics_drain_ingestor;
      """
    Then the last command output contains
      """
      metrics:
      """
    And the last command output metric "messages_total" "sent" relay "notifications" on any physical node has values
      """
      total=2
      domain_rate_per_sec=1
      """
    And the last command output metric "batches_total" "sent" relay "notifications" on any physical node has values
      """
      total=2
      domain_rate_per_sec=1
      """

  Scenario Outline: Relay edge metrics are restored when a running domain process restarts
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      CREATE SCHEMA notification (
        user_id I64,
        occurred_at DATETIME
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        occurred_at string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification
        ENCODE occurred_at AS RFC3339;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_relay_metrics_restart_source SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_relay_metrics_restart_source;
        CREATE VHOST edge http-{{test_id}}-restart.example.com;
        CREATE HTTP ENDPOINT relay_metrics_restart_ingress ON edge PATH '/relay-metrics-restart';
        CREATE HTTP ENDPOINT INGESTOR relay_metrics_restart_ingestor
        FROM relay_metrics_restart_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP AT occurred_at
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_relay_metrics_restart_source
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-restart.example.com" path "/relay-metrics-restart"
      """
      {"user_id":42,"occurred_at":"2026-04-07T00:00:00Z"}
      """
    Then within "5s" node "node-1" eventually reports describe ingestor "relay_metrics_restart_ingestor" as "messages_total sent relay=notifications physical_node=node-1 total=1"
    When http payload is posted to node "node-1" with host "http-{{test_id}}-restart.example.com" path "/relay-metrics-restart"
      """
      {"user_id":42,"occurred_at":"2026-04-07T00:00:02Z"}
      """
    Then within "5s" node "node-1" eventually reports describe ingestor "relay_metrics_restart_ingestor" as "messages_total sent relay=notifications physical_node=node-1 total=2"
    When the cluster is restarted
    Then within "10s" node "node-1" eventually reports describe ingestor "relay_metrics_restart_ingestor" as "messages_total sent relay=notifications physical_node=node-1 total=2"
    And the last command output metric "batches_total" "sent" relay "notifications" physical node "node-1" has values
      """
      total=2
      """
    When these Plexus commands fail with "already running"
      """
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE INGESTOR relay_metrics_restart_ingestor;
      """
    Then the last command output metric "messages_total" "sent" relay "notifications" physical node "node-1" has values
      """
      total=2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
