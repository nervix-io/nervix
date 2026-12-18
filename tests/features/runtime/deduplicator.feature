Feature: Relay deduplication
  Scenario Outline: Deduplicator forwards the first message and suppresses duplicates
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction (
        transaction_id STRING,
        amount I64
      );
        CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        transaction_id string,
        amount integer
      );
        CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
        CREATE IF NOT EXISTS SCHEMA transaction_id_branch ( transaction_id STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_source_txns SCHEMA transaction_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY ss1 SCHEMA transaction PARAMETRIZED BY by_source_txns;
        CREATE RELAY ss2 SCHEMA transaction PARAMETRIZED BY by_source_txns;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/dedup';
        CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO ss1
        INHERIT ALL
        PARAMETRIZED BY by_source_txns
        SET transaction_id = message.transaction_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
        CREATE DEDUPLICATOR dedup_txns FROM ss1
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_source_txns
        TO ss2
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION ss2_subscription TO ss2;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup"
      """
      {"transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup"
      """
      {"transaction_id":"txn-1","amount":10}
      """
    Then within "5s" the relay subscription receives payloads
      """
      "transaction_id":"txn-1"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Deduplicator accepts the same key again after MAX TIME expires
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    # Each message contains two required I64 values and accounts for 16B. The 32B boundary makes
    # each pair share one execution timestamp. Observing no second output for the same <max_time>
    # configured below puts the next pair at or beyond expiration; equality is expired.
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction (
        transaction_id I64,
        amount I64
      );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        transaction_id integer,
        amount integer
      );
        CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
        CREATE IF NOT EXISTS SCHEMA transaction_id_branch ( transaction_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_source_txns SCHEMA transaction_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY ss1 SCHEMA transaction PARAMETRIZED BY by_source_txns;
        CREATE RELAY ss2 SCHEMA transaction PARAMETRIZED BY by_source_txns;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/dedup-expire';
        CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO ss1
        INHERIT ALL
        PARAMETRIZED BY by_source_txns
        SET transaction_id = message.transaction_id
        FLUSH EACH 1h MAX BATCH SIZE 32B;
        CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id I64);
        CREATE DEDUPLICATOR dedup_txns FROM ss1
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME <max_time>
        PARAMETRIZED BY by_source_txns
        TO ss2
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION ss2_subscription TO ss2;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup-expire"
      """
      {"transaction_id":1,"amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup-expire"
      """
      {"transaction_id":1,"amount":10}
      """
    Then within "5s" the relay subscription receives payloads
      """
      "transaction_id":1
      """
    And the relay subscription does not receive a payload within "<max_time>"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup-expire"
      """
      {"transaction_id":1,"amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup-expire"
      """
      {"transaction_id":1,"amount":10}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "transaction_id":1
      """

    Examples:
      | cluster_size | replica_count | max_time |
      | 1            | 0             | 300ms    |
      | 3            | 0             | 300ms    |
      | 3            | 1             | 300ms    |

  Scenario Outline: Deduplicator evaluates DEDUPLICATE ON function calls through the VM
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction (
        tenant STRING,
        transaction_id STRING,
        amount I32,
        payload STRING
      );
      CREATE SCHEMA normalized_transaction_key (transaction_id STRING, amount I32);
        CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer,
        payload string
      );
        CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_source_txns SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY ss1 SCHEMA transaction PARAMETRIZED BY by_source_txns;
        CREATE RELAY ss2 SCHEMA transaction PARAMETRIZED BY by_source_txns;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/dedup-functions';
        CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO ss1
        INHERIT ALL
        PARAMETRIZED BY by_source_txns
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE DEDUPLICATOR dedup_txns FROM ss1
        DEDUPLICATE ON SCHEMA normalized_transaction_key
        SET transaction_id = lower(trim(input.transaction_id)), amount = abs(input.amount)
        MAX TIME 10m
        PARAMETRIZED BY by_source_txns
        TO ss2
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION ss2_subscription TO ss2 WHERE tenant = 'acme';
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup-functions"
      """
      {"tenant":"acme","transaction_id":" Txn-1 ","amount":-10,"payload":"first"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup-functions"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10,"payload":"duplicate"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup-functions"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":11,"payload":"second-key"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "payload":"first"
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    Then the relay subscription receives a payload
      """
      "payload":"second-key"
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: Describe deduplicator reports branch-local persistent state structure
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction (
        tenant STRING,
        transaction_id STRING,
        amount I64
      );
        CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
        CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_source_txns SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY ss1 SCHEMA transaction PARAMETRIZED BY by_source_txns;
        CREATE RELAY ss2 SCHEMA transaction PARAMETRIZED BY by_source_txns;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress ON edge PATH '/dedup-describe';
        CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO ss1
        INHERIT ALL
        PARAMETRIZED BY by_source_txns
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
        CREATE DEDUPLICATOR dedup_txns FROM ss1
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_source_txns
        TO ss2
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        DESCRIBE DEDUPLICATOR dedup_txns;
      """
    Then the last command output contains
      """
      deduplicator: dedup_txns
      """
    And the last command output contains
      """
      branch-local: true
      """
    And the last command output contains
      """
      persistent state: true
      """
    And the last command output contains
      """
      replicated state: true
      """
    And the last command output contains
      """
      state structures: 1
      """
    And the last command output contains
      """
      structure 0:
        function: DEDUPLICATE_ON
        storage: recent_key_set
        key construction: SCHEMA dedup_txns_key INHERIT transaction_id
        max time: 10m
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Deduplicator filter-map reads materialized relay state
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction (
        transaction_id STRING,
        amount I32,
        source STRING
      );
        CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        transaction_id string,
        amount integer,
        source string
      );
        CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
        CREATE IF NOT EXISTS SCHEMA transaction_id_branch ( transaction_id STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_source_txns SCHEMA transaction_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY state_txns
        SCHEMA transaction PARAMETRIZED BY by_source_txns
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE RELAY ss1 SCHEMA transaction PARAMETRIZED BY by_source_txns;
        CREATE RELAY ss2 SCHEMA transaction PARAMETRIZED BY by_source_txns;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT state_ingress
        ON edge
        PATH '/state';
        CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/dedup';
        CREATE HTTP ENDPOINT INGESTOR state_txns_ingestor
        FROM state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO state_txns
        INHERIT ALL
        PARAMETRIZED BY by_source_txns
        SET transaction_id = message.transaction_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO ss1
        INHERIT ALL
        PARAMETRIZED BY by_source_txns
        SET transaction_id = message.transaction_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
        CREATE DEDUPLICATOR dedup_txns FROM ss1
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_source_txns
        USING MATERIALIZED STATE state_txns REQUIRED WAIT
        TO ss2
        INHERIT ALL
        SET source = relay_state.state_txns.source
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION ss2_subscription TO ss2;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/state"
      """
      {"transaction_id":"txn-1","amount":10,"source":"state"}
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "state_txns" containing
      """
      {"branch":{"transaction_id":"txn-1"},"fields":{"amount":10,"source":"state","transaction_id":"txn-1"}}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup"
      """
      {"transaction_id":"txn-1","amount":10,"source":"input"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      {"amount":10,"source":"state","transaction_id":"txn-1"}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Deduplicator creation rejects unknown deduplication fields
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "DEDUPLICATE ON compile failed"
      """
      CREATE SCHEMA notification (
        user_id I64,
        source STRING
      );
        CREATE IF NOT EXISTS SCHEMA transaction_id_branch ( transaction_id STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_dedup_txns SCHEMA transaction_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY ss1 SCHEMA notification PARAMETRIZED BY by_dedup_txns;
        CREATE RELAY ss2 SCHEMA notification PARAMETRIZED BY by_dedup_txns;
        CREATE DEDUPLICATOR dedup_txns FROM ss1
        DEDUPLICATE ON SCHEMA transaction_id_branch SET transaction_id = input.transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_dedup_txns
        TO ss2
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Deduplicator routes read defaulted materialized state
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction (
        transaction_id STRING,
        amount I32,
        source STRING,
        note STRING OPTIONAL
      );
        CREATE SCHEMA preference (
        transaction_id STRING,
        theme STRING,
        hint STRING OPTIONAL
      );
        CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        transaction_id string,
        amount integer,
        source string,
        note string OPTIONAL
      );
        CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
        CREATE IF NOT EXISTS SCHEMA transaction_id_branch ( transaction_id STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_dedup_default SCHEMA transaction_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY default_preferences
        SCHEMA preference PARAMETRIZED BY by_dedup_default
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE RELAY ss1 SCHEMA transaction PARAMETRIZED BY by_dedup_default;
        CREATE RELAY ss2 SCHEMA transaction PARAMETRIZED BY by_dedup_default;
        CREATE VHOST edge http-dedup-default-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/dedup-default';
        CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO ss1
        INHERIT ALL
        PARAMETRIZED BY by_dedup_default
        SET transaction_id = message.transaction_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE IF NOT EXISTS SCHEMA dedup_defaults_key (transaction_id STRING);
        CREATE DEDUPLICATOR dedup_defaults FROM ss1
        DEDUPLICATE ON SCHEMA dedup_defaults_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_dedup_default
        USING MATERIALIZED STATE default_preferences DEFAULT { transaction_id = "unknown", theme = "system", hint = "unset" }
        TO ss2
        INHERIT ALL
        SET source = relay_state.default_preferences.theme,
            note = relay_state.default_preferences.hint
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION ss2_subscription TO ss2;
        START;
      """
    When http payload is posted to node "node-1" with host "http-dedup-default-{{test_id}}.example.com" path "/dedup-default"
      """
      {"transaction_id":"txn-1","amount":10,"source":"input","note":"incoming"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"amount":10,"note":"unset","source":"system","transaction_id":"txn-1"}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  # A key that cannot be computed is an error of that row alone. Before, every failed key became the
  # same empty key, so the first such row passed and every later one, a different order, was
  # dropped as its repeat and acknowledged. Until the node can write error arms of its own, the
  # failure takes the path of every failure before a route: reported, counted and not acknowledged.
  @key_failures
  Scenario Outline: A row whose DEDUPLICATE ON key cannot be computed fails alone and is never taken for a repeat
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA order_event (
        tenant STRING,
        order_id I64,
        shard I64,
        note STRING
      );
      CREATE JAQ JSON CODEC order_codec
        TO SCHEMA order_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming_orders SCHEMA order_event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_orders SCHEMA order_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge key-failures-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT orders ON edge PATH '/orders';
      CREATE HTTP ENDPOINT acknowledged_orders ON edge PATH '/acknowledged-orders';
      CREATE HTTP ENDPOINT INGESTOR order_ingestor
        FROM orders MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO incoming_orders
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR acknowledged_order_ingestor
        FROM acknowledged_orders MODE ACK MAX 8 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING order_codec
        TO incoming_orders
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA order_bucket_key (bucket I64);
      CREATE DEDUPLICATOR unique_by_order FROM incoming_orders
        DEDUPLICATE ON SCHEMA order_bucket_key SET bucket = input.order_id / input.shard
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO unique_orders
          INHERIT ALL
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION unique_orders_subscription TO unique_orders;
      START;
      """
    # One payload holds both branches' rows, interleaved, so each branch's rows reach the
    # deduplicator in one batch. A zero shard fails a row's key, and each branch's second failure is
    # another order, never a repeat of its first.
    When http payload is posted to node "node-1" with host "key-failures-{{test_id}}.example.com" path "/orders"
      """
      [
        {"tenant":"alpha","order_id":10,"shard":0,"note":"alpha-failing-first"},
        {"tenant":"beta","order_id":11,"shard":0,"note":"beta-failing-first"},
        {"tenant":"alpha","order_id":20,"shard":1,"note":"alpha-kept"},
        {"tenant":"beta","order_id":21,"shard":1,"note":"beta-kept"},
        {"tenant":"alpha","order_id":30,"shard":0,"note":"alpha-failing-second"},
        {"tenant":"beta","order_id":31,"shard":0,"note":"beta-failing-second"},
        {"tenant":"alpha","order_id":20,"shard":1,"note":"alpha-repeat"},
        {"tenant":"beta","order_id":21,"shard":1,"note":"beta-repeat"}
      ]
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "note":"alpha-kept"
      "note":"beta-kept"
      """
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 4 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="deduplicator"
      node="unique_by_order"
      class="evaluation"
      operation="deduplicate"
      """
    And within "10s" the active session observes a server error containing
      """
      deduplicator 'unique_by_order' message error in domain '{{domain}}': deduplicator 'unique_by_order' DEDUPLICATE ON side error division_by_zero
      """
    # A source that waits for the outcome hears that its row failed, never that it was processed.
    When endpoint request "failing" is posted on node "node-1" host "key-failures-{{test_id}}.example.com" path "/acknowledged-orders"
      """
      [{"tenant":"alpha","order_id":40,"shard":0,"note":"alpha-acknowledged-failing"}]
      """
    Then endpoint request "failing" answers HTTP 503 with "processing_failed" cause "rejected"
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 5 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="deduplicator"
      node="unique_by_order"
      class="evaluation"
      operation="deduplicate"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
