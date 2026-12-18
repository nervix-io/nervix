Feature: Deduplicator metrics

  Scenario Outline: Batched deduplication preserves sparse output rows and processor traffic metrics
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_dedup_metrics_source SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY raw_txns SCHEMA transaction PARAMETRIZED BY by_dedup_metrics_source;
        CREATE RELAY deduped_txns SCHEMA transaction PARAMETRIZED BY by_dedup_metrics_source;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT dedup_metrics_ingress ON edge PATH '/dedup-metrics';
        CREATE HTTP ENDPOINT INGESTOR dedup_metrics_ingestor
        FROM dedup_metrics_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO raw_txns
        INHERIT ALL
        PARAMETRIZED BY by_dedup_metrics_source
        SET tenant = message.tenant
        FLUSH EACH 2s MAX BATCH SIZE 1MiB;
        CREATE IF NOT EXISTS SCHEMA dedup_metrics_node_key (transaction_id STRING);
        CREATE DEDUPLICATOR dedup_metrics_node FROM raw_txns
        DEDUPLICATE ON SCHEMA dedup_metrics_node_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_dedup_metrics_source
        TO deduped_txns
        INHERIT ALL
        FLUSH EACH 2s MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION deduped_txns_subscription TO deduped_txns;
        START;
      """
    And http payloads are posted concurrently to host "http-{{test_id}}.example.com" path "/dedup-metrics"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      {"tenant":"acme","transaction_id":"txn-2","amount":30}
      """
    Then within "20s" the relay subscription receives payloads
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"}
      {"amount":30,"tenant":"acme","transaction_id":"txn-2"}
      """
    When these Plexus commands are executed
      """
      DESCRIBE DEDUPLICATOR dedup_metrics_node;
      """
    Then the last command output contains
      """
      deduplicator: dedup_metrics_node
      """
    And the last command output owner is saved as placeholder "deduplicator_metrics_owner"
    And the last command output contains
      """
      messages_total received relay=raw_txns physical_node={{deduplicator_metrics_owner}} total=3
      """
    And the last command output contains
      """
      messages_total sent relay=deduped_txns physical_node={{deduplicator_metrics_owner}} total=2
      """
    And the last command output contains
      """
      batches_total received relay=raw_txns physical_node={{deduplicator_metrics_owner}} total=1
      """
    And the last command output contains
      """
      batches_total sent relay=deduped_txns physical_node={{deduplicator_metrics_owner}} total=1
      """
    And the last command output contains
      """
      delivery_latency_seconds received relay=raw_txns physical_node={{deduplicator_metrics_owner}}
      """
    And the last command output contains
      """
      p90_1m=
      """
    And the last command output metric "messages_total" "received" relay "raw_txns" physical node "{{deduplicator_metrics_owner}}" has values
      """
      total=3
      """
    And the last command output metric "messages_total" "sent" relay "deduped_txns" physical node "{{deduplicator_metrics_owner}}" has values
      """
      total=2
      """
    And the last command output metric "batches_total" "received" relay "raw_txns" physical node "{{deduplicator_metrics_owner}}" has values
      """
      total=1
      """
    And the last command output metric "batches_total" "sent" relay "deduped_txns" physical node "{{deduplicator_metrics_owner}}" has values
      """
      total=1
      """
    And node "{{deduplicator_metrics_owner}}" observability path "/metrics" eventually responds with 200 and contains 'target_kind="DEDUPLICATOR"'
    And node "{{deduplicator_metrics_owner}}" observability path "/metrics" eventually responds with 200 and contains 'target="dedup_metrics_node"'
    And node "{{deduplicator_metrics_owner}}" observability path "/metrics" eventually responds with 200 and contains "nervix_delivery_latency_seconds_bucket"
    And node "{{deduplicator_metrics_owner}}" observability metric "nervix_messages_total" with labels eventually equals 3
      """
      target_kind="DEDUPLICATOR"
      target="dedup_metrics_node"
      direction="received"
      relay="raw_txns"
      """
    And node "{{deduplicator_metrics_owner}}" observability metric "nervix_messages_total" with labels eventually equals 2
      """
      target_kind="DEDUPLICATOR"
      target="dedup_metrics_node"
      direction="sent"
      relay="deduped_txns"
      """
    And node "{{deduplicator_metrics_owner}}" observability metric "nervix_delivery_latency_seconds_count" with labels eventually equals 3
      """
      target_kind="DEDUPLICATOR"
      target="dedup_metrics_node"
      direction="received"
      relay="raw_txns"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
