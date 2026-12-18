Feature: Domain metrics

  Scenario Outline: DESCRIBE DOMAIN reports input/output and processed traffic metrics
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA transaction (
        tenant STRING,
        transaction_id STRING
      );
        CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string
      );
        CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_domain_metrics_source SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY domain_metrics_raw SCHEMA transaction PARAMETRIZED BY by_domain_metrics_source;
        CREATE RELAY domain_metrics_deduped SCHEMA transaction PARAMETRIZED BY by_domain_metrics_source;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT domain_metrics_ingress ON edge PATH '/domain-metrics';
        CREATE HTTP ENDPOINT INGESTOR domain_metrics_ingestor
        FROM domain_metrics_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO domain_metrics_raw
        INHERIT ALL
        PARAMETRIZED BY by_domain_metrics_source
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE IF NOT EXISTS SCHEMA domain_metrics_dedup_key (transaction_id STRING);
        CREATE DEDUPLICATOR domain_metrics_dedup FROM domain_metrics_raw
        DEDUPLICATE ON SCHEMA domain_metrics_dedup_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_domain_metrics_source
        TO domain_metrics_deduped
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };
        CREATE ZEROMQ PUSH EMITTER domain_metrics_emitter FROM domain_metrics_deduped TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING transaction_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/domain-metrics"
      """
      {"tenant":"acme","transaction_id":"txn-1"}
      """
    Then the observed broker receives a payload
      """
      "transaction_id":"txn-1"
      """
    When leadership is transferred to node "<leader>"
    And these Plexus commands are executed on node "node-1"
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      domain: {{domain}}
      """
    And the last command output contains
      """
      status: running
      """
    And the last command output contains
      """
      input_output:
      """
    And the last command output contains
      """
      processed:
      """
    And the last command output metric "messages_total" "sent" relay "domain_metrics_raw" physical node "node-1" has values
      """
      total=1
      """
    And within "5s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "received" relay "domain_metrics_deduped" across physical nodes totals 1
    And within "5s" DESCRIBE DOMAIN section "processed" metric "messages_total" "received" relay "domain_metrics_raw" across physical nodes totals 1
    And within "5s" DESCRIBE DOMAIN section "processed" metric "messages_total" "sent" relay "domain_metrics_deduped" across physical nodes totals 2
    And the last command output contains
      """
      messages_per_batch sent relay=domain_metrics_raw physical_node=node-1
      """
    And the last command output contains
      """
      messages_per_batch received relay=domain_metrics_raw physical_node=
      """

    Examples:
      | cluster_size | leader |
      | 1            | node-1 |
      | 3            | node-1 |
      | 3            | node-2 |
