@processor_partition_restore
Feature: Partitioned processor state in backup archives

  Background:
    Given these Plexus commands are saved as placeholder "branch_state_models"
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT ( tenant string, transaction_id string, amount integer );
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE SCHEMA metric ( tenant STRING, latency I64, pair ARRAY<I64, 2> );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( tenant string, latency integer, pair array );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA metric_summary (
        tenant STRING,
        samples I64,
        total I64 OPTIONAL,
        first_latency I64 OPTIONAL,
        last_latency I64 OPTIONAL,
        smallest I64 OPTIONAL,
        largest I64 OPTIONAL,
        latency_p0 F64 OPTIONAL,
        collected ARRAY<I64, 2>,
        pairs ARRAY<I64, 2, 2>
      );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY by_tenant;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge backup-branch-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT metric_ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR payment_ingestor FROM payment_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor FROM metric_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_payment_filter_key (transaction_id STRING, amount I64);
      CREATE DEDUPLICATOR unique_payment_filter FROM payments
        DEDUPLICATE ON SCHEMA unique_payment_filter_key INHERIT transaction_id, amount
        MAX TIME 3m
        PARAMETRIZED BY by_tenant
        TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR latency_window FROM metrics
        WIDTH 2 MESSAGES
        STEP 1 MESSAGES
        PARAMETRIZED BY by_tenant
        TO metric_summaries
          SET tenant = FIRST(input.tenant), samples = COUNT(input.latency), total = SUM(input.latency),
              first_latency = FIRST(input.latency), last_latency = LAST(input.latency),
              smallest = MIN(input.latency), largest = MAX(input.latency),
              latency_p0 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 0, 10, 0, 100, '10m'),
              collected = COLLECT_ARRAY(input.latency), pairs = COLLECT_ARRAY(input.pair);
      START;
      """

  @restore_installation @deloxide_stress_restore @long_running
  Scenario Outline: Partitioned deduplicator keys and windows resume on their scheduled unit owners
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      {{branch_state_models}}
      CREATE SUBSCRIPTION source_payments TO unique_payments;
      """
    And the current time is saved as timestamp placeholder "keys_seen"
    And http payload is posted to host "backup-branch-state-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"eta","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to host "backup-branch-state-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to host "backup-branch-state-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"eta","transaction_id":"txn-3","amount":30}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"eta"} | "transaction_id":"txn-1"
      key={"tenant":"acme"} | "transaction_id":"txn-2"
      key={"tenant":"eta"} | "transaction_id":"txn-3"
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION source_summaries TO metric_summaries;
      """
    And http payload is posted to host "backup-branch-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","latency":10,"pair":[10,11]}
      """
    And http payload is posted to host "backup-branch-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":20,"pair":[20,21]}
      """
    And http payload is posted to host "backup-branch-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","latency":70,"pair":[70,71]}
      """
    And http payload is posted to host "backup-branch-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":80,"pair":[80,81]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"eta"} | "samples":2 | "total":80 | "first_latency":10 | "last_latency":70 | "latency_p0":15.0 | "collected":[10,70] | "pairs":[[10,11],[70,71]]
      key={"tenant":"acme"} | "samples":2 | "total":100 | "first_latency":20 | "last_latency":80 | "latency_p0":25.0 | "collected":[20,80] | "pairs":[[20,21],[80,81]]
      """
    When these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 2 partitions of deduplicator "unique_payment_filter" on <owners> distinct owners
    And the last cluster status lists 2 partitions of window_processor "latency_window" on <owners> distinct owners
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "branch-state.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "branch-state.nvxb" as json
    Then the described backup has exactly 2 "deduplicator" state sections
    And the described backup has exactly 2 "window_processor" state sections
    Given at least "40s" have passed since timestamp placeholder "keys_seen"
    And the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    Given the restore coordinator uses remote placement in a multi-node cluster
    When the CLI restores "domain {{domain}} --resume" from "branch-state.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}" with 0 resource versions and 21 models
    And the CLI restore reports domain "{{domain}}" as "RUNNING" at start version 1
    And the CLI restore reports no warnings
    When these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 2 partitions of deduplicator "unique_payment_filter" on <owners> distinct owners
    And the last cluster status lists 2 partitions of window_processor "latency_window" on <owners> distinct owners
    And within "60s" node "restored-1" accepts http payload for host "backup-branch-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"probe","latency":1,"pair":[1,2]}
      """
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "branch-state-resumed.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And backup archives "branch-state.nvxb" and "branch-state-resumed.nvxb" have identical deduplicator state
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_summaries TO metric_summaries;
      """
    And http payload is posted to node "restored-1" with host "backup-branch-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","latency":30,"pair":[30,31]}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","latency":40,"pair":[40,41]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"eta"} | "samples":2 | "total":100 | "first_latency":70 | "last_latency":30 | "smallest":30 | "largest":70 | "latency_p0":15.0 | "collected":[70,30] | "pairs":[[70,71],[30,31]]
      key={"tenant":"acme"} | "samples":2 | "total":120 | "first_latency":80 | "last_latency":40 | "smallest":40 | "largest":80 | "latency_p0":25.0 | "collected":[80,40] | "pairs":[[80,81],[40,41]]
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_payments TO unique_payments;
      """
    And http payload is posted to node "restored-1" with host "backup-branch-state-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"eta","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-state-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-state-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-state-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"eta","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-state-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"eta","transaction_id":"txn-4","amount":40}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-state-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","transaction_id":"txn-5","amount":50}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "transaction_id":"txn-1"
      key={"tenant":"eta"} | "transaction_id":"txn-2"
      key={"tenant":"eta"} | "transaction_id":"txn-4"
      key={"tenant":"acme"} | "transaction_id":"txn-5"
      """
    And within "5m" repeatedly posting http payload to node "restored-1" with host "backup-branch-state-{{test_id}}.example.com" path "/payments" yields a relay subscription payload saved as timestamp placeholder "key_expired"
      """
      {"tenant":"eta","transaction_id":"txn-1","amount":10}
      """
    And timestamp placeholder "key_expired" is at least "3m" after timestamp placeholder "keys_seen"

    Examples:
      | cluster_size | replica_count | owners |
      | 1            | 0             | 1      |
      | 3            | 1             | 2      |

