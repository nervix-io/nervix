Feature: Bounded complete restore generations
  Restoring a complete state set publishes one durable generation before START.

  @restore_installation @deloxide_stress_restore @long_running
  Scenario Outline: A complete restore generation with <branches> saves of <save_mib> MiB on <cluster_size> nodes preserves branches and source offsets
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has a state-counting WASM fixture with <save_mib> MiB saves in resource directory "wasm_processor"
    And Kafka topic "backup_wasm_in_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE wasm_filter;
      UPLOAD RESOURCE wasm_filter VERSION '{{wasm_processor}}';
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE SCHEMA metric ( value I32, tenant STRING );
      CREATE SCHEMA result ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_metrics SCHEMA metric PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY filtered_metrics SCHEMA result PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_ingress TOPIC 'backup_wasm_in_{{test_id}}'
          OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET tenant = branch.tenant, note = coalesce(note, "even");
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      START;
      """
    When round 1 of Kafka messages for <branches> restore tenants is published to topic "backup_wasm_in_{{test_id}}"
    Then within "120s" DESCRIBE WASM PROCESSOR "filter_even_rows" on the leader node contains
      """
      state structures: <branches>
      """
    When round 2 of Kafka messages for <branches> restore tenants is published to topic "backup_wasm_in_{{test_id}}"
    Then within "120s" the restore subscription receives one isolated even row for each of <branches> tenants
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}} --timeout 120s" from node "{{leader}}" into "stateful.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And backup archive "stateful.nvxb" is larger than 32 MiB
    Given the active domain is saved as placeholder "source_domain"
    And durable state publications of restoring domain "{{domain}}_durable_failure" fail
    When the CLI restores "domain {{domain}} --as {{domain}}_durable_failure" from "stateful.nvxb" on node "{{leader}}" reporting JSON with memory measurements
    Then the CLI restore failed with JSON error code "RESTORE_INCOMPLETE" and a message containing "runtime state"
    And restoring domain "{{domain}}_durable_failure" has durable state publication failure state delivered
    When the durable state publication failure of restoring domain "{{domain}}_durable_failure" is cleared
    Given the active domain is "{{source_domain}}_durable_failure"
    When these Plexus commands fail with "restore state installation is incomplete"
      """
      START;
      """
    When the cluster is restarted
    And these Plexus commands fail with "restore state installation is incomplete"
      """
      START;
      """
    Given the active domain is "{{source_domain}}"
    And the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    Given the restore coordinator uses remote placement in a multi-node cluster
    And the cluster's reclaimed restore bytes are saved
    When the CLI restores "domain {{domain}} --as {{domain}}_copy --resume" from "stateful.nvxb" on node "{{leader}}" reporting JSON with memory measurements
    Then the CLI restore succeeded, restoring domain "{{domain}}_copy" with 1 resource versions and 11 models
    And the CLI restore reports domain "{{domain}}_copy" as "RUNNING" at start version 1
    Given the active domain is "{{domain}}_copy"
    When the cluster is restarted
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      """
    Then within "120s" node "restored-1" eventually reports materialized state for relay "raw_metrics" containing
      """
      {"branch":{"tenant":"restore-tenant-0"},"fields":{"tenant":"restore-tenant-0","value":2}}
      """
    When these Plexus commands are executed through the client on the leader node
      """
      STOP;
      START;
      """
    Then within "120s" node "restored-1" eventually reports materialized state for relay "raw_metrics" containing
      """
      rows: 0
      """
    Then within "120s" DESCRIBE INGESTOR "metric_ingestor" on the leader node contains
      """
      KAFKA observed partitions: 0
      """
    And within "120s" DESCRIBE INGESTOR "metric_ingestor" on the leader node contains
      """
      KAFKA instance 0 partitions: 0
      """
    And within "120s" DESCRIBE INGESTOR "metric_ingestor" on the leader node contains
      """
      transient error: -
      """
    And within "120s" DESCRIBE INGESTOR "metric_ingestor" on the leader node contains
      """
      ready: true
      """
    And the relay subscription does not receive a payload within "2s"
    When round 3 of Kafka messages for <branches> restore tenants is published to topic "backup_wasm_in_{{test_id}}"
    Then within "120s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "raw_metrics" across physical nodes totals <branches>
    When round 4 of Kafka messages for <branches> restore tenants is published to topic "backup_wasm_in_{{test_id}}"
    Then within "120s" DESCRIBE WASM PROCESSOR "filter_even_rows" on the leader node contains
      """
      state structures: <branches>
      """
    Then within "120s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "raw_metrics" across physical nodes totals <restored_inputs>
    And within "120s" DESCRIBE DOMAIN section "processed" metric "messages_total" "sent" relay "filtered_metrics" across physical nodes totals <branches>
    And within "120s" the restore subscription receives one isolated even row for each of <branches> tenants
    When the CLI backs up "domain {{domain}} --timeout 120s" from node "{{leader}}" into "restored-state.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And backup archives "stateful.nvxb" and "restored-state.nvxb" keep all <branches> WASM processor branch incarnations
    # The branches' newest saves are in memory only. An orderly stop writes them, and each write
    # replaces the copy the restore installed.
    When these Plexus commands are executed through the client on the leader node
      """
      STOP;
      """
    Then at least <reclaimed_mib> MiB of replaced restore chunks are reclaimed
    Given the cluster's reclaimed restore bytes are saved
    When the CLI restores "domain {{source_domain}} --as {{source_domain}}_purged" from "stateful.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{source_domain}}_purged" with 1 resource versions and 11 models
    Given the active domain is "{{source_domain}}_purged"
    And node "restored-1" has a state-counting WASM fixture with <save_mib> MiB saves in resource directory "wasm_processor"
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE wasm_filter VERSION '{{wasm_processor}}';
      """
    When these Plexus commands are executed through the client on the leader node
      """
      REBIND RESOURCE wasm_filter TO VERSION 2 FOR WASM PROCESSOR filter_even_rows;
      START;
      """
    Then at least <reclaimed_mib> MiB of replaced restore chunks are reclaimed

    @order_generation_two_saves_single
    Examples:
      | cluster_size | save_mib | branches | restored_inputs | replicas | reclaimed_mib |
      | 1            | 20       | 2        | 4               | 0        | 40            |

    @order_generation_two_saves_cluster
    Examples:
      | cluster_size | save_mib | branches | restored_inputs | replicas | reclaimed_mib |
      | 3            | 20       | 2        | 4               | 0        | 40            |

    @order_generation_many_saves_single
    Examples:
      | cluster_size | save_mib | branches | restored_inputs | replicas | reclaimed_mib |
      | 1            | 1        | 40       | 80              | 0        | 40            |

    @order_generation_many_saves_cluster @slots_2
    Examples:
      | cluster_size | save_mib | branches | restored_inputs | replicas | reclaimed_mib |
      | 3            | 1        | 40       | 80              | 1        | 80            |
