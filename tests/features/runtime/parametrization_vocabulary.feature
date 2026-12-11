@parametrization_vocabulary
Feature: The parametrization vocabulary on one revision
  One graph uses the whole parametrization vocabulary together. The ingestor parametrizes its
  readings route by route: by tenant into a parametrizer with PARTITIONS and room for every tenant,
  and by tenant again into a parametrizer whose two partitions share MAX BRANCHES 2, one branch
  each. A parametrized
  relay, deduplicator and WASM processor keep each branch apart. A reingestor route parametrizes the
  rows anew by bucket, another route leaves parametrized execution, and a bucket that cannot be
  computed sends its row to the route's error relay. BRANCH KEY selects one branch in a state
  inspection and in a WASM reset, ALTER PARAMETRIZER changes the partition count of the running
  domain, nervix_branches and the eviction counter carry the parametrizer label, and SHOW CREATE
  renders every statement written. The readings of two branches, eta and beta, are interleaved, and
  eta reads once more after beta's last reading, so beta is the least recently used branch. A third
  tenant, theta, then joins eta's partition, which holds one branch: it evicts eta, its own least
  recently used branch, in the ingestor's route on node-1, which keeps that parametrizer's keys, and
  in the relay, while beta, alone in the other partition, stays.

  Scenario Outline: The parametrization vocabulary works together on <cluster_size> nodes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE vocabulary_guest;
      UPLOAD RESOURCE vocabulary_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( tenant STRING, sequence I64 );
      CREATE SCHEMA counted_reading ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE SCHEMA audited_reading ( tenant STRING, sequence I64, channel STRING );
      CREATE SCHEMA key_failure ( failed_sequence I64, operation STRING, reason STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA bucket_key ( bucket I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 2 MAX BRANCHES 8 EVICT LRU;
      CREATE PARAMETRIZER by_recent_tenant
        SCHEMA tenant_key TTL 1h PARTITIONS 2 MAX BRANCHES 2 EVICT LRU;
      CREATE PARAMETRIZER by_bucket SCHEMA bucket_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY recent_readings SCHEMA reading PARAMETRIZED BY by_recent_tenant;
      CREATE RELAY unique_readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY counted_events SCHEMA counted_reading PARAMETRIZED BY by_tenant;
      CREATE RELAY failed_keys SCHEMA key_failure PARAMETRIZED BY by_tenant;
      CREATE RELAY bucketed_readings SCHEMA reading PARAMETRIZED BY by_bucket;
      CREATE RELAY audited_readings SCHEMA audited_reading UNPARAMETRIZED;
      CREATE VHOST edge vocabulary-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT readings_endpoint ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR readings_ingestor
        FROM readings_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        TO recent_readings INHERIT ALL
        PARAMETRIZED BY by_recent_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE DEDUPLICATOR unique_sequences FROM readings
        DEDUPLICATE ON input.sequence MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_readings INHERIT ALL FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR counting_guest FROM unique_readings
        USING RESOURCE vocabulary_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO counted_events
        SET tenant = branch.tenant,
            note = coalesce(note, 'even')
        ON GLOBAL ERROR LOG;
      CREATE REINGESTOR rekey FROM unique_readings ATTACHED
        TO bucketed_readings INHERIT ALL
        PARAMETRIZED BY by_bucket SET bucket = 12 / message.sequence
        FLUSH IMMEDIATE
        ON EVALUATION ERROR SEND TO failed_keys
          SET failed_sequence = input.sequence, operation = error.operation, reason = error.message
        TO audited_readings INHERIT ALL SET channel = 'audit'
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION bucketed_subscription TO bucketed_readings;
      CREATE SUBSCRIPTION audited_subscription TO audited_readings;
      CREATE SUBSCRIPTION failed_keys_subscription TO failed_keys;
      START;
      """
    When http payload is posted to node "node-1" with host "vocabulary-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"eta","sequence":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"bucket":12} | "tenant":"eta" | "sequence":1
      "channel":"audit" | "tenant":"eta" | "sequence":1
      """
    When http payload is posted to node "node-1" with host "vocabulary-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"bucket":6} | "tenant":"beta" | "sequence":2
      "channel":"audit" | "tenant":"beta" | "sequence":2
      """
    When http payload is posted to node "node-1" with host "vocabulary-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"eta","sequence":1}
      """
    And http payload is posted to node "node-1" with host "vocabulary-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","sequence":0}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "channel":"audit" | "tenant":"beta" | "sequence":0
      key={"tenant":"beta"} | "failed_sequence":0 | "operation":"parametrization"
      """
    When http payload is posted to node "node-1" with host "vocabulary-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"eta","sequence":3}
      """
    And http payload is posted to node "node-1" with host "vocabulary-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","sequence":4}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"bucket":4} | "tenant":"eta" | "sequence":3
      "channel":"audit" | "tenant":"eta" | "sequence":3
      key={"bucket":3} | "tenant":"beta" | "sequence":4
      "channel":"audit" | "tenant":"beta" | "sequence":4
      """
    And the relay subscription does not receive a payload within "1s"
    And node "node-1" observability metric "nervix_branches" with labels eventually equals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      physical_node_id="node-1"
      """
    And node "node-1" observability metric "nervix_branches" with labels eventually equals 2
      """
      domain="{{domain}}"
      parametrizer="by_recent_tenant"
      physical_node_id="node-1"
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees deduplicator "unique_sequences" hold 5 rows
    When client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR unique_sequences STATE FOR BRANCH KEY { tenant = 'eta' } FORMAT JSON;
      """
    Then the last processor state counts 2 rows in 1 branches
    When these Plexus commands are executed through the client on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'beta' };
      """
    Then within "30s" SHOW WASM PROCESSOR "counting_guest" STATE on the leader node contains
      """
      state reset: READY, branch, generation 2
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4;
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: 4
      partition epoch: 2
      max branches: 8
      """
    And node "node-1" observability metric "nervix_parametrizer_partition_epoch" with labels eventually equals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      physical_node_id="node-1"
      """
    When http payload is posted to node "node-1" with host "vocabulary-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","sequence":12}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"bucket":1} | "tenant":"beta" | "sequence":12
      "channel":"audit" | "tenant":"beta" | "sequence":12
      """
    # eta reads after beta, so beta is the least recently used branch of by_recent_tenant, while eta
    # is the only branch of its own partition.
    When http payload is posted to node "node-1" with host "vocabulary-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"eta","sequence":13}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"bucket":0} | "tenant":"eta" | "sequence":13
      "channel":"audit" | "tenant":"eta" | "sequence":13
      """
    When http payload is posted to node "node-1" with host "vocabulary-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"theta","sequence":24}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"bucket":0} | "tenant":"theta" | "sequence":24
      "channel":"audit" | "tenant":"theta" | "sequence":24
      """
    And node "node-1" observability metric "nervix_branch_evictions_total" with labels eventually equals 1
      """
      domain="{{domain}}"
      parametrizer="by_recent_tenant"
      physical_node_id="node-1"
      reason="lru"
      """
    And node "node-1" observability metric "nervix_branches" with labels eventually equals 2
      """
      domain="{{domain}}"
      parametrizer="by_recent_tenant"
      physical_node_id="node-1"
      """
    And within "30s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY recent_readings WHERE (tenant = 'eta');
      """
    And within "30s" node "node-1" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY recent_readings WHERE (tenant = 'beta');
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE SCHEMA reading;
      """
    Then the last command output contains
      """
      CREATE SCHEMA reading (
        tenant STRING,
        sequence I64
      );
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE SCHEMA counted_reading;
      """
    Then the last command output contains
      """
      CREATE SCHEMA counted_reading (
        tenant STRING OPTIONAL,
        note STRING OPTIONAL
      );
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE SCHEMA audited_reading;
      """
    Then the last command output contains
      """
      CREATE SCHEMA audited_reading (
        tenant STRING,
        sequence I64,
        channel STRING
      );
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE SCHEMA key_failure;
      """
    Then the last command output contains
      """
      CREATE SCHEMA key_failure (
        failed_sequence I64,
        operation STRING,
        reason STRING
      );
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE SCHEMA tenant_key;
      """
    Then the last command output contains
      """
      CREATE SCHEMA tenant_key (
        tenant STRING
      );
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE SCHEMA bucket_key;
      """
    Then the last command output contains
      """
      CREATE SCHEMA bucket_key (
        bucket I64
      );
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE WIRE JSON SCHEMA reading_wire;
      """
    Then the last command output contains
      """
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        tenant STRING,
        sequence INTEGER
      );
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CODEC reading_codec;
      """
    Then the last command output contains
      """
      CREATE WIRE JSON CODEC reading_codec
        FROM WIRE SCHEMA reading_wire
        TO SCHEMA reading;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE PARAMETRIZER by_tenant;
      """
    Then the last command output contains
      """
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 8 EVICT LRU;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE PARAMETRIZER by_bucket;
      """
    Then the last command output contains
      """
      CREATE PARAMETRIZER by_bucket SCHEMA bucket_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE PARAMETRIZER by_recent_tenant;
      """
    Then the last command output contains
      """
      CREATE PARAMETRIZER by_recent_tenant SCHEMA tenant_key TTL 1h PARTITIONS 2 MAX BRANCHES 2 EVICT LRU;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE RELAY readings;
      """
    Then the last command output contains
      """
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant CAPACITY 1;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE RELAY recent_readings;
      """
    Then the last command output contains
      """
      CREATE RELAY recent_readings SCHEMA reading PARAMETRIZED BY by_recent_tenant CAPACITY 1;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE RELAY unique_readings;
      """
    Then the last command output contains
      """
      CREATE RELAY unique_readings SCHEMA reading PARAMETRIZED BY by_tenant CAPACITY 1;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE RELAY counted_events;
      """
    Then the last command output contains
      """
      CREATE RELAY counted_events SCHEMA counted_reading PARAMETRIZED BY by_tenant CAPACITY 1;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE RELAY failed_keys;
      """
    Then the last command output contains
      """
      CREATE RELAY failed_keys SCHEMA key_failure PARAMETRIZED BY by_tenant CAPACITY 1;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE RELAY bucketed_readings;
      """
    Then the last command output contains
      """
      CREATE RELAY bucketed_readings SCHEMA reading PARAMETRIZED BY by_bucket CAPACITY 1;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE RELAY audited_readings;
      """
    Then the last command output contains
      """
      CREATE RELAY audited_readings SCHEMA audited_reading UNPARAMETRIZED CAPACITY 1;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE VHOST edge;
      """
    Then the last command output contains
      """
      CREATE VHOST edge vocabulary-{{test_id}}.example.com;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE ENDPOINT readings_endpoint;
      """
    Then the last command output contains
      """
      CREATE HTTP ENDPOINT readings_endpoint ON edge PATH '/readings';
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR readings_ingestor;
      """
    Then the last command output contains
      """
      CREATE HTTP ENDPOINT INGESTOR readings_ingestor
        FROM readings_endpoint MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING reading_codec
        TO readings
          INHERIT ALL
          PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE
        TO recent_readings
          INHERIT ALL
          PARAMETRIZED BY by_recent_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE DEDUPLICATOR unique_sequences;
      """
    Then the last command output contains
      """
      CREATE DEDUPLICATOR unique_sequences
        FROM readings
        ATTACHED
        DEDUPLICATE ON input.sequence
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO unique_readings
          INHERIT ALL
          FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE WASM PROCESSOR counting_guest;
      """
    Then the last command output contains
      """
      CREATE WASM PROCESSOR counting_guest
        FROM unique_readings
        ATTACHED
        USING RESOURCE vocabulary_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO counted_events
          SET tenant = branch.tenant,
              note = coalesce(note, 'even')
        ON REJECTED STATE PRESERVE
        ON GLOBAL ERROR LOG;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE REINGESTOR rekey;
      """
    Then the last command output contains
      """
      CREATE REINGESTOR rekey
        FROM unique_readings
        ATTACHED
        TO bucketed_readings
          INHERIT ALL
          PARAMETRIZED BY by_bucket SET bucket = 12 / message.sequence
          FLUSH IMMEDIATE
          ON EVALUATION ERROR SEND TO failed_keys SET failed_sequence = input.sequence, operation = error.operation, reason = error.message
        TO audited_readings
          INHERIT ALL
          SET channel = 'audit'
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |
