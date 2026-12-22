Feature: Cluster benchmark for the callbacks of a WASM guest that keeps state
  Scenario Outline: <saves> saves with <replica_count> replicas on a <cluster_size> node cluster
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "30s"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has <fixture> resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE counting_module;
      UPLOAD RESOURCE counting_module VERSION '{{wasm_processor}}';
      CREATE SCHEMA counted_input_event ( tenant STRING, sequence I32 );
      CREATE SCHEMA counted_output_event ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA counted_input_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC counted_input_codec FROM WIRE SCHEMA counted_input_wire TO SCHEMA counted_input_event;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY counted_input_events SCHEMA counted_input_event PARAMETRIZED BY by_tenant;
      CREATE RELAY counted_events SCHEMA counted_output_event PARAMETRIZED BY by_tenant;
      CREATE VHOST benchmark wasm-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON benchmark PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR requests FROM intake MODE ACK MAX 16 ACK TIMEOUT 10s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING counted_input_codec
        TO counted_input_events INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE WASM PROCESSOR counting_guest FROM counted_input_events
        USING RESOURCE counting_module VERSION 1 FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO counted_events SET tenant = branch.tenant, note = coalesce(note, "even");
      CREATE PLACEMENT local_guest FROM counted_input_events TO counted_events REQUIRE COLOCATION;
      START;
      RELOCATE RELAY counted_input_events ONTO NODE node-1 IGNORE PREFERENCES;
      """
    And guest case "<saves> saves, <replica_count> replicas, <cluster_size> nodes" is timed at 1 concurrent requests after 50 warmup requests for <alone> measured requests to host "wasm-state-{{test_id}}.example.com" path "/events"
    And guest case "<saves> saves, <replica_count> replicas, <cluster_size> nodes" is timed at 8 concurrent requests after 50 warmup requests for <together> measured requests to host "wasm-state-{{test_id}}.example.com" path "/events"
    Then within "15s" DESCRIBE DOMAIN section "processed" metric "messages_total" "sent" relay "counted_events" across physical nodes totals <rows>

    Examples: The guest emits one row for every second message
      | saves  | replica_count | cluster_size | fixture                                               | alone | together | rows |
      | 4-byte | 0             | 1            | state-counting WASM processor fixture                 | 500   | 2000     | 1300 |
      | 4-byte | 0             | 3            | state-counting WASM processor fixture                 | 500   | 2000     | 1300 |
      | 4-byte | 1             | 3            | state-counting WASM processor fixture                 | 500   | 2000     | 1300 |
      | 4 MiB  | 0             | 1            | state-counting WASM reset fixture with 4 MiB saves in | 100   | 200      | 200  |
      | 4 MiB  | 0             | 3            | state-counting WASM reset fixture with 4 MiB saves in | 100   | 200      | 200  |
      | 4 MiB  | 1             | 3            | state-counting WASM reset fixture with 4 MiB saves in | 100   | 200      | 200  |
