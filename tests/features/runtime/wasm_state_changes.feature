@state_table_changes @wasm_state_changes
Feature: Changing WASM guest state tables through the guest's own functions
  Operators delete or update rows of a WASM guest's declared state tables with DELETE and UPDATE
  WASM PROCESSOR <name> STATE <table> while the graph keeps running. Each change runs on the live
  branch instance between callbacks without refusing, losing, or duplicating incoming messages or
  work parked on REQUIRED WAIT. RESET WASM PROCESSOR ... STATE is removed.

  @wasm_state_changes_outline @deloxide_stress
  Scenario Outline: Deleting and updating guest state rows changes one branch without touching its sibling across <cluster_size> nodes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "rust" WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_entries;
      UPLOAD RESOURCE wasm_entries VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA tagged_metric ( value I32, tenant STRING, secret_tag STRING SENSITIVE );
      CREATE SCHEMA filtered_metric ( value I32, entries_count U64, entries_sum I64 );
      CREATE WIRE JSON SCHEMA tagged_wire MODE STRICT ( value integer, tenant string, secret_tag string );
      CREATE WIRE JSON CODEC tagged_codec FROM WIRE SCHEMA tagged_wire TO SCHEMA tagged_metric;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_metrics SCHEMA tagged_metric PARAMETRIZED BY by_tenant;
      CREATE RELAY filtered_metrics SCHEMA filtered_metric PARAMETRIZED BY by_tenant;
      CREATE VHOST edge wasm-change-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING tagged_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR guest_entries FROM raw_metrics
        USING RESOURCE wasm_entries VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, entries_count = entries_count, entries_sum = entries_sum;
      START;
      CREATE SUBSCRIPTION filtered_sub TO filtered_metrics;
      """
    # filter_even emits every even-ordinal row per branch, so two rows per branch establish both
    # eta (entries 10, 30; sum 40) and gamma (entries 20, 22; sum 42).
    When http payload is posted to host "wasm-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","value":10,"secret_tag":"alpha-secret"}
      """
    And http payload is posted to host "wasm-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"gamma","value":20,"secret_tag":"beta-secret"}
      """
    And http payload is posted to host "wasm-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","value":30,"secret_tag":"alpha-second"}
      """
    And http payload is posted to host "wasm-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"gamma","value":22,"secret_tag":"beta-second"}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"eta"} | "value":30 | "entries_count":2 | "entries_sum":40
      key={"tenant":"gamma"} | "value":22 | "entries_count":2 | "entries_sum":42
      """
    And within "30s" branch "{ tenant = 'eta' }" of WASM PROCESSOR "guest_entries" has at least revision 2 on disk and on <replica_count> replicas
    And within "30s" branch "{ tenant = 'gamma' }" of WASM PROCESSOR "guest_entries" has at least revision 2 on disk and on <replica_count> replicas
    When these Plexus commands are executed on the leader node
      """
      UPDATE WASM PROCESSOR guest_entries STATE entries SET value = 99 WHERE branch.tenant = 'eta' AND state.value = 10;
      """
    Then the last command output contains
      """
      updated 1 row of table 'entries' of wasm_processor 'guest_entries'
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR guest_entries STATE entries WHERE branch.tenant = 'eta';
      """
    Then the last command output contains
      """
      "branch.tenant":"eta","state.entry_id":1,"state.value":99
      """
    # The next two messages to eta and gamma emit their 4th rows: eta sees the updated 99
    # (99 + 30 + 4 + 6 = 139 across 4 rows), while gamma is untouched (20 + 22 + 2 + 4 = 48).
    When http payload is posted to host "wasm-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","value":4,"secret_tag":"alpha-third"}
      """
    And http payload is posted to host "wasm-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","value":6,"secret_tag":"alpha-fourth"}
      """
    And http payload is posted to host "wasm-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"gamma","value":2,"secret_tag":"beta-third"}
      """
    And http payload is posted to host "wasm-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"gamma","value":4,"secret_tag":"beta-fourth"}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"eta"} | "value":6 | "entries_count":4 | "entries_sum":139
      key={"tenant":"gamma"} | "value":4 | "entries_count":4 | "entries_sum":48
      """
    When these Plexus commands are executed on the leader node
      """
      DELETE WASM PROCESSOR guest_entries STATE entries WHERE branch.tenant = 'eta' AND state.value = 30;
      """
    Then the last command output contains
      """
      deleted 1 row of table 'entries' of wasm_processor 'guest_entries'
      """
    # Deleting value 30 leaves eta with 3 rows (99, 4, 6; sum 109). Adding two more rows (8, 10)
    # emits eta's 6th row with 5 entries and sum 127, while gamma reaches 6 entries and sum 70.
    When http payload is posted to host "wasm-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","value":8,"secret_tag":"alpha-fifth"}
      """
    And http payload is posted to host "wasm-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","value":10,"secret_tag":"alpha-sixth"}
      """
    And http payload is posted to host "wasm-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"gamma","value":10,"secret_tag":"beta-fifth"}
      """
    And http payload is posted to host "wasm-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"gamma","value":12,"secret_tag":"beta-sixth"}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"eta"} | "value":10 | "entries_count":5 | "entries_sum":127
      key={"tenant":"gamma"} | "value":12 | "entries_count":6 | "entries_sum":70
      """
    # Restarting the domain recreates every branch task without a live guest instance or cached
    # routing snapshot. A state-table DELETE must still instantiate from the saved state and apply
    # before any callback arrives on the restarted branch.
    When these Plexus commands are executed on the leader node
      """
      STOP;
      START;
      DELETE WASM PROCESSOR guest_entries STATE entries WHERE branch.tenant = 'gamma' AND state.value = 20;
      """
    Then the last command output contains
      """
      deleted 1 row of table 'entries' of wasm_processor 'guest_entries'
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR guest_entries STATE entries WHERE branch.tenant = 'gamma';
      """
    Then the last command output does not contain
      """
      "state.value":20
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario: Go WASM guest state table supports UPDATE and DELETE
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And node "node-1" has "go" WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_go_guest;
      UPLOAD RESOURCE wasm_go_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I32, tenant STRING );
      CREATE SCHEMA filtered_metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY filtered_metrics SCHEMA filtered_metric PARAMETRIZED BY by_tenant;
      CREATE VHOST edge wasm-go-change-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR go_guest FROM raw_metrics
        USING RESOURCE wasm_go_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value;
      START;
      CREATE SUBSCRIPTION filtered_sub TO filtered_metrics;
      """
    When http payload is posted to host "wasm-go-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":2}
      """
    And http payload is posted to host "wasm-go-change-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":4}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "value":4
      """
    And within "30s" branch "{ tenant = 'alpha' }" of WASM PROCESSOR "go_guest" has at least revision 2 on disk and on 0 replicas
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR go_guest STATE progress WHERE branch.tenant = 'alpha';
      """
    Then the last command output contains
      """
      "branch.tenant":"alpha","state.processed_rows":2
      """
    When these Plexus commands are executed on the leader node
      """
      UPDATE WASM PROCESSOR go_guest STATE progress SET processed_rows = 42 WHERE branch.tenant = 'alpha';
      """
    Then the last command output contains
      """
      updated 1 row of table 'progress' of wasm_processor 'go_guest'
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR go_guest STATE progress WHERE branch.tenant = 'alpha';
      """
    Then the last command output contains
      """
      "branch.tenant":"alpha","state.processed_rows":42
      """
    When these Plexus commands are executed on the leader node
      """
      DELETE WASM PROCESSOR go_guest STATE progress WHERE branch.tenant = 'alpha';
      """
    Then the last command output contains
      """
      deleted 1 row of table 'progress' of wasm_processor 'go_guest'
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR go_guest STATE progress WHERE branch.tenant = 'alpha';
      """
    Then the last command output contains
      """
      "branch.tenant":"alpha","state.processed_rows":0
      """

  Scenario: Read-only guest table refuses DELETE and UPDATE with the guest's allowed table changes, and RESET WASM PROCESSOR no longer parses
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And node "node-1" has "rust" WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_entries;
      UPLOAD RESOURCE wasm_entries VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I32, tenant STRING );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY filtered_metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE WASM PROCESSOR guest_entries FROM raw_metrics
        USING RESOURCE wasm_entries VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET tenant = branch.tenant, value = value;
      START;
      """
    When these Plexus commands are attempted on node "node-1"
      """
      DELETE WASM PROCESSOR guest_entries STATE progress;
      """
    Then the last command error contains
      """
      does not accept DELETE
      """
    And the last command error contains
      """
      entries (DELETE, UPDATE)
      """
    And the last command error contains
      """
      progress (read-only)
      """
    When these Plexus commands are attempted on node "node-1"
      """
      UPDATE WASM PROCESSOR guest_entries STATE progress SET processed_rows = 0;
      """
    Then the last command error contains
      """
      does not accept UPDATE
      """
    And the last command error contains
      """
      entries (DELETE, UPDATE)
      """
    When these Plexus commands are attempted on node "node-1"
      """
      RESET WASM PROCESSOR guest_entries STATE FOR ALL BRANCHES;
      """
    Then the last command error contains
      """
      parse error
      """

  Scenario: Guest refusal and guest trap report the affected branch while healthy branches change and keep processing
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And node "node-1" has "rust" WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_entries;
      UPLOAD RESOURCE wasm_entries VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA tagged_metric ( value I32, tenant STRING, secret_tag STRING SENSITIVE );
      CREATE SCHEMA filtered_metric ( value I32, entries_count U64, entries_sum I64 );
      CREATE WIRE JSON SCHEMA tagged_wire MODE STRICT ( value integer, tenant string, secret_tag string );
      CREATE WIRE JSON CODEC tagged_codec FROM WIRE SCHEMA tagged_wire TO SCHEMA tagged_metric;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_metrics SCHEMA tagged_metric PARAMETRIZED BY by_tenant;
      CREATE RELAY filtered_metrics SCHEMA filtered_metric PARAMETRIZED BY by_tenant;
      CREATE VHOST edge wasm-fail-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING tagged_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR guest_entries FROM raw_metrics
        USING RESOURCE wasm_entries VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, entries_count = entries_count, entries_sum = entries_sum;
      START;
      CREATE SUBSCRIPTION filtered_sub TO filtered_metrics;
      """
    # Seed three branches: healthy (10, 20), refusing (10, -702), trapping (20, -701).
    When http payload is posted to host "wasm-fail-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"healthy","value":10,"secret_tag":"s"}
      """
    And http payload is posted to host "wasm-fail-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"healthy","value":20,"secret_tag":"s"}
      """
    And http payload is posted to host "wasm-fail-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"refusing","value":10,"secret_tag":"s"}
      """
    And http payload is posted to host "wasm-fail-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"refusing","value":-702,"secret_tag":"s"}
      """
    And http payload is posted to host "wasm-fail-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"trapping","value":20,"secret_tag":"s"}
      """
    And http payload is posted to host "wasm-fail-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"trapping","value":-701,"secret_tag":"s"}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"healthy"} | "entries_sum":30
      key={"tenant":"refusing"} | "entries_sum":-692
      key={"tenant":"trapping"} | "entries_sum":-681
      """
    # Refusing branch refuses the update while healthy updates cleanly (entry 1: 10 -> 25).
    When these Plexus commands are attempted on node "node-1"
      """
      UPDATE WASM PROCESSOR guest_entries STATE entries SET value = 25 WHERE state.value = 10;
      """
    Then the last command error contains
      """
      the WASM guest refused the change
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR guest_entries STATE entries WHERE branch.tenant = 'refusing';
      """
    Then the last command output contains
      """
      "branch.tenant":"refusing","state.entry_id":1,"state.value":10
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR guest_entries STATE entries WHERE branch.tenant = 'healthy';
      """
    Then the last command output contains
      """
      "branch.tenant":"healthy","state.entry_id":1,"state.value":25
      """
    # Trapping branch dirties memory and traps while healthy updates cleanly (entry 2: 20 -> 50).
    When these Plexus commands are attempted on node "node-1"
      """
      UPDATE WASM PROCESSOR guest_entries STATE entries SET value = 50 WHERE state.value = 20;
      """
    Then the last command error contains
      """
      the WASM guest trapped while changing its state
      """
    # Trapping's live instance was dropped and restores from its newest save (20, -701; sum -681),
    # so posting 2 and 4 yields 4 entries and sum -675, while healthy has (25, 50, 2, 4; sum 81).
    When http payload is posted to host "wasm-fail-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"trapping","value":2,"secret_tag":"s"}
      """
    And http payload is posted to host "wasm-fail-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"trapping","value":4,"secret_tag":"s"}
      """
    And http payload is posted to host "wasm-fail-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"healthy","value":2,"secret_tag":"s"}
      """
    And http payload is posted to host "wasm-fail-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"healthy","value":4,"secret_tag":"s"}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"trapping"} | "value":4 | "entries_count":4 | "entries_sum":-675
      key={"tenant":"healthy"} | "value":4 | "entries_count":4 | "entries_sum":81
      """

  Scenario: Deleting guest state preserves MODE NO ACK inputs and work parked on REQUIRED WAIT
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And node "node-1" has "rust" WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_entries;
      UPLOAD RESOURCE wasm_entries VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA tagged_metric ( value I32, tenant STRING, secret_tag STRING SENSITIVE );
      CREATE SCHEMA profile_event ( tenant STRING, tier STRING );
      CREATE SCHEMA filtered_metric ( value I32, entries_count U64, entries_sum I64 );
      CREATE WIRE JSON SCHEMA tagged_wire MODE STRICT ( value integer, tenant string, secret_tag string );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier string );
      CREATE WIRE JSON CODEC tagged_codec FROM WIRE SCHEMA tagged_wire TO SCHEMA tagged_metric;
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile_event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_metrics SCHEMA tagged_metric PARAMETRIZED BY by_tenant;
      CREATE RELAY profiles SCHEMA profile_event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY filtered_metrics SCHEMA filtered_metric PARAMETRIZED BY by_tenant;
      CREATE VHOST edge wasm-wait-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING tagged_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor
        FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec
        TO profiles
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR guest_entries FROM raw_metrics
        USING RESOURCE wasm_entries VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED WAIT
        TO filtered_metrics
        SET value = value, entries_count = entries_count, entries_sum = entries_sum;
      START;
      CREATE SUBSCRIPTION filtered_sub TO filtered_metrics;
      """
    # Seed branch eta with its profile and two entries so eta has saved state.
    When http payload is posted to host "wasm-wait-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"eta","tier":"gold"}
      """
    And http payload is posted to host "wasm-wait-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","value":10,"secret_tag":"s"}
      """
    And http payload is posted to host "wasm-wait-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","value":20,"secret_tag":"s"}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"eta"} | "value":20 | "entries_count":2 | "entries_sum":30
      """
    # Park two MODE NO ACK messages for tenant parked on REQUIRED WAIT, then delete all entries.
    When http payload is posted to host "wasm-wait-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"parked","value":12,"secret_tag":"s"}
      """
    And http payload is posted to host "wasm-wait-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"parked","value":14,"secret_tag":"s"}
      """
    And these Plexus commands are executed on the leader node
      """
      DELETE WASM PROCESSOR guest_entries STATE entries;
      """
    Then the last command output contains
      """
      deleted 2 rows of table 'entries' of wasm_processor 'guest_entries'
      """
    # Now deliver the profile for parked: both parked MODE NO ACK messages must finish without loss.
    When http payload is posted to host "wasm-wait-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"parked","tier":"silver"}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"parked"} | "value":14 | "entries_count":2 | "entries_sum":26
      """
