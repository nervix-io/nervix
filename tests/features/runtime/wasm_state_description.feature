Feature: Guest-declared WASM state tables
  A WASM guest declares its state as typed tables through nervix_state_tables and scans them on a
  scratch instance restored from the branch's newest save in memory through nervix_scan_state_table.
  Operators read them with SHOW WASM PROCESSOR <name> STATE <table> [WHERE ...] [LIMIT n [AFTER ...]]
  [FORMAT TEXT | FORMAT JSON], with declared sensitive columns redacted in replies while WHERE may
  still test them, and per-branch guest scan failures reported on the reply without stopping the
  node or affecting other branches or the live guest.

  @wasm_state_inspection
  Scenario Outline: Rust and Go guests declare and scan tables by branch and state conditions across one and three nodes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "<guest>" WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_guest;
      UPLOAD RESOURCE wasm_guest VERSION '{{wasm_processor}}';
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
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR guest_counter FROM raw_metrics
        USING RESOURCE wasm_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET tenant = branch.tenant, value = value;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":1}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":2}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":4}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":6}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":8}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":10}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      "value":8
      "value":10
      """
    And within "30s" branch "{ tenant = 'alpha' }" of WASM PROCESSOR "guest_counter" has at least revision 4 on disk and on <replica_count> replicas
    And within "30s" branch "{ tenant = 'beta' }" of WASM PROCESSOR "guest_counter" has at least revision 2 on disk and on <replica_count> replicas
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR guest_counter STATE progress WHERE branch.tenant = 'alpha';
      """
    Then the last command output contains
      """
      table: progress
      rows: 1
      """
    And the last command output contains
      """
      "branch.tenant":"alpha","state.processed_rows":4
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR guest_counter STATE progress WHERE state.processed_rows = 2;
      """
    Then the last command output contains
      """
      table: progress
      rows: 1
      """
    And the last command output contains
      """
      "branch.tenant":"beta","state.processed_rows":2
      """
    When the CLI executes "SHOW WASM PROCESSOR guest_counter STATE progress FORMAT JSON;" on node "node-1"
    Then the CLI reports a WASM state table "progress" with 2 rows as JSON
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE WASM PROCESSOR guest_counter;
      """
    Then the last DESCRIBE owner is saved as placeholder "read_owner"
    When data-path execution is saturated on every node
    And these Plexus commands begin executing in the background
      """
      SHOW WASM PROCESSOR guest_counter STATE progress;
      """
    Then within "3s" a data-path job waits for a place on node "{{read_owner}}"
    And the background Plexus execution is still running after "6s"
    When data-path execution is released on every node
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      rows: 2
      """

    Examples:
      | guest | cluster_size | replica_count |
      | rust  | 1            | 0             |
      | rust  | 3            | 1             |
      | go    | 1            | 0             |
      | go    | 3            | 1             |

  @wasm_state_inspection
  Scenario Outline: Sensitive guest columns are redacted in replies while WHERE selects exact rows, and completion lists bound tables
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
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
      CREATE SCHEMA filtered_metric ( value I32 );
      CREATE WIRE JSON SCHEMA tagged_wire MODE STRICT ( value integer, tenant string, secret_tag string );
      CREATE WIRE JSON CODEC tagged_codec FROM WIRE SCHEMA tagged_wire TO SCHEMA tagged_metric;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_metrics SCHEMA tagged_metric PARAMETRIZED BY by_tenant;
      CREATE RELAY filtered_metrics SCHEMA filtered_metric PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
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
        SET value = value;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When the active session collects completion pages for "SHOW WASM PROCESSOR guest_entries STATE " at byte 40 with page size 10
    Then the collected completion candidates are
      """
      entries
      header
      progress
      waits
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":10,"secret_tag":"top-secret-a"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":20,"secret_tag":"top-secret-b"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":30,"secret_tag":"other-secret"}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      "value":30
      """
    And within "30s" branch "{ tenant = 'alpha' }" of WASM PROCESSOR "guest_entries" has at least revision 2 on disk and on <replica_count> replicas
    And within "30s" branch "{ tenant = 'beta' }" of WASM PROCESSOR "guest_entries" has at least revision 1 on disk and on <replica_count> replicas
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR guest_entries STATE entries WHERE state.secret_tag = 'top-secret-a';
      """
    Then the last command output contains
      """
      table: entries
      rows: 1
      """
    And the last command output contains
      """
      "branch.tenant":"alpha","state.entry_id":1,"state.value":10,"state.secret_tag":"<masked_marker>"
      """
    And the last command output does not contain
      """
      top-secret-a
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR guest_entries STATE entries WHERE state.secret_tag = 'top-secret-a' FORMAT JSON;
      """
    Then the last WASM state table has 1 rows
    And the last command output does not contain
      """
      top-secret-a
      """
    And the last command output contains
      """
      "type": "redacted"
      """

    Examples:
      | cluster_size | replica_count | masked_marker |
      | 1            | 0             | <masked>      |
      | 3            | 1             | <masked>      |

  @wasm_state_inspection
  Scenario Outline: A guest without declared tables offers only header and refuses unknown tables with offered names
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "no state tables" failing WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_header_only;
      UPLOAD RESOURCE wasm_header_only VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA limited_input_event ( tenant STRING, message STRING );
      CREATE SCHEMA limited_output_event ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA limited_input_wire MODE STRICT ( tenant string, message string );
      CREATE WIRE JSON CODEC limited_input_codec FROM WIRE SCHEMA limited_input_wire TO SCHEMA limited_input_event;
      CREATE SCHEMA limited_branch_key ( tenant STRING );
      CREATE PARAMETRIZER by_limited_tenant SCHEMA limited_branch_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY limited_input_events SCHEMA limited_input_event PARAMETRIZED BY by_limited_tenant;
      CREATE RELAY limited_events SCHEMA limited_output_event PARAMETRIZED BY by_limited_tenant;
      CREATE VHOST edge wasm-header-only-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR limited_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING limited_input_codec
        TO limited_input_events
        INHERIT ALL
        PARAMETRIZED BY by_limited_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR header_only_guest FROM limited_input_events
        USING RESOURCE wasm_header_only VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 1MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_limited_tenant
        TO limited_events
        SET tenant = branch.tenant,
            note = coalesce(note, "ok");
      START;
      """
    When the active session collects completion pages for "SHOW WASM PROCESSOR header_only_guest STATE " at byte 44 with page size 10
    Then the collected completion candidates are
      """
      header
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" submits this Plexus command request
      """
      SHOW WASM PROCESSOR header_only_guest STATE progress FORMAT JSON;
      """
    Then the typed WASM state table read refuses with "unknown_table" containing "header"
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR header_only_guest STATE header FORMAT JSON;
      """
    Then the last WASM state table contains these facts
      """
      /outcome = "table"
      /table = "header"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  @wasm_state_inspection
  Scenario Outline: A module missing required state-table exports or declaring an invalid table is refused before commit
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And node "node-1" has "<defect>" failing WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_bad_guest;
      UPLOAD RESOURCE wasm_bad_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA limited_input_event ( tenant STRING, message STRING );
      CREATE SCHEMA limited_output_event ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE SCHEMA limited_branch_key ( tenant STRING );
      CREATE PARAMETRIZER by_limited_tenant SCHEMA limited_branch_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY limited_input_events SCHEMA limited_input_event PARAMETRIZED BY by_limited_tenant;
      CREATE RELAY limited_events SCHEMA limited_output_event PARAMETRIZED BY by_limited_tenant;
      """
    When these Plexus commands are attempted on node "node-1"
      """
      CREATE WASM PROCESSOR bad_guest FROM limited_input_events
        USING RESOURCE wasm_bad_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 1MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_limited_tenant
        TO limited_events
        SET tenant = branch.tenant,
            note = coalesce(note, "ok");
      """
    Then the last command error contains
      """
      <expected_error>
      """

    Examples:
      | defect                           | expected_error           |
      | missing state tables export      | nervix_state_tables      |
      | missing state scan export        | nervix_scan_state_table  |
      | missing state delete export      | nervix_delete_state_rows |
      | missing state update export      | nervix_update_state_rows |
      | invalid state tables declaration | header                   |

  @wasm_state_inspection
  Scenario Outline: A branch that traps during scan reports its failure while healthy branches are read and live processing continues
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "rust" WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_trap_guest;
      UPLOAD RESOURCE wasm_trap_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA tagged_metric ( value I32, tenant STRING, secret_tag STRING SENSITIVE );
      CREATE SCHEMA filtered_metric ( value I32 );
      CREATE WIRE JSON SCHEMA tagged_wire MODE STRICT ( value integer, tenant string, secret_tag string );
      CREATE WIRE JSON CODEC tagged_codec FROM WIRE SCHEMA tagged_wire TO SCHEMA tagged_metric;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_metrics SCHEMA tagged_metric PARAMETRIZED BY by_tenant;
      CREATE RELAY filtered_metrics SCHEMA filtered_metric PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING tagged_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR trap_guest FROM raw_metrics
        USING RESOURCE wasm_trap_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":12,"secret_tag":"ok"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":-700,"secret_tag":"trap"}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "trap_guest" have at least revision 1 on disk and on <replica_count> replicas
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR trap_guest STATE entries FORMAT JSON;
      """
    Then the last WASM state table has 1 rows
    And the last WASM state table has 1 branch failures
    And the last WASM state table branch failure 0 has reason "trap" and non-empty detail
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR trap_guest STATE entries;
      """
    Then the last command output contains
      """
      "branch.tenant":"alpha","state.entry_id":1,"state.value":12,"state.secret_tag":"<masked_marker>"
      """
    And the last command output contains
      """
      branch failure: branch=
      """
    And the last command output contains
      """
      reason=trap
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":14,"secret_tag":"still-live"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":16,"secret_tag":"still-live"}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      "value":14
      "value":16
      """
    And within "30s" the 2 branches of WASM PROCESSOR "trap_guest" have at least revision 2 on disk and on <replica_count> replicas

    Examples:
      | cluster_size | replica_count | masked_marker |
      | 1            | 0             | <masked>      |
      | 3            | 1             | <masked>      |

  @wasm_state_inspection
  Scenario Outline: A large guest table is paged to the end through sealed tokens while the guest keeps processing live traffic
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "rust" WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_paged;
      UPLOAD RESOURCE wasm_paged VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA tagged_metric ( value I32, tenant STRING, secret_tag STRING SENSITIVE );
      CREATE SCHEMA filtered_metric ( value I32 );
      CREATE WIRE JSON SCHEMA tagged_wire MODE STRICT ( value integer, tenant string, secret_tag string );
      CREATE WIRE JSON CODEC tagged_codec FROM WIRE SCHEMA tagged_wire TO SCHEMA tagged_metric;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_metrics SCHEMA tagged_metric PARAMETRIZED BY by_tenant;
      CREATE RELAY filtered_metrics SCHEMA filtered_metric PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING tagged_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR paged_guest FROM raw_metrics
        USING RESOURCE wasm_paged VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When 30 tagged metrics are posted to host "http-{{test_id}}.example.com" path "/metrics" for tenant "alpha"
    And 30 tagged metrics are posted to host "http-{{test_id}}.example.com" path "/metrics" for tenant "beta"
    Then within "30s" the 2 branches of WASM PROCESSOR "paged_guest" have at least revision 30 on disk and on <replica_count> replicas
    And reading WASM PROCESSOR "paged_guest" STATE "entries" with LIMIT 7 while posting 10 live events to host "http-{{test_id}}.example.com" path "/metrics" for tenant "alpha" finishes with at least 60 distinct entries

    Examples:
      | cluster_size | replica_count | masked_marker |
      | 1            | 0             | <masked>      |
      | 3            | 1             | <masked>      |
