Feature: WASM processor runtime behavior
  Scenario Outline: WASM enrichment references unchanged input columns inside branches
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_reference_enricher;
      UPLOAD RESOURCE wasm_reference_enricher VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (
        value I32,
        tenant STRING,
        message STRING,
        occurred_at DATETIME
      );
      CREATE SCHEMA enriched_event (
        value I32,
        tenant STRING,
        message STRING,
        occurred_at DATETIME,
        bucket STRING
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (
        value integer,
        tenant string,
        message string,
        occurred_at string
      );
      CREATE WIRE JSON CODEC event_codec
        FROM WIRE SCHEMA event_wire
        TO SCHEMA event
        ENCODE occurred_at AS RFC3339;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m;
      CREATE RELAY raw_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY enriched_events SCHEMA enriched_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge wasm-reference-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO raw_events
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR enrich_even_rows FROM raw_events
        USING RESOURCE wasm_reference_enricher VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO enriched_events
        SET value = value, tenant = tenant, message = message, occurred_at = occurred_at, bucket = bucket
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION enriched_events_subscription TO enriched_events;
      START;
      """
    When http payload is posted to host "wasm-reference-{{test_id}}.example.com" path "/events"
      """
      {"value":11,"tenant":"alpha","message":"alpha-first","occurred_at":"2026-07-13T01:02:03Z"}
      """
    And http payload is posted to host "wasm-reference-{{test_id}}.example.com" path "/events"
      """
      {"value":21,"tenant":"beta","message":"beta-first","occurred_at":"2026-07-13T02:03:04Z"}
      """
    And http payload is posted to host "wasm-reference-{{test_id}}.example.com" path "/events"
      """
      {"value":12,"tenant":"alpha","message":"alpha-second","occurred_at":"2026-07-13T03:04:05Z"}
      """
    And http payload is posted to host "wasm-reference-{{test_id}}.example.com" path "/events"
      """
      {"value":22,"tenant":"beta","message":"beta-second","occurred_at":"2026-07-13T04:05:06Z"}
      """
    Then within "60s" the relay subscription receives payloads
      """
      "bucket":"EVEN","message":"alpha-second","occurred_at":"2026-07-13T03:04:05+00:00","tenant":"alpha","value":12
      "bucket":"EVEN","message":"beta-second","occurred_at":"2026-07-13T04:05:06+00:00","tenant":"beta","value":22
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM uninitialized optional columns materialize as NULL at the node boundary
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_uninitialized_guest;
      UPLOAD RESOURCE wasm_uninitialized_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA wasm_input_event (
        value I32
      );
      CREATE SCHEMA wasm_output_event (
        value I32,
        note STRING OPTIONAL,
        untouched STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA wasm_input_wire MODE STRICT (
        value integer
      );
      CREATE WIRE JSON CODEC wasm_input_codec
        FROM WIRE SCHEMA wasm_input_wire
        TO SCHEMA wasm_input_event;
      CREATE RELAY wasm_input_events SCHEMA wasm_input_event UNPARAMETRIZED;
      CREATE RELAY wasm_output_events SCHEMA wasm_output_event UNPARAMETRIZED;
      CREATE VHOST edge wasm-uninitialized-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR wasm_input_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING wasm_input_codec
        TO wasm_input_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR emit_uninitialized_optional FROM wasm_input_events
        USING RESOURCE wasm_uninitialized_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO wasm_output_events
        SET value = value,
            note = note,
            untouched = untouched,
            note = coalesce(note, "fallback")
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION wasm_output_events_subscription TO wasm_output_events;
      START;
      """
    When http payload is posted to host "wasm-uninitialized-{{test_id}}.example.com" path "/events"
      """
      {"value":1}
      """
    And http payload is posted to host "wasm-uninitialized-{{test_id}}.example.com" path "/events"
      """
      {"value":2}
      """
    Then within "60s" the relay subscription receives payloads
      """
      "note":"fallback","value":2
      """
    And the last relay subscription payload does not contain "untouched\""

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM uninitialized required columns raise a runtime error at the node boundary
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has a WASM fixture returning an uninitialized column to relay "required_output" in resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_uninitialized_required_guest;
      UPLOAD RESOURCE wasm_uninitialized_required_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA required_event (
        value I32
      );
      CREATE WIRE JSON SCHEMA required_event_wire MODE STRICT (
        value integer
      );
      CREATE WIRE JSON CODEC required_event_codec
        FROM WIRE SCHEMA required_event_wire
        TO SCHEMA required_event;
      CREATE RELAY required_input SCHEMA required_event UNPARAMETRIZED;
      CREATE RELAY required_output SCHEMA required_event UNPARAMETRIZED;
      CREATE VHOST edge wasm-required-uninitialized-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR required_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING required_event_codec
        TO required_input
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR emit_uninitialized_required FROM required_input
        USING RESOURCE wasm_uninitialized_required_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO required_output
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION required_output_subscription TO required_output;
      START;
      """
    When http payload is posted to host "wasm-required-uninitialized-{{test_id}}.example.com" path "/events"
      """
      {"value":1}
      """
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      wasm_processor 'emit_uninitialized_required' general error in domain '{{domain}}': wasm processor 'emit_uninitialized_required' output emission failed (unparametrized, resource 'wasm_uninitialized_required_guest' version 1 file 'processors/filter_even.wasm', export 'nervix_read_emit'): failed to build WASM output batch for relay 'required_output': Invalid argument error: Column 'value' is declared as non-nullable but contains null values
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM processor filters records inside each branch
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_filter;
      UPLOAD RESOURCE wasm_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """


      CREATE SCHEMA metric (
        value I32
      );

      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        value integer
      );

      CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;

      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/metrics';

      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;

      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "value":2
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE WASM PROCESSOR filter_even_rows;
      """
    Then the last command output contains
      """
      wasm processor: filter_even_rows
      """
    And the last command output contains
      """
      ABI serialization: FlatBuffers
      """
    And the last command output contains
      """
      max fuel: 1000000000
      """
    And the last command output contains
      """
      max memory: 67108864 bytes
      """
    And the last command output contains
      """
      max table elements: 4096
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

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM processor grows its guest input buffer for a larger batch
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_growing_buffer;
      UPLOAD RESOURCE wasm_growing_buffer VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA buffered_metric (
        value I32,
        message STRING
      );
      CREATE WIRE JSON SCHEMA buffered_metric_wire MODE STRICT (
        value integer,
        message string
      );
      CREATE WIRE JSON CODEC buffered_metric_codec
        FROM WIRE SCHEMA buffered_metric_wire
        TO SCHEMA buffered_metric;
      CREATE RELAY raw_buffered_metrics SCHEMA buffered_metric UNPARAMETRIZED;
      CREATE RELAY filtered_buffered_metrics SCHEMA buffered_metric UNPARAMETRIZED;
      CREATE VHOST edge wasm-buffer-growth-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR buffered_metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING buffered_metric_codec
        TO raw_buffered_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR filter_buffered_metrics FROM raw_buffered_metrics
        USING RESOURCE wasm_growing_buffer VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO filtered_buffered_metrics
        SET value = value, message = message
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION filtered_buffered_metrics_subscription TO filtered_buffered_metrics;
      START;
      """
    When http payload with value 1 and a 16 byte message is posted to host "wasm-buffer-growth-{{test_id}}.example.com" path "/metrics"
    And http payload with value 2 and a 65536 byte message is posted to host "wasm-buffer-growth-{{test_id}}.example.com" path "/metrics"
    And http payload with value 3 and a 16 byte message is posted to host "wasm-buffer-growth-{{test_id}}.example.com" path "/metrics"
    Then within "60s" the relay subscription receives a payload
      """
      "value":2
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM processor limits isolate an exhausted guest branch
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "<limit>" failing WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_limited_guest;
      UPLOAD RESOURCE wasm_limited_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA limited_input_event (
        tenant STRING,
        message STRING
      );
      CREATE SCHEMA limited_output_event (
        tenant STRING OPTIONAL,
        note STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA limited_input_wire MODE STRICT (
        tenant string,
        message string
      );
      CREATE WIRE JSON CODEC limited_input_codec
        FROM WIRE SCHEMA limited_input_wire
        TO SCHEMA limited_input_event;
      CREATE SCHEMA limited_branch_key ( tenant STRING );
      CREATE PARAMETRIZER by_limited_tenant SCHEMA limited_branch_key TTL 5m;
      CREATE RELAY limited_input_events SCHEMA limited_input_event PARAMETRIZED BY by_limited_tenant;
      CREATE RELAY limited_events SCHEMA limited_output_event PARAMETRIZED BY by_limited_tenant;
      CREATE VHOST edge wasm-limits-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR limited_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING limited_input_codec
        TO limited_input_events
        INHERIT ALL
        PARAMETRIZED BY by_limited_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR limited_guest FROM limited_input_events
        USING RESOURCE wasm_limited_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL <max_fuel>
        MAX MEMORY <max_memory>
        MAX TABLE ELEMENTS <max_table_elements>
        PARAMETRIZED BY by_limited_tenant
        TO limited_events
        SET tenant = branch.tenant,
            note = coalesce(note, "ok")
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION limited_events_subscription TO limited_events;
      START;
      """
    When http payload is posted to host "wasm-limits-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","message":"small-before"}
      """
    And http payload for tenant "alpha" with a 4096 byte message is posted to host "wasm-limits-{{test_id}}.example.com" path "/events"
    And http payload is posted to host "wasm-limits-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","message":"small-after"}
      """
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      wasm processor 'limited_guest' batch processing failed (branch 40238306d5ebf339fe640ae723e4705c5bb1743e39d0ec207ed8de19fead54b1, resource 'wasm_limited_guest' version 1 file 'processors/filter_even.wasm', export 'nervix_process_batch'): wasm guest batch processing failed: <expected_error>
      """
    When http payload is posted to host "wasm-limits-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","message":"small-after-limit"}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"beta" | "note":"ok"
      "tenant":"beta" | "note":"ok"
      "tenant":"alpha" | "note":"ok"
      """

    Examples:
      | cluster_size | replica_count | limit  | max_fuel | max_memory | max_table_elements | expected_error                             |
      | 1            | 0             | fuel   | 100000   | 1MiB       | 0                  | wasm guest exhausted MAX FUEL 100000       |
      | 3            | 0             | fuel   | 100000   | 1MiB       | 0                  | wasm guest exhausted MAX FUEL 100000       |
      | 1            | 0             | memory | 1000000  | 64KiB      | 0                  | wasm guest exceeded MAX MEMORY 65536 bytes |
      | 3            | 0             | memory | 1000000  | 64KiB      | 0                  | wasm guest exceeded MAX MEMORY 65536 bytes |
      | 1            | 0             | table  | 1000000  | 1MiB       | 1                  | wasm guest exceeded MAX TABLE ELEMENTS 1   |
      | 3            | 0             | table  | 1000000  | 1MiB       | 1                  | wasm guest exceeded MAX TABLE ELEMENTS 1   |

  Scenario Outline: WASM processor reports a rejected saved state without discarding it
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "state restore" failing WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_restoring_guest;
      UPLOAD RESOURCE wasm_restoring_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA limited_input_event ( tenant STRING, message STRING );
      CREATE SCHEMA limited_output_event ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA limited_input_wire MODE STRICT ( tenant string, message string );
      CREATE WIRE JSON CODEC limited_input_codec FROM WIRE SCHEMA limited_input_wire TO SCHEMA limited_input_event;
      CREATE SCHEMA limited_branch_key ( tenant STRING );
      CREATE PARAMETRIZER by_limited_tenant SCHEMA limited_branch_key TTL 5m;
      CREATE RELAY limited_input_events SCHEMA limited_input_event PARAMETRIZED BY by_limited_tenant;
      CREATE RELAY limited_events SCHEMA limited_output_event PARAMETRIZED BY by_limited_tenant;
      CREATE VHOST edge wasm-restore-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR limited_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING limited_input_codec
        TO limited_input_events
        INHERIT ALL
        PARAMETRIZED BY by_limited_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR restoring_guest FROM limited_input_events
        USING RESOURCE wasm_restoring_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 100000
        MAX MEMORY 1MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_limited_tenant
        TO limited_events
        SET tenant = branch.tenant,
            note = coalesce(note, "ok")
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION limited_events_subscription TO limited_events;
      START;
      """
    When http payload is posted to host "wasm-restore-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","message":"small-before"}
      """
    And http payload for tenant "alpha" with a 4096 byte message is posted to host "wasm-restore-{{test_id}}.example.com" path "/events"
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"beta" | "note":"ok"
      "tenant":"alpha" | "note":"ok"
      """
    When http payload for tenant "alpha" with a 16384 byte message is posted to host "wasm-restore-{{test_id}}.example.com" path "/events"
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      wasm processor 'restoring_guest' batch processing failed (branch 40238306d5ebf339fe640ae723e4705c5bb1743e39d0ec207ed8de19fead54b1, resource 'wasm_restoring_guest' version 1 file 'processors/filter_even.wasm', export 'nervix_process_batch'): wasm guest batch processing failed: wasm guest exhausted MAX FUEL 100000
      """
    When http payload is posted to host "wasm-restore-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","message":"small-after-limit"}
      """
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      wasm processor 'restoring_guest' application state restoration failed (branch 40238306d5ebf339fe640ae723e4705c5bb1743e39d0ec207ed8de19fead54b1, resource 'wasm_restoring_guest' version 1 file 'processors/filter_even.wasm', export 'nervix_load_state', saved state revision 1): wasm guest rejected the application state in its saved snapshot: guest refuses its saved counters
      """
    When http payload is posted to host "wasm-restore-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","message":"small-between"}
      """
    And http payload is posted to host "wasm-restore-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","message":"small-again"}
      """
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      wasm processor 'restoring_guest' application state restoration failed (branch 40238306d5ebf339fe640ae723e4705c5bb1743e39d0ec207ed8de19fead54b1, resource 'wasm_restoring_guest' version 1 file 'processors/filter_even.wasm', export 'nervix_load_state', saved state revision 1): wasm guest rejected the application state in its saved snapshot: guest refuses its saved counters
      """
    And within "60s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"beta" | "note":"ok"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM processor reports a failed fresh initialization for one branch
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "initialization" failing WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_refusing_guest;
      UPLOAD RESOURCE wasm_refusing_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA limited_input_event ( tenant STRING, message STRING );
      CREATE SCHEMA limited_output_event ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA limited_input_wire MODE STRICT ( tenant string, message string );
      CREATE WIRE JSON CODEC limited_input_codec FROM WIRE SCHEMA limited_input_wire TO SCHEMA limited_input_event;
      CREATE SCHEMA limited_branch_key ( tenant STRING );
      CREATE PARAMETRIZER by_limited_tenant SCHEMA limited_branch_key TTL 5m;
      CREATE RELAY limited_input_events SCHEMA limited_input_event PARAMETRIZED BY by_limited_tenant;
      CREATE RELAY limited_events SCHEMA limited_output_event PARAMETRIZED BY by_limited_tenant;
      CREATE VHOST edge wasm-init-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR limited_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING limited_input_codec
        TO limited_input_events
        INHERIT ALL
        PARAMETRIZED BY by_limited_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR refusing_guest FROM limited_input_events
        USING RESOURCE wasm_refusing_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 1MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_limited_tenant
        TO limited_events
        SET tenant = branch.tenant,
            note = coalesce(note, "ok")
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION limited_events_subscription TO limited_events;
      START;
      """
    When http payload is posted to host "wasm-init-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","message":"small-before"}
      """
    And http payload is posted to host "wasm-init-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"init-refused","message":"refused"}
      """
    And http payload is posted to host "wasm-init-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","message":"small-after"}
      """
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      wasm processor 'refusing_guest' initialization failed (branch f505a5499591d0f12928e183f6c96c162e679705bc73095e70535685437a1630, resource 'wasm_refusing_guest' version 1 file 'processors/filter_even.wasm', export 'nervix_init'): wasm guest initialization failed: wasm guest reported global error: guest refuses its branch configuration
      """
    And the last server error does not contain
      """
      saved state revision
      """
    And within "60s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"beta" | "note":"ok"
      "tenant":"beta" | "note":"ok"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM processor names a branch with a sensitive key by its fingerprint
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "initialization" failing WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_refusing_guest;
      UPLOAD RESOURCE wasm_refusing_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA secret_input_event ( tenant STRING SENSITIVE, message STRING );
      CREATE SCHEMA secret_output_event ( note STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA secret_input_wire MODE STRICT ( tenant string, message string );
      CREATE WIRE JSON CODEC secret_input_codec FROM WIRE SCHEMA secret_input_wire TO SCHEMA secret_input_event;
      CREATE SCHEMA secret_branch_key ( tenant STRING SENSITIVE );
      CREATE PARAMETRIZER by_secret_tenant SCHEMA secret_branch_key TTL 5m;
      CREATE RELAY secret_input_events SCHEMA secret_input_event PARAMETRIZED BY by_secret_tenant;
      CREATE RELAY secret_events SCHEMA secret_output_event PARAMETRIZED BY by_secret_tenant;
      CREATE VHOST edge wasm-secret-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR secret_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING secret_input_codec
        TO secret_input_events
        INHERIT ALL
        PARAMETRIZED BY by_secret_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR refusing_guest FROM secret_input_events
        USING RESOURCE wasm_refusing_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 1MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_secret_tenant
        TO secret_events
        SET note = coalesce(note, "ok")
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      START;
      """
    When http payload is posted to host "wasm-secret-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"init-refused","message":"refused"}
      """
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      wasm processor 'refusing_guest' initialization failed (branch f505a5499591d0f12928e183f6c96c162e679705bc73095e70535685437a1630, resource 'wasm_refusing_guest' version 1 file 'processors/filter_even.wasm', export 'nervix_init'): wasm guest initialization failed: wasm guest reported global error: guest refuses its branch configuration
      """
    And the last server error does not contain
      """
      init-refused
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM processor reports failed guest callbacks and state snapshots for one branch
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "<failure>" failing WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_failing_guest;
      UPLOAD RESOURCE wasm_failing_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA limited_input_event ( tenant STRING, message STRING );
      CREATE SCHEMA limited_output_event ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA limited_input_wire MODE STRICT ( tenant string, message string );
      CREATE WIRE JSON CODEC limited_input_codec FROM WIRE SCHEMA limited_input_wire TO SCHEMA limited_input_event;
      CREATE SCHEMA limited_branch_key ( tenant STRING );
      CREATE PARAMETRIZER by_limited_tenant SCHEMA limited_branch_key TTL 5m;
      CREATE RELAY limited_input_events SCHEMA limited_input_event PARAMETRIZED BY by_limited_tenant;
      CREATE RELAY limited_events SCHEMA limited_output_event PARAMETRIZED BY by_limited_tenant;
      CREATE VHOST edge wasm-callback-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR limited_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING limited_input_codec
        TO limited_input_events
        INHERIT ALL
        PARAMETRIZED BY by_limited_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR failing_guest FROM limited_input_events
        USING RESOURCE wasm_failing_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 1MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_limited_tenant
        TO limited_events
        SET tenant = branch.tenant,
            note = coalesce(note, "ok")
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION limited_events_subscription TO limited_events;
      START;
      """
    When http payload is posted to host "wasm-callback-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","message":"small-before"}
      """
    And http payload for tenant "alpha" with a 4096 byte message is posted to host "wasm-callback-{{test_id}}.example.com" path "/events"
    And http payload is posted to host "wasm-callback-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","message":"small-after"}
      """
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      wasm processor 'failing_guest' <stage> failed (branch 40238306d5ebf339fe640ae723e4705c5bb1743e39d0ec207ed8de19fead54b1, resource 'wasm_failing_guest' version 1 file 'processors/filter_even.wasm', export '<export>'): wasm guest <stage> failed: wasm guest reported global error: <reason>
      """
    When http payload is posted to host "wasm-callback-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","message":"small-after-failure"}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"beta" | "note":"ok"
      "tenant":"alpha" | "note":"ok"
      "tenant":"beta" | "note":"ok"
      "tenant":"alpha" | "note":"ok"
      """

    Examples:
      | cluster_size | replica_count | failure        | stage            | export            | reason                           |
      | 1            | 0             | timeout        | timeout callback | nervix_on_timeout | guest refuses its timeout        |
      | 3            | 0             | timeout        | timeout callback | nervix_on_timeout | guest refuses its timeout        |
      | 1            | 0             | state snapshot | state snapshot   | nervix_dump_state | guest cannot serialize its state |
      | 3            | 0             | state snapshot | state snapshot   | nervix_dump_state | guest cannot serialize its state |

  Scenario Outline: WASM processor shares one generated column across parametrized output routes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_route_filter;
      UPLOAD RESOURCE wasm_route_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric_input (
        value I32,
        tenant STRING
      );

      CREATE SCHEMA metric (
        value I32,
        tenant STRING,
        bucket STRING
      );

      CREATE SCHEMA audited_metric (
        value I32,
        tenant STRING,
        classification STRING
      );

      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        value integer,
        tenant string
      );

      CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric_input;

      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m;

      CREATE RELAY raw_metrics SCHEMA metric_input PARAMETRIZED BY by_tenant;
      CREATE RELAY enriched_metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY audited_metrics SCHEMA audited_metric PARAMETRIZED BY by_tenant;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/metrics';

      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_route_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO enriched_metrics
        SET value = value, tenant = tenant, bucket = bucket
        ON MESSAGE ERROR LOG
        TO audited_metrics
        SET value = value, tenant = tenant, classification = classification
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;

      CREATE SUBSCRIPTION enriched_metrics_subscription TO enriched_metrics;
      CREATE SUBSCRIPTION audited_metrics_subscription TO audited_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1,"tenant":"alpha"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1,"tenant":"beta"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2,"tenant":"alpha"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2,"tenant":"beta"}
      """
    Then within "60s" the relay subscription receives payloads
      """
      "bucket":"EVEN","tenant":"alpha","value":2
      "bucket":"EVEN","tenant":"beta","value":2
      "classification":"EVEN","tenant":"alpha","value":2
      "classification":"EVEN","tenant":"beta","value":2
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM processor applies FILTER WHERE before guest execution and TO WHERE after guest output
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_route_timing_filter;
      UPLOAD RESOURCE wasm_route_timing_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (
        value I32
      );

      CREATE SCHEMA routed_metric (
        value I32,
        bucket STRING
      );

      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        value integer
      );

      CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;

      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY selected_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY routed_metrics SCHEMA routed_metric UNPARAMETRIZED;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/metrics';

      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics FILTER WHERE input.value != 10 AS I32
        USING RESOURCE wasm_route_timing_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO selected_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        TO routed_metrics
        SET value = value,
            bucket = bucket,
            bucket = lower(bucket)
        WHERE value != 4 AS I32
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;

      CREATE SUBSCRIPTION routed_metrics_subscription TO routed_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":10}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "value":2
      """
    And the last relay subscription payload contains
      """
      "bucket":"even"
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":3}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":4}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":6}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":8}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "value":8
      """
    And the last relay subscription payload contains
      """
      "bucket":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  @execution_resource_plan @slots_2
  Scenario Outline: WASM processor restores guest state after cluster restart
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_filter_restart;
      UPLOAD RESOURCE wasm_filter_restart VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """


      CREATE SCHEMA metric (
        value I32,
        tenant STRING
      );

      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        value integer,
        tenant string
      );

      CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;

      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m;
      CREATE RELAY raw_metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY filtered_metrics SCHEMA metric PARAMETRIZED BY by_tenant;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/metrics';

      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_filter_restart VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, tenant = tenant
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;

      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1,"tenant":"acme"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":11,"tenant":"beta"}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      """
    Then within "60s" repeatedly posting http payload to host "http-{{test_id}}.example.com" path "/metrics" yields a relay subscription payload
      """
      {"value":2,"tenant":"probe"}
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":12,"tenant":"beta"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2,"tenant":"acme"}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "tenant":"acme" | "value":2
      key={"tenant":"beta"} | "tenant":"beta" | "value":12
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario: WASM guest state reset by owner loss is not resurrected when the former owner returns
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_counting_guest;
      UPLOAD RESOURCE wasm_counting_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA counted_input_event ( tenant STRING, sequence I32 );
      CREATE SCHEMA counted_output_event ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA counted_input_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC counted_input_codec FROM WIRE SCHEMA counted_input_wire TO SCHEMA counted_input_event;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m;
      CREATE RELAY counted_input_events SCHEMA counted_input_event PARAMETRIZED BY by_tenant;
      CREATE RELAY counted_events SCHEMA counted_output_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR counted_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING counted_input_codec
        TO counted_input_events
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR counting_guest FROM counted_input_events
        USING RESOURCE wasm_counting_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO counted_events
        SET tenant = branch.tenant,
            note = coalesce(note, "even")
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-1;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=wasm_processor name=counting_guest owner=node-2
      """
    And the last cluster status owner for scheduled "wasm_processor" "counting_guest" is saved as placeholder "former_owner"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION counted_events_subscription TO counted_events;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","sequence":1}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When node "node-2" is stopped
    Then node "node-1" eventually observes a stable leader
    And within "60s" node "node-1" eventually reports scheduled "wasm_processor" "counting_guest" owner different from placeholder "former_owner"
    And the last command output contains
      """
      - domain={{domain}} kind=wasm_processor name=counting_guest owner=node-1
      """
    And the last command output contains
      """
      transition_from=node-2 state_recovery=reset
      """
    And the last cluster status owner for scheduled "wasm_processor" "counting_guest" is saved as placeholder "reset_owner"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","sequence":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","sequence":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "tenant":"acme" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When node "node-2" is started
    And these Plexus commands are executed on node "node-2"
      """
      CREATE SUBSCRIPTION counted_events_subscription TO counted_events;
      """
    And node "node-1" is stopped
    Then node "node-2" eventually observes a stable leader
    And within "60s" node "node-2" eventually reports scheduled "wasm_processor" "counting_guest" owner different from placeholder "reset_owner"
    And the last command output contains
      """
      - domain={{domain}} kind=wasm_processor name=counting_guest owner=node-2
      """
    And the last command output contains
      """
      transition_from=node-1 state_recovery=reset
      """
    When http payload is posted to node "node-2" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","sequence":4}
      """
    And http payload is posted to node "node-2" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":4}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to node "node-2" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","sequence":5}
      """
    And http payload is posted to node "node-2" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":5}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "tenant":"acme" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """

  @slots_2
  Scenario Outline: WASM processor restarts each branch from its last saved guest state after a failed save and a guest error
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_checkpointed_filter;
      UPLOAD RESOURCE wasm_checkpointed_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I32, tenant STRING );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m;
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
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_checkpointed_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, tenant = tenant
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1,"tenant":"acme"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":11,"tenant":"beta"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2,"tenant":"acme"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":12,"tenant":"beta"}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "tenant":"acme" | "value":2
      key={"tenant":"beta"} | "tenant":"beta" | "value":12
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":-400,"tenant":"acme"}
      """
    Then within "60s" the active session observes a server error containing
      """
      wasm processor 'filter_even_rows' state snapshot failed (branch 0b81df3a911f3064575542ffb49387d11eb8958d1ba91bfeb77d99929d0c00c5, resource 'wasm_checkpointed_filter' version 1 file 'processors/filter_even.wasm', export 'nervix_dump_state'): wasm guest state snapshot failed: wasm guest reported global error: guest cannot serialize its state for value -400
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":-300,"tenant":"beta"}
      """
    Then within "60s" the active session observes a server error containing
      """
      wasm processor 'filter_even_rows' batch processing failed (branch a55dd7bc3c92ed26aff8b1647f0451bd90f8b8e5ea415e490fba33d1c5a19cb9, resource 'wasm_checkpointed_filter' version 1 file 'processors/filter_even.wasm', export 'nervix_process_batch'): wasm guest batch processing failed: wasm guest reported global error: guest error state for value -300
      """
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      """
    Then within "60s" repeatedly posting http payload to host "http-{{test_id}}.example.com" path "/metrics" yields a relay subscription payload
      """
      {"value":2,"tenant":"probe"}
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":4,"tenant":"acme"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":14,"tenant":"beta"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":6,"tenant":"acme"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":16,"tenant":"beta"}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "tenant":"acme" | "value":6
      key={"tenant":"beta"} | "tenant":"beta" | "value":16
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: WASM processor receives referenced input columns from a guest timeout
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_timeout_filter;
      UPLOAD RESOURCE wasm_timeout_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """

      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_timeout_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1}
      """
    Then within "60s" repeatedly posting http payload to host "http-{{test_id}}.example.com" path "/metrics" yields a relay subscription payload
      """
      {"value":2}
      """
    And the last relay subscription payload contains
      """
      "value":2
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Go WASM processor guest runs through the runtime
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "go" WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_go_filter;
      UPLOAD RESOURCE wasm_go_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """

      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_go_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "value":2
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |

  Scenario Outline: Rust and Go WASM processors run in sequence
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "rust" example WASM processor resource directory "rust_wasm_processor"
    And node "node-1" has "go" example WASM processor resource directory "go_wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE rust_wasm_filter;
      UPLOAD RESOURCE rust_wasm_filter VERSION '{{rust_wasm_processor}}';
      CREATE RESOURCE go_wasm_filter;
      UPLOAD RESOURCE go_wasm_filter VERSION '{{go_wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """

      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY rust_filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY go_filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR rust_filter_even_rows FROM raw_metrics
        USING RESOURCE rust_wasm_filter VERSION 1
        FILE 'nervix_wasm_processor_rust_guest.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO rust_filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE WASM PROCESSOR go_filter_even_rows FROM rust_filtered_metrics
        USING RESOURCE go_wasm_filter VERSION 1
        FILE 'nervix_wasm_processor_go_guest.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO go_filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION rust_filtered_metrics_subscription TO rust_filtered_metrics;
      CREATE SUBSCRIPTION go_filtered_metrics_subscription TO go_filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "value":2
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":3}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":4}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "value":4
      """
    And within "60s" the relay subscription receives a payload
      """
      "value":4
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  @slots_3
  Scenario Outline: Rust and Go WASM processors emit one final value for four one-row ingests
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "rust" example WASM processor resource directory "rust_wasm_processor"
    And node "node-1" has "go" example WASM processor resource directory "go_wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE rust_wasm_filter;
      UPLOAD RESOURCE rust_wasm_filter VERSION '{{rust_wasm_processor}}';
      CREATE RESOURCE go_wasm_filter;
      UPLOAD RESOURCE go_wasm_filter VERSION '{{go_wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """

      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY rust_filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY go_filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR rust_filter_even_rows FROM raw_metrics
        USING RESOURCE rust_wasm_filter VERSION 1
        FILE 'nervix_wasm_processor_rust_guest.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO rust_filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE WASM PROCESSOR go_filter_even_rows FROM rust_filtered_metrics
        USING RESOURCE go_wasm_filter VERSION 1
        FILE 'nervix_wasm_processor_go_guest.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO go_filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION go_filtered_metrics_subscription TO go_filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":3}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":4}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "value":4
      """
    And the relay subscription does not receive a payload within "1500ms"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Rust WASM processor references a time-flushed input batch
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "rust" example WASM processor resource directory "rust_wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE rust_wasm_filter;
      UPLOAD RESOURCE rust_wasm_filter VERSION '{{rust_wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """

      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY rust_filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 2s MAX BATCH SIZE 100kb
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR rust_filter_even_rows FROM raw_metrics
        USING RESOURCE rust_wasm_filter VERSION 1
        FILE 'nervix_wasm_processor_rust_guest.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO rust_filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION rust_filtered_metrics_subscription TO rust_filtered_metrics;
      START;
      """
    When 100 sequential metric http payloads are posted to host "http-{{test_id}}.example.com" path "/metrics"
    Then within "60s" the relay subscription receives a payload
      """
      "value":100
      """
    And the relay subscription does not receive a payload within "1500ms"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM processor routes guest-reported message errors
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_filter_message_error;
      UPLOAD RESOURCE wasm_filter_message_error VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I32 );
      CREATE SCHEMA error_record (
        error_reference STRING,
        error_code STRING,
        error_message STRING,
        operation STRING,
        source_value I32
      );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY error_stream SCHEMA error_record UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR filter_even_rows
        FROM raw_metrics
        USING RESOURCE wasm_filter_message_error VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO filtered_metrics
        SET value = value
        ON MESSAGE ERROR SEND TO error_stream
        SET error_reference = error.reference,
            error_code = error.class,
            error_message = error.message,
            operation = error.operation,
            source_value = input.value
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION error_stream_subscription TO error_stream;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":-100}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "error_message":"guest message error for value -100"
      """
    And the last relay subscription payload contains
      """
      "operation":"wasm","source_value":-100
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM processor handles guest global errors outside the ack sidecar
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_filter_global_error;
      UPLOAD RESOURCE wasm_filter_global_error VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_filter_global_error VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":-200}
      """
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      wasm processor 'filter_even_rows' batch processing failed (unparametrized, resource 'wasm_filter_global_error' version 1 file 'processors/filter_even.wasm', export 'nervix_process_batch'): wasm guest batch processing failed: wasm guest reported global error: guest global error for value -200
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM processor reports guest error state as a global error
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_filter_error_state;
      UPLOAD RESOURCE wasm_filter_error_state VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_filter_error_state VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":-300}
      """
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      wasm processor 'filter_even_rows' batch processing failed (unparametrized, resource 'wasm_filter_error_state' version 1 file 'processors/filter_even.wasm', export 'nervix_process_batch'): wasm guest batch processing failed: wasm guest reported global error: guest error state for value -300
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: WASM processor traps are handled as global errors
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has trapping WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_trapping_filter;
      UPLOAD RESOURCE wasm_trapping_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_trapping_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1}
      """
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      wasm processor 'filter_even_rows' batch processing failed (unparametrized, resource 'wasm_trapping_filter' version 1 file 'processors/filter_even.wasm', export 'nervix_process_batch'): wasm guest batch processing failed: wasm export 'nervix_process_batch' trapped: wasm trap: wasm `unreachable` instruction executed
      """
    And the last server error reports the class "internal" of the wasm_processor "filter_even_rows"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  @execution_resource_plan
  Scenario Outline: Invalid WASM processor module prevents runtime startup
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has invalid WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_invalid_filter;
      UPLOAD RESOURCE wasm_invalid_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands fail with "wasm processor 'filter_even_rows' module compilation failed (resource 'wasm_invalid_filter' version 1 file 'processors/filter_even.wasm'): failed to compile wasm module"
      """

      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_invalid_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: A WASM module that defines two <objects> prevents runtime startup
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has a WASM fixture defining two <objects> in resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_two_objects;
      UPLOAD RESOURCE wasm_two_objects VERSION '{{wasm_processor}}';
      """
    And these Plexus commands fail with "wasm processor 'filter_even_rows' module compilation failed (resource 'wasm_two_objects' version 1 file 'processors/filter_even.wasm'): <error>"
      """
      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge two-objects-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_two_objects VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      START;
      """

    Examples:
      | cluster_size | objects  | error                                                                |
      | 1            | memories | wasm module defines 2 linear memories, but a guest defines at most 1 |
      | 3            | memories | wasm module defines 2 linear memories, but a guest defines at most 1 |
      | 1            | tables   | wasm module defines 2 tables, but a guest defines at most 1          |
      | 3            | tables   | wasm module defines 2 tables, but a guest defines at most 1          |

  Scenario Outline: A WASM module whose memory <memory> prevents runtime startup and names the proposal it needs
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has a WASM fixture whose memory <memory> in resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_refused_proposal;
      UPLOAD RESOURCE wasm_refused_proposal VERSION '{{wasm_processor}}';
      """
    And these Plexus commands fail with "wasm processor 'filter_even_rows' module compilation failed (resource 'wasm_refused_proposal' version 1 file 'processors/filter_even.wasm'): wasm module uses the <proposal> proposal, which a guest may not use"
      """
      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge refused-proposal-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_refused_proposal VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      START;
      """

    Examples:
      | cluster_size | memory                    | proposal          |
      | 1            | is shared between threads | threads           |
      | 3            | is shared between threads | threads           |
      | 1            | has one-byte pages        | custom page sizes |
      | 3            | has one-byte pages        | custom page sizes |

  Scenario Outline: A WASM processor output whose generated column <defect> reports a runtime error
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has a WASM fixture generating a column that <defect> for relay "generated_metrics" in resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_overreaching_generator;
      UPLOAD RESOURCE wasm_overreaching_generator VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I64 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY generated_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR overreaching_generator FROM raw_metrics
        USING RESOURCE wasm_overreaching_generator VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO generated_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION generated_metrics_subscription TO generated_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1}
      """
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      WASM output group has invalid generated Arrow IPC: <reported>
      """

    Examples:
      | cluster_size | defect                                        | reported                                                                            |
      | 1            | reaches past its body                         | the IPC stream does not decode                                                      |
      | 3            | reaches past its body                         | the IPC stream does not decode                                                      |
      | 1            | is an integer of 7 bits                       | generated field 0 declares an integer of 7 bits, which no Nervix type is carried as |
      | 3            | is an integer of 7 bits                       | generated field 0 declares an integer of 7 bits, which no Nervix type is carried as |
      | 1            | counts a null its validity bitmap cannot hold | the IPC stream does not decode                                                      |
      | 3            | counts a null its validity bitmap cannot hold | the IPC stream does not decode                                                      |
      | 1            | declares a body longer than its stream        | the IPC stream does not decode                                                      |
      | 3            | declares a body longer than its stream        | the IPC stream does not decode                                                      |

  Scenario Outline: Malformed WASM processor output reports a runtime error
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has a WASM fixture emitting a <length> byte malformed envelope in resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_malformed_filter;
      UPLOAD RESOURCE wasm_malformed_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """

      CREATE SCHEMA metric ( value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_malformed_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO filtered_metrics
        SET value = value
        ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1}
      """
    Then within "60s" the active session observes a server error
    And the last server error contains
      """
      wasm processor 'filter_even_rows' output emission failed (unparametrized, resource 'wasm_malformed_filter' version 1 file 'processors/filter_even.wasm', export 'nervix_read_emit'): wasm guest batch processing failed: wasm guest emitted an output envelope the host cannot decode
      """

    Examples:
      | cluster_size | length |
      | 1            | 1      |
      | 1            | 4      |
      | 1            | 8      |
      | 1            | 11     |
      | 3            | 1      |
      | 3            | 4      |
      | 3            | 8      |
      | 3            | 11     |
