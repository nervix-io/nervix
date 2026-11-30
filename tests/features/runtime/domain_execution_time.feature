Feature: Domain execution time
  @domain_execution_time
  Scenario Outline: Every expression context observes its domain execution time
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA source_event (
        sequence I64
      );
      CREATE SCHEMA ingested_event (
        sequence I64,
        ingested_at DATETIME
      );
      CREATE SCHEMA processed_event (
        sequence I64,
        ingested_at DATETIME,
        processed_at DATETIME
      );
      CREATE WIRE JSON SCHEMA source_event_wire MODE STRICT (
        sequence integer
      );
      CREATE WIRE JSON CODEC source_event_codec
        FROM WIRE SCHEMA source_event_wire
        TO SCHEMA source_event;
      CREATE RELAY ingested_events SCHEMA ingested_event UNPARAMETRIZED;
      CREATE RELAY processed_events SCHEMA processed_event UNPARAMETRIZED;
      CREATE VHOST edge execution-time-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT source_event_endpoint
        ON edge
        PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingestor_events
        FROM source_event_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING source_event_codec
        TIMESTAMP NOW
        FILTER WHERE now() < ('2001-01-01T00:00:00Z' AS DATETIME)
        TO ingested_events
          SET sequence = input.sequence,
              ingested_at = now()
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE JUNCTION process_events
        FROM ingested_events WHERE now() < ('2001-01-01T00:00:00Z' AS DATETIME)
        FILTER WHERE now() < ('2001-01-01T00:00:00Z' AS DATETIME)
        UNPARAMETRIZED
        TO processed_events
          INHERIT ALL
          SET processed_at = now()
          WHERE now() < ('2001-01-01T00:00:00Z' AS DATETIME)
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION processed_events_subscription TO processed_events
        WHERE now() < ('2001-01-01T00:00:00Z' AS DATETIME);
      """
    And these Plexus commands are executed on the leader node
      """
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    And http payload is posted to host "execution-time-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "sequence":1
      """
    And the last relay subscription payload field "ingested_at" is saved as timestamp placeholder "ingested_execution_time"
    And the last relay subscription payload field "processed_at" is saved as timestamp placeholder "processor_execution_time"
    And timestamp placeholder "ingested_execution_time" is before "2001-01-01T00:00:00Z"
    And timestamp placeholder "processor_execution_time" is before "2001-01-01T00:00:00Z"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @domain_execution_time @clock_architecture
  Scenario Outline: A volatile Roto UDF receives the bound domain execution time
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE UDF domain_time_precedes
        WITH ROTO_0_13
        ARGS (boundary DATETIME)
        RETURNS BOOL
        VOLATILE
        CODE $roto$
          fn domain_time_precedes(boundary: DatetimeColumn) -> BoolColumn {
              boundary.lt_s(now()).not()
          }
        $roto$;
      CREATE SCHEMA clock_probe (
        sequence I64,
        boundary DATETIME
      );
      CREATE WIRE JSON SCHEMA clock_probe_wire MODE STRICT (
        sequence integer,
        boundary string
      );
      CREATE WIRE JSON CODEC clock_probe_codec
        FROM WIRE SCHEMA clock_probe_wire
        TO SCHEMA clock_probe
        ENCODE boundary AS RFC3339;
      CREATE RELAY clock_probes SCHEMA clock_probe UNPARAMETRIZED;
      CREATE RELAY accepted_clock_probes SCHEMA clock_probe UNPARAMETRIZED;
      CREATE VHOST edge roto-clock-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT clock_probe_endpoint
        ON edge
        PATH '/probe';
      CREATE HTTP ENDPOINT INGESTOR clock_probe_ingestor
        FROM clock_probe_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING clock_probe_codec
        TIMESTAMP NOW
        TO clock_probes
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE JUNCTION apply_clock_probe
        FROM clock_probes
        UNPARAMETRIZED
        TO accepted_clock_probes
          INHERIT ALL
          WHERE udf::domain_time_precedes(input.boundary)
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION accepted_clock_probes_subscription TO accepted_clock_probes;
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    And http payload is posted to host "roto-clock-{{test_id}}.example.com" path "/probe"
      """
      {"sequence":1,"boundary":"2001-01-01T00:00:00Z"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "sequence":1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @domain_execution_time
  Scenario Outline: Generated message errors use the failing execution snapshot
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA calculation (
        id STRING,
        numerator I64,
        denominator I64
      );
      CREATE SCHEMA calculation_result (
        id STRING,
        result I64
      );
      CREATE SCHEMA calculation_error (
        id STRING,
        operation STRING,
        occurred_at DATETIME,
        handled_at DATETIME
      );
      CREATE WIRE JSON SCHEMA calculation_wire MODE STRICT (
        id string,
        numerator integer,
        denominator integer
      );
      CREATE WIRE JSON CODEC calculation_codec
        FROM WIRE SCHEMA calculation_wire
        TO SCHEMA calculation;
      CREATE RELAY calculations SCHEMA calculation UNPARAMETRIZED;
      CREATE RELAY calculation_results SCHEMA calculation_result UNPARAMETRIZED;
      CREATE RELAY calculation_errors SCHEMA calculation_error UNPARAMETRIZED;
      CREATE VHOST edge execution-error-time-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT calculation_endpoint
        ON edge
        PATH '/calculations';
      CREATE HTTP ENDPOINT INGESTOR calculation_ingestor
        FROM calculation_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING calculation_codec
        TIMESTAMP NOW
        TO calculations
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE JUNCTION calculate
        FROM calculations
        UNPARAMETRIZED
        TO calculation_results
          SET id = input.id,
              result = input.numerator / input.denominator
          FLUSH IMMEDIATE
          ON MESSAGE ERROR SEND TO calculation_errors
            SET id = input.id,
                operation = error.operation,
                occurred_at = error.occurred_at,
                handled_at = now();
      CREATE SUBSCRIPTION calculation_errors_subscription TO calculation_errors;
      """
    And these Plexus commands are executed on the leader node
      """
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    And http payload is posted to host "execution-error-time-{{test_id}}.example.com" path "/calculations"
      """
      {"id":"division-by-zero","numerator":1,"denominator":0}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "id":"division-by-zero"
      """
    And the last relay subscription payload field "occurred_at" is saved as timestamp placeholder "error_occurrence_time"
    And the last relay subscription payload field "handled_at" is saved as timestamp placeholder "error_handler_time"
    And timestamp placeholder "error_occurrence_time" is before "2001-01-01T00:00:00Z"
    And timestamp placeholder "error_handler_time" equals timestamp placeholder "error_occurrence_time"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @domain_execution_time
  Scenario Outline: Generated errors WASM timeouts and telemetry timestamps use their assigned clock classes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has historical-time tokenless WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE historical_time_guest;
      UPLOAD RESOURCE historical_time_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      START AT '2000-01-01T00:00:00Z' TIME RATE 10.0;
      CREATE SCHEMA trigger_event (
        id I64
      );
      CREATE SCHEMA generated_event (
        value I64
      );
      CREATE SCHEMA generated_summary (
        total I64,
        observed_at DATETIME
      );
      CREATE WIRE JSON SCHEMA trigger_event_wire MODE STRICT (
        id integer
      );
      CREATE WIRE JSON CODEC trigger_event_codec
        FROM WIRE SCHEMA trigger_event_wire
        TO SCHEMA trigger_event;
      CREATE RELAY trigger_events SCHEMA trigger_event UNPARAMETRIZED;
      CREATE RELAY generated_events SCHEMA generated_event UNPARAMETRIZED;
      CREATE RELAY generated_summaries SCHEMA generated_summary UNPARAMETRIZED;
      CREATE VHOST edge wasm-execution-time-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT trigger_endpoint
        ON edge
        PATH '/trigger';
      CREATE HTTP ENDPOINT INGESTOR trigger_ingestor
        FROM trigger_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING trigger_event_codec
        TIMESTAMP NOW
        TO trigger_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WASM PROCESSOR historical_time_output FROM trigger_events
        USING RESOURCE historical_time_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        TO generated_events
          SET value = value
          ON MESSAGE ERROR LOG
        ON GLOBAL ERROR LOG;
      CREATE WINDOW PROCESSOR summarize_generated FROM generated_events
        WIDTH 1s DURATION
        STEP 1s DURATION
        UNPARAMETRIZED
        TO generated_summaries
          SET total = SUM(input.value), observed_at = now()
          ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION generated_summaries_subscription TO generated_summaries;
      """
    And http payload is posted to host "wasm-execution-time-{{test_id}}.example.com" path "/trigger"
      """
      {"id":1}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "total":42
      """
    And the last relay subscription payload field "observed_at" is saved as timestamp placeholder "wasm_execution_time"
    And timestamp placeholder "wasm_execution_time" is before "2001-01-01T00:00:00Z"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
