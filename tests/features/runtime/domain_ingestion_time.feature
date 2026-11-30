Feature: Logical ingestion time and admission
  @logical_ingestion_time
  Scenario Outline: One decoded batch admits each timestamp against the reached clock window
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 1h SKEW 100ms;
      CREATE SCHEMA event ( sequence I64, occurred_at DATETIME );
      CREATE SCHEMA admission_error ( sequence I64, error_code STRING );
      CREATE JAQ JSON CODEC event_batch_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY admission_errors SCHEMA admission_error UNPARAMETRIZED;
      CREATE VHOST edge batch-clock-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_batch_codec
        TIMESTAMP AT occurred_at
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
          ON MESSAGE ERROR SEND TO admission_errors
            SET sequence = input.sequence, error_code = error.class
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION observations TO events;
      CREATE SUBSCRIPTION error_observations TO admission_errors;
      """
    And domain clock for domain "{{domain}}" starts with its complete retained admission history for period "1h"
    And domain clock progress for domain "{{domain}}" is paused before delivery
    When these Plexus commands are executed on the leader node
      """
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    Then within "5s" domain clock progress for domain "{{domain}}" reaches the delivery pause
    When http payload is posted to host "batch-clock-{{test_id}}.example.com" path "/events"
      """
      [
        {"sequence":1,"occurred_at":"2000-01-01T00:59:59.900000000Z"},
        {"sequence":2,"occurred_at":"2000-01-01T00:59:59.899999999Z"},
        {"sequence":3,"occurred_at":"2000-01-01T02:00:00Z"},
        {"sequence":4,"occurred_at":"2000-01-01T02:00:00.100000001Z"},
        {"sequence":5,"occurred_at":"2000-01-11T16:00:00Z"},
        {"sequence":6,"occurred_at":"2000-01-11T16:00:00.100000000Z"},
        {"sequence":7,"occurred_at":"2000-01-11T16:00:00.100000001Z"},
        {"sequence":8,"occurred_at":"2000-01-11T17:00:00Z"}
      ]
      """
    Then within "5s" the relay subscription receives payloads containing all fragments
      """
      "sequence":1 | "occurred_at":"2000-01-01T00:59:59.900+00:00"
      "sequence":3 | "occurred_at":"2000-01-01T02:00:00+00:00"
      "sequence":5 | "occurred_at":"2000-01-11T16:00:00+00:00"
      "sequence":6 | "occurred_at":"2000-01-11T16:00:00.100+00:00"
      "sequence":2 | "error_code":"validation"
      "sequence":4 | "error_code":"validation"
      "sequence":7 | "error_code":"validation"
      "sequence":8 | "error_code":"validation"
      """
    When domain clock progress for domain "{{domain}}" resumes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @logical_ingestion_time
  Scenario Outline: Admission uses inclusive logical skew and excludes unreached future centers
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 1s SKEW 100ms;
      CREATE SCHEMA event ( sequence I64, occurred_at DATETIME );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( sequence integer, occurred_at string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event
        ENCODE occurred_at AS RFC3339;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge ingestion-clock-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TIMESTAMP AT occurred_at
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION observations TO events;
      """
    And domain clock progress for domain "{{domain}}" is paused before delivery
    When these Plexus commands are executed on the leader node
      """
      START AT '2000-01-01T00:00:00Z' TIME RATE 1e-300;
      """
    Then within "5s" domain clock progress for domain "{{domain}}" reaches the delivery pause
    When http payload is posted to host "ingestion-clock-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1,"occurred_at":"1999-12-31T23:59:59.900000000Z"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "occurred_at":"1999-12-31T23:59:59.900+00:00","sequence":1
      """
    When http payload is posted to host "ingestion-clock-{{test_id}}.example.com" path "/events"
      """
      {"sequence":2,"occurred_at":"2000-01-01T00:00:00.100000000Z"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "occurred_at":"2000-01-01T00:00:00.100+00:00","sequence":2
      """
    When http payload is posted to host "ingestion-clock-{{test_id}}.example.com" path "/events"
      """
      {"sequence":3,"occurred_at":"1999-12-31T23:59:59.899999999Z"}
      """
    And http payload is posted to host "ingestion-clock-{{test_id}}.example.com" path "/events"
      """
      {"sequence":4,"occurred_at":"2000-01-01T00:00:00.100000001Z"}
      """
    And http payload is posted to host "ingestion-clock-{{test_id}}.example.com" path "/events"
      """
      {"sequence":5,"occurred_at":"2000-01-01T00:00:01Z"}
      """
    Then the relay subscription does not receive a payload within "200ms"
    When domain clock progress for domain "{{domain}}" resumes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @logical_ingestion_time
  Scenario Outline: Logical ingestion timestamps feed isolated duration windows at different rates
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 1s SKEW 1s;
      CREATE SCHEMA event ( tenant STRING, value I64, occurred_at DATETIME );
      CREATE SCHEMA summary ( tenant STRING, total I64, samples I64, source_at DATETIME );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h;
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event PARAMETRIZED BY tenants;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY tenants;
      CREATE VHOST edge ingestion-window-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TIMESTAMP <timestamp_source>
        TO events INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR totals FROM events WIDTH <width> DURATION STEP <width> DURATION
        PARAMETRIZED BY tenants
        TO summaries SET tenant = FIRST(input.tenant), total = SUM(input.value),
          samples = COUNT(input.value), source_at = FIRST(input.occurred_at)
        ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION observations TO summaries;
      START AT '2000-01-01T00:00:00Z' TIME RATE <rate>;
      """
    # Observe completion before the interleaved batch, so AT rows arrive after their deadline.
    # One decoded payload keeps each tenant's rows together despite delays between steps.
    When http payload is posted to host "ingestion-window-{{test_id}}.example.com" path "/events"
      """
      [{"tenant":"gate","value":0,"occurred_at":"2000-01-01T00:00:00Z"}]
      """
    Then within "10s" the relay subscription receives a payload
      """
      "samples":1,"source_at":"2000-01-01T00:00:00+00:00","tenant":"gate","total":0
      """
    When http payload is posted to host "ingestion-window-{{test_id}}.example.com" path "/events"
      """
      [
        {"tenant":"acme","value":10,"occurred_at":"2000-01-01T00:00:00Z"},
        {"tenant":"beta","value":100,"occurred_at":"2000-01-01T00:00:00Z"},
        {"tenant":"acme","value":20,"occurred_at":"2000-01-01T00:00:00Z"},
        {"tenant":"beta","value":200,"occurred_at":"2000-01-01T00:00:00Z"}
      ]
      """
    Then within "10s" the relay subscription receives payloads
      """
      "samples":2,"source_at":"2000-01-01T00:00:00+00:00","tenant":"acme","total":30
      "samples":2,"source_at":"2000-01-01T00:00:00+00:00","tenant":"beta","total":300
      """

    Examples:
      | cluster_size | timestamp_source | rate | width |
      | 1            | NOW              | 0.01 | 30ms  |
      | 3            | NOW              | 0.01 | 30ms  |
      | 1            | NOW              | 4.0  | 12s   |
      | 3            | NOW              | 4.0  | 12s   |
      | 1            | AT occurred_at   | 0.01 | 30ms  |
      | 3            | AT occurred_at   | 0.01 | 30ms  |
      | 1            | AT occurred_at   | 4.0  | 12s   |
      | 3            | AT occurred_at   | 4.0  | 12s   |

  @logical_ingestion_time
  Scenario Outline: Admission retains exactly 256 reached logical tick windows with inclusive SKEW
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 1h SKEW 1h;
      CREATE SCHEMA request ( sequence I64, occurred_at DATETIME );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( sequence integer, occurred_at string );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request
        ENCODE occurred_at AS RFC3339;
      CREATE RELAY observations SCHEMA request UNPARAMETRIZED;
      CREATE VHOST edge retained-clock-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING request_codec
        TIMESTAMP AT occurred_at
        TO observations INHERIT ALL
        UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION clock_observations TO observations;
      """
    And domain clock for domain "{{domain}}" starts with its complete retained admission history for period "1h"
    And domain clock progress for domain "{{domain}}" is paused before delivery
    When these Plexus commands are executed on the leader node
      """
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    Then within "5s" domain clock progress for domain "{{domain}}" reaches the delivery pause
    And admission at host "retained-clock-{{test_id}}.example.com" retains 256 positions from "2000-01-01T00:00:00Z" with period "1h"
    When domain clock progress for domain "{{domain}}" resumes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @logical_ingestion_time
  Scenario Outline: Buffered TIMESTAMP NOW is selected when quiesced intake is delivered
    Given a <cluster_size> node nervix cluster is started
    And the entity gate for domain "{{domain}}" pauses after engagement
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 1s SKEW 1s;
      CREATE SCHEMA request ( sequence I64, occurred_at DATETIME );
      CREATE SCHEMA observation (
        sequence I64, occurred_at DATETIME, observed_at DATETIME, samples I64
      );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( sequence integer, occurred_at string );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request
        ENCODE occurred_at AS RFC3339;
      CREATE WIRE JSON CODEC delivery_codec FROM WIRE SCHEMA request_wire TO SCHEMA request
        ENCODE occurred_at AS RFC3339;
      CREATE RELAY buffered_events SCHEMA request UNPARAMETRIZED;
      CREATE RELAY observations SCHEMA observation UNPARAMETRIZED;
      CREATE VHOST edge quiesced-clock-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT clock_ingress ON edge PATH '/clock';
      CREATE HTTP ENDPOINT INGESTOR ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING request_codec
        TIMESTAMP NOW
        TO buffered_events INHERIT ALL
        UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR clock_ingestor FROM clock_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING request_codec
        TIMESTAMP NOW
        TO observations INHERIT ALL SET observed_at = now(), samples = 1
        UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR delivered FROM buffered_events
        WIDTH 2 MESSAGES STEP 2 MESSAGES UNPARAMETRIZED
        TO observations SET sequence = FIRST(input.sequence),
          occurred_at = FIRST(input.occurred_at),
          observed_at = FIRST(input.occurred_at), samples = COUNT(input.sequence)
        ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION clock_observations TO observations;
      START AT '2000-01-01T00:00:00Z' TIME RATE 4.0;
      """
    When these Plexus commands begin executing in the background
      """
      ALTER HTTP ENDPOINT INGESTOR ingestor SET DECODE USING delivery_codec;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    And within "5s" node "node-1" eventually reports describe ingestor "ingestor" as "status: quiesced"
    When http payload is posted to host "quiesced-clock-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1,"occurred_at":"1999-01-01T00:00:00Z"}
      """
    Then within "5s" node "node-1" eventually reports describe ingestor "ingestor" as "nervix_ingestor_quiesce_buffered_records: 1"
    And within "5s" the clock at host "quiesced-clock-{{test_id}}.example.com" advances by "4s" and is saved as "release_time"
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    When http payload is posted to host "quiesced-clock-{{test_id}}.example.com" path "/events"
      """
      {"sequence":2,"occurred_at":"1999-01-01T00:00:00Z"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "samples":2,"sequence":1
      """
    And the last relay subscription payload contains '"occurred_at":"1999-01-01T00:00:00+00:00"'

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
