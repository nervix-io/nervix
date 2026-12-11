Feature: OTEL Export requests through unknown outcomes and refusals
  An OTEL emitter prepares each OTLP Export request once: its records, resource, scope and observed
  timestamps, within the limits of its batching clause. A request whose outcome the emitter did not
  learn, because the receiver closed the connection before it answered or the request timed out, is
  sent again byte for byte with the same records, after the requests the receiver answered, over
  both OTLP transports. A request of several records the receiver refuses as a whole is sent again
  one record at a time, ahead of the requests after it, so that only a record the receiver refuses
  on its own reaches the error arms; the others are delivered. A request of one record the receiver
  refuses hands its record to the error arms and is never sent again. An answer that refuses the
  client as it is configured leaves the emitter misconfigured until the receiver takes its request.
  An answer larger than the 4 MiB an emitter reads, including after decompression, over either
  transport, follows a request the receiver may have taken: its records reach the error arms as
  unavailable, and the request is never sent again.

  @otel_export_retries @emitter_payload_observations
  Scenario Outline: An OTEL Export request whose answer was lost is sent again byte for byte
    Given OTLP receiver "collector" is running for "<protocol>"
    # The receiver accepts the first request and refuses the second, which carries two records. Sent
    # again one record at a time, it refuses the first of them and accepts the second. It closes the
    # connection after reading the third request without answering it. Later requests are accepted.
    And OTLP receiver "collector" answers with
      """
      accept
      reject
      reject
      accept
      lose response
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, body STRING );
      CREATE SCHEMA rejected_event (
        seq I64,
        error_reference STRING,
        error_code STRING,
        operation STRING,
        external_code STRING OPTIONAL
      );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE VHOST edge otel-retry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE OTEL CLIENT otel_main CONFIG {
        'endpoint' = '{{otlp_receiver.collector}}',
        'protocol' = '<protocol>',
        'headers' = 'authorization=Bearer%20token%2Cpart%3D1%25%2B+{{test_id}}',
        'compression' = 'gzip',
        'timeout_ms' = 5000
      };
      CREATE OTEL LOGS EMITTER retried_logs FROM events
        TO otel_main
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s VALUES { 'time' = now(), 'body' = input.body }
          ATTRIBUTES { 'event.seq' = input.seq }
          RESOURCE { 'service.name' = 'nervix-cucumber' }
          SCOPE 'retry-test' VERSION '1.0' BATCH MAX MESSAGES 2 MAX SIZE 1KiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON ANY ERROR SEND TO rejected_events
          SET seq = input.seq,
              error_reference = error.reference,
              error_code = error.class,
              operation = error.operation,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    And http payload is posted to host "otel-retry-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"body":"first-{{test_id}}"},{"seq":2,"body":"second-{{test_id}}"},{"seq":3,"body":"third-{{test_id}}"},{"seq":4,"body":"fourth-{{test_id}}"},{"seq":5,"body":"fifth-{{test_id}}"}]
      """
    # The refused second request is sent again one record at a time, before the third request,
    # each record with the resource, scope and observed timestamp the refused request carried. The
    # retry sends the third request exactly as it was first sent: the same records, resource, scope
    # and observed timestamps, gzip-compressed the same way. The accepted first request and the
    # records the receiver answered are not sent again.
    Then OTLP receiver "collector" eventually receives at least 6 export requests
    And every export request at OTLP receiver "collector" has header "authorization" equal to "Bearer token,part=1%++{{test_id}}"
    And OTLP receiver "collector" request 6 repeats request 5
    And OTLP receiver "collector" captured these log export requests
      """
      first-{{test_id}} | second-{{test_id}}
      third-{{test_id}} | fourth-{{test_id}}
      third-{{test_id}}
      fourth-{{test_id}}
      fifth-{{test_id}}
      fifth-{{test_id}}
      """
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":3 | "error_code":"refused" | "operation":"publish" | "external_code":"<external_code>"
      """
    And OTLP receiver "collector" has captured exactly 6 export requests
    And the relay subscription does not receive a payload within "2s"
    And within "30s" DESCRIBE EMITTER "retried_logs" on the leader node contains
      """
      batch container: OTLP Export request
      """
    And within "30s" DESCRIBE EMITTER "retried_logs" on the leader node contains
      """
      payloads: 3 source_messages=5
      """
    And the last command output owner is saved as placeholder "metrics_owner"
    And node "{{metrics_owner}}" observability metric "nervix_emitter_payload_encoded_bytes_total" with labels eventually reaches at least 1
      """
      emitter="retried_logs"
      """
    And node "{{metrics_owner}}" observability metric "nervix_emitter_work_messages" with labels eventually equals 0
      """
      emitter="retried_logs"
      state="prepared"
      """

    # The refusal carries the status code of the transport in use: gRPC INVALID_ARGUMENT is 3, and
    # an HTTP refusal is 400 Bad Request.
    Examples:
      | cluster_size | protocol      | external_code |
      | 1            | grpc          | 3             |
      | 3            | grpc          | 3             |
      | 1            | http/protobuf | 400           |
      | 3            | http/protobuf | 400           |

  @otel_export_retries @otel_oversized_reply
  Scenario Outline: An oversized <encoding> OTEL Export response over <protocol> reports uncertain delivery without repeating the export
    Given OTLP receiver "collector" is running for "<protocol>"
    # Over HTTP the answer's body is one byte past the bound, or, gzip-compressed, a few kilobytes
    # that only decompress past it. Over gRPC it is a log Export response just past the bound.
    And OTLP receiver "collector" answers its next export with an oversized <encoding> response
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, body STRING );
      CREATE SCHEMA export_failure (
        seq I64,
        error_class STRING,
        operation STRING,
        external_code STRING OPTIONAL
      );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY export_failures SCHEMA export_failure UNPARAMETRIZED;
      CREATE VHOST edge otel-oversized-reply-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE OTEL CLIENT otel_main CONFIG {
        'endpoint' = '{{otlp_receiver.collector}}',
        'protocol' = '<protocol>',
        'timeout_ms' = 5000
      };
      CREATE OTEL LOGS EMITTER otlp_logs FROM events
        TO otel_main MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          VALUES { 'time' = now(), 'body' = input.body }
          BATCH MAX MESSAGES 1 MAX SIZE 1KiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON ANY ERROR SEND TO export_failures
          SET seq = input.seq,
              error_class = error.class,
              operation = error.operation,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION export_failures_subscription TO export_failures;
      START;
      """
    And http payload is posted to host "otel-oversized-reply-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"body":"oversized-reply-{{test_id}}"},{"seq":2,"body":"next-{{test_id}}"}]
      """
    Then OTLP receiver "collector" eventually receives at least 2 export requests
    And OTLP receiver "collector" captured these log export requests
      """
      oversized-reply-{{test_id}}
      next-{{test_id}}
      """
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1 | "error_class":"unavailable" | "operation":"publish"
      """
    And the last relay subscription payload does not contain "external_code"
    And OTLP receiver "collector" has captured exactly 2 export requests

    Examples:
      | cluster_size | protocol      | encoding        |
      | 1            | grpc          | uncompressed    |
      | 3            | grpc          | uncompressed    |
      | 1            | http/protobuf | uncompressed    |
      | 3            | http/protobuf | uncompressed    |
      | 1            | http/protobuf | gzip-compressed |
      | 3            | http/protobuf | gzip-compressed |

  @otel_export_retries
  Scenario Outline: An OTEL <signal> Export request the receiver refuses routes its record with the status code it answered
    Given OTLP receiver "collector" is running for "<protocol>"
    And OTLP receiver "collector" answers with
      """
      reject
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA rejected_event (
        seq I64,
        error_code STRING,
        operation STRING,
        external_code STRING OPTIONAL
      );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE VHOST edge otel-refusal-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE OTEL CLIENT otel_main CONFIG {
        'endpoint' = '{{otlp_receiver.collector}}',
        'protocol' = '<protocol>',
        'timeout_ms' = 5000
      };
      CREATE OTEL <signal> EMITTER refused FROM events
        TO otel_main
          <metric>
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s VALUES { <values> }
          RESOURCE { 'service.name' = 'nervix-cucumber' }
          SCOPE 'refusal-test' VERSION '1.0'
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_events
          SET seq = input.seq,
              error_code = error.class,
              operation = error.operation,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    And http payload is posted to host "otel-refusal-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":1 | "error_code":"refused" | "operation":"publish" | "external_code":"<external_code>"
      """
    And OTLP receiver "collector" has captured exactly 1 export requests

    # The refusal carries the status code of the transport in use: gRPC INVALID_ARGUMENT is 3, and
    # an HTTP refusal is 400 Bad Request.
    Examples:
      | cluster_size | protocol      | signal  | metric                                                                     | values                                                                                                                                                                                   | external_code |
      | 1            | grpc          | TRACES  |                                                                            | 'trace_id' = '0123456789abcdef0123456789abcdef', 'span_id' = '0123456789abcdef', 'name' = 'refused', 'kind' = 'INTERNAL', 'start_time' = now(), 'end_time' = now(), 'status_code' = 'OK' | 3             |
      | 3            | grpc          | TRACES  |                                                                            | 'trace_id' = '0123456789abcdef0123456789abcdef', 'span_id' = '0123456789abcdef', 'name' = 'refused', 'kind' = 'INTERNAL', 'start_time' = now(), 'end_time' = now(), 'status_code' = 'OK' | 3             |
      | 1            | http/protobuf | TRACES  |                                                                            | 'trace_id' = '0123456789abcdef0123456789abcdef', 'span_id' = '0123456789abcdef', 'name' = 'refused', 'kind' = 'INTERNAL', 'start_time' = now(), 'end_time' = now(), 'status_code' = 'OK' | 400           |
      | 3            | http/protobuf | TRACES  |                                                                            | 'trace_id' = '0123456789abcdef0123456789abcdef', 'span_id' = '0123456789abcdef', 'name' = 'refused', 'kind' = 'INTERNAL', 'start_time' = now(), 'end_time' = now(), 'status_code' = 'OK' | 400           |
      | 1            | grpc          | METRICS | METRIC 'nervix.test.refused' UNIT '1' DESCRIPTION 'Cucumber refusal' GAUGE | 'time' = now(), 'value' = input.seq                                                                                                                                                      | 3             |
      | 3            | grpc          | METRICS | METRIC 'nervix.test.refused' UNIT '1' DESCRIPTION 'Cucumber refusal' GAUGE | 'time' = now(), 'value' = input.seq                                                                                                                                                      | 3             |
      | 1            | http/protobuf | METRICS | METRIC 'nervix.test.refused' UNIT '1' DESCRIPTION 'Cucumber refusal' GAUGE | 'time' = now(), 'value' = input.seq                                                                                                                                                      | 400           |
      | 3            | http/protobuf | METRICS | METRIC 'nervix.test.refused' UNIT '1' DESCRIPTION 'Cucumber refusal' GAUGE | 'time' = now(), 'value' = input.seq                                                                                                                                                      | 400           |

  @otel_export_retries
  Scenario Outline: An OTEL <signal> Export request of ten records the receiver refuses as a whole rejects only the record it refuses alone, over <protocol> on <cluster_size> nodes
    Given OTLP receiver "collector" is running for "<protocol>"
    # The receiver refuses the request that carries all ten records. Sent again one record at a
    # time, in the order the request carried them, it refuses only the sixth.
    And OTLP receiver "collector" answers with
      """
      reject
      accept
      accept
      accept
      accept
      accept
      reject
      accept
      accept
      accept
      accept
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA rejected_event (
        seq I64,
        error_code STRING,
        operation STRING,
        external_code STRING OPTIONAL
      );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE VHOST edge otel-isolation-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE OTEL CLIENT otel_main CONFIG {
        'endpoint' = '{{otlp_receiver.collector}}',
        'protocol' = '<protocol>',
        'timeout_ms' = 5000
      };
      CREATE OTEL <signal> EMITTER isolated FROM events
        TO otel_main
          <metric>
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s VALUES { <values> }
          RESOURCE { 'service.name' = 'nervix-cucumber' }
          SCOPE 'isolation-test' VERSION '1.0' BATCH MAX MESSAGES 10 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON ANY ERROR SEND TO rejected_events
          SET seq = input.seq,
              error_code = error.class,
              operation = error.operation,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    And http payload is posted to host "otel-isolation-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1},{"seq":2},{"seq":3},{"seq":4},{"seq":5},{"seq":6},{"seq":7},{"seq":8},{"seq":9},{"seq":10}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":6 | "error_code":"refused" | "operation":"publish" | "external_code":"<external_code>"
      """
    And OTLP receiver "collector" eventually receives at least 11 export requests
    And OTLP receiver "collector" captured export requests carrying these numbers of records
      """
      10
      1
      1
      1
      1
      1
      1
      1
      1
      1
      1
      """
    And the relay subscription does not receive a payload within "2s"
    And OTLP receiver "collector" has captured exactly 11 export requests

    # The refusals carry the status code of the transport in use: gRPC INVALID_ARGUMENT is 3, and
    # an HTTP refusal is 400 Bad Request.
    Examples:
      | cluster_size | protocol      | signal  | metric                                                                        | values                                                                                                                                                                                    | external_code |
      | 1            | grpc          | LOGS    |                                                                               | 'time' = now(), 'body' = 'isolated'                                                                                                                                                       | 3             |
      | 3            | grpc          | LOGS    |                                                                               | 'time' = now(), 'body' = 'isolated'                                                                                                                                                       | 3             |
      | 1            | http/protobuf | LOGS    |                                                                               | 'time' = now(), 'body' = 'isolated'                                                                                                                                                       | 400           |
      | 3            | http/protobuf | LOGS    |                                                                               | 'time' = now(), 'body' = 'isolated'                                                                                                                                                       | 400           |
      | 1            | grpc          | TRACES  |                                                                               | 'trace_id' = '0123456789abcdef0123456789abcdef', 'span_id' = '0123456789abcdef', 'name' = 'isolated', 'kind' = 'INTERNAL', 'start_time' = now(), 'end_time' = now(), 'status_code' = 'OK' | 3             |
      | 3            | http/protobuf | TRACES  |                                                                               | 'trace_id' = '0123456789abcdef0123456789abcdef', 'span_id' = '0123456789abcdef', 'name' = 'isolated', 'kind' = 'INTERNAL', 'start_time' = now(), 'end_time' = now(), 'status_code' = 'OK' | 400           |
      | 1            | http/protobuf | METRICS | METRIC 'nervix.test.isolated' UNIT '1' DESCRIPTION 'Cucumber isolation' GAUGE | 'time' = now(), 'value' = input.seq                                                                                                                                                       | 400           |
      | 3            | grpc          | METRICS | METRIC 'nervix.test.isolated' UNIT '1' DESCRIPTION 'Cucumber isolation' GAUGE | 'time' = now(), 'value' = input.seq                                                                                                                                                       | 3             |

  @otel_export_retries
  Scenario Outline: An OTEL receiver that refuses the client's credentials leaves the emitter misconfigured until it takes them, over <protocol> on <cluster_size> nodes
    Given OTLP receiver "collector" is running for "<protocol>"
    # The receiver refuses the client's credentials three times, then takes the request.
    And OTLP receiver "collector" answers with
      """
      unauthenticated
      unauthenticated
      unauthenticated
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, body STRING );
      CREATE SCHEMA failed_event ( seq I64, error_code STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY failed_events SCHEMA failed_event UNPARAMETRIZED;
      CREATE VHOST edge otel-credentials-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE OTEL CLIENT otel_main CONFIG {
        'endpoint' = '{{otlp_receiver.collector}}',
        'protocol' = '<protocol>',
        'timeout_ms' = 5000
      };
      CREATE OTEL LOGS EMITTER authenticated_logs FROM events
        TO otel_main
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1s VALUES { 'time' = now(), 'body' = input.body }
          RESOURCE { 'service.name' = 'nervix-cucumber' }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events
          SET seq = input.seq, error_code = error.class
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION failed_events_subscription TO failed_events;
      START;
      """
    And http payload is posted to host "otel-credentials-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"body":"held-{{test_id}}"}]
      """
    Then within "30s" DESCRIBE EMITTER "authenticated_logs" on the leader node contains
      """
      misconfigured: <refusal>
      """
    And OTLP receiver "collector" eventually receives at least 4 export requests
    And OTLP receiver "collector" request 4 repeats request 1
    And the relay subscription does not receive a payload within "3s"
    And within "30s" DESCRIBE EMITTER "authenticated_logs" on the leader node contains
      """
      misconfigured: -
      """
    And OTLP receiver "collector" has captured exactly 4 export requests

    Examples:
      | cluster_size | protocol      | refusal                                                         |
      | 1            | grpc          | OTEL gRPC export failed with non-retryable                      |
      | 3            | grpc          | OTEL gRPC export failed with non-retryable                      |
      | 1            | http/protobuf | OTEL HTTP export returned non-retryable status 401 Unauthorized |
      | 3            | http/protobuf | OTEL HTTP export returned non-retryable status 401 Unauthorized |

  @otel_export_retries
  Scenario Outline: An OTLP/HTTP receiver that answers 413 to a request of several records leaves the emitter misconfigured, naming its BATCH MAX SIZE, until it takes the request, on <cluster_size> nodes
    Given OTLP receiver "collector" is running for "http/protobuf"
    # The receiver answers that the request of ten records is too large twice, then takes it.
    And OTLP receiver "collector" answers with
      """
      too large
      too large
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA failed_event ( seq I64, error_code STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY failed_events SCHEMA failed_event UNPARAMETRIZED;
      CREATE VHOST edge otel-batch-bound-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE OTEL CLIENT otel_main CONFIG {
        'endpoint' = '{{otlp_receiver.collector}}',
        'protocol' = 'http/protobuf',
        'timeout_ms' = 5000
      };
      CREATE OTEL LOGS EMITTER bounded_logs FROM events
        TO otel_main
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1s VALUES { 'time' = now(), 'body' = 'bounded' }
          RESOURCE { 'service.name' = 'nervix-cucumber' }
          BATCH MAX MESSAGES 10 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON ANY ERROR SEND TO failed_events
          SET seq = input.seq, error_code = error.class
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION failed_events_subscription TO failed_events;
      START;
      """
    And http payload is posted to host "otel-batch-bound-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1},{"seq":2},{"seq":3},{"seq":4},{"seq":5},{"seq":6},{"seq":7},{"seq":8},{"seq":9},{"seq":10}]
      """
    Then within "30s" DESCRIBE EMITTER "bounded_logs" on the leader node contains
      """
      misconfigured: OTEL HTTP export of 10 records returned non-retryable status 413 Payload Too Large: the receiver takes less than BATCH MAX SIZE 1MiB in one request
      """
    And OTLP receiver "collector" eventually receives at least 3 export requests
    And OTLP receiver "collector" request 3 repeats request 1
    And OTLP receiver "collector" captured export requests carrying these numbers of records
      """
      10
      10
      10
      """
    And the relay subscription does not receive a payload within "3s"
    And within "30s" DESCRIBE EMITTER "bounded_logs" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @otel_export_retries
  Scenario Outline: An OTLP/HTTP receiver that answers 413 to a request of one record rejects that record as larger than it takes, on <cluster_size> nodes
    Given OTLP receiver "collector" is running for "http/protobuf"
    And OTLP receiver "collector" answers with
      """
      too large
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA rejected_event (
        seq I64,
        error_code STRING,
        operation STRING,
        external_code STRING OPTIONAL
      );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE VHOST edge otel-too-large-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE OTEL CLIENT otel_main CONFIG {
        'endpoint' = '{{otlp_receiver.collector}}',
        'protocol' = 'http/protobuf',
        'timeout_ms' = 5000
      };
      CREATE OTEL LOGS EMITTER large_logs FROM events
        TO otel_main
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s VALUES { 'time' = now(), 'body' = 'large' }
          RESOURCE { 'service.name' = 'nervix-cucumber' }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_events
          SET seq = input.seq,
              error_code = error.class,
              operation = error.operation,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    And http payload is posted to host "otel-too-large-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1 | "error_code":"destination_limit" | "operation":"publish" | "external_code":"413"
      """
    And OTLP receiver "collector" has captured exactly 1 export requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @otel_export_retries @emitter_payload_observations
  Scenario Outline: An OTEL <signal> emitter resends the same request after the collector loses its answer
    Given OTLP receiver "collector" is running for "<protocol>"
    And OTLP receiver "collector" answers with
      """
      lose response
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge otel-signal-retry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE OTEL CLIENT otel_main CONFIG {
        'endpoint' = '{{otlp_receiver.collector}}',
        'protocol' = '<protocol>',
        'timeout_ms' = 5000
      };
      CREATE OTEL <signal> EMITTER retried_signal FROM events
        TO otel_main
          <metric>
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s VALUES { <values> }
          ATTRIBUTES { 'event.seq' = input.seq }
          RESOURCE { 'service.name' = 'nervix-cucumber' }
          SCOPE 'signal-retry' VERSION '1.0'
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "otel-signal-retry-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1}]
      """
    Then OTLP receiver "collector" eventually receives at least 2 export requests
    And OTLP receiver "collector" request 2 repeats request 1
    And within "30s" DESCRIBE EMITTER "retried_signal" on the leader node contains
      """
      payloads: 1 source_messages=1
      """
    And the last command output owner is saved as placeholder "signal_owner"
    And node "{{signal_owner}}" observability metric "nervix_emitter_work_messages" with labels eventually equals 0
      """
      emitter="retried_signal"
      state="prepared"
      """
    And OTLP receiver "collector" has captured exactly 2 export requests

    Examples:
      | cluster_size | protocol      | signal  | metric                                    | values                                                                                                                                                           |
      | 1            | grpc          | TRACES  |                                           | 'trace_id' = '0123456789abcdef0123456789abcdef', 'span_id' = '0123456789abcdef', 'name' = 'retry', 'kind' = 'INTERNAL', 'start_time' = now(), 'end_time' = now() |
      | 3            | grpc          | TRACES  |                                           | 'trace_id' = '0123456789abcdef0123456789abcdef', 'span_id' = '0123456789abcdef', 'name' = 'retry', 'kind' = 'INTERNAL', 'start_time' = now(), 'end_time' = now() |
      | 1            | http/protobuf | TRACES  |                                           | 'trace_id' = '0123456789abcdef0123456789abcdef', 'span_id' = '0123456789abcdef', 'name' = 'retry', 'kind' = 'INTERNAL', 'start_time' = now(), 'end_time' = now() |
      | 3            | http/protobuf | TRACES  |                                           | 'trace_id' = '0123456789abcdef0123456789abcdef', 'span_id' = '0123456789abcdef', 'name' = 'retry', 'kind' = 'INTERNAL', 'start_time' = now(), 'end_time' = now() |
      | 1            | grpc          | METRICS | METRIC 'nervix.test.retry' UNIT '1' GAUGE | 'time' = now(), 'value' = input.seq                                                                                                                              |
      | 3            | grpc          | METRICS | METRIC 'nervix.test.retry' UNIT '1' GAUGE | 'time' = now(), 'value' = input.seq                                                                                                                              |
      | 1            | http/protobuf | METRICS | METRIC 'nervix.test.retry' UNIT '1' GAUGE | 'time' = now(), 'value' = input.seq                                                                                                                              |
      | 3            | http/protobuf | METRICS | METRIC 'nervix.test.retry' UNIT '1' GAUGE | 'time' = now(), 'value' = input.seq                                                                                                                              |

  @otel_export_retries
  Scenario Outline: An OTEL Export request that timed out is sent again byte for byte
    Given OTLP receiver "collector" is running for "<protocol>"
    # The receiver reads the first request and never answers it, so the client's one-second
    # request timeout ends the attempt. Later requests are accepted.
    And OTLP receiver "collector" answers with
      """
      hold response
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, body STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge otel-timeout-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE OTEL CLIENT otel_main CONFIG {
        'endpoint' = '{{otlp_receiver.collector}}',
        'protocol' = '<protocol>',
        'timeout_ms' = 1000
      };
      CREATE OTEL LOGS EMITTER timed_out_logs FROM events
        TO otel_main
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s VALUES { 'time' = now(), 'body' = input.body }
          RESOURCE { 'service.name' = 'nervix-cucumber' }
          SCOPE 'timeout-test' VERSION '1.0' BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "otel-timeout-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"body":"first-{{test_id}}"},{"seq":2,"body":"second-{{test_id}}"}]
      """
    # Without the batching clause the buffered batch is one request. The retry after the timeout
    # sends it again exactly as it was first sent, observed timestamps included.
    Then OTLP receiver "collector" eventually receives at least 2 export requests
    And OTLP receiver "collector" request 2 repeats request 1
    And OTLP receiver "collector" captured these log export requests
      """
      first-{{test_id}} | second-{{test_id}}
      first-{{test_id}} | second-{{test_id}}
      """

    Examples:
      | cluster_size | protocol      |
      | 1            | grpc          |
      | 3            | grpc          |
      | 1            | http/protobuf |
      | 3            | http/protobuf |

  @otel_export_retries
  Scenario Outline: An OTLP/HTTP export waits the Retry-After its receiver names <case>
    Given HTTP receiver "collector" is running
    And HTTP receiver "collector" answers with
      """
      <response>
      """
    And HTTP receiver "collector" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, body STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge otel-hint-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE OTEL CLIENT otel_main CONFIG {
        'endpoint' = '{{http_receiver.collector}}',
        'protocol' = 'http/protobuf',
        'timeout_ms' = 5000
      };
      CREATE OTEL LOGS EMITTER hinted_logs FROM events
        TO otel_main
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 3s VALUES { 'time' = now(), 'body' = input.body }
          RESOURCE { 'service.name' = 'nervix-cucumber' }
          BATCH MAX MESSAGES 1 MAX SIZE 1KiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "otel-hint-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"body":"hinted-{{test_id}}"}]
      """
    Then HTTP receiver "collector" eventually receives at least 2 requests
    And HTTP receiver "collector" request 2 repeats the body of request 1
    And HTTP receiver "collector" request 2 arrived at least "<minimum_gap>" after request 1

    Examples:
      | cluster_size | case                                    | response                                                        | minimum_gap |
      | 1            | only up to MAX when it asks for an hour | respond 503; header Retry-After: 3600                           | 3s          |
      | 3            | only up to MAX when it asks for an hour | respond 503; header Retry-After: 3600                           | 3s          |
      | 1            | never when its seconds are fractional   | respond 429; header Retry-After: 3600.5                         | 100ms       |
      | 3            | never when its seconds are fractional   | respond 429; header Retry-After: 3600.5                         | 100ms       |
      | 1            | never when it is repeated               | respond 429; header Retry-After: 3600; header Retry-After: 3600 | 100ms       |
      | 3            | never when it is repeated               | respond 429; header Retry-After: 3600; header Retry-After: 3600 | 100ms       |

  @otel_export_retries
  Scenario Outline: An OTLP/gRPC export waits the RetryInfo its receiver names only up to MAX, and DESCRIBE EMITTER shows it, on <cluster_size> nodes
    Given OTLP receiver "collector" is running for "grpc"
    And OTLP receiver "collector" answers with
      """
      slow down 1h
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, body STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge otel-retry-info-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE OTEL CLIENT otel_main CONFIG {
        'endpoint' = '{{otlp_receiver.collector}}',
        'protocol' = 'grpc',
        'timeout_ms' = 5000
      };
      CREATE OTEL LOGS EMITTER hinted_logs FROM events
        TO otel_main
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 15s VALUES { 'time' = now(), 'body' = input.body }
          RESOURCE { 'service.name' = 'nervix-cucumber' }
          BATCH MAX MESSAGES 1 MAX SIZE 1KiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "otel-retry-info-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"body":"hinted-{{test_id}}"}]
      """
    Then OTLP receiver "collector" eventually receives at least 1 export request
    # The receiver asks for an hour. The retry waits the declared MAX of 15 seconds instead, the
    # backoff the emitter reports, and the hour shows as the server's back-off until an export
    # succeeds.
    And within "10s" DESCRIBE EMITTER "hinted_logs" on the leader node contains
      """
      reconnect backoff: 15s
      """
    And the last command output contains
      """
      server back-off: gRPC RetryInfo 1h
      """
    And OTLP receiver "collector" eventually receives at least 2 export requests
    And OTLP receiver "collector" request 2 repeats request 1
    And within "10s" DESCRIBE EMITTER "hinted_logs" on the leader node contains
      """
      server back-off: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
