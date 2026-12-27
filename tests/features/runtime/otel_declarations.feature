Feature: OTEL declarations
  OTEL declarations are checked while the domain is stopped, without a Collector.

  Scenario Outline: OTEL refuses an out-of-range literal before storing an emitter on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (event_ts DATETIME, body STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE OTEL CLIENT destination CONFIG {
        'endpoint' = 'http://127.0.0.1:1', 'protocol' = 'grpc', 'timeout_ms' = 5000
      };
      CREATE OTEL LOGS EMITTER outgoing FROM events TO destination
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { time = input.event_ts, body = input.body }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """
    When these Plexus statements fail with "VALUES key '<key>' requires <constraint>"
      """
      <statement> TO destination
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { time = input.event_ts, body = input.body, <key> = <value> }
        <flush>;
      """

    Examples:
      | nodes | statement                                    | flush                                                | key             | value               | constraint                              |
      | 1     | CREATE OTEL LOGS EMITTER invalid FROM events | BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE | severity_number | (CAST::< I32 >(25)) | 0..=24                                  |
      | 3     | CREATE OTEL LOGS EMITTER invalid FROM events | BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE | severity_number | (CAST::< I32 >(25)) | 0..=24                                  |
      | 1     | ALTER OTEL LOGS EMITTER outgoing SET         |                                                      | severity_number | (-CAST::< I32 >(1)) | 0..=24                                  |
      | 3     | ALTER OTEL LOGS EMITTER outgoing SET         |                                                      | severity_number | (-CAST::< I32 >(1)) | 0..=24                                  |
      | 1     | CREATE OTEL LOGS EMITTER invalid FROM events | BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE | trace_id        | '0123456789abcdef'  | 32 hexadecimal characters; not all zero |
      | 3     | CREATE OTEL LOGS EMITTER invalid FROM events | BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE | trace_id        | '0123456789abcdef'  | 32 hexadecimal characters; not all zero |
      | 1     | ALTER OTEL LOGS EMITTER outgoing SET         |                                                      | span_id         | '0000000000000000'  | 16 hexadecimal characters; not all zero |
      | 3     | ALTER OTEL LOGS EMITTER outgoing SET         |                                                      | span_id         | '0000000000000000'  | 16 hexadecimal characters; not all zero |

  Scenario Outline: An OTEL <signal> emitter without BATCH is refused at CREATE on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (event_ts DATETIME, body STRING, value F64);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE OTEL CLIENT destination CONFIG {
        'endpoint' = 'http://127.0.0.1:1', 'protocol' = 'grpc', 'timeout_ms' = 5000
      };
      """
    When these Plexus statements fail with "BATCH MAX MESSAGES, found FLUSH"
      """
      CREATE OTEL <signal> EMITTER outgoing FROM events TO destination <metric>
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { <values> }
        FLUSH IMMEDIATE;
      """
    And these Plexus statements are executed on the leader node
      """
      CREATE OTEL <signal> EMITTER outgoing FROM events TO destination <metric>
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { <values> }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      """

    Examples:
      | nodes | signal  | metric                           | values                                                                                                                 |
      | 1     | LOGS    |                                  | time = input.event_ts, body = input.body                                                                               |
      | 3     | LOGS    |                                  | time = input.event_ts, body = input.body                                                                               |
      | 1     | TRACES  |                                  | trace_id = input.body, span_id = input.body, name = input.body, start_time = input.event_ts, end_time = input.event_ts |
      | 3     | TRACES  |                                  | trace_id = input.body, span_id = input.body, name = input.body, start_time = input.event_ts, end_time = input.event_ts |
      | 1     | METRICS | METRIC 'requests' UNIT '1' GAUGE | time = input.event_ts, value = input.value                                                                             |
      | 3     | METRICS | METRIC 'requests' UNIT '1' GAUGE | time = input.event_ts, value = input.value                                                                             |

  Scenario Outline: OTEL requires the declared severity type at CREATE on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (event_ts DATETIME, body STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE OTEL CLIENT destination CONFIG {
        'endpoint' = 'http://127.0.0.1:1', 'protocol' = 'grpc', 'timeout_ms' = 5000
      };
      """
    When these Plexus statements fail with "VALUES key 'severity_number' requires I32, found Int64"
      """
      CREATE OTEL LOGS EMITTER outgoing FROM events TO destination
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { time = input.event_ts, body = input.body, severity_number = 9 }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario Outline: OTEL refuses TLS files with a plaintext endpoint before opening on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements fail with "client config key 'tls_ca_file' requires 'endpoint' to use https"
      """
      CREATE OTEL CLIENT destination CONFIG {
        'endpoint' = 'http://127.0.0.1:1', 'protocol' = '<protocol>',
        'timeout_ms' = 5000, 'tls_ca_file' = '/not-a-tls-file'
      };
      """

    Examples:
      | nodes | protocol      |
      | 1     | grpc          |
      | 3     | grpc          |
      | 1     | http/protobuf |
      | 3     | http/protobuf |

  Scenario Outline: Each OTEL signal requires its VALUES mappings on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (event_ts DATETIME, body STRING, span_id STRING <fields>);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE OTEL CLIENT destination CONFIG {
        'endpoint' = 'http://127.0.0.1:1', 'protocol' = 'grpc', 'timeout_ms' = 5000
      };
      """
    When these Plexus statements fail with "OTEL <kind> VALUES requires key '<key>'"
      """
      CREATE OTEL <signal> EMITTER outgoing FROM events TO destination <metric>
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { <values> }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """

    Examples:
      | nodes | signal  | metric                                        | kind             | key        | fields                             | values                                                                                             |
      | 1     | LOGS    |                                               | LOGS             | body       |                                    | time = input.event_ts                                                                              |
      | 3     | LOGS    |                                               | LOGS             | body       |                                    | time = input.event_ts                                                                              |
      | 1     | TRACES  |                                               | TRACES           | trace_id   |                                    | span_id = input.span_id, name = input.body, start_time = input.event_ts, end_time = input.event_ts |
      | 3     | TRACES  |                                               | TRACES           | trace_id   |                                    | span_id = input.span_id, name = input.body, start_time = input.event_ts, end_time = input.event_ts |
      | 1     | METRICS | METRIC 'events' UNIT '1' GAUGE                | METRIC GAUGE     | value      |                                    | time = input.event_ts                                                                              |
      | 3     | METRICS | METRIC 'events' UNIT '1' GAUGE                | METRIC GAUGE     | value      |                                    | time = input.event_ts                                                                              |
      | 1     | METRICS | METRIC 'events' UNIT '1' SUM DELTA            | METRIC SUM DELTA | start_time |                                    | time = input.event_ts, value = 1                                                                   |
      | 3     | METRICS | METRIC 'events' UNIT '1' SUM DELTA            | METRIC SUM DELTA | start_time |                                    | time = input.event_ts, value = 1                                                                   |
      | 1     | METRICS | METRIC 'events' UNIT '1' HISTOGRAM CUMULATIVE | METRIC HISTOGRAM | count      | , counts VEC<U64>, bounds VEC<F64> | time = input.event_ts, bucket_counts = input.counts, explicit_bounds = input.bounds                |
      | 3     | METRICS | METRIC 'events' UNIT '1' HISTOGRAM CUMULATIVE | METRIC HISTOGRAM | count      | , counts VEC<U64>, bounds VEC<F64> | time = input.event_ts, bucket_counts = input.counts, explicit_bounds = input.bounds                |

  Scenario Outline: OTEL refuses unsupported attributes and computed resources on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (event_ts DATETIME, body STRING, raw BYTES);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE OTEL CLIENT destination CONFIG {
        'endpoint' = 'http://127.0.0.1:1', 'protocol' = 'grpc', 'timeout_ms' = 5000
      };
      """
    When these Plexus statements fail with "<diagnostic>"
      """
      CREATE OTEL LOGS EMITTER outgoing FROM events TO destination
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { time = input.event_ts, body = input.body }
        <mapping>
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """

    Examples:
      | nodes | mapping                                                    | diagnostic                       |
      | 1     | ATTRIBUTES { 'header' = write_header('x-event', 'event') } | write_header                     |
      | 3     | ATTRIBUTES { 'header' = write_header('x-event', 'event') } | write_header                     |
      | 1     | RESOURCE { 'service.name' = input.body }                   | RESOURCE values must be literal  |
      | 3     | RESOURCE { 'service.name' = input.body }                   | RESOURCE values must be literal  |
      | 1     | ATTRIBUTES { 'opaque' = input.raw }                        | ATTRIBUTES key 'opaque' requires |
      | 3     | ATTRIBUTES { 'opaque' = input.raw }                        | ATTRIBUTES key 'opaque' requires |

  Scenario Outline: An OTEL histogram field requires its declared exact type on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (event_ts DATETIME, count U64, buckets <counts>, bounds <bounds>, signed I64);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE OTEL CLIENT destination CONFIG {
        'endpoint' = 'http://127.0.0.1:1', 'protocol' = 'grpc', 'timeout_ms' = 5000
      };
      """
    When these Plexus statements fail with "VALUES key '<key>' requires <type>, found Int64"
      """
      CREATE OTEL METRICS EMITTER outgoing FROM events TO destination
        METRIC 'events' UNIT '1' HISTOGRAM CUMULATIVE
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { time = input.event_ts, count = <count>,
          bucket_counts = input.buckets, explicit_bounds = input.bounds <extra> }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """

    Examples:
      | nodes | key   | type       | count        | extra                | counts   | bounds   |
      | 1     | count | U64        | input.signed |                      | VEC<U64> | VEC<F64> |
      | 3     | count | U64        | input.signed |                      | VEC<U64> | VEC<F64> |
      | 1     | sum   | F32 or F64 | input.count  | , sum = input.signed | VEC<U64> | VEC<F64> |
      | 3     | sum   | F32 or F64 | input.count  | , sum = input.signed | VEC<U64> | VEC<F64> |
      | 1     | min   | F32 or F64 | input.count  | , min = input.signed | VEC<U64> | VEC<F64> |
      | 3     | min   | F32 or F64 | input.count  | , min = input.signed | VEC<U64> | VEC<F64> |
      | 1     | max   | F32 or F64 | input.count  | , max = input.signed | VEC<U64> | VEC<F64> |
      | 3     | max   | F32 or F64 | input.count  | , max = input.signed | VEC<U64> | VEC<F64> |

  Scenario Outline: An OTEL client requires its export deadline on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements fail with "missing required client config key 'timeout_ms'"
      """
      CREATE OTEL CLIENT destination CONFIG {
        'endpoint' = 'http://127.0.0.1:1', 'protocol' = '<protocol>'
      };
      """

    Examples:
      | nodes | protocol      |
      | 1     | grpc          |
      | 3     | grpc          |
      | 1     | http/protobuf |
      | 3     | http/protobuf |

  Scenario Outline: OTEL refuses an unsupported publication mode on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements fail with "ACK"
      """
      CREATE OTEL <signal> EMITTER outgoing FROM events TO destination <metric>
        MODE NO ACK VALUES { time = now(), body = 'event' }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """

    Examples:
      | nodes | signal  | metric                         |
      | 1     | LOGS    |                                |
      | 3     | LOGS    |                                |
      | 1     | TRACES  |                                |
      | 3     | TRACES  |                                |
      | 1     | METRICS | METRIC 'events' UNIT '1' GAUGE |
      | 3     | METRICS | METRIC 'events' UNIT '1' GAUGE |

  Scenario Outline: OTEL VALUES accepts unquoted lower-case keys and rejects wrong, upper-case, repeated, and quoted keys on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (
        event_ts DATETIME,
        started_at DATETIME,
        body STRING,
        trace_id STRING,
        span_id STRING,
        amount F64,
        count U64 <extra_fields>
      );
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE OTEL CLIENT destination CONFIG {
        'endpoint' = 'http://127.0.0.1:1', 'protocol' = 'grpc', 'timeout_ms' = 5000
      };
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE OTEL <signal> EMITTER outgoing FROM events TO destination <metric>
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { <valid_values> }
        ATTRIBUTES { 'service.env' = 'prod' }
        RESOURCE { 'service.name' = 'nervix' }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      SHOW CREATE EMITTER outgoing;
      """
    Then the last command output contains
      """
      <canonical_fragment>
      """
    And the last command output contains
      """
      'service.env' = 'prod'
      """
    When these Plexus statements are executed on the leader node
      """
      ALTER OTEL <signal> EMITTER outgoing SET TO destination <metric>
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { <valid_values> };
      """
    And these Plexus statements fail with "found <wrong_key>"
      """
      CREATE OTEL <signal> EMITTER wrong_key FROM events TO destination <metric>
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { <wrong_key> = input.event_ts }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "found <upper_key>"
      """
      CREATE OTEL <signal> EMITTER upper_key FROM events TO destination <metric>
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { <upper_key> = input.event_ts }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "duplicate VALUES key '<dup_key>'"
      """
      CREATE OTEL <signal> EMITTER dup_key FROM events TO destination <metric>
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { <dup_values> }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "found \"<dup_key>\""
      """
      CREATE OTEL <signal> EMITTER quoted_key FROM events TO destination <metric>
        MODE ACK RETRY POLICY BACKOFF 10ms MAX 1s
        VALUES { '<dup_key>' = input.event_ts }
        BATCH MAX MESSAGES 100 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """

    Examples:
      | nodes | signal  | metric                                        | extra_fields                        | valid_values                                                                                                                    | canonical_fragment            | wrong_key      | upper_key  | dup_key  | dup_values                                                      |
      | 1     | LOGS    |                                               |                                     | time = input.event_ts, severity_text = 'INFO', body = input.body                                                                | severity_text = 'INFO'        | parent_span_id | TIME       | time     | time = input.event_ts, time = input.started_at                  |
      | 3     | LOGS    |                                               |                                     | time = input.event_ts, severity_text = 'INFO', body = input.body                                                                | severity_text = 'INFO'        | parent_span_id | TIME       | time     | time = input.event_ts, time = input.started_at                  |
      | 1     | TRACES  |                                               |                                     | trace_id = input.trace_id, span_id = input.span_id, name = input.body, start_time = input.started_at, end_time = input.event_ts | trace_id = input.trace_id     | severity_text  | TRACE_ID   | trace_id | trace_id = input.trace_id, trace_id = input.span_id             |
      | 3     | TRACES  |                                               |                                     | trace_id = input.trace_id, span_id = input.span_id, name = input.body, start_time = input.started_at, end_time = input.event_ts | trace_id = input.trace_id     | severity_text  | TRACE_ID   | trace_id | trace_id = input.trace_id, trace_id = input.span_id             |
      | 1     | METRICS | METRIC 'events' UNIT '1' GAUGE                |                                     | time = input.event_ts, value = input.amount                                                                                     | value = input.amount          | count          | VALUE      | value    | time = input.event_ts, value = input.amount, value = 1.0        |
      | 3     | METRICS | METRIC 'events' UNIT '1' GAUGE                |                                     | time = input.event_ts, value = input.amount                                                                                     | value = input.amount          | count          | VALUE      | value    | time = input.event_ts, value = input.amount, value = 1.0        |
      | 1     | METRICS | METRIC 'events' UNIT '1' SUM MONOTONIC DELTA  |                                     | time = input.event_ts, start_time = input.started_at, value = input.amount                                                      | start_time = input.started_at | bucket_counts  | START_TIME | time     | time = input.event_ts, time = input.started_at                  |
      | 3     | METRICS | METRIC 'events' UNIT '1' SUM MONOTONIC DELTA  |                                     | time = input.event_ts, start_time = input.started_at, value = input.amount                                                      | start_time = input.started_at | bucket_counts  | START_TIME | time     | time = input.event_ts, time = input.started_at                  |
      | 1     | METRICS | METRIC 'events' UNIT '1' HISTOGRAM CUMULATIVE | , buckets VEC<U64>, bounds VEC<F64> | time = input.event_ts, count = input.count, bucket_counts = input.buckets, explicit_bounds = input.bounds                       | bucket_counts = input.buckets | value          | COUNT      | count    | time = input.event_ts, count = input.count, count = input.count |
      | 3     | METRICS | METRIC 'events' UNIT '1' HISTOGRAM CUMULATIVE | , buckets VEC<U64>, bounds VEC<F64> | time = input.event_ts, count = input.count, bucket_counts = input.buckets, explicit_bounds = input.bounds                       | bucket_counts = input.buckets | value          | COUNT      | count    | time = input.event_ts, count = input.count, count = input.count |
