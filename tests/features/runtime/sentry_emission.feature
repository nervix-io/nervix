Feature: Sentry emission
  @sentry_declarations
  Scenario Outline: Sentry declares its platform and uses it for events without a platform
    Given HTTP receiver "sentry" is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA declared_event (message STRING);
      CREATE JAQ JSON CODEC declared_codec TO SCHEMA declared_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.' ON EMITTING '.';
      CREATE RELAY errors SCHEMA declared_event UNPARAMETRIZED;
      CREATE VHOST edge sentry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT error_ingress ON edge PATH '/errors';
      CREATE HTTP ENDPOINT INGESTOR error_ingestor
        FROM error_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING declared_codec
        TO errors INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SENTRY CLIENT sentry_main CONFIG {
        'dsn' = 'http://public@127.0.0.1:{{http_receiver_port.sentry}}/1',
        'timeout_ms' = 5000
      };
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SENTRY EVENT EMITTER sentry_errors FROM errors
        TO sentry_main <option> MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING declared_codec INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      DESCRIBE EMITTER sentry_errors;
      """
    Then the last command output contains
      """
      PLATFORM <declared>
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE EMITTER sentry_errors;
      """
    Then the last command output contains
      """
      TO sentry_main
      """
    And the last command output contains
      """
      <canonical>
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And http payload is posted to host "sentry-{{test_id}}.example.com" path "/errors"
      """
      {"message":"declared platform"}
      """
    Then HTTP receiver "sentry" eventually receives at least 1 requests
    And Sentry receiver "sentry" recorded 1 distinct event across 1 attempts
      """
      {"message":"declared platform","platform":<platform>}
      """

    Examples:
      | cluster_size | option            | platform | declared | canonical         |
      | 1            |                   | "other"  | other    | MODE ACK          |
      | 3            |                   | "other"  | other    | MODE ACK          |
      | 1            | PLATFORM 'python' | "python" | 'python' | PLATFORM 'python' |
      | 3            | PLATFORM 'python' | "python" | 'python' | PLATFORM 'python' |

  @sentry_declarations
  Scenario Outline: Sentry refuses an invalid client configuration before opening a connection
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "<diagnostic>"
      """
      CREATE SENTRY CLIENT checked CONFIG { <config> };
      """
    Then the last command error does not contain
      """
      private-sentry-key
      """

    Examples:
      | cluster_size | config                                                                                                       | diagnostic                                                |
      | 1            | 'dsn' = 'https://private-sentry-key@sentry.invalid/', 'timeout_ms' = 5000                                    | invalid client config key 'dsn'                           |
      | 3            | 'dsn' = 'https://private-sentry-key@sentry.invalid/', 'timeout_ms' = 5000                                    | invalid client config key 'dsn'                           |
      | 1            | 'dsn' = '{{ "https://private-sentry-key@sentry.invalid/" }}', 'timeout_ms' = 5000                            | invalid client config key 'dsn'                           |
      | 3            | 'dsn' = '{{ "https://private-sentry-key@sentry.invalid/" }}', 'timeout_ms' = 5000                            | invalid client config key 'dsn'                           |
      | 1            | 'dsn' = 'https://private-sentry-key@sentry.invalid/1'                                                        | missing required client config key 'timeout_ms'           |
      | 3            | 'dsn' = 'https://private-sentry-key@sentry.invalid/1'                                                        | missing required client config key 'timeout_ms'           |
      | 1            | 'dsn' = 'https://private-sentry-key@sentry.invalid/1', 'timeout_ms' = 5000, 'extra' = 'x'                    | unknown client config key 'extra'                         |
      | 3            | 'dsn' = 'https://private-sentry-key@sentry.invalid/1', 'timeout_ms' = 5000, 'extra' = 'x'                    | unknown client config key 'extra'                         |
      | 1            | 'dsn' = 'https://private-sentry-key@sentry.invalid/1', 'timeout_ms' = 5000, 'tls_cert_file' = '/missing.pem' | client config key 'tls_cert_file' requires 'tls_key_file' |
      | 3            | 'dsn' = 'https://private-sentry-key@sentry.invalid/1', 'timeout_ms' = 5000, 'tls_cert_file' = '/missing.pem' | client config key 'tls_cert_file' requires 'tls_key_file' |

  @domain_execution_time
  Scenario Outline: Sentry emitter publishes codec JSON as authenticated event envelopes
    Given Sentry is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And cluster peers are addressed by "DNS names"
    And a <cluster_size> node nervix cluster is started
    And the Sentry endpoint is published under fixture DNS
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA error_event (
        message STRING,
        level STRING,
        environment STRING
      );
      CREATE WIRE JSON SCHEMA error_event_wire MODE STRICT (
        message string,
        level string,
        environment string
      );
      CREATE WIRE JSON CODEC error_event_codec
      FROM WIRE SCHEMA error_event_wire
      TO SCHEMA error_event;
      CREATE RELAY errors SCHEMA error_event UNPARAMETRIZED;
      CREATE VHOST edge sentry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT error_ingress
      ON edge
      PATH '/errors';
      CREATE HTTP ENDPOINT INGESTOR error_ingestor
      FROM error_ingress MODE NO ACK
      ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING error_event_codec
      TIMESTAMP NOW
      TO errors
      INHERIT ALL
      UNPARAMETRIZED
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB
      ON GENERAL ERROR LOG;
      CREATE SENTRY CLIENT sentry_main
      CONFIG {
        'dsn' = '{{sentry_dns_dsn}}',
        'timeout_ms' = 5000
      };
      CREATE SENTRY EVENT EMITTER sentry_errors
      FROM errors
      TO sentry_main MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING error_event_codec
      INHERIT ALL
      SET environment = CASE
        WHEN now() < ('2001-01-01T00:00:00Z' AS DATETIME) THEN input.environment
        ELSE 'physical-time'
      END
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB
      ON GENERAL ERROR LOG;
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    And http payload is posted to host "sentry-{{test_id}}.example.com" path "/errors"
      """
      {"message":"database unavailable","level":"error","environment":"{{test_id}}"}
      """
    Then Sentry eventually receives an event
      """
      {"message":"database unavailable","level":"error","environment":"{{test_id}}"}
      """
    And the Sentry event timestamp is before "2001-01-01T00:00:00Z"
    And the DNS fixture eventually receives a question for "sentry.nervix.test"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @sentry_refusal
  Scenario Outline: An event Sentry refuses routes its record with the HTTP status Sentry answered
    Given HTTP receiver "sentry" is running
    And HTTP receiver "sentry" answers with
      """
      respond <status>; header Retry-After: 3600
      """
    And HTTP receiver "sentry" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA refused_event (message STRING, environment STRING);
      CREATE SCHEMA rejected_event (
        message STRING, error_code STRING, operation STRING, external_code STRING OPTIONAL
      );
      CREATE JAQ JSON CODEC refused_ingest TO SCHEMA refused_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC refused_codec TO SCHEMA refused_event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY errors SCHEMA refused_event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE VHOST edge sentry-refusal-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT error_ingress ON edge PATH '/errors';
      CREATE HTTP ENDPOINT INGESTOR error_ingestor
        FROM error_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING refused_ingest
        TO errors INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SENTRY CLIENT sentry_main CONFIG {
        'dsn' = 'http://public@127.0.0.1:{{http_receiver_port.sentry}}/1',
        'timeout_ms' = 5000
      };
      CREATE SENTRY EVENT EMITTER sentry_errors FROM errors
        TO sentry_main MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING refused_codec INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_events
          SET message = input.message,
              error_code = error.class,
              operation = error.operation,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    And http payload is posted to host "sentry-refusal-{{test_id}}.example.com" path "/errors"
      """
      [{"message":"refused event","environment":"{{test_id}}"}]
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      "message":"refused event" | "error_code":"<class>" | "operation":"publish" | "external_code":"<status>"
      """
    And HTTP receiver "sentry" has captured exactly 1 requests

    Examples:
      | cluster_size | status | class             |
      | 1            | 400    | refused           |
      | 3            | 400    | refused           |
      | 1            | 413    | destination_limit |
      | 3            | 413    | destination_limit |
      | 1            | 422    | refused           |
      | 3            | 422    | refused           |

  @sentry_retry_envelope
  Scenario Outline: Sentry retries send the same prepared envelope and distinct payloads get distinct ids
    Given HTTP receiver "sentry" is running
    And HTTP receiver "sentry" answers with
      """
      respond 503
      respond 200
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA retry_event (message STRING, environment STRING);
      CREATE JAQ JSON CODEC retry_ingest TO SCHEMA retry_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC retry_codec TO SCHEMA retry_event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.' ON EMITTING BATCH '.[0]';
      CREATE RELAY errors SCHEMA retry_event UNPARAMETRIZED;
      CREATE VHOST edge sentry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT error_ingress ON edge PATH '/errors';
      CREATE HTTP ENDPOINT INGESTOR error_ingestor
        FROM error_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING retry_ingest
        TO errors INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SENTRY CLIENT sentry_main CONFIG {
        'dsn' = 'http://public@127.0.0.1:{{http_receiver_port.sentry}}/1',
        'timeout_ms' = 5000
      };
      CREATE SENTRY EVENT EMITTER sentry_errors FROM errors
        TO sentry_main MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING retry_codec INHERIT ALL
        <batch>
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "sentry-{{test_id}}.example.com" path "/errors"
      """
      [{"message":"retry me","environment":"{{test_id}}"}]
      """
    Then HTTP receiver "sentry" eventually receives at least 2 requests
    And HTTP receiver "sentry" request 2 repeats the body of request 1
    And Sentry receiver "sentry" recorded 1 distinct event across 2 attempts
      """
      {"message":"retry me","environment":"{{test_id}}","platform":"other"}
      """
    When http payload is posted to host "sentry-{{test_id}}.example.com" path "/errors"
      """
      [{"message":"retry me","environment":"{{test_id}}"}]
      """
    Then HTTP receiver "sentry" eventually receives at least 3 requests
    And Sentry receiver "sentry" recorded 2 distinct events across 3 attempts
      """
      {"message":"retry me","environment":"{{test_id}}","platform":"other"}
      """

    Examples:
      | cluster_size | batch                                |
      | 1            |                                      |
      | 3            |                                      |
      | 1            | BATCH MAX MESSAGES 10 MAX SIZE 64KiB |
      | 3            | BATCH MAX MESSAGES 10 MAX SIZE 64KiB |

  @sentry_retry_envelope
  Scenario Outline: Sentry retries preserve the supplied event id spelling
    Given HTTP receiver "sentry" is running
    And HTTP receiver "sentry" answers with
      """
      respond 503
      respond 200
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA retry_event (message STRING, environment STRING, event_id STRING, timestamp STRING, platform STRING);
      CREATE JAQ JSON CODEC retry_ingest TO SCHEMA retry_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC retry_codec TO SCHEMA retry_event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.' ON EMITTING BATCH '.[0]';
      CREATE RELAY errors SCHEMA retry_event UNPARAMETRIZED;
      CREATE VHOST edge sentry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT error_ingress ON edge PATH '/errors';
      CREATE HTTP ENDPOINT INGESTOR error_ingestor
        FROM error_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING retry_ingest
        TO errors INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SENTRY CLIENT sentry_main CONFIG {
        'dsn' = 'http://public@127.0.0.1:{{http_receiver_port.sentry}}/1',
        'timeout_ms' = 5000
      };
      CREATE SENTRY EVENT EMITTER sentry_errors FROM errors
        TO sentry_main MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING retry_codec INHERIT ALL

        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "sentry-{{test_id}}.example.com" path "/errors"
      """
      [{"message":"supplied id","environment":"{{test_id}}","event_id":"<event_id>","timestamp":"2000-01-01T00:00:00Z","platform":"rust"}]
      """
    Then HTTP receiver "sentry" eventually receives at least 2 requests
    And HTTP receiver "sentry" request 2 repeats the body of request 1
    And Sentry receiver "sentry" recorded 1 distinct event across 2 attempts
      """
      {"message":"supplied id","environment":"{{test_id}}","event_id":"<event_id>","timestamp":"2000-01-01T00:00:00Z","platform":"rust"}
      """

    Examples:
      | cluster_size | event_id                             |
      | 1            | 12345678123456781234567812345678     |
      | 3            | 12345678123456781234567812345678     |
      | 1            | 12345678-1234-5678-1234-567812345678 |
      | 3            | 12345678-1234-5678-1234-567812345678 |

  # The receiver holds the first envelope, so the node has built the client that sent it. The
  # emitter's TLS files are gone before the receiver refuses that envelope with a 503, so a client
  # built again for the retry would find no certificate authority to trust and never send it.
  @sentry_retained_client
  Scenario Outline: A Sentry emitter keeps its client through a refused envelope and never reads its TLS files again, on <cluster_size> nodes
    Given HTTPS receiver "sentry" is running with a certificate for "127.0.0.1"
    And HTTP receiver "sentry" answers with
      """
      hold response until released
      respond 200
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And constructions of emitter "sentry_errors" are observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has the TLS files of HTTP receiver "sentry" in resource directory "sentry_tls"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA retained_event (message STRING, environment STRING);
      CREATE JAQ JSON CODEC retained_ingest TO SCHEMA retained_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC retained_codec TO SCHEMA retained_event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.' ON EMITTING BATCH '.[0]';
      CREATE RELAY errors SCHEMA retained_event UNPARAMETRIZED;
      CREATE VHOST edge sentry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT error_ingress ON edge PATH '/errors';
      CREATE HTTP ENDPOINT INGESTOR error_ingestor
        FROM error_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING retained_ingest
        TO errors INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SENTRY CLIENT sentry_main CONFIG {
        'dsn' = 'https://public@127.0.0.1:{{http_receiver_port.sentry}}/1',
        'timeout_ms' = 30000,
        'tls_ca_file' = '{{sentry_tls}}/ca.pem'
      };
      CREATE SENTRY EVENT EMITTER sentry_errors FROM errors
        TO sentry_main MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING retained_codec INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "sentry-{{test_id}}.example.com" path "/errors"
      """
      [{"message":"refused once","environment":"{{test_id}}"}]
      """
    Then HTTP receiver "sentry" eventually receives at least 1 request
    When the files of resource directory "sentry_tls" are removed
    And HTTP receiver "sentry" releases its held responses with "respond 503"
    Then HTTP receiver "sentry" eventually receives at least 2 requests
    And HTTP receiver "sentry" request 2 repeats the body of request 1
    And Sentry receiver "sentry" recorded 1 distinct event across 2 attempts
      """
      {"message":"refused once","environment":"{{test_id}}","platform":"other"}
      """
    And emitter "sentry_errors" has been constructed exactly 1 time

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Sentry answers every envelope of a project it refuses with the status that names why. The second
  # attempt is held unanswered, so what the first answer left is still shown. The answer asks for an
  # hour's wait by both of Sentry's headers, which only a temporary failure's answer can ask for.
  @sentry_outcomes
  Scenario Outline: A Sentry emitter answered <status> keeps its event, shows the answer as <status_line> and sends the event again
    Given HTTP receiver "sentry" is running
    And HTTP receiver "sentry" answers with
      """
      respond <status>; header Retry-After: 3600; header X-Sentry-Rate-Limits: 3600:error:organization
      hold response until released
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA declared_event (message STRING);
      CREATE JAQ JSON CODEC declared_codec TO SCHEMA declared_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.' ON EMITTING '.';
      CREATE RELAY errors SCHEMA declared_event UNPARAMETRIZED;
      CREATE VHOST edge sentry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT error_ingress ON edge PATH '/errors';
      CREATE HTTP ENDPOINT INGESTOR error_ingestor
        FROM error_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING declared_codec
        TO errors INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SENTRY CLIENT sentry_main CONFIG {
        'dsn' = 'http://public@127.0.0.1:{{http_receiver_port.sentry}}/1',
        'timeout_ms' = 60000
      };
      CREATE SENTRY EVENT EMITTER sentry_errors FROM errors
        TO sentry_main MODE ACK RETRY POLICY BACKOFF 100ms MAX 3s
        ENCODE USING declared_codec INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    When http payload is posted to host "sentry-{{test_id}}.example.com" path "/errors"
      """
      {"message":"kept"}
      """
    Then HTTP receiver "sentry" eventually receives at least 2 requests
    And HTTP receiver "sentry" request 2 arrived at least "<first_retry_min>" after request 1
    And within "30s" DESCRIBE EMITTER "sentry_errors" on the leader node contains
      """
      <status_line>: Sentry envelope request returned HTTP status <answer>
      """
    And the last command output owner is saved as placeholder "sentry_owner"
    And the last command output contains
      """
      reconnect backoff: <reconnect_backoff>
      """
    And the last command output contains
      """
      server back-off: <server_backoff>
      """
    And node "{{sentry_owner}}" observability metric "nervix_emitter_publish_attempts_total" with labels eventually equals 1
      """
      emitter="sentry_errors"
      connector="SENTRY"
      entity="EVENT"
      operation="publish"
      outcome="<attempt_outcome>"
      """
    When HTTP receiver "sentry" releases its held responses with "respond 200"
    Then within "30s" DESCRIBE EMITTER "sentry_errors" on the leader node contains
      """
      <status_line>: -
      """
    And HTTP receiver "sentry" request 2 repeats request 1
    And Sentry receiver "sentry" recorded 1 distinct event across 2 attempts
      """
      {"message":"kept"}
      """

    Examples:
      | cluster_size | status | status_line     | answer                    | server_backoff | attempt_outcome | first_retry_min | reconnect_backoff |
      | 1            | 401    | misconfigured   | 401 Unauthorized          | -              | misconfigured   | 80ms            | 100ms             |
      | 3            | 401    | misconfigured   | 401 Unauthorized          | -              | misconfigured   | 80ms            | 100ms             |
      | 1            | 403    | misconfigured   | 403 Forbidden             | -              | misconfigured   | 80ms            | 100ms             |
      | 3            | 403    | misconfigured   | 403 Forbidden             | -              | misconfigured   | 80ms            | 100ms             |
      | 1            | 404    | misconfigured   | 404 Not Found             | -              | misconfigured   | 80ms            | 100ms             |
      | 3            | 404    | misconfigured   | 404 Not Found             | -              | misconfigured   | 80ms            | 100ms             |
      | 1            | 302    | transient error | 302 Found                 | Retry-After 1h | transient       | 3s              | 3s                |
      | 3            | 302    | transient error | 302 Found                 | Retry-After 1h | transient       | 3s              | 3s                |
      | 1            | 429    | transient error | 429 Too Many Requests     | Retry-After 1h | transient       | 3s              | 3s                |
      | 3            | 429    | transient error | 429 Too Many Requests     | Retry-After 1h | transient       | 3s              | 3s                |
      | 1            | 500    | transient error | 500 Internal Server Error | Retry-After 1h | transient       | 3s              | 3s                |
      | 3            | 500    | transient error | 500 Internal Server Error | Retry-After 1h | transient       | 3s              | 3s                |

  # An alteration first drains what the emitter holds, which an emitter whose project refuses it cannot
  # do. Once GIVE UP AFTER failed the refused event, the client is replaced in a transaction, the way
  # any part of a client is changed.
  @sentry_outcomes
  Scenario Outline: A Sentry emitter whose key is refused gives its event up with the status and sends the next one once its client names an accepted key
    Given HTTP receiver "refusing" is running
    And HTTP receiver "refusing" answers unscripted requests with "respond 401"
    And HTTP receiver "accepting" is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA declared_event (message STRING);
      CREATE SCHEMA failed_event (
        message STRING, error_code STRING, operation STRING, cause STRING,
        external_code STRING OPTIONAL
      );
      CREATE JAQ JSON CODEC declared_codec TO SCHEMA declared_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.' ON EMITTING '.';
      CREATE RELAY errors SCHEMA declared_event UNPARAMETRIZED;
      CREATE RELAY failed_events SCHEMA failed_event UNPARAMETRIZED;
      CREATE VHOST edge sentry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT error_ingress ON edge PATH '/errors';
      CREATE HTTP ENDPOINT INGESTOR error_ingestor
        FROM error_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING declared_codec
        TO errors INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SENTRY CLIENT sentry_main CONFIG {
        'dsn' = 'http://revoked@127.0.0.1:{{http_receiver_port.refusing}}/1',
        'timeout_ms' = 5000
      };
      CREATE SENTRY EVENT EMITTER sentry_errors FROM errors
        TO sentry_main MODE ACK RETRY POLICY BACKOFF 100ms MAX 500ms GIVE UP AFTER 2s
        ENCODE USING declared_codec INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events
          SET message = input.message,
              error_code = error.class,
              operation = error.operation,
              cause = error.message,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION failed_events_subscription TO failed_events;
      START;
      """
    When http payload is posted to host "sentry-{{test_id}}.example.com" path "/errors"
      """
      {"message":"refused"}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      "message":"refused" | "error_code":"unavailable" | "operation":"publish" | Sentry envelope request returned HTTP status 401 Unauthorized | "external_code":"401"
      """
    And within "30s" DESCRIBE EMITTER "sentry_errors" on the leader node contains
      """
      owner:
      """
    And the last command output owner is saved as placeholder "sentry_owner"
    And node "{{sentry_owner}}" observability metric "nervix_emitter_publish_attempts_total" with labels eventually reaches at least 1
      """
      emitter="sentry_errors"
      connector="SENTRY"
      entity="EVENT"
      operation="publish"
      outcome="misconfigured"
      """
    Given client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      DROP CLIENT sentry_main;
      CREATE SENTRY CLIENT sentry_main CONFIG {
        'dsn' = 'http://accepted@127.0.0.1:{{http_receiver_port.accepting}}/1',
        'timeout_ms' = 5000
      };
      """
    And client "operator" executes these Plexus commands
      """
      COMMIT;
      """
    And http payload is posted to host "sentry-{{test_id}}.example.com" path "/errors"
      """
      {"message":"accepted"}
      """
    Then HTTP receiver "accepting" eventually receives at least 1 request
    And Sentry receiver "accepting" recorded 1 distinct event across 1 attempt
      """
      {"message":"accepted"}
      """
    And within "30s" DESCRIBE EMITTER "sentry_errors" on the leader node contains
      """
      transient error: -
      """
    And the last command output contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @sentry_backoff_hints
  Scenario Outline: A Sentry emitter waits the back-off its answer names, <case>, and only up to MAX
    Given HTTP receiver "sentry" is running
    And HTTP receiver "sentry" answers with
      """
      <response>
      """
    And HTTP receiver "sentry" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA declared_event (message STRING);
      CREATE JAQ JSON CODEC declared_codec TO SCHEMA declared_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.' ON EMITTING '.';
      CREATE RELAY errors SCHEMA declared_event UNPARAMETRIZED;
      CREATE VHOST edge sentry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT error_ingress ON edge PATH '/errors';
      CREATE HTTP ENDPOINT INGESTOR error_ingestor
        FROM error_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING declared_codec
        TO errors INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SENTRY CLIENT sentry_main CONFIG {
        'dsn' = 'http://public@127.0.0.1:{{http_receiver_port.sentry}}/1',
        'timeout_ms' = 5000
      };
      CREATE SENTRY EVENT EMITTER sentry_errors FROM errors
        TO sentry_main MODE ACK RETRY POLICY BACKOFF 100ms MAX 3s
        ENCODE USING declared_codec INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    When http payload is posted to host "sentry-{{test_id}}.example.com" path "/errors"
      """
      {"message":"rate limited"}
      """
    Then HTTP receiver "sentry" eventually receives at least 2 requests
    And HTTP receiver "sentry" request 2 arrived at least "<minimum_gap>" after request 1
    And Sentry receiver "sentry" recorded 1 distinct event across 2 attempts
      """
      {"message":"rate limited"}
      """

    Examples:
      | cluster_size | case                                  | response                                                        | minimum_gap |
      | 1            | from its rate limits                  | respond 429; header X-Sentry-Rate-Limits: 2:error:organization  | 2s          |
      | 3            | from its rate limits                  | respond 429; header X-Sentry-Rate-Limits: 2:error:organization  | 2s          |
      | 1            | when its Retry-After asks for an hour | respond 429; header Retry-After: 3600                           | 3s          |
      | 3            | when its Retry-After asks for an hour | respond 429; header Retry-After: 3600                           | 3s          |
      | 1            | never for a fractional Retry-After    | respond 429; header Retry-After: 3600.5                         | 100ms       |
      | 3            | never for a fractional Retry-After    | respond 429; header Retry-After: 3600.5                         | 100ms       |
      | 1            | never for a repeated Retry-After      | respond 429; header Retry-After: 3600; header Retry-After: 3600 | 100ms       |
      | 3            | never for a repeated Retry-After      | respond 429; header Retry-After: 3600; header Retry-After: 3600 | 100ms       |
