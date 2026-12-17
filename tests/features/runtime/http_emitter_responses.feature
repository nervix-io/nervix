Feature: HTTP REQUEST emitter response classification
  One HTTP request is sent for each eligible relay record. The emitter answers a definitive
  refusal through the error arms and continues with later records.

  @http_emitter_responses
  Scenario Outline: HTTP terminal response <status> rejects only its record
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond <status>; header Location: /not-followed
      respond 204
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE SCHEMA rejected_request (
        event_id STRING, code STRING, operation STRING, message STRING,
        external_code STRING OPTIONAL
      );
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE RELAY rejected_requests SCHEMA rejected_request UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api
          METHOD 'POST'
          PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_requests
          SET event_id = input.event_id,
              code = error.class,
              operation = error.operation,
              message = error.message,
              external_code = error.external_code;
      CREATE SUBSCRIPTION rejected_requests_subscription TO rejected_requests;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      "event_id":"1" | "code":"<class>" | "operation":"publish" | "message":"HTTP endpoint answered with status <status>" | "external_code":"<status>"
      """
    And HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"event_id": "1"}
      """
    And HTTP receiver "api" request 2 is
      """
      POST /events

      {"event_id": "2"}
      """
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size | status | class             |
      | 1            | 101    | refused           |
      | 3            | 101    | refused           |
      | 1            | 301    | refused           |
      | 3            | 301    | refused           |
      | 1            | 304    | refused           |
      | 3            | 304    | refused           |
      | 1            | 400    | refused           |
      | 3            | 400    | refused           |
      | 1            | 404    | refused           |
      | 3            | 404    | refused           |
      | 1            | 409    | refused           |
      | 3            | 409    | refused           |
      | 1            | 413    | destination_limit |
      | 3            | 413    | destination_limit |
      | 1            | 422    | refused           |
      | 3            | 422    | refused           |

  @http_emitter_responses
  Scenario Outline: HTTP retryable response <status> retains the current request and reports it while it is pending
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond <status>; header WWW-Authenticate: Basic realm=guarded
      hold response until released
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api
          METHOD 'POST'
          PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    # The retry is held unresolved, so the answer that left record 1 pending stays reported.
    And within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      <error_field>: HTTP endpoint answered with <failure> <status>
      """
    And the last command output owner is saved as placeholder "http_emitter_owner"
    And within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      reconnect backoff: <retry_backoff>
      """
    And node "{{http_emitter_owner}}" observability metric "nervix_emitter_publish_attempts_total" with labels eventually equals 1
      """
      emitter="published"
      connector="HTTP"
      entity="REQUEST"
      operation="publish"
      outcome="<attempt_outcome>"
      """
    When HTTP receiver "api" releases its held responses with "respond 204"
    Then HTTP receiver "api" eventually receives at least 3 requests
    And HTTP receiver "api" request 1 is
      """
      POST /events
      Accept: */*

      {"event_id": "1"}
      """
    And HTTP receiver "api" request 2 repeats request 1
    And HTTP receiver "api" request 2 arrived at least "<retry_gap>" after request 1
    And HTTP receiver "api" request 3 is
      """
      POST /events

      {"event_id": "2"}
      """
    And HTTP receiver "api" request 1 has no header "Accept-Encoding"
    And HTTP receiver "api" request 1 has no header "Content-Type"
    And HTTP receiver "api" has captured exactly 3 requests
    And within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size | status | error_field     | failure                                | retry_gap | retry_backoff | attempt_outcome |
      | 1            | 401    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 3            | 401    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 1            | 403    | misconfigured   | misconfigured status                   | 200ms     | 250ms         | misconfigured   |
      | 3            | 403    | misconfigured   | misconfigured status                   | 200ms     | 250ms         | misconfigured   |
      | 1            | 407    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 3            | 407    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 1            | 408    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 3            | 408    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 1            | 425    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 3            | 425    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 1            | 429    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 3            | 429    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 1            | 500    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 3            | 500    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 1            | 503    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 3            | 503    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 1            | 599    | transient error | retryable status                       | 200ms     | 250ms         | transient       |
      | 3            | 599    | transient error | retryable status                       | 200ms     | 250ms         | transient       |

  @http_emitter_responses
  Scenario Outline: Valid HTTP response headers <case> deliver without reading a body
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      <response>
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api
          METHOD 'POST'
          PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"event_id": "1"}
      """
    And HTTP receiver "api" request 2 is
      """
      POST /events

      {"event_id": "2"}
      """
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size | case                   | response                                            |
      | 1            | 200                    | respond 200                                         |
      | 3            | 200                    | respond 200                                         |
      | 1            | 202                    | respond 202                                         |
      | 3            | 202                    | respond 202                                         |
      | 1            | 204                    | respond 204                                         |
      | 3            | 204                    | respond 204                                         |
      | 1            | 100 fields             | respond 204; extra headers 100                      |
      | 3            | 100 fields             | respond 204; extra headers 100                      |
      | 1            | 256 KiB field          | respond 204; header value bytes 262144              |
      | 3            | 256 KiB field          | respond 204; header value bytes 262144              |
      | 1            | bounded interim fields | respond 204; interim 103; interim extra headers 100 |
      | 3            | bounded interim fields | respond 204; interim 103; interim extra headers 100 |

  @http_emitter_responses
  Scenario Outline: A successful response whose body <case> is neither awaited nor read to its end
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      <response>
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api
          METHOD 'POST'
          PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    # Complete successful headers deliver record 1, so record 2 follows at once and record 1 is
    # never sent again. The receiver can finish record 1's body only if its client reads it, and it
    # is the client that closes the connection instead.
    Then HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"event_id": "1"}
      """
    And HTTP receiver "api" request 2 is
      """
      POST /events

      {"event_id": "2"}
      """
    And HTTP receiver "api" eventually sees the client abandon at least 1 unfinished response
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size | case         | response                              |
      | 1            | stalls       | respond 200; body ignored; stall body |
      | 3            | stalls       | respond 200; body ignored; stall body |
      | 1            | holds 32 MiB | respond 200; body bytes 33554432      |
      | 3            | holds 32 MiB | respond 200; body bytes 33554432      |

  @http_emitter_responses
  Scenario Outline: Invalid HTTP response headers <case> fail the attempt before delivery and are reported while the request is pending
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      <response>
      hold response until released
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api
          METHOD 'POST'
          PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    # The retry is held unresolved, so the response that failed record 1's attempt stays reported.
    And within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      transient error: HTTP response header exchange failed: <failure>
      """
    When HTTP receiver "api" releases its held responses with "respond 204"
    Then HTTP receiver "api" eventually receives at least 3 requests
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"event_id": "1"}
      """
    And HTTP receiver "api" request 2 repeats request 1
    And HTTP receiver "api" request 3 is
      """
      POST /events

      {"event_id": "2"}
      """
    And HTTP receiver "api" has captured exactly 3 requests

    Examples:
      | cluster_size | case                       | response                                                    | failure                                                    |
      | 1            | 101 fields                 | respond 204; extra headers 101                              | message head is too large                                  |
      | 3            | 101 fields                 | respond 204; extra headers 101                              | message head is too large                                  |
      | 1            | 101 fields with status 200 | respond 200; extra headers 100                              | message head is too large                                  |
      | 3            | 101 fields with status 200 | respond 200; extra headers 100                              | message head is too large                                  |
      | 1            | oversized head             | respond 204; header value bytes 524288                      | message head is too large                                  |
      | 3            | oversized head             | respond 204; header value bytes 524288                      | message head is too large                                  |
      | 1            | 101 interim fields         | respond 204; interim 103; interim extra headers 101         | message head is too large                                  |
      | 3            | 101 interim fields         | respond 204; interim 103; interim extra headers 101         | message head is too large                                  |
      | 1            | oversized interim head     | respond 204; interim 103; interim header value bytes 524288 | message head is too large                                  |
      | 3            | oversized interim head     | respond 204; interim 103; interim header value bytes 524288 | message head is too large                                  |
      | 1            | malformed final framing    | respond 200; header Content-Length: nonsense                | invalid content-length parsed                              |
      | 3            | malformed final framing    | respond 200; header Content-Length: nonsense                | invalid content-length parsed                              |
      | 1            | malformed final name       | respond 200; header Bad Name: value                         | invalid HTTP header parsed                                 |
      | 3            | malformed final name       | respond 200; header Bad Name: value                         | invalid HTTP header parsed                                 |
      | 1            | outside the status range   | respond 600                                                 | HTTP response status 600 is outside the range HTTP defines |
      | 3            | outside the status range   | respond 600                                                 | HTTP response status 600 is outside the range HTTP defines |

  # The statement's ON RESPONSE arms, not a table in Nervix, say what each status means: these
  # arms deliver on 409, call 404 a wrong setup, retry 422 and refuse 503, each against what HTTP
  # would suggest.
  @http_emitter_responses
  Scenario Outline: A status the ON RESPONSE arms call OK delivers its record
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 409
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE SCHEMA rejected_request (
        event_id STRING, code STRING, operation STRING, message STRING,
        external_code STRING OPTIONAL
      );
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE RELAY rejected_requests SCHEMA rejected_request UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api
          METHOD 'POST'
          PATH '/events'
          ON RESPONSE 2xx, 409 OK
          ON RESPONSE 404 MISCONFIGURED
          ON RESPONSE 422 RETRY
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_requests
          SET event_id = input.event_id,
              code = error.class,
              operation = error.operation,
              message = error.message,
              external_code = error.external_code;
      CREATE SUBSCRIPTION rejected_requests_subscription TO rejected_requests;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    And within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      misconfigured: -
      """
    And the last command output owner is saved as placeholder "http_emitter_owner"
    And node "{{http_emitter_owner}}" observability metric "nervix_emitter_publish_attempts_total" with labels eventually equals 2
      """
      emitter="published"
      connector="HTTP"
      entity="REQUEST"
      operation="publish"
      outcome="succeeded"
      """
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"event_id": "1"}
      """
    And HTTP receiver "api" request 2 is
      """
      POST /events

      {"event_id": "2"}
      """
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_responses
  Scenario Outline: A status the ON RESPONSE arms refuse rejects only its record
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 503; header Retry-After: 30
      respond 204
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE SCHEMA rejected_request (
        event_id STRING, code STRING, operation STRING, message STRING,
        external_code STRING OPTIONAL
      );
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE RELAY rejected_requests SCHEMA rejected_request UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api
          METHOD 'POST'
          PATH '/events'
          ON RESPONSE 2xx, 409 OK
          ON RESPONSE 404 MISCONFIGURED
          ON RESPONSE 422 RETRY
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_requests
          SET event_id = input.event_id,
              code = error.class,
              operation = error.operation,
              message = error.message,
              external_code = error.external_code;
      CREATE SUBSCRIPTION rejected_requests_subscription TO rejected_requests;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      "event_id":"1" | "code":"refused" | "operation":"publish" | "message":"HTTP endpoint answered with status 503" | "external_code":"503"
      """
    And HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 2 is
      """
      POST /events

      {"event_id": "2"}
      """
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_responses
  Scenario Outline: A status the ON RESPONSE arms call <outcome> keeps its record until the endpoint accepts it
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond <status>
      hold response until released
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE SCHEMA rejected_request (
        event_id STRING, code STRING, operation STRING, message STRING,
        external_code STRING OPTIONAL
      );
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE RELAY rejected_requests SCHEMA rejected_request UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api
          METHOD 'POST'
          PATH '/events'
          ON RESPONSE 2xx, 409 OK
          ON RESPONSE 404 MISCONFIGURED
          ON RESPONSE 422 RETRY
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_requests
          SET event_id = input.event_id,
              code = error.class,
              operation = error.operation,
              message = error.message,
              external_code = error.external_code;
      CREATE SUBSCRIPTION rejected_requests_subscription TO rejected_requests;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    And within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      <error_field>: HTTP endpoint answered with <failure> <status>
      """
    When HTTP receiver "api" releases its held responses with "respond 204"
    Then HTTP receiver "api" eventually receives at least 3 requests
    And HTTP receiver "api" request 2 repeats request 1
    And HTTP receiver "api" request 3 is
      """
      POST /events

      {"event_id": "2"}
      """
    And HTTP receiver "api" has captured exactly 3 requests

    Examples:
      | cluster_size | status | outcome       | error_field     | failure              |
      | 1            | 404    | MISCONFIGURED | misconfigured   | misconfigured status |
      | 3            | 404    | MISCONFIGURED | misconfigured   | misconfigured status |
      | 1            | 422    | RETRY         | transient error | retryable status     |
      | 3            | 422    | RETRY         | transient error | retryable status     |
