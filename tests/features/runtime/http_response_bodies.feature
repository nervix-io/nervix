@http_response_bodies
Feature: HTTP response rules that read the body
  Some services answer 200 to every request and write the real result in the body. An ON RESPONSE arm
  with WHERE JAQ tests the body, read in the declared RESPONSE FORMAT within a declared size, and its
  CODE JAQ takes the service's own error code from it. An arm without a condition never reads a body.

  Scenario Outline: An answer whose body says the request failed refuses its record with the service's own code on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; body {"ok":false,"error":"channel_not_found"}
      respond 200; body {"ok":false,"error":"invalid_blocks"}
      respond 200; body {"ok":true}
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
        event_id STRING, arm STRING, code STRING, operation STRING, message STRING,
        external_code STRING OPTIONAL
      );
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE RELAY rejected_requests SCHEMA rejected_request UNPARAMETRIZED;
      CREATE VHOST edge http-bodies-{{test_id}}.example.com;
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
          PATH '/chat.postMessage'
          RESPONSE FORMAT JSON
          MAX RESPONSE SIZE 64KiB
          ON RESPONSE 502, 503 RETRY
          ON RESPONSE 200 WHERE JAQ '.ok == false and .error == "ratelimited"' RETRY
          ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON REFUSED ERROR WHERE error.external_code = 'channel_not_found' SEND TO rejected_requests
          SET event_id = input.event_id,
              arm = 'missing channel',
              code = error.class,
              operation = error.operation,
              message = error.message,
              external_code = error.external_code
        ON ANY ERROR SEND TO rejected_requests
          SET event_id = input.event_id,
              arm = 'any other',
              code = error.class,
              operation = error.operation,
              message = error.message,
              external_code = error.external_code;
      CREATE SUBSCRIPTION rejected_requests_subscription TO rejected_requests;
      START;
      """
    And http payload is posted to host "http-bodies-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"},{"event_id":"3"}]
      """
    Then within "20s" the relay subscription receives exactly one payload for each fragment set
      """
      "event_id":"1" | "arm":"missing channel" | "code":"refused" | "operation":"publish" | "message":"HTTP endpoint answered with status 200" | "external_code":"channel_not_found"
      "event_id":"2" | "arm":"any other" | "code":"refused" | "operation":"publish" | "message":"HTTP endpoint answered with status 200" | "external_code":"invalid_blocks"
      """
    And HTTP receiver "api" eventually receives at least 3 requests
    And HTTP receiver "api" request 3 is
      """
      POST /chat.postMessage

      {"event_id": "3"}
      """
    # The third answer says ok, so its record is delivered: it is neither refused nor sent again.
    And the relay subscription does not receive a payload within "2s"
    And HTTP receiver "api" has captured exactly 3 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An answer whose body the arms call <outcome> keeps its record and shows the service's own code on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; header Retry-After: <retry_after>; body {"ok":false,"error":"<error>"}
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
      CREATE VHOST edge http-bodies-{{test_id}}.example.com;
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
          PATH '/chat.postMessage'
          RESPONSE FORMAT JSON
          MAX RESPONSE SIZE 64KiB
          ON RESPONSE 200 WHERE JAQ '.error == "ratelimited"' RETRY CODE JAQ '.error'
          ON RESPONSE 200 WHERE JAQ '.error == "invalid_auth"' MISCONFIGURED CODE JAQ '.error'
          ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 10m
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-bodies-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    # The retry is held unresolved, so the answer that left record 1 pending stays reported.
    And within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      <error_field>: HTTP endpoint answered with <failure> status 200 and code '<error>'
      """
    # A RETRY answer waits for its Retry-After. A MISCONFIGURED one follows the retry policy alone:
    # its Retry-After of ten minutes would outlast this scenario.
    And HTTP receiver "api" request 2 arrived at least "<gap>" after request 1
    When HTTP receiver "api" releases its held responses with "respond 204"
    Then HTTP receiver "api" eventually receives at least 3 requests
    And HTTP receiver "api" request 2 repeats request 1
    And HTTP receiver "api" request 3 is
      """
      POST /chat.postMessage

      {"event_id": "2"}
      """
    And HTTP receiver "api" has captured exactly 3 requests

    Examples:
      | cluster_size | error        | retry_after | outcome       | error_field     | failure       | gap   |
      | 1            | ratelimited  | 2           | RETRY         | transient error | retryable     | 2s    |
      | 3            | ratelimited  | 2           | RETRY         | transient error | retryable     | 2s    |
      | 1            | invalid_auth | 600         | MISCONFIGURED | misconfigured   | misconfigured | 250ms |
      | 3            | invalid_auth | 600         | MISCONFIGURED | misconfigured   | misconfigured | 250ms |

  Scenario Outline: A record given up on carries the code its answers' bodies named on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "respond 200; body FAILED invalid_auth"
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
        event_id STRING, code STRING, operation STRING, external_code STRING OPTIONAL
      );
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE RELAY rejected_requests SCHEMA rejected_request UNPARAMETRIZED;
      CREATE VHOST edge http-bodies-{{test_id}}.example.com;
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
          RESPONSE FORMAT RAW
          MAX RESPONSE SIZE 1KiB
          ON RESPONSE 2xx WHERE JAQ 'startswith("FAILED")' MISCONFIGURED CODE JAQ 'split(" ")[1]'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 500ms GIVE UP AFTER 2s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_requests
          SET event_id = input.event_id,
              code = error.class,
              operation = error.operation,
              external_code = error.external_code;
      CREATE SUBSCRIPTION rejected_requests_subscription TO rejected_requests;
      START;
      """
    And http payload is posted to host "http-bodies-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"}]
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      "event_id":"1" | "code":"unavailable" | "operation":"publish" | "external_code":"invalid_auth"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An answer whose body is <case> refuses its record as <class> on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; <body>
      respond 200; body {"ok":true}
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
      CREATE VHOST edge http-bodies-{{test_id}}.example.com;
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
          RESPONSE FORMAT JSON
          MAX RESPONSE SIZE 1KiB
          ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error'
          ON RESPONSE 2xx OK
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
    And http payload is posted to host "http-bodies-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then within "20s" the relay subscription receives exactly one payload for each fragment set
      """
      "event_id":"1" | "code":"<class>" | "operation":"publish" | "message":"HTTP endpoint answered with status 200 and a body <message> | "external_code":"200"
      """
    And HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 2 is
      """
      POST /events

      {"event_id": "2"}
      """
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size | case                    | body                                           | class | message                                                         |
      | 1            | above MAX RESPONSE SIZE | body bytes 4096                                | limit | above MAX RESPONSE SIZE 1KiB"                                   |
      | 3            | above MAX RESPONSE SIZE | body bytes 4096                                | limit | above MAX RESPONSE SIZE 1KiB"                                   |
      | 1            | an HTML page            | body <html><h1>Service unavailable</h1></html> | codec | RESPONSE FORMAT JSON cannot read: failed to decode JSON payload |
      | 3            | an HTML page            | body <html><h1>Service unavailable</h1></html> | codec | RESPONSE FORMAT JSON cannot read: failed to decode JSON payload |

  Scenario Outline: The arms test a <format> body on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; body <body>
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
      CREATE SCHEMA rejected_request (event_id STRING, code STRING, external_code STRING OPTIONAL);
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE RELAY rejected_requests SCHEMA rejected_request UNPARAMETRIZED;
      CREATE VHOST edge http-bodies-{{test_id}}.example.com;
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
          RESPONSE FORMAT <format>
          MAX RESPONSE SIZE 1KiB
          ON RESPONSE 200 WHERE JAQ '<condition>' REFUSED CODE JAQ '<program>'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY RETRY
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_requests
          SET event_id = input.event_id, code = error.class, external_code = error.external_code;
      CREATE SUBSCRIPTION rejected_requests_subscription TO rejected_requests;
      START;
      """
    And http payload is posted to host "http-bodies-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then within "20s" the relay subscription receives exactly one payload for each fragment set
      """
      "event_id":"1" | "code":"refused" | "external_code":"E42"
      """
    And HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size | format | body                                 | condition             | program       |
      | 1            | YAML   | {ok: false, error: E42}              | .ok == false          | .error        |
      | 3            | YAML   | {ok: false, error: E42}              | .ok == false          | .error        |
      | 1            | TOML   | error = "E42"                        | .error != null        | .error        |
      | 3            | TOML   | error = "E42"                        | .error != null        | .error        |
      | 1            | XML    | <answer status="failed" code="E42"/> | .a.status == "failed" | .a.code       |
      | 3            | XML    | <answer status="failed" code="E42"/> | .a.status == "failed" | .a.code       |
      | 1            | RAW    | ERROR E42                            | startswith("ERROR")   | split(" ")[1] |
      | 3            | RAW    | ERROR E42                            | startswith("ERROR")   | split(" ")[1] |

  Scenario Outline: An HTTP emitter whose endpoint falls silent partway through the body its arms read is reported within idle_timeout_ms on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; part {"ok":; stall body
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
      CREATE VHOST edge http-bodies-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 120000, 'idle_timeout_ms' = 1000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api
          METHOD 'POST'
          PATH '/events'
          RESPONSE FORMAT JSON
          MAX RESPONSE SIZE 1KiB
          ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-bodies-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    And within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      waiting for the next bytes of the response body did not finish within idle_timeout_ms 1s
      """
    # What the service meant by the answer is unknown, so the record stays pending and is sent again.
    When HTTP receiver "api" releases its held responses with "respond 204"
    Then HTTP receiver "api" request 2 repeats request 1
    And within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      transient error: -
      """
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An answer an earlier arm names by its status alone is judged without its body on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 502; part {"ok":; stall body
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
      CREATE VHOST edge http-bodies-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 120000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api
          METHOD 'POST'
          PATH '/events'
          RESPONSE FORMAT JSON
          MAX RESPONSE SIZE 1KiB
          ON RESPONSE 502 RETRY
          ON RESPONSE 2xx, 5xx WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-bodies-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"}]
      """
    # Reading the stalled body would hold the attempt for its two-minute timeout_ms.
    Then within "30s" HTTP receiver "api" receives at least 2 requests
    And HTTP receiver "api" request 2 repeats request 1
    And HTTP receiver "api" eventually sees the client abandon at least 1 unfinished response
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The codec reads its payloads value by value, so the client would need idle_timeout_ms. Arms that
  # read the body turn that reading off: the poll reads the whole body before it judges or decodes it.
  Scenario Outline: A poll whose body says it failed raises the service's own code on the ingestor's arms, and one that succeeded is decoded on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; body {"ok":false,"error":"feed_gone"}
      respond 200; part {"ok":true,"users":[41,; pause 300ms; part 42]}
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (user_id I64);
      CREATE SCHEMA sized_event (user_id I64, bytes U64);
      CREATE SCHEMA refused_poll (
        class STRING, operation STRING, message STRING,
        external_code STRING OPTIONAL, body BYTES OPTIONAL
      );
      CREATE JAQ JSON CODEC users_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.users[] | {user_id: .}';
      CREATE RELAY events SCHEMA sized_event UNPARAMETRIZED;
      CREATE RELAY refused_polls SCHEMA refused_poll UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD 'GET'
        MAX BODY SIZE 1KiB
        RESPONSE FORMAT JSON
        ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error'
        ON RESPONSE 2xx OK
        ON RESPONSE ANY RETRY
        EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING users_codec
        ON REFUSED ERROR WHERE error.external_code = 'feed_gone' SEND TO refused_polls
          SET class = error.class, operation = error.operation, message = error.message,
              external_code = error.external_code, body = leak_sensitive(error.payload)
        TO events INHERIT ALL SET bytes = payload.bytes UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION refused_poll_subscription TO refused_polls;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "class":"refused" | "operation":"poll" | "message":"refused poll: the source of the HTTP ingestor refused its poll: HTTP ingestor returned status 200 OK" | "external_code":"feed_gone" | "body":"eyJvayI6ZmFsc2UsImVycm9yIjoiZmVlZF9nb25lIn0="
      "user_id":41 | "bytes":27
      "user_id":42 | "bytes":27
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A poll answered with a body <case> raises a <class> error on the ingestor's arms and polls again on schedule on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; <body>
      respond 200; body {"ok":true,"user_id":42}
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (user_id I64);
      CREATE SCHEMA refused_poll (
        class STRING, operation STRING, message STRING,
        external_code STRING OPTIONAL, body BYTES OPTIONAL
      );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '{user_id}';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY refused_polls SCHEMA refused_poll UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD 'GET'
        MAX BODY SIZE 1KiB
        RESPONSE FORMAT JSON
        ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error'
        ON RESPONSE 2xx OK
        ON RESPONSE ANY RETRY
        EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        ON <arm> ERROR SEND TO refused_polls
          SET class = error.class, operation = error.operation, message = error.message,
              external_code = error.external_code, body = leak_sensitive(error.payload)
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION refused_poll_subscription TO refused_polls;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      {<payload>"class":"<class>" | "operation":"poll" | "message":"refused poll: the HTTP ingestor cannot read the answer its arms judge: <message> | "external_code":"200"
      "user_id":42
      """
    And within "20s" DESCRIBE INGESTOR "polled" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size | case                 | body                                           | arm   | class | message                                            | payload                                                            |
      | 1            | above MAX BODY SIZE  | body bytes 4096                                | LIMIT | limit | HTTP ingestor response exceeds MAX BODY SIZE 1KiB" |                                                                    |
      | 3            | above MAX BODY SIZE  | body bytes 4096                                | LIMIT | limit | HTTP ingestor response exceeds MAX BODY SIZE 1KiB" |                                                                    |
      | 1            | that is an HTML page | body <html><h1>Service unavailable</h1></html> | CODEC | codec | failed to decode JSON payload                      | "body":"PGh0bWw+PGgxPlNlcnZpY2UgdW5hdmFpbGFibGU8L2gxPjwvaHRtbD4=", |
      | 3            | that is an HTML page | body <html><h1>Service unavailable</h1></html> | CODEC | codec | failed to decode JSON payload                      | "body":"PGh0bWw+PGgxPlNlcnZpY2UgdW5hdmFpbGFibGU8L2gxPjwvaHRtbD4=", |

  Scenario Outline: A poll whose body the arms call <outcome> shows the service's own code and polls again on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers requests for "/poll" with "respond 200; body locked: <error>"
    And node-1 starts with connector-reconnect-max-delay = 1s
    And node-2 starts with connector-reconnect-max-delay = 1s
    And node-3 starts with connector-reconnect-max-delay = 1s
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (user_id I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD 'GET'
        RESPONSE FORMAT YAML
        ON RESPONSE 200 WHERE JAQ '.locked != null' <outcome> CODE JAQ '.locked'
        ON RESPONSE 2xx OK
        ON RESPONSE ANY RETRY
        EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "polled" on the leader node contains
      """
      HTTP ingestor returned status 200 OK and code '<error>'
      """
    When HTTP receiver "api" answers requests for "/poll" with "respond 204"
    Then within "30s" DESCRIBE INGESTOR "polled" on the leader node contains
      """
      <error_field>: -
      """

    Examples:
      | cluster_size | outcome       | error_field     | error     |
      | 1            | RETRY         | transient error | rebuild   |
      | 3            | RETRY         | transient error | rebuild   |
      | 1            | MISCONFIGURED | misconfigured   | not_yours |
      | 3            | MISCONFIGURED | misconfigured   | not_yours |

  Scenario Outline: CREATE and ALTER hold an HTTP request's body rules together and name the arm a refusal is about on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (user_id I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM events TO api METHOD 'POST' PATH '/events'
        RESPONSE FORMAT JSON MAX RESPONSE SIZE 64KiB
        ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error'
        ON RESPONSE 2xx OK ON RESPONSE ANY RETRY
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s WITHOUT BODY FLUSH IMMEDIATE;
      CREATE HTTP REQUEST INGESTOR polled FROM api METHOD 'GET' RESPONSE FORMAT XML
        ON RESPONSE 200 WHERE JAQ '.a.ok == "no"' REFUSED ON RESPONSE ANY OK EVERY 1h
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE EMITTER published;
      """
    Then the last command output contains
      """
      RESPONSE FORMAT JSON MAX RESPONSE SIZE 64KiB ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR polled;
      """
    Then the last command output contains
      """
      RESPONSE FORMAT XML ON RESPONSE 200 WHERE JAQ '.a.ok == "no"' REFUSED ON RESPONSE ANY OK
      """
    When these Plexus statements fail with "emitter 'published' in domain '{{domain}}' cannot run the WHERE JAQ program of its ON RESPONSE arm 2"
      """
      ALTER HTTP REQUEST EMITTER published SET RESPONSE FORMAT JSON MAX RESPONSE SIZE 1KiB
        ON RESPONSE 5xx RETRY ON RESPONSE 200 WHERE JAQ '.ok ==' REFUSED ON RESPONSE ANY OK;
      """
    When these Plexus statements fail with "ingestor 'polled' in domain '{{domain}}' cannot run the CODE JAQ program of its ON RESPONSE arm 1"
      """
      ALTER HTTP REQUEST INGESTOR polled SET RESPONSE FORMAT JSON
        ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ 'undefined_function' ON RESPONSE ANY OK;
      """
    When these Plexus statements fail with "WHERE JAQ reads the body, so write RESPONSE FORMAT before the arms"
      """
      ALTER HTTP REQUEST EMITTER published SET
        ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED ON RESPONSE ANY OK;
      """
    When these Plexus statements are executed on the leader node
      """
      ALTER HTTP REQUEST EMITTER published SET ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED;
      ALTER HTTP REQUEST INGESTOR polled SET RESPONSE FORMAT RAW
        ON RESPONSE 5xx WHERE JAQ 'startswith("busy")' RETRY ON RESPONSE ANY OK;
      SHOW CREATE EMITTER published;
      """
    Then the last command output contains
      """
      PATH '/events' ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR polled;
      """
    Then the last command output contains
      """
      RESPONSE FORMAT RAW ON RESPONSE 5xx WHERE JAQ 'startswith("busy")' RETRY ON RESPONSE ANY OK
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
