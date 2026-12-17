Feature: HTTP REQUEST emitter retries, acknowledgements and backpressure
  A request whose outcome is unresolved stays with the emitter host, which resends exactly that
  prepared request on the declared physical backoff, or later, up to the declared MAX, when a
  retryable response names a valid Retry-After delay. Delivered and definitively rejected requests
  leave every retry, later work waits behind the unresolved request, and attached upstream
  acknowledgements stay open until the request resolves. A definitive rejection routes its record's
  message error and later records continue.

  @http_emitter_retries
  Scenario Outline: A retry resends only the unresolved requests of a flush, ahead of later work
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200
      respond 503; header Retry-After: 3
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
      CREATE SCHEMA outbound_event (event_id STRING, payload STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON SCHEMA event_body_wire MODE STRICT (event_id string, payload string);
      CREATE WIRE JSON CODEC event_body_codec FROM WIRE SCHEMA event_body_wire TO SCHEMA outbound_event;
      CREATE RELAY first_events SCHEMA outbound_event UNPARAMETRIZED;
      CREATE RELAY later_events SCHEMA outbound_event UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT first_ingress ON edge PATH '/first';
      CREATE HTTP ENDPOINT later_ingress ON edge PATH '/later';
      CREATE HTTP ENDPOINT INGESTOR first_ingestor
        FROM first_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO first_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR later_ingestor
        FROM later_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO later_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM first_events, later_events
        TO api
          METHOD 'POST'
          PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 3s
          ENCODE USING event_body_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/first"
      """
      [{"event_id":"1","payload":"one"},{"event_id":"2","payload":"two"},{"event_id":"3","payload":"three"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    # Record 4 arrives on another source relay while record 2's request waits out the three
    # seconds its 503 asked for, which the declared MAX allows and the 100 ms backoff would not.
    When http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/later"
      """
      [{"event_id":"4","payload":"four"}]
      """
    Then HTTP receiver "api" eventually receives at least 5 requests
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"event_id":"1","payload":"one"}
      """
    And HTTP receiver "api" request 2 is
      """
      POST /events

      {"event_id":"2","payload":"two"}
      """
    And HTTP receiver "api" request 3 repeats request 2
    And HTTP receiver "api" request 3 arrived at least "3s" after request 2
    And HTTP receiver "api" request 4 is
      """
      POST /events

      {"event_id":"3","payload":"three"}
      """
    And HTTP receiver "api" request 5 is
      """
      POST /events

      {"event_id":"4","payload":"four"}
      """
    And HTTP receiver "api" has captured exactly 5 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_retries
  Scenario Outline: A retryable response's Retry-After <case> extends the wait beyond the declared backoff up to its MAX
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
        TO api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 30s ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then HTTP receiver "api" eventually receives at least 3 requests
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"event_id": "1"}
      """
    And HTTP receiver "api" request 2 repeats request 1
    And HTTP receiver "api" request 2 arrived at least "<minimum_gap>" after request 1
    And HTTP receiver "api" request 2 has no header "Idempotency-Key"
    And HTTP receiver "api" request 3 is
      """
      POST /events

      {"event_id": "2"}
      """
    And HTTP receiver "api" has captured exactly 3 requests

    Examples:
      | cluster_size | case                         | response                            | minimum_gap |
      | 1            | in seconds                   | respond 503; header Retry-After: 2  | 2s          |
      | 3            | in seconds                   | respond 503; header Retry-After: 2  | 2s          |
      | 1            | on an authentication failure | respond 401; header Retry-After: 2  | 2s          |
      | 3            | on an authentication failure | respond 401; header Retry-After: 2  | 2s          |
      | 1            | as an HTTP date              | respond 429; retry after date in 3s | 3s          |
      | 3            | as an HTTP date              | respond 429; retry after date in 3s | 3s          |

  @http_emitter_retries
  Scenario Outline: A Retry-After <case> adds no delay to the declared backoff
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
        TO api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 100ms ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    # Each value would ask for an hour or more if it were honored, far beyond the receiver's wait.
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
      | cluster_size | case                             | response                                                        |
      | 1            | date in the past                 | respond 503; header Retry-After: Sun, 06 Nov 1994 08:49:37 GMT  |
      | 3            | date in the past                 | respond 503; header Retry-After: Sun, 06 Nov 1994 08:49:37 GMT  |
      | 1            | with fractional seconds          | respond 503; header Retry-After: 3600.5                         |
      | 3            | with fractional seconds          | respond 503; header Retry-After: 3600.5                         |
      | 1            | repeated in two fields           | respond 503; header Retry-After: 3600; header Retry-After: 3600 |
      | 3            | repeated in two fields           | respond 503; header Retry-After: 3600; header Retry-After: 3600 |
      | 1            | beyond every representable delay | respond 503; header Retry-After: 99999999999999999999999        |
      | 3            | beyond every representable delay | respond 503; header Retry-After: 99999999999999999999999        |

  @http_emitter_retries
  Scenario Outline: A Retry-After longer than the retry policy's MAX is waited for only until MAX, and DESCRIBE EMITTER shows it
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 503; header Retry-After: 3600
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
        TO api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 15s ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then HTTP receiver "api" eventually receives at least 1 request
    # The 503 asks for an hour. The retry waits the declared MAX of 15 seconds instead, the
    # backoff the emitter reports, and the hour it was asked for shows as the server's back-off.
    And within "10s" DESCRIBE EMITTER "published" on the leader node contains
      """
      reconnect backoff: 15s
      """
    And within "10s" DESCRIBE EMITTER "published" on the leader node contains
      """
      server back-off: Retry-After 1h
      """
    And HTTP receiver "api" eventually receives at least 3 requests
    And HTTP receiver "api" request 2 repeats request 1
    And HTTP receiver "api" request 2 arrived at least "15s" after request 1
    And HTTP receiver "api" request 3 is
      """
      POST /events

      {"event_id": "2"}
      """
    And within "10s" DESCRIBE EMITTER "published" on the leader node contains
      """
      server back-off: -
      """
    And HTTP receiver "api" has captured exactly 3 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_retries
  Scenario Outline: Retries double the declared backoff and continue until the request resolves
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 503
      respond 503
      respond 503
      respond 503
      respond 503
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
        TO api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 300ms MAX 600ms ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then HTTP receiver "api" eventually receives at least 7 requests
    And HTTP receiver "api" request 2 arrived at least "300ms" after request 1
    And HTTP receiver "api" request 3 arrived at least "600ms" after request 2
    And HTTP receiver "api" request 4 arrived at least "600ms" after request 3
    And HTTP receiver "api" request 6 repeats request 1
    And HTTP receiver "api" request 7 is
      """
      POST /events

      {"event_id": "2"}
      """
    And HTTP receiver "api" has captured exactly 7 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_retries
  Scenario Outline: An <attachment> HTTP REQUEST emitter <acknowledgement> while its request is unresolved
    Given Kafka is running
    And HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 503; header Retry-After: 2
      hold response until released
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "http_leases_in_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kafka_events
        FROM kafka_main TOPIC 'http_leases_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'http_leases_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 1s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING outbound_events_codec
        TO outgoing
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        <attachment>
        TO api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 2s ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "http_leases_group_{{test_id}}" eventually has 1 consumers
    # One Kafka message carries both records. The source's one-second ACK TIMEOUT is shorter than
    # the two-second wait the 503 asks for and than the held retry, so an attached source keeps
    # the message only while the emitter keeps the records' acknowledgements alive.
    When Kafka message is published to topic "http_leases_in_{{test_id}}"
      """
      [{"event_id":"1"},{"event_id":"2"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"event_id": "1"}
      """
    And HTTP receiver "api" request 2 repeats request 1
    And HTTP receiver "api" request 2 arrived at least "2s" after request 1
    # The receiver holds the retried request until it is released, so record 1 is unresolved and
    # record 2 waits behind it for as long as this step observes the committed offset.
    And within "<held_window>" Kafka consumer group "http_leases_group_{{test_id}}" next offset for topic "http_leases_in_{{test_id}}" partition 0 is "<held_offset>"
    When HTTP receiver "api" releases its held responses with "respond 204"
    Then HTTP receiver "api" eventually receives at least 3 requests
    And HTTP receiver "api" request 3 is
      """
      POST /events

      {"event_id": "2"}
      """
    And within "30s" Kafka consumer group "http_leases_group_{{test_id}}" next offset for topic "http_leases_in_{{test_id}}" partition 0 is "at least 1"
    And HTTP receiver "api" has captured exactly 3 requests

    Examples:
      | cluster_size | attachment | acknowledgement                         | held_window | held_offset |
      | 1            | ATTACHED   | holds its upstream acknowledgement      | 3s          | below 1     |
      | 3            | ATTACHED   | holds its upstream acknowledgement      | 3s          | below 1     |
      | 1            | DETACHED   | acknowledges upstream but still retries | 30s         | at least 1  |
      | 3            | DETACHED   | acknowledges upstream but still retries | 30s         | at least 1  |

  @http_emitter_retries
  Scenario Outline: A terminal <status> routes its record's error with the original input, captured state and attempted body, and later records continue
    Given HTTP receiver "api" is running
    And HTTP receiver "elsewhere" is running
    And HTTP receiver "api" answers with
      """
      respond 204
      respond <status>; header Location: {{http_receiver.elsewhere}}/moved; header Retry-After: 3600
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
      CREATE SCHEMA outbound_event (event_id STRING, tenant STRING, payload STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA route (route_key STRING, prefix STRING);
      CREATE JAQ JSON CODEC routes_codec TO SCHEMA route
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA event_body (event_id STRING, payload STRING);
      CREATE WIRE JSON SCHEMA event_body_wire MODE STRICT (event_id string, payload string);
      CREATE WIRE JSON CODEC event_body_codec FROM WIRE SCHEMA event_body_wire TO SCHEMA event_body;
      CREATE SCHEMA rejected_request (
        event_id STRING,
        tenant STRING,
        error_code STRING,
        error_message STRING,
        operation STRING,
        state_prefix STRING,
        attempted_payload STRING OPTIONAL
      );
      CREATE RELAY routes SCHEMA route UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE RELAY rejected_requests SCHEMA rejected_request UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT routes_ingress ON edge PATH '/routes';
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR routes_ingestor
        FROM routes_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING routes_codec
        TO routes INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER guarded FROM outgoing
        USING MATERIALIZED STATE routes REQUIRED WAIT
        TO api
          METHOD 'POST'
          PATH '/tenants/north/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 100ms
          ENCODE USING event_body_codec
        INHERIT event_id
        SET payload = upper(input.payload)
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_requests
          SET event_id = input.event_id,
              tenant = input.tenant,
              error_code = error.class,
              error_message = error.message,
              operation = error.operation,
              state_prefix = relay_state.routes.prefix,
              attempted_payload = partial_output.payload;
      CREATE SUBSCRIPTION rejected_requests_subscription TO rejected_requests;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/routes"
      """
      [{"route_key":"main","prefix":"/tenants/north"}]
      """
    # Record 2's refusal is final whatever its response asks for: it names no Location that is
    # followed and no Retry-After that is waited for, and the tenant its error reads is held only
    # by the original input.
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1","tenant":"north","payload":"first"},{"event_id":"2","tenant":"south","payload":"second"},{"event_id":"3","tenant":"west","payload":"third"}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "event_id":"2" | "tenant":"south" | "error_code":"<class>" | "error_message":"HTTP endpoint answered with status <status>" | "operation":"publish" | "state_prefix":"/tenants/north" | "attempted_payload":"SECOND"
      """
    And HTTP receiver "api" eventually receives at least 3 requests
    And HTTP receiver "api" request 2 is
      """
      POST /tenants/north/events

      {"event_id":"2","payload":"SECOND"}
      """
    And HTTP receiver "api" request 3 is
      """
      POST /tenants/north/events

      {"event_id":"3","payload":"THIRD"}
      """
    And HTTP receiver "api" has captured exactly 3 requests
    And HTTP receiver "elsewhere" has captured exactly 0 requests

    Examples:
      | cluster_size | status | class             |
      | 1            | 404    | refused           |
      | 3            | 404    | refused           |
      | 1            | 409    | refused           |
      | 3            | 409    | refused           |
      | 1            | 413    | destination_limit |
      | 3            | 413    | destination_limit |
      | 1            | 308    | refused           |
      | 3            | 308    | refused           |
      | 1            | 422    | refused           |
      | 3            | 422    | refused           |

  @http_emitter_retries
  Scenario Outline: Terminal responses in interleaved branches route each error in its own branch while the other records are delivered
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers requests whose body contains '"event_id": "n1"' with "respond 404"
    And HTTP receiver "api" answers requests whose body contains '"event_id": "s2"' with "respond 409"
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING, tenant STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE SCHEMA rejected_request (event_id STRING, error_message STRING);
      CREATE RELAY outgoing SCHEMA outbound_event PARAMETRIZED BY by_tenant;
      CREATE RELAY rejected_requests SCHEMA rejected_request PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER tenant_events FROM outgoing
        TO api
          METHOD 'POST'
          PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 100ms
          ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_requests
          SET event_id = input.event_id,
              error_message = error.message;
      CREATE SUBSCRIPTION rejected_requests_subscription TO rejected_requests;
      START;
      """
    # The branches have no order between them, so the receiver answers each request by its record.
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"n1","tenant":"north"},{"event_id":"s1","tenant":"south"},{"event_id":"n2","tenant":"north"},{"event_id":"s2","tenant":"south"},{"event_id":"n3","tenant":"north"}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "event_id":"n1" | "error_message":"HTTP endpoint answered with status 404" | key={"tenant":"north"}
      "event_id":"s2" | "error_message":"HTTP endpoint answered with status 409" | key={"tenant":"south"}
      """
    And HTTP receiver "api" eventually receives at least 5 requests
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id": "n1", "tenant": "north"}
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id": "s1", "tenant": "south"}
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id": "n2", "tenant": "north"}
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id": "s2", "tenant": "south"}
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id": "n3", "tenant": "north"}
      """
    And HTTP receiver "api" has captured exactly 5 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_retries
  Scenario Outline: A paced domain accelerates the flush cadence and expression time but not the physical <case>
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
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 1s;
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA outbound_event (event_id STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA stamped_event (event_id STRING, domain_year STRING);
      CREATE JAQ JSON CODEC stamped_codec TO SCHEMA stamped_event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TIMESTAMP NOW
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = <timeout_ms>
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF <backoff> MAX <max> ENCODE USING stamped_codec
        INHERIT event_id
        SET domain_year = format_datetime('%Y', now())
        FLUSH EACH 300s MAX BATCH SIZE 1MiB;
      START AT '2000-01-01T00:00:00Z' TIME RATE 100.0;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"}]
      """
    # At TIME RATE 100 the 300-second logical flush cadence releases the record after three
    # physical seconds, well inside the receiver's wait, while the retry waits stay physical.
    Then HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"event_id": "1", "domain_year": "2000"}
      """
    And HTTP receiver "api" request 2 repeats request 1
    And HTTP receiver "api" request 2 arrived at least "2s" after request 1
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size | case              | response                           | timeout_ms | backoff | max   |
      | 1            | retry backoff     | respond 503                        | 5000       | 2s      | 2s    |
      | 3            | retry backoff     | respond 503                        | 5000       | 2s      | 2s    |
      | 1            | Retry-After delay | respond 503; header Retry-After: 2 | 5000       | 100ms   | 2s    |
      | 3            | Retry-After delay | respond 503; header Retry-After: 2 | 5000       | 100ms   | 2s    |
      | 1            | request timeout   | hold response                      | 2000       | 100ms   | 100ms |
      | 3            | request timeout   | hold response                      | 2000       | 100ms   | 100ms |

  @http_emitter_retries
  Scenario Outline: An endpoint that applied a request whose response was lost receives the same request again
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      lose response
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
      CREATE SCHEMA outbound_event (event_id STRING, payload STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON SCHEMA event_body_wire MODE STRICT (event_id string, payload string);
      CREATE WIRE JSON CODEC event_body_codec FROM WIRE SCHEMA event_body_wire TO SCHEMA outbound_event;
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
          METHOD 'PUT'
          PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 100ms
          ENCODE USING event_body_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    # The receiver reads the whole request, as an endpoint that applies it does, and closes the
    # connection before answering. Nervix cannot tell that from a request that never arrived, so it
    # sends the same request again; only the endpoint can recognize the duplicate, by a key the
    # body carries such as the event_id.
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"evt-1","payload":"once"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 1 is
      """
      PUT /events

      {"event_id":"evt-1","payload":"once"}
      """
    And HTTP receiver "api" request 2 repeats request 1
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_retries @http_emitter_response_acknowledgement
  Scenario Outline: A response acknowledges its record while the next request of its flush still waits for its own on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "hold response until released"
    And HTTP receiver "api" answers requests whose body contains '"event_id":"1"' with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "http_answered_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "http_waiting_in_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING);
      CREATE WIRE JSON SCHEMA outbound_event_wire MODE STRICT (event_id string);
      CREATE WIRE JSON CODEC outbound_event_codec FROM WIRE SCHEMA outbound_event_wire TO SCHEMA outbound_event;
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR answered_events
        FROM kafka_main TOPIC 'http_answered_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'http_answered_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING outbound_event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR waiting_events
        FROM kafka_main TOPIC 'http_waiting_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'http_waiting_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING outbound_event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING outbound_event_codec
        INHERIT ALL
        FLUSH EACH 10s MAX BATCH SIZE 1MiB;
      START;
      """
    Then Kafka consumer group "http_answered_group_{{test_id}}" eventually has 1 consumers
    And Kafka consumer group "http_waiting_group_{{test_id}}" eventually has 1 consumers
    # Each record has a source of its own, and the emitter's cadence gathers both into one flush.
    When Kafka message is published to topic "http_answered_in_{{test_id}}"
      """
      {"event_id":"1"}
      """
    Then within "60s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 1
    When Kafka message is published to topic "http_waiting_in_{{test_id}}"
      """
      {"event_id":"2"}
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"event_id":"1"}
      """
    And HTTP receiver "api" request 2 is
      """
      POST /events

      {"event_id":"2"}
      """
    # The receiver holds the second response until it is released, so the flush is not finished
    # while these steps observe the committed offsets.
    And within "30s" Kafka consumer group "http_answered_group_{{test_id}}" next offset for topic "http_answered_in_{{test_id}}" partition 0 is "at least 1"
    And within "2s" Kafka consumer group "http_waiting_group_{{test_id}}" next offset for topic "http_waiting_in_{{test_id}}" partition 0 is "below 1"
    When HTTP receiver "api" releases its held responses with "respond 204"
    Then within "30s" Kafka consumer group "http_waiting_group_{{test_id}}" next offset for topic "http_waiting_in_{{test_id}}" partition 0 is "at least 1"
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
