Feature: HTTP REQUEST emitter inspection, errors and metrics
  DESCRIBE EMITTER reports why an HTTP request is still pending for as long as it stays pending,
  and message errors, runtime events and emitter status name the operation and the status of a
  failure without its target, a header value or a body. The sent counters count each delivered
  record once, however many attempts it took, and never a rejected one; payload bytes count the
  codec body's record and never the request's method, target or headers, which the statement fixes
  for every request.

  @http_emitter_inspection @retained_task_handles
  Scenario Outline: HTTP REQUEST emitters with and without a body report a pending failure safely and count each delivered record once
    Given HTTP receiver "encoded_api" is running
    And HTTP receiver "encoded_api" answers with
      """
      respond 404
      respond 503
      hold response until released
      """
    And HTTP receiver "encoded_api" answers unscripted requests with "respond 204"
    And HTTP receiver "empty_api" is running
    And HTTP receiver "empty_api" answers with
      """
      respond 404
      respond 503
      hold response until released
      """
    And HTTP receiver "empty_api" answers unscripted requests with "respond 204"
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
      CREATE SCHEMA event_body (event_id STRING, payload STRING);
      CREATE WIRE JSON SCHEMA event_body_wire MODE STRICT (event_id string, payload string);
      CREATE WIRE JSON CODEC event_body_codec FROM WIRE SCHEMA event_body_wire TO SCHEMA event_body;
      CREATE SCHEMA rejected_request (
        emitter STRING,
        event_id STRING,
        error_code STRING,
        operation STRING,
        operation_index U32 OPTIONAL,
        error_message STRING
      );
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE RELAY rejected_requests SCHEMA rejected_request UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT encoded_client CONFIG {
        'endpoint' = '{{http_receiver.encoded_api}}', 'timeout_ms' = 60000,
        'secret.api_token' = 's3cr3t-token'
      };
      CREATE HTTP CLIENT empty_client CONFIG {
        'endpoint' = '{{http_receiver.empty_api}}', 'timeout_ms' = 60000,
        'secret.api_token' = 's3cr3t-token'
      };
      CREATE HTTP REQUEST EMITTER encoded FROM outgoing
        TO encoded_client
          METHOD 'POST'
          PATH '/events'
          HEADERS {
            'authorization' = CLIENT SECRET 'secret.api_token',
            'x-padding' = 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'
          }
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 100ms
          ENCODE USING event_body_codec
        INHERIT event_id, payload
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_requests
          SET emitter = 'encoded',
              event_id = input.event_id,
              error_code = error.class,
              operation = error.operation,
              operation_index = error.operation_index,
              error_message = error.message;
      CREATE HTTP REQUEST EMITTER empty FROM outgoing
        TO empty_client
          METHOD 'POST'
          PATH '/events'
          HEADERS {
            'authorization' = CLIENT SECRET 'secret.api_token',
            'x-padding' = 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx'
          }
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 100ms
          WITHOUT BODY
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_requests
          SET emitter = 'empty',
              event_id = input.event_id,
              error_code = error.class,
              operation = error.operation,
              operation_index = error.operation_index,
              error_message = error.message;
      CREATE SUBSCRIPTION rejected_requests_subscription TO rejected_requests;
      START;
      """
    # Record evt-1 is refused with 404, and record evt-2 answers 503 before its retry is held until
    # the scenario releases it. Every request sends the client secret's value as its Authorization.
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"evt-1","payload":"one"},{"event_id":"evt-2","payload":"two"}]
      """
    # Each error message is matched through its closing quote, so it holds nothing else.
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "emitter":"encoded" | "event_id":"evt-1" | "error_code":"refused" | "operation":"publish" | "error_message":"HTTP endpoint answered with status 404"
      "emitter":"empty" | "event_id":"evt-1" | "error_code":"refused" | "operation":"publish" | "error_message":"HTTP endpoint answered with status 404"
      """
    And HTTP receiver "encoded_api" eventually receives at least 3 requests
    And HTTP receiver "empty_api" eventually receives at least 3 requests
    And HTTP receiver "encoded_api" request 2 is
      """
      POST /events
      Authorization: s3cr3t-token

      {"event_id":"evt-2","payload":"two"}
      """
    And HTTP receiver "encoded_api" request 3 repeats request 2
    And HTTP receiver "empty_api" request 2 is
      """
      POST /events
      Authorization: s3cr3t-token
      """
    And HTTP receiver "empty_api" request 3 repeats request 2
    # The retried request is held unresolved, so the failure that made it pending stays reported,
    # naming its status and neither the client secret it sends nor the record it carries.
    And within "30s" DESCRIBE EMITTER "encoded" on the leader node contains
      """
      transient error: HTTP endpoint answered with retryable status 503
      reconnect backoff: 100ms
      """
    And the last command output owner is saved as placeholder "encoded_owner"
    And the last command output does not contain
      """
      s3cr3t
      """
    And the last command output does not contain
      """
      evt-2
      """
    And within "30s" DESCRIBE EMITTER "empty" on the leader node contains
      """
      transient error: HTTP endpoint answered with retryable status 503
      reconnect backoff: 100ms
      """
    And the last command output owner is saved as placeholder "empty_owner"
    And the last command output does not contain
      """
      s3cr3t
      """
    And the last command output does not contain
      """
      evt-2
      """
    And within "30s" the active session observes a server error containing
      """
      HTTP endpoint answered with retryable status 503
      """
    And the last server error does not contain
      """
      s3cr3t
      """
    And the last server error does not contain
      """
      evt-2
      """
    When HTTP receiver "encoded_api" releases its held responses with "respond 204"
    And HTTP receiver "empty_api" releases its held responses with "respond 204"
    # Record evt-2 took two attempts and counts once; the rejected record evt-1 is not sent. The
    # codec body's record is well under the 200-byte header the request also carried, and a
    # request without a body carries no payload bytes.
    Then within "30s" DESCRIBE EMITTER "encoded" on the leader node contains
      """
      messages_total sent relay=outgoing physical_node={{encoded_owner}} total=1
      """
    And the last command output contains
      """
      transient error: -
      """
    And the last command output metric "messages_total" "sent" relay "outgoing" physical node "{{encoded_owner}}" has values
      """
      total=1
      """
    And the last command output metric "batches_total" "sent" relay "outgoing" physical node "{{encoded_owner}}" has values
      """
      total=1
      """
    And the last command output metric "bytes_total" "sent" relay "outgoing" physical node "{{encoded_owner}}" has numeric values
      """
      total<=64
      """
    And within "30s" DESCRIBE EMITTER "empty" on the leader node contains
      """
      messages_total sent relay=outgoing physical_node={{empty_owner}} total=1
      """
    And the last command output contains
      """
      transient error: -
      """
    And the last command output metric "messages_total" "sent" relay "outgoing" physical node "{{empty_owner}}" has values
      """
      total=1
      """
    And the last command output metric "bytes_total" "sent" relay "outgoing" physical node "{{empty_owner}}" has values
      """
      total=0
      """
    And node "{{encoded_owner}}" observability metric "nervix_bytes_total" with labels eventually reaches at least 1
      """
      target_kind="EMITTER"
      target="encoded"
      direction="sent"
      relay="outgoing"
      """
    And node "{{empty_owner}}" observability metric "nervix_messages_total" with labels eventually equals 1
      """
      target_kind="EMITTER"
      target="empty"
      direction="sent"
      relay="outgoing"
      """
    And node "{{empty_owner}}" observability metric "nervix_bytes_total" with labels eventually equals 0
      """
      target_kind="EMITTER"
      target="empty"
      direction="sent"
      relay="outgoing"
      """
    And HTTP receiver "encoded_api" has captured exactly 3 requests
    And HTTP receiver "empty_api" has captured exactly 3 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_inspection
  Scenario Outline: An emitter's ON ANY ERROR DROP never delivers an HTTP request whose endpoint has not accepted it
    Given Kafka is running
    And HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 503
      hold response until released
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "http_ignore_in_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kafka_events
        FROM kafka_main TOPIC 'http_ignore_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'http_ignore_group_{{test_id}}' START AT EARLIEST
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
        ATTACHED
        TO api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 100ms WITHOUT BODY
        FLUSH IMMEDIATE
        ON ANY ERROR DROP;
      START;
      """
    Then Kafka consumer group "http_ignore_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "http_ignore_in_{{test_id}}"
      """
      [{"event_id":"1"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 2 repeats request 1
    # The retried request is held until the scenario releases it, so it is pending for as long as
    # these steps observe it: the emitter reports why, and its ON ANY ERROR DROP arm acknowledges
    # nothing, so the attached source's offset stays uncommitted past its one-second ACK TIMEOUT.
    And within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      transient error: HTTP endpoint answered with retryable status 503
      """
    And within "3s" Kafka consumer group "http_ignore_group_{{test_id}}" next offset for topic "http_ignore_in_{{test_id}}" partition 0 is "below 1"
    When HTTP receiver "api" releases its held responses with "respond 204"
    Then within "30s" Kafka consumer group "http_ignore_group_{{test_id}}" next offset for topic "http_ignore_in_{{test_id}}" partition 0 is "at least 1"
    And within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      transient error: -
      """
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
