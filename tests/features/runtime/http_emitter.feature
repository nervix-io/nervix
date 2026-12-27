Feature: HTTP REQUEST emitter
  An HTTP REQUEST emitter sends one request for each eligible relay record to an operator-provisioned
  endpoint. Its statement fixes the method, path and headers every request sends, and the record is
  the body its codec encodes, or the request has none. See docs/specifications/http-emitter.md and
  tests/http-emitter-acceptance-ledger.md.

  @http_emitter_configuration
  Scenario Outline: HTTP REQUEST emitter body selections and request heads round-trip through public configuration
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (event_id STRING, payload STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (event_id string, payload string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = 'http://127.0.0.1:19080',
        'timeout_ms' = 5000,
        'secret.api_token' = 'Bearer s3cr3t'
      };
      CREATE HTTP REQUEST EMITTER encoded FROM outgoing TO api
        METHOD 'POST' PATH '/v1/events'
        HEADERS { 'content-type' = 'application/json', 'authorization' = CLIENT SECRET 'secret.api_token' }
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ENCODE USING event_codec INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER empty FROM outgoing TO api
        METHOD 'DELETE' PATH '/v1/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
        WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    Then SHOW CREATE EMITTER on the leader node renders these clauses
      | emitter | clause                                                                                              |
      | encoded | METHOD 'POST'                                                                                       |
      | encoded | PATH '/v1/events'                                                                                   |
      | encoded | HEADERS { 'content-type' = 'application/json', 'authorization' = CLIENT SECRET 'secret.api_token' } |
      | encoded | ENCODE USING event_codec                                                                            |
      | empty   | METHOD 'DELETE'                                                                                     |
      | empty   | WITHOUT BODY                                                                                        |
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE EMITTER encoded;
      """
    # The statement holds the name of the client secret, never its value.
    Then the last command output contains
      """
      to: HTTP REQUEST api
      options: METHOD 'POST' PATH '/v1/events' HEADERS { 'content-type' = 'application/json', 'authorization' = CLIENT SECRET 'secret.api_token' } ON RESPONSE 2xx OK ON RESPONSE 403 MISCONFIGURED ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED
      mode: ACK RETRY POLICY BACKOFF 250ms MAX 30s
      quiesce: none
      envelope: none
      batch: none
      batch container: JSON record
      flush: FLUSH IMMEDIATE
      error arms: none
      from: outgoing
      codec: event_codec
      body: codec
      """
    And the last command output does not contain
      """
      s3cr3t
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE EMITTER empty;
      """
    Then the last command output contains
      """
      to: HTTP REQUEST api
      options: METHOD 'DELETE' PATH '/v1/events' ON RESPONSE 2xx OK ON RESPONSE 403 MISCONFIGURED ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED
      mode: ACK RETRY POLICY BACKOFF 250ms MAX 30s
      quiesce: none
      envelope: none
      batch: none
      batch container: no body
      flush: FLUSH IMMEDIATE
      error arms: none
      from: outgoing
      codec: none
      body: without body
      """
    # Each part of the request head changes on its own.
    When these Plexus commands are executed on the leader node
      """
      ALTER HTTP REQUEST EMITTER encoded SET CLIENT api,
        SET MODE ACK RETRY POLICY BACKOFF 500ms MAX 30s,
        SET ENCODE USING event_codec,
        SET METHOD 'PUT',
        SET PATH '/v2/events',
        SET HEADERS { 'accept' = 'application/json' };
      """
    Then SHOW CREATE EMITTER on the leader node renders these clauses
      | emitter | clause                                    |
      | encoded | METHOD 'PUT'                              |
      | encoded | PATH '/v2/events'                         |
      | encoded | HEADERS { 'accept' = 'application/json' } |
      | encoded | RETRY POLICY BACKOFF 500ms MAX 30s        |
      | encoded | ENCODE USING event_codec                  |
    When these Plexus commands are executed on the leader node
      """
      ALTER HTTP REQUEST EMITTER encoded DROP HEADERS;
      DESCRIBE EMITTER encoded;
      """
    Then the last command output contains
      """
      to: HTTP REQUEST api
      options: METHOD 'PUT' PATH '/v2/events' ON RESPONSE 2xx OK ON RESPONSE 403 MISCONFIGURED ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED
      mode: ACK RETRY POLICY BACKOFF 500ms MAX 30s
      """
    When these Plexus commands fail with "writes no HEADERS"
      """
      ALTER HTTP REQUEST EMITTER encoded DROP HEADERS;
      """
    When these Plexus commands fail with "emitter body selection does not support the retained construction"
      """
      ALTER HTTP REQUEST EMITTER encoded SET TO api
        METHOD 'DELETE' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY;
      """
    Then SHOW CREATE EMITTER on the leader node renders these clauses
      | emitter | clause                   |
      | encoded | ENCODE USING event_codec |
    When these Plexus commands fail with "HTTP REQUEST emitters select an absent body"
      """
      ALTER HTTP REQUEST EMITTER empty DROP ENCODE;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER HTTP REQUEST EMITTER empty SET TO api
        METHOD 'HEAD' PATH '/health'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY;
      """
    Then SHOW CREATE EMITTER on the leader node renders these clauses
      | emitter | clause         |
      | empty   | METHOD 'HEAD'  |
      | empty   | PATH '/health' |
      | empty   | WITHOUT BODY   |
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE EMITTER empty;
      """
    Then the last command output contains
      """
      to: HTTP REQUEST api
      options: METHOD 'HEAD' PATH '/health' ON RESPONSE 2xx OK ON RESPONSE 403 MISCONFIGURED ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED
      mode: ACK RETRY POLICY BACKOFF 250ms MAX 30s
      quiesce: none
      envelope: none
      batch: none
      batch container: no body
      flush: FLUSH IMMEDIATE
      error arms: none
      from: outgoing
      codec: none
      body: without body
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_configuration @http_emitter_timeout
  Scenario Outline: HTTP client requires an explicit usable timeout at declaration
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (id STRING);
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      """
    When these Plexus commands fail with "missing required client config key 'timeout_ms'"
      """
      CREATE HTTP CLIENT api CONFIG {'endpoint' = 'https://api.example.com'};
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_configuration @http_emitter_validation
  Scenario Outline: HTTP REQUEST emitter refuses a method or path no request can carry at CREATE and ALTER, and implicit leakage
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (id STRING, secret STRING SENSITIVE);
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE SCHEMA body (id STRING);
      CREATE WIRE JSON SCHEMA body_wire MODE STRICT (id string);
      CREATE WIRE JSON CODEC body_codec FROM WIRE SCHEMA body_wire TO SCHEMA body;
      CREATE SCHEMA sensitive_body (id STRING, secret STRING SENSITIVE);
      CREATE WIRE JSON SCHEMA sensitive_body_wire MODE STRICT (id string, secret string);
      CREATE WIRE JSON CODEC sensitive_body_codec
        FROM WIRE SCHEMA sensitive_body_wire TO SCHEMA sensitive_body;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = 'https://api.example.com', 'timeout_ms' = 5000
      };
      CREATE SENTRY CLIENT other CONFIG {
        'dsn' = 'http://public@127.0.0.1:8000/1', 'timeout_ms' = 5000
      };
      """
    When these Plexus commands fail with "requires a HTTP client"
      """
      CREATE HTTP REQUEST EMITTER invalid FROM outgoing TO other
        METHOD 'POST' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "sensitive"
      """
      CREATE HTTP REQUEST EMITTER invalid FROM outgoing TO api
        METHOD 'POST' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING sensitive_body_codec
        INHERIT id, secret
        FLUSH IMMEDIATE;
      """
    # CONNECT and TRACE are refused in any ASCII case, and a method is one HTTP token.
    When these Plexus commands fail with "model 'invalid' in domain '{{domain}}' is invalid: HTTP publish method is invalid: method is not a supported HTTP token"
      """
      CREATE HTTP REQUEST EMITTER invalid FROM outgoing TO api
        METHOD 'TRACE' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'invalid' in domain '{{domain}}' is invalid: HTTP publish method is invalid: method is not a supported HTTP token"
      """
      CREATE HTTP REQUEST EMITTER invalid FROM outgoing TO api
        METHOD 'connect' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'invalid' in domain '{{domain}}' is invalid: HTTP publish method is invalid: method is not a supported HTTP token"
      """
      CREATE HTTP REQUEST EMITTER invalid FROM outgoing TO api
        METHOD 'POST NOW' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'invalid' in domain '{{domain}}' is invalid: HTTP publish method is invalid: method is not a supported HTTP token"
      """
      CREATE HTTP REQUEST EMITTER invalid FROM outgoing TO api
        METHOD '' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    # GET and HEAD send no body, in any ASCII case.
    When these Plexus commands fail with "model 'invalid' in domain '{{domain}}' is invalid: HTTP publish method is invalid: GET and HEAD require WITHOUT BODY"
      """
      CREATE HTTP REQUEST EMITTER invalid FROM outgoing TO api
        METHOD 'GET' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING body_codec
        INHERIT id
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'invalid' in domain '{{domain}}' is invalid: HTTP publish method is invalid: GET and HEAD require WITHOUT BODY"
      """
      CREATE HTTP REQUEST EMITTER invalid FROM outgoing TO api
        METHOD 'head' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING body_codec
        INHERIT id
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'invalid' in domain '{{domain}}' is invalid: HTTP publish path is invalid: path is not a valid origin-relative request target"
      """
      CREATE HTTP REQUEST EMITTER invalid FROM outgoing TO api
        METHOD 'POST' PATH '//other.example/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    # A refusal names the emitter and never quotes the path.
    Then the last command error does not contain
      """
      other.example
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE HTTP REQUEST EMITTER allowed FROM outgoing TO api
        METHOD 'POST' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER encoded FROM outgoing TO api
        METHOD 'POST' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING body_codec
        INHERIT id
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER extension FROM outgoing TO api
        METHOD 'PURGE' PATH '/'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT unsafe_endpoint CONFIG {
        'endpoint' = 'http://key@api.example.com', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER leaked_body FROM outgoing TO api
        METHOD 'POST' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING sensitive_body_codec
        INHERIT id SET secret = leak_sensitive(input.secret)
        FLUSH IMMEDIATE;
      """
    # ALTER holds a new method or path to the same rules, and a refused ALTER changes nothing.
    When these Plexus commands fail with "model 'allowed' in domain '{{domain}}' is invalid: HTTP publish method is invalid: method is not a supported HTTP token"
      """
      ALTER HTTP REQUEST EMITTER allowed SET METHOD 'TRACE';
      """
    When these Plexus commands fail with "model 'allowed' in domain '{{domain}}' is invalid: HTTP publish path is invalid: path is not a valid origin-relative request target"
      """
      ALTER HTTP REQUEST EMITTER allowed SET PATH '/events#fragment';
      """
    When these Plexus commands fail with "model 'encoded' in domain '{{domain}}' is invalid: HTTP publish method is invalid: GET and HEAD require WITHOUT BODY"
      """
      ALTER HTTP REQUEST EMITTER encoded SET METHOD 'GET';
      """
    When these Plexus commands fail with "origin"
      """
      ALTER HTTP REQUEST EMITTER allowed SET CLIENT unsafe_endpoint;
      """
    When these Plexus commands fail with "invalid client config key 'timeout_ms'"
      """
      CREATE HTTP CLIENT zero_timeout CONFIG {
        'endpoint' = 'http://api.example.com', 'timeout_ms' = 0
      };
      """
    When these Plexus commands fail with "invalid client config key 'timeout_ms'"
      """
      CREATE HTTP CLIENT text_timeout CONFIG {
        'endpoint' = 'http://api.example.com', 'timeout_ms' = 'invalid'
      };
      """
    When these Plexus commands fail with "invalid client config key 'timeout_ms'"
      """
      CREATE HTTP CLIENT overflow_timeout CONFIG {
        'endpoint' = 'http://api.example.com', 'timeout_ms' = '18446744073709551616'
      };
      """
    When these Plexus commands fail with "client config key 'tls_cert_file' requires 'tls_key_file'"
      """
      CREATE HTTP CLIENT incomplete_tls CONFIG {
        'endpoint' = 'https://api.example.com', 'timeout_ms' = 5000,
        'tls_cert_file' = '/tmp/client.pem'
      };
      """
    Then SHOW CREATE EMITTER on the leader node renders these clauses
      | emitter   | clause                              |
      | allowed   | HTTP REQUEST EMITTER allowed        |
      | allowed   | TO api METHOD 'POST' PATH '/events' |
      | encoded   | TO api METHOD 'POST' PATH '/events' |
      | extension | TO api METHOD 'PURGE' PATH '/'      |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_configuration @http_emitter_validation
  Scenario Outline: HTTP REQUEST emitter HEADERS that no request can carry are refused at CREATE and ALTER
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (id STRING);
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = 'https://api.example.com', 'timeout_ms' = 5000,
        'secret.api_token' = 'Bearer s3cr3t',
        'secret.padded' = ' padded value'
      };
      """
    When these Plexus commands fail with "emitter 'deliver' in domain '{{domain}}' cannot use its HEADERS: header 'host' is invalid or reserved"
      """
      CREATE HTTP REQUEST EMITTER deliver FROM outgoing TO api
        METHOD 'POST' PATH '/events' HEADERS { 'host' = 'other.example' }
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "emitter 'deliver' in domain '{{domain}}' cannot use its HEADERS: header 'x-reason' has an invalid value"
      """
      CREATE HTTP REQUEST EMITTER deliver FROM outgoing TO api
        METHOD 'POST' PATH '/events' HEADERS { 'x-reason' = ' bad' }
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "emitter 'deliver' in domain '{{domain}}' cannot use its HEADERS: header 'X-Route' is set more than once"
      """
      CREATE HTTP REQUEST EMITTER deliver FROM outgoing TO api
        METHOD 'POST' PATH '/events' HEADERS { 'x-route' = 'a', 'X-Route' = CLIENT SECRET 'secret.api_token' }
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "emitter 'deliver' in domain '{{domain}}' cannot use its HEADERS: header 'authorization' reads client secret 'secret.absent', which client 'api' does not declare"
      """
      CREATE HTTP REQUEST EMITTER deliver FROM outgoing TO api
        METHOD 'POST' PATH '/events' HEADERS { 'authorization' = CLIENT SECRET 'secret.absent' }
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "emitter 'deliver' in domain '{{domain}}' cannot use its HEADERS: header 'authorization' reads client key 'timeout_ms', which is not a secret"
      """
      CREATE HTTP REQUEST EMITTER deliver FROM outgoing TO api
        METHOD 'POST' PATH '/events' HEADERS { 'authorization' = CLIENT SECRET 'timeout_ms' }
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "emitter 'deliver' in domain '{{domain}}' cannot use its HEADERS: client secret 'secret.padded' of header 'authorization' is not a valid header value"
      """
      CREATE HTTP REQUEST EMITTER deliver FROM outgoing TO api
        METHOD 'POST' PATH '/events' HEADERS { 'authorization' = CLIENT SECRET 'secret.padded' }
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    # A refusal names the header and never quotes a value.
    Then the last command error does not contain
      """
      padded value
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE HTTP REQUEST EMITTER deliver FROM outgoing TO api
        METHOD 'POST' PATH '/events' HEADERS { 'authorization' = CLIENT SECRET 'secret.api_token' }
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "emitter 'deliver' in domain '{{domain}}' cannot use its HEADERS: header 'x-reason' has an invalid value"
      """
      ALTER HTTP REQUEST EMITTER deliver SET HEADERS { 'x-reason' = ' bad' };
      """
    When these Plexus commands fail with "emitter 'deliver' in domain '{{domain}}' cannot use its HEADERS: header 'X-Route' is set more than once"
      """
      ALTER HTTP REQUEST EMITTER deliver SET HEADERS { 'x-route' = 'a', 'X-Route' = CLIENT SECRET 'secret.api_token' };
      """
    When these Plexus commands fail with "emitter 'deliver' in domain '{{domain}}' cannot use its HEADERS: header 'authorization' reads client secret 'secret.absent', which client 'api' does not declare"
      """
      ALTER HTTP REQUEST EMITTER deliver SET HEADERS { 'authorization' = CLIENT SECRET 'secret.absent' };
      """
    # The client a stored emitter reads its secret from is held to that emitter's HEADERS too.
    When these Plexus commands fail with "emitter 'deliver' in domain '{{domain}}' cannot use its HEADERS: client secret 'secret.api_token' of header 'authorization' is not a valid header value"
      """
      ALTER HTTP CLIENT api SET CONFIG { 'secret.api_token' = 'Bearer s3cr3t ' };
      """
    Then SHOW CREATE EMITTER on the leader node renders these clauses
      | emitter | clause                                                         |
      | deliver | HEADERS { 'authorization' = CLIENT SECRET 'secret.api_token' } |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_requests @emitter_payload_observations
  Scenario Outline: An HTTP REQUEST emitter sends each record with the method, path and headers its statement fixes and the record as its codec body
    Given HTTP receiver "api" is running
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
      CREATE WIRE JSON SCHEMA outbound_event_wire MODE STRICT (
        event_id string,
        tenant string,
        payload string
      );
      CREATE WIRE JSON CODEC outbound_event_codec
        FROM WIRE SCHEMA outbound_event_wire
        TO SCHEMA outbound_event;
      CREATE SCHEMA event_body (event_id STRING, payload STRING);
      CREATE WIRE JSON SCHEMA event_body_wire MODE STRICT (
        event_id string,
        payload string
      );
      CREATE WIRE JSON CODEC event_body_codec
        FROM WIRE SCHEMA event_body_wire
        TO SCHEMA event_body;
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_event_codec
        TO outgoing
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api
        CONFIG {
          'endpoint' = '{{http_receiver.api}}',
          'timeout_ms' = 5000,
          'secret.api_token' = 'Bearer s3cr3t'
        };
      CREATE HTTP REQUEST EMITTER deliver_event
        FROM outgoing
        ATTACHED
        TO api
          METHOD 'PATCH'
          PATH '/v1/events?notify=true'
          HEADERS {
            'content-type' = 'application/json',
            'authorization' = CLIENT SECRET 'secret.api_token',
            'x-empty' = '',
            'x-spaced' = 'a  b',
            'x-city' = 'Zürich'
          }
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          ENCODE USING event_body_codec
        INHERIT event_id, payload
        WHERE input.tenant != 'skipped'
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      {"event_id":"42","tenant":"north","payload":"first"}
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      {"event_id":"43","tenant":"skipped","payload":"filtered"}
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      {"event_id":"44","tenant":"south","payload":"second"}
      """
    # Every request has the head the statement fixes: the client secret's value, an empty value, an
    # internal run of spaces and UTF-8 bytes exactly as declared. The body is the record the route
    # kept, and a record the route filters sends no request.
    Then HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 1 is
      """
      PATCH /v1/events?notify=true
      Content-Type: application/json
      Authorization: Bearer s3cr3t
      X-Empty:
      X-Spaced: a  b
      X-City: Zürich

      {"event_id":"42","payload":"first"}
      """
    And HTTP receiver "api" request 2 is
      """
      PATCH /v1/events?notify=true
      Content-Type: application/json
      Authorization: Bearer s3cr3t
      X-Empty:
      X-Spaced: a  b
      X-City: Zürich

      {"event_id":"44","payload":"second"}
      """
    And HTTP receiver "api" has captured exactly 2 requests

    And within "30s" DESCRIBE EMITTER "deliver_event" on the leader node contains
      """
      batch container: JSON record
      """
    And within "30s" DESCRIBE EMITTER "deliver_event" on the leader node contains
      """
      payloads: 2 source_messages=2 encoded_bytes=71 size_bound_bytes=71 prepared_bytes=71
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_requests @emitter_payload_observations
  Scenario Outline: An HTTP REQUEST emitter declared without a body sends zero content bytes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING, request_method STRING, payload STRING);
      CREATE WIRE JSON SCHEMA outbound_event_wire MODE STRICT (
        event_id string,
        request_method string,
        payload string
      );
      CREATE WIRE JSON CODEC outbound_event_codec
        FROM WIRE SCHEMA outbound_event_wire
        TO SCHEMA outbound_event;
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_event_codec
        TO outgoing
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api
        CONFIG {
          'endpoint' = '{{http_receiver.api}}',
          'timeout_ms' = 5000
        };
      CREATE HTTP REQUEST EMITTER delete_event
        FROM outgoing WHERE input.request_method = 'DELETE'
        TO api
          METHOD 'DELETE'
          PATH '/v1/events'
          HEADERS { 'x-tenant' = 'north' }
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      {"event_id":"7","request_method":"DELETE","payload":"ignored"}
      """
    Then HTTP receiver "api" eventually receives at least 1 request
    And HTTP receiver "api" request 1 is
      """
      DELETE /v1/events
      X-Tenant: north
      """

    And within "30s" DESCRIBE EMITTER "delete_event" on the leader node contains
      """
      batch container: no body
      """
    And within "30s" DESCRIBE EMITTER "delete_event" on the leader node contains
      """
      payloads: 1 source_messages=1 encoded_bytes=0 size_bound_bytes=0 prepared_bytes=0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_requests @http_emitter_bodyless_length
  Scenario Outline: A bodyless POST, PUT or PATCH declares its empty content, which a strict endpoint requires, and a bodyless DELETE declares none
    # The receiver answers a POST, PUT or PATCH that declares no length with 411 and does not
    # capture it, as a strict origin server does.
    Given HTTP receiver "api" is running and requires a declared length on POST, PUT and PATCH requests
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And HTTP receiver "deletes" is running
    And HTTP receiver "deletes" answers unscripted requests with "respond 204"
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
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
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
      CREATE HTTP CLIENT deletes_api CONFIG {
        'endpoint' = '{{http_receiver.deletes}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER post_event FROM outgoing
        TO api METHOD 'POST' PATH '/post'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER put_event FROM outgoing
        TO api METHOD 'PUT' PATH '/put'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER patch_event FROM outgoing
        TO api METHOD 'PATCH' PATH '/patch'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER delete_event FROM outgoing
        TO deletes_api METHOD 'DELETE' PATH '/delete'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"}]
      """
    # Each emitter sends the one record with its own method; a refused request would be answered
    # 411 rather than captured.
    Then HTTP receiver "api" eventually receives at least 3 requests
    And HTTP receiver "api" captured one request that is
      """
      POST /post
      Content-Length: 0
      """
    And HTTP receiver "api" captured one request that is
      """
      PUT /put
      Content-Length: 0
      """
    And HTTP receiver "api" captured one request that is
      """
      PATCH /patch
      Content-Length: 0
      """
    And HTTP receiver "api" has captured exactly 3 requests
    And HTTP receiver "deletes" eventually receives at least 1 request
    And HTTP receiver "deletes" request 1 is
      """
      DELETE /delete
      """
    And HTTP receiver "deletes" request 1 has no header "Content-Length"
    And HTTP receiver "deletes" has captured exactly 1 request

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_requests
  Scenario Outline: HTTP REQUEST emitters send constant requests, and GET and HEAD only without a body
    Given HTTP receiver "posted" is running
    And HTTP receiver "posted" answers unscripted requests with "respond 202"
    And HTTP receiver "probed" is running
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
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT posted_api CONFIG {
        'endpoint' = '{{http_receiver.posted}}', 'timeout_ms' = 5000
      };
      CREATE HTTP CLIENT probed_api CONFIG {
        'endpoint' = '{{http_receiver.probed}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER post_event FROM outgoing
        TO posted_api
          METHOD 'POST'
          PATH '/v1/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          ENCODE USING event_body_codec
        INHERIT event_id, payload
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER get_event FROM outgoing
        TO probed_api
          METHOD 'GET'
          PATH '/v1/probe'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER head_event FROM outgoing
        TO probed_api
          METHOD 'HEAD'
          PATH '/v1/probe'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          WITHOUT BODY
        FLUSH IMMEDIATE
       ;
      START;
      """
    # Every record sends the same request to each emitter's destination; only the emitter with a
    # codec body carries the record.
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1","payload":"first"},{"event_id":"2","payload":"second"}]
      """
    Then HTTP receiver "posted" eventually receives at least 2 requests
    And HTTP receiver "posted" request 1 is
      """
      POST /v1/events

      {"event_id":"1","payload":"first"}
      """
    And HTTP receiver "posted" request 2 is
      """
      POST /v1/events

      {"event_id":"2","payload":"second"}
      """
    And HTTP receiver "probed" eventually receives at least 4 requests
    And HTTP receiver "probed" eventually captures requests that are
      """
      GET /v1/probe
      """
    And HTTP receiver "probed" eventually captures requests that are
      """
      HEAD /v1/probe
      """
    And HTTP receiver "probed" has captured exactly 4 requests
    And HTTP receiver "posted" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_requests
  Scenario Outline: A record whose HTTP body cannot be encoded sends no part of its request, and its error reads the original input, the captured state and the attempted body
    Given HTTP receiver "api" is running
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
      CREATE JAQ JSON CODEC guarded_body_codec TO SCHEMA event_body
        WITH JAQ TRANSFORMATIONS
          ON EMITTING 'if .event_id == "2" then error("unencodable") else {event_id: .event_id, payload: .payload} end';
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
        TO routes
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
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
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          ENCODE USING guarded_body_codec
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
    # Record 2's codec fails when the flush encodes its body, so no part of its request is sent. Its
    # error reads the tenant, which only the original input holds, and the prefix the captured state
    # held.
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1","tenant":"north","payload":"first"},{"event_id":"2","tenant":"south","payload":"second"},{"event_id":"3","tenant":"west","payload":"third"}]
      """
    # The JAQ transformation writes its JSON with a space after each separator, and each body is
    # exactly those bytes.
    Then HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 1 is
      """
      POST /tenants/north/events

      {"event_id": "1", "payload": "FIRST"}
      """
    And HTTP receiver "api" request 2 is
      """
      POST /tenants/north/events

      {"event_id": "3", "payload": "THIRD"}
      """
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      "event_id":"2" | "tenant":"south" | "error_code":"codec" | "operation":"encode" | "state_prefix":"/tenants/north" | "attempted_payload":"SECOND" | emitter 'guarded' failed to encode record
      """
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_requests
  Scenario Outline: HTTP request targets are normalized on the client origin, and an invalid target is refused when the emitter is declared
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And placeholder "long_segment" holds 8192 repetitions of "a"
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
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      """
    # A target that leaves the origin, normalizes to a path beginning with //, holds an invalid
    # escape, a fragment, a backslash or whitespace, is not origin-relative, or is one byte longer
    # than 8 KiB is refused.
    When these Plexus commands fail with "model 'refused' in domain '{{domain}}' is invalid: HTTP publish path is invalid"
      """
      CREATE HTTP REQUEST EMITTER refused FROM outgoing TO api
        METHOD 'POST' PATH '//other.example/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'refused' in domain '{{domain}}' is invalid: HTTP publish path is invalid"
      """
      CREATE HTTP REQUEST EMITTER refused FROM outgoing TO api
        METHOD 'POST' PATH '/a/..//events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'refused' in domain '{{domain}}' is invalid: HTTP publish path is invalid"
      """
      CREATE HTTP REQUEST EMITTER refused FROM outgoing TO api
        METHOD 'POST' PATH '/events?value=%ZZ'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'refused' in domain '{{domain}}' is invalid: HTTP publish path is invalid"
      """
      CREATE HTTP REQUEST EMITTER refused FROM outgoing TO api
        METHOD 'POST' PATH '/events#fragment'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'refused' in domain '{{domain}}' is invalid: HTTP publish path is invalid"
      """
      CREATE HTTP REQUEST EMITTER refused FROM outgoing TO api
        METHOD 'POST' PATH '/objects\a'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'refused' in domain '{{domain}}' is invalid: HTTP publish path is invalid"
      """
      CREATE HTTP REQUEST EMITTER refused FROM outgoing TO api
        METHOD 'POST' PATH 'https://other.example/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'refused' in domain '{{domain}}' is invalid: HTTP publish path is invalid"
      """
      CREATE HTTP REQUEST EMITTER refused FROM outgoing TO api
        METHOD 'POST' PATH '/events with space'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'refused' in domain '{{domain}}' is invalid: HTTP publish path is invalid"
      """
      CREATE HTTP REQUEST EMITTER refused FROM outgoing TO api
        METHOD 'POST' PATH '*'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands fail with "model 'refused' in domain '{{domain}}' is invalid: HTTP publish path is invalid"
      """
      CREATE HTTP REQUEST EMITTER refused FROM outgoing TO api
        METHOD 'POST' PATH '/{{long_segment}}'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE HTTP REQUEST EMITTER dotted FROM outgoing TO api
        METHOD 'POST' PATH '/v1/a/../events?tag=a&tag=b&q=a+b'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER escaped FROM outgoing TO api
        METHOD 'POST' PATH '/objects/a%2Fb'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER accented FROM outgoing TO api
        METHOD 'POST' PATH '/café'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER empty_query FROM outgoing TO api
        METHOD 'POST' PATH '/events?'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER accented_query FROM outgoing TO api
        METHOD 'POST' PATH '/v1/café?city=Zürich&city=Bern'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    # The statement keeps the path as written; every request sends it normalized on the origin.
    Then SHOW CREATE EMITTER on the leader node renders these clauses
      | emitter | clause                                   |
      | dotted  | PATH '/v1/a/../events?tag=a&tag=b&q=a+b' |
    When http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"}]
      """
    Then HTTP receiver "api" eventually receives at least 5 requests
    And HTTP receiver "api" captured one request that is
      """
      POST /v1/events?tag=a&tag=b&q=a+b
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /objects/a%2Fb
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /caf%C3%A9
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /events?
      """
    # Non-ASCII characters in the query are percent-encoded too, and repeated keys keep their order.
    And HTTP receiver "api" captured one request that is
      """
      POST /v1/caf%C3%A9?city=Z%C3%BCrich&city=Bern
      """
    And HTTP receiver "api" has captured exactly 5 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_requests @http_emitter_alter_head
  Scenario Outline: ALTER changes the request head every later request sends
    Given HTTP receiver "api" is running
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
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000,
        'secret.api_token' = 'Bearer s3cr3t'
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api METHOD 'POST' PATH '/v1/events' HEADERS { 'x-version' = '1' }
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s ENCODE USING outbound_events_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1"}]
      """
    Then HTTP receiver "api" eventually receives at least 1 request
    And HTTP receiver "api" request 1 is
      """
      POST /v1/events
      X-Version: 1

      {"event_id": "1"}
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER HTTP REQUEST EMITTER published SET METHOD 'PUT', SET PATH '/v2/events',
        SET HEADERS { 'x-version' = '2', 'authorization' = CLIENT SECRET 'secret.api_token' };
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"2"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 2 is
      """
      PUT /v2/events
      X-Version: 2
      Authorization: Bearer s3cr3t

      {"event_id": "2"}
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER HTTP REQUEST EMITTER published DROP HEADERS;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"3"}]
      """
    Then HTTP receiver "api" eventually receives at least 3 requests
    And HTTP receiver "api" request 3 is
      """
      PUT /v2/events

      {"event_id": "3"}
      """
    And HTTP receiver "api" request 3 has no header "X-Version"
    And HTTP receiver "api" request 3 has no header "Authorization"
    And HTTP receiver "api" has captured exactly 3 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_requests
  Scenario Outline: HTTP requests of interleaved branches keep their own records, and their errors stay in their branch
    Given HTTP receiver "api" is running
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
      CREATE SCHEMA event_body (event_id STRING, payload STRING);
      CREATE JAQ JSON CODEC event_body_codec TO SCHEMA event_body
        WITH JAQ TRANSFORMATIONS
          ON EMITTING 'if .payload == "unencodable" then error("unencodable") else {event_id: .event_id, payload: .payload} end';
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE SCHEMA rejected_request (event_id STRING, operation STRING);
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
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          ENCODE USING event_body_codec
        INHERIT event_id, payload
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON ANY ERROR SEND TO rejected_requests
          SET event_id = input.event_id,
              operation = error.operation;
      CREATE SUBSCRIPTION rejected_requests_subscription TO rejected_requests;
      START;
      """
    # The first record of each branch cannot be encoded, so it is rejected into its own branch and
    # sends no request; the branch's later records are still sent.
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"n1","tenant":"north","payload":"unencodable"},{"event_id":"s1","tenant":"south","payload":"unencodable"},{"event_id":"n2","tenant":"north","payload":"north-2"},{"event_id":"s2","tenant":"south","payload":"south-2"},{"event_id":"n3","tenant":"north","payload":"north-3"}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "event_id":"n1" | "operation":"encode" | key={"tenant":"north"}
      "event_id":"s1" | "operation":"encode" | key={"tenant":"south"}
      """
    And HTTP receiver "api" eventually receives at least 3 requests
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id": "n2", "payload": "north-2"}
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id": "n3", "payload": "north-3"}
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id": "s2", "payload": "south-2"}
      """
    And HTTP receiver "api" has captured exactly 3 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_requests
  Scenario Outline: Interleaved branches of two source relays, each relay collected on its own, keep their own records and error routes, with one request awaiting a response at a time
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers requests whose body contains '"event_id":"n2"' with "respond 404; after 100ms"
    And HTTP receiver "api" answers requests whose body contains '"event_id":"s3"' with "respond 409; after 100ms"
    And HTTP receiver "api" answers unscripted requests with "respond 204; after 100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA outbound_event (event_id STRING, tenant STRING, source STRING, payload STRING);
      CREATE JAQ JSON CODEC outbound_events_codec TO SCHEMA outbound_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA event_body (event_id STRING, payload STRING);
      CREATE WIRE JSON SCHEMA event_body_wire MODE STRICT (event_id string, payload string);
      CREATE WIRE JSON CODEC event_body_codec FROM WIRE SCHEMA event_body_wire TO SCHEMA event_body;
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE SCHEMA rejected_request (event_id STRING, source STRING, error_message STRING);
      CREATE RELAY source_a SCHEMA outbound_event PARAMETRIZED BY by_tenant;
      CREATE RELAY source_b SCHEMA outbound_event PARAMETRIZED BY by_tenant;
      CREATE RELAY rejected_requests SCHEMA rejected_request PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress_a ON edge PATH '/a';
      CREATE HTTP ENDPOINT ingress_b ON edge PATH '/b';
      CREATE HTTP ENDPOINT INGESTOR from_a
        FROM ingress_a MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO source_a
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR from_b
        FROM ingress_b MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO source_b
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER tenant_events
        FROM source_a, source_b
        COLLECT FOR 200ms MAX BATCH SIZE 1MiB
        TO api
          METHOD 'POST'
          PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          ENCODE USING event_body_codec
        INHERIT event_id, payload
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON ANY ERROR SEND TO rejected_requests
          SET event_id = input.event_id,
              source = input.source,
              error_message = error.message;
      CREATE SUBSCRIPTION rejected_requests_subscription TO rejected_requests;
      START;
      """
    # Both relays carry records of both branches. Every response takes 100ms, so requests the
    # emitter sent side by side would await their responses together at the receiver.
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/a"
      """
      [{"event_id":"n1","tenant":"north","source":"a","payload":"a-n1"},{"event_id":"s1","tenant":"south","source":"a","payload":"a-s1"},{"event_id":"n2","tenant":"north","source":"a","payload":"a-n2"}]
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/b"
      """
      [{"event_id":"s2","tenant":"south","source":"b","payload":"b-s2"},{"event_id":"n3","tenant":"north","source":"b","payload":"b-n3"},{"event_id":"s3","tenant":"south","source":"b","payload":"b-s3"}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "event_id":"n2" | "source":"a" | "error_message":"HTTP endpoint answered with status 404" | key={"tenant":"north"}
      "event_id":"s3" | "source":"b" | "error_message":"HTTP endpoint answered with status 409" | key={"tenant":"south"}
      """
    And HTTP receiver "api" eventually receives at least 6 requests
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id":"n1","payload":"a-n1"}
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id":"s1","payload":"a-s1"}
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id":"n2","payload":"a-n2"}
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id":"s2","payload":"b-s2"}
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id":"n3","payload":"b-n3"}
      """
    And HTTP receiver "api" captured one request that is
      """
      POST /events

      {"event_id":"s3","payload":"b-s3"}
      """
    And HTTP receiver "api" has captured exactly 6 requests
    And HTTP receiver "api" never had more than 1 request awaiting a response

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_requests
  Scenario Outline: A retried HTTP request repeats its encoded body exactly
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
      CREATE SCHEMA stamped_body (event_id STRING, payload STRING, nonce STRING);
      CREATE JAQ JSON CODEC stamped_body_codec TO SCHEMA stamped_body
        WITH JAQ TRANSFORMATIONS ON EMITTING '. + {encoded_at: now}';
      CREATE RELAY outgoing SCHEMA outbound_event UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT outgoing_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR outgoing_ingestor
        FROM outgoing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING outbound_events_codec
        TO outgoing
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER stamped FROM outgoing
        TO api
          METHOD 'POST'
          PATH '/v1/events'
          HEADERS { 'content-type' = 'application/json' }
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING stamped_body_codec
        INHERIT event_id, payload
        SET nonce = uuid_v4()
        FLUSH IMMEDIATE;
      START;
      """
    # The receiver reads the first request in full and closes the connection without answering,
    # so the emitter retries a request whose response it lost. The body nonce and the codec's
    # encoding time are generated once, when the request is prepared.
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"1","payload":"first"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 1 carries header "Content-Type" and a body containing "encoded_at"
    And HTTP receiver "api" request 2 repeats request 1

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_emitter_requests
  Scenario Outline: An explicitly leaked sensitive value reaches the endpoint in the body
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA account_event (account_id STRING SENSITIVE, note STRING);
      CREATE JAQ JSON CODEC account_events_codec TO SCHEMA account_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA account_body (account_id STRING SENSITIVE, note STRING);
      CREATE WIRE JSON SCHEMA account_body_wire MODE STRICT (account_id string, note string);
      CREATE WIRE JSON CODEC account_body_codec FROM WIRE SCHEMA account_body_wire TO SCHEMA account_body;
      CREATE RELAY accounts SCHEMA account_event UNPARAMETRIZED;
      CREATE VHOST edge http-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT accounts_ingress ON edge PATH '/accounts';
      CREATE HTTP ENDPOINT INGESTOR accounts_ingestor
        FROM accounts_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING account_events_codec
        TO accounts
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER leaked FROM accounts
        TO api
          METHOD 'PUT'
          PATH '/accounts'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          ENCODE USING account_body_codec
        SET account_id = leak_sensitive(input.account_id),
            note = input.note
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "http-emitter-{{test_id}}.example.com" path "/accounts"
      """
      [{"account_id":"acct-7","note":"renewed"}]
      """
    Then HTTP receiver "api" eventually receives at least 1 request
    And HTTP receiver "api" request 1 is
      """
      PUT /accounts

      {"account_id":"acct-7","note":"renewed"}
      """
    And HTTP receiver "api" has captured exactly 1 request

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
