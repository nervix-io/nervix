Feature: HTTP client ingestion
  @http_poll_header_utf8
  Scenario Outline: HTTP polling preserves UTF-8 response header values on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; header X-City: Zürich; body {"user_id":42}
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE SCHEMA routed_event ( user_id I64, city STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA routed_event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL SET city = read_header('x-city') UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then within "60s" the relay subscription receives a payload
      """
      "city":"Zürich"
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_poll_header_invalid_utf8
  Scenario Outline: HTTP polling drops and counts invalid UTF-8 response header values on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      raw HTTP/1.1 200 OK\r\ncontent-length: 14\r\nx-city: \xFF\r\n\r\n{"user_id":43}
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE SCHEMA routed_event ( user_id I64, city STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA routed_event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL SET city = read_header('x-city') UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then within "60s" the relay subscription receives a payload
      """
      "user_id":43
      """
    And the last relay subscription payload does not contain "city\""
    And within "10s" node "node-1" eventually reports describe ingestor "polled" as "status: running"
    And the last command output owner is saved as placeholder "poll_owner"
    And node "{{poll_owner}}" observability metric "nervix_ingestor_header_values_dropped_total" with labels eventually equals 1
      """
      domain="{{domain}}"
      ingestor="polled"
      physical_node_id="{{poll_owner}}"
      connector="HTTP"
      entity="REQUEST"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: HTTP polling declares its request and client transport contract on <cluster_size> nodes
    Given the HTTP mock server is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE SCHEMA routed_event ( user_id I64, status U16 OPTIONAL, polled_at DATETIME OPTIONAL );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA routed_event UNPARAMETRIZED;
      """
    When these Plexus statements fail with "missing required client config key 'timeout_ms'"
      """
      CREATE HTTP CLIENT missing_timeout CONFIG { 'endpoint' = 'http://127.0.0.1:9/events' };
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{mock_http_addr}}/http/{{test_id}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled FROM source
        METHOD 'GET' HEADERS { 'accept' = 'application/json' }
        MAX BODY SIZE 1MiB ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s MODE NO ACK ON QUIESCE SUSPEND
        DECODE USING event_codec TO events INHERIT ALL
        SET status = metadata.status, polled_at = metadata.polled_at UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      SHOW CREATE INGESTOR polled;
      """
    Then the last command output contains
      """
      METHOD 'GET'
      """
    And the last command output contains
      """
      HEADERS { 'accept' = 'application/json' }
      """
    And the last command output contains
      """
      MAX BODY SIZE 1MiB
      """
    And the relay subscription receives a payload
      """
      "status":200
      """
    And the relay subscription receives a payload
      """
      "polled_at":
      """
    When these Plexus statements fail with "BATCH"
      """
      CREATE HTTP REQUEST EMITTER batched FROM events TO source
        METHOD 'POST' PATH '/events' ON RESPONSE 2xx OK ON RESPONSE 403 MISCONFIGURED ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
        WITHOUT BODY BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: HTTP polling resolves its endpoint with the node DNS fixture
    Given the HTTP mock server is running
    And cluster peers are addressed by "DNS names"
    And a <cluster_size> node nervix cluster is started
    And the HTTP mock endpoint is published under fixture DNS
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA user_id_branch (user_id I64);
      CREATE PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
      CREATE HTTP CLIENT http_main CONFIG {
        'endpoint' = '{{mock_http_dns_addr}}/http/{{test_id}}',
        'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR http_notifications
      FROM http_main METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
      MODE NO ACK ON QUIESCE SUSPEND DECODE USING notification_codec
      FILTER WHERE payload.bytes > (CAST::< U64 >(0))
      TO notifications
      INHERIT ALL
      PARAMETRIZED BY by_http_notifications
      SET user_id = message.user_id
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then the DNS fixture eventually receives a question for the HTTP mock
    And the relay subscription receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: HTTP client ingestor polls a remote endpoint and delivers a JSON payload
    Given the HTTP mock server is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE HTTP CLIENT http_main
        CONFIG {
          'endpoint' = '{{mock_http_addr}}/http/{{test_id}}',
          'timeout_ms' = 5000
        };
        CREATE HTTP REQUEST INGESTOR http_notifications
        FROM http_main METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then the relay subscription receives a payload
      """
      {"user_id":42}
      """
    And the last relay subscription payload contains key fragment '{"user_id":42}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: HTTP client ingestor reports transient source failures and recovers
    Given the HTTP mock server is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When ingestor "http_notifications" enters fault mode
    And these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE HTTP CLIENT http_main
        CONFIG {
          'endpoint' = '{{mock_http_addr}}/http/{{test_id}}',
          'timeout_ms' = 5000
        };
        CREATE HTTP REQUEST INGESTOR http_notifications
        FROM http_main METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "5s" DESCRIBE INGESTOR "http_notifications" on the leader node contains
      """
      transient error: ingestor fault injector failed intake
      """
    When ingestor "http_notifications" leaves fault mode
    Then the relay subscription receives a payload
      """
      {"user_id":42}
      """
    And within "5s" DESCRIBE INGESTOR "http_notifications" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @http_ingestor_connection_outcome
  Scenario Outline: A peer that refuses an ingestor's credentials is shown as misconfigured until it accepts them
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; body {"user_id":42}
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And node-1 starts with connector-reconnect-max-delay = 1s
    And node-2 starts with connector-reconnect-max-delay = 1s
    And node-3 starts with connector-reconnect-max-delay = 1s
    And a <cluster_size> node nervix cluster is started
    When ingestor "polled" has its credentials refused by the test peer
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (user_id I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then within "20s" DESCRIBE INGESTOR "polled" on every node contains
      """
      misconfigured: the test peer refused the ingestor's credentials
      """
    And within "20s" DESCRIBE INGESTOR "polled" on every node contains
      """
      reconnect backoff: 1s
      """
    And the last command output owner is saved as placeholder "poll_owner"
    And node "{{poll_owner}}" observability metric "nervix_ingestor_resumes_total" with labels eventually reaches at least 1
      """
      ingestor="polled"
      connector="HTTP"
      entity="REQUEST"
      outcome="misconfigured"
      """
    When ingestor "polled" leaves fault mode
    Then within "30s" the relay subscription receives a payload
      """
      {"user_id":42}
      """
    And within "20s" DESCRIBE INGESTOR "polled" on every node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_polling_request
  Scenario Outline: HTTP polling sends the method and headers its statement declares on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with 'respond 200; body {"user_id":42}'
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE HTTP REQUEST INGESTOR polled FROM source
        METHOD 'POST' HEADERS { 'accept' = 'application/json', 'X-Tenant' = 'north' } ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then the relay subscription receives a payload
      """
      {"user_id":42}
      """
    And HTTP receiver "api" eventually captures requests that are
      """
      POST /poll
      Accept: application/json
      X-Tenant: north
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_polling_request
  Scenario Outline: A response above MAX BODY SIZE fails its poll until ALTER raises the bound on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with 'respond 200; body {"user_id":42}'
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD 'GET' MAX BODY SIZE 8B ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "polled" on the leader node contains
      """
      HTTP ingestor response exceeds MAX BODY SIZE 8B
      """
    When these Plexus statements are executed on the leader node
      """
      ALTER HTTP REQUEST INGESTOR polled
        SET FROM source METHOD 'GET' MAX BODY SIZE 1KiB ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s MODE NO ACK ON QUIESCE SUSPEND;
      """
    Then the relay subscription receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_polling_request
  Scenario Outline: ALTER SET FROM changes the request the next poll sends on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with 'respond 200; body {"user_id":42}'
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE HTTP REQUEST INGESTOR polled FROM source
        METHOD 'GET' HEADERS { 'x-revision' = 'first' } ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then HTTP receiver "api" eventually captures requests that are
      """
      GET /poll
      X-Revision: first
      """
    When these Plexus statements are executed on the leader node
      """
      ALTER HTTP REQUEST INGESTOR polled
        SET FROM source METHOD 'POST' HEADERS { 'x-revision' = 'second' } MAX BODY SIZE 2MiB ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND;
      SHOW CREATE INGESTOR polled;
      """
    Then the last command output contains
      """
      METHOD 'POST' HEADERS { 'x-revision' = 'second' } MAX BODY SIZE 2MiB ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
      """
    And HTTP receiver "api" eventually captures requests that are
      """
      POST /poll
      X-Revision: second
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_polling_secret
  Scenario Outline: A polling header sends a client secret that no inspection prints on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with 'respond 200; body {"user_id":42}'
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000,
        'secret.api_token' = 'Bearer fixture-token'
      };
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE HTTP REQUEST INGESTOR polled FROM source
        METHOD 'GET'
        HEADERS { 'accept' = 'application/json', 'authorization' = CLIENT SECRET 'secret.api_token' }
        ON RESPONSE 2xx OK
        ON RESPONSE ANY RETRY
        EVERY 1s MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      SHOW CREATE INGESTOR polled;
      """
    Then the last command output contains
      """
      HEADERS { 'accept' = 'application/json', 'authorization' = CLIENT SECRET 'secret.api_token' }
      """
    And the last command output does not contain
      """
      fixture-token
      """
    And HTTP receiver "api" eventually captures requests that are
      """
      GET /poll
      Accept: application/json
      Authorization: Bearer fixture-token
      """
    And the relay subscription receives a payload
      """
      {"user_id":42}
      """
    When these Plexus statements are executed on the leader node
      """
      DESCRIBE INGESTOR polled;
      """
    Then the last command output contains
      """
      HEADERS { 'accept' = 'application/json', 'authorization' = CLIENT SECRET 'secret.api_token' }
      """
    And the last command output does not contain
      """
      fixture-token
      """
    When these Plexus statements are executed on the leader node
      """
      SHOW CREATE CLIENT source;
      """
    Then the last command output contains
      """
      'secret.api_token' = '********'
      """
    And the last command output does not contain
      """
      fixture-token
      """
    When these Plexus statements are executed on the leader node
      """
      DESCRIBE CLIENT source;
      """
    Then the last command output contains
      """
      secret.api_token: ********
      """
    And the last command output does not contain
      """
      fixture-token
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_polling_secret
  Scenario Outline: A polling header that cannot read its client secret is refused on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = 'http://polling.nervix.test/poll', 'timeout_ms' = 5000,
        'secret.api_token' = 'Bearer fixture-token',
        'secret.padded' = ' padded value'
      };
      """
    When these Plexus statements fail with "<refusal>"
      """
      CREATE HTTP REQUEST INGESTOR polled FROM source
        METHOD 'GET' HEADERS { <headers> } ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE HTTP REQUEST INGESTOR polled FROM source
        METHOD 'GET' HEADERS { 'authorization' = CLIENT SECRET 'secret.api_token' } ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    When these Plexus statements fail with "<refusal>"
      """
      ALTER HTTP REQUEST INGESTOR polled
        SET FROM source METHOD 'GET' HEADERS { <headers> } ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s MODE NO ACK ON QUIESCE SUSPEND;
      """

    Examples:
      | cluster_size | headers                                                         | refusal                                                                                                                                                             |
      | 1            | 'authorization' = CLIENT SECRET 'secret.absent'                 | ingestor 'polled' in domain '{{domain}}' cannot use its HEADERS: header 'authorization' reads client secret 'secret.absent', which client 'source' does not declare |
      | 3            | 'authorization' = CLIENT SECRET 'secret.absent'                 | ingestor 'polled' in domain '{{domain}}' cannot use its HEADERS: header 'authorization' reads client secret 'secret.absent', which client 'source' does not declare |
      | 1            | 'authorization' = CLIENT SECRET 'timeout_ms'                    | ingestor 'polled' in domain '{{domain}}' cannot use its HEADERS: header 'authorization' reads client key 'timeout_ms', which is not a secret                        |
      | 3            | 'authorization' = CLIENT SECRET 'timeout_ms'                    | ingestor 'polled' in domain '{{domain}}' cannot use its HEADERS: header 'authorization' reads client key 'timeout_ms', which is not a secret                        |
      | 1            | 'authorization' = CLIENT SECRET 'secret.padded'                 | ingestor 'polled' in domain '{{domain}}' cannot use its HEADERS: client secret 'secret.padded' of header 'authorization' is not a valid header value                |
      | 3            | 'authorization' = CLIENT SECRET 'secret.padded'                 | ingestor 'polled' in domain '{{domain}}' cannot use its HEADERS: client secret 'secret.padded' of header 'authorization' is not a valid header value                |
      | 1            | 'x-event' = 'one', 'X-Event' = CLIENT SECRET 'secret.api_token' | ingestor 'polled' in domain '{{domain}}' cannot use its HEADERS: header 'X-Event' is set more than once                                                             |
      | 3            | 'x-event' = 'one', 'X-Event' = CLIENT SECRET 'secret.api_token' | ingestor 'polled' in domain '{{domain}}' cannot use its HEADERS: header 'X-Event' is set more than once                                                             |

  @http_polling_request
  Scenario Outline: A polling METHOD that HTTP cannot send is refused on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = 'http://polling.nervix.test/poll', 'timeout_ms' = 5000
      };
      """
    When these Plexus statements fail with "ingestor 'polled' in domain '{{domain}}' cannot use its METHOD: method is not a supported HTTP token"
      """
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD '<method>' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    Then the last command error message contains "method is not a supported HTTP token" exactly once
    When these Plexus statements are executed on the leader node
      """
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    When these Plexus statements fail with "ingestor 'polled' in domain '{{domain}}' cannot use its METHOD: method is not a supported HTTP token"
      """
      ALTER HTTP REQUEST INGESTOR polled
        SET FROM source METHOD '<method>' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s MODE NO ACK ON QUIESCE SUSPEND;
      """
    Then the last command error message contains "method is not a supported HTTP token" exactly once

    Examples:
      | cluster_size | method   |
      | 1            | TRACE    |
      | 3            | TRACE    |
      | 1            | GET POST |
      | 3            | GET POST |

  @http_poll_backoff
  Scenario Outline: A poll asked to slow down until between two beats runs at the instant its Retry-After names, as the beat it deferred, on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; body {"user_id":1}
      respond 429; header Retry-After: 4
      respond 200; body {"user_id":2}
      respond 200; body {"user_id":3}
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE SCHEMA polled_event ( user_id I64, polled_at DATETIME OPTIONAL );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA polled_event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 3s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL SET polled_at = metadata.polled_at UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    # The second poll is answered 429 and asked to wait four seconds, which ends between the next
    # two beats. The next beat's poll waits for that instant and keeps its beat as its polled_at;
    # the beat after it polls as usual.
    Then within "60s" the relay subscription receives payloads whose "polled_at" steps by "6s, 3s"
    And HTTP receiver "api" request 3 arrived at least "4s" after request 2

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_poll_backoff
  Scenario Outline: A poll asked to slow down for an hour defers one beat and no more, and DESCRIBE INGESTOR shows the server's back-off, on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; body {"user_id":1}
      respond 429; header Retry-After: 3600
      respond 200; body {"user_id":2}
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE SCHEMA polled_event ( user_id I64, polled_at DATETIME OPTIONAL );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA polled_event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 3s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL SET polled_at = metadata.polled_at UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    And within "5s" DESCRIBE INGESTOR "polled" on the leader node contains
      """
      server back-off: Retry-After 1h
      """
    # An hour's Retry-After defers the next poll by one beat and no more: the beat after the
    # refused poll is dropped, and the beat after that polls.
    And within "60s" the relay subscription receives payloads whose "polled_at" steps by "9s"
    And HTTP receiver "api" request 3 arrived at least "5s" after request 2
    And within "10s" DESCRIBE INGESTOR "polled" on the leader node contains
      """
      server back-off: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The statement's ON RESPONSE arms say what each answer to a poll means. A refused answer is an
  # error of the ingestor's own, which its arms read with the answer's status and body, and the
  # next poll runs on schedule.
  @http_polling_responses
  Scenario Outline: A poll the ON RESPONSE arms refuse reaches the ingestor's own error arms with its status and body on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond <status>; body {"error":"no such feed"}
      respond 200; body {"user_id":42}
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (user_id I64);
      CREATE SCHEMA refused_poll (
        class STRING, operation STRING, message STRING,
        external_code STRING OPTIONAL, body BYTES OPTIONAL
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY refused_polls SCHEMA refused_poll UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD 'GET'
        ON RESPONSE 2xx OK
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        ON REJECTED ERROR SEND TO refused_polls
          SET class = error.class, operation = error.operation, message = error.message,
              external_code = error.external_code, body = leak_sensitive(error.payload)
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION refused_poll_subscription TO refused_polls;
      START;
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "class":"<class>" | "operation":"poll" | "message":"refused poll: the source of the HTTP ingestor refused its poll: HTTP ingestor returned status <status> <reason>" | "external_code":"<status>" | "body":"eyJlcnJvciI6Im5vIHN1Y2ggZmVlZCJ9"
      """
    And HTTP receiver "api" eventually receives at least 2 requests

    Examples:
      | cluster_size | status | reason            | class             |
      | 1            | 404    | Not Found         | refused           |
      | 3            | 404    | Not Found         | refused           |
      | 1            | 413    | Payload Too Large | destination_limit |
      | 3            | 413    | Payload Too Large | destination_limit |

  # An answer the arms call OK is data whatever its status: this service answers 404 with a body
  # that still carries records.
  @http_polling_responses
  Scenario Outline: A poll the ON RESPONSE arms call OK is decoded whatever its status on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 404; body {"user_id":7}
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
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
        ON RESPONSE 2xx, 404 OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then within "30s" the relay subscription receives a payload
      """
      {"user_id":7}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_polling_responses
  Scenario Outline: A poll the ON RESPONSE arms call MISCONFIGURED is shown as misconfigured until the endpoint accepts it on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 401
      respond 401
      respond 200; body {"user_id":42}
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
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
        ON RESPONSE 2xx OK ON RESPONSE 401 MISCONFIGURED ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then within "20s" DESCRIBE INGESTOR "polled" on the leader node contains
      """
      HTTP ingestor returned status 401 Unauthorized
      """
    And within "30s" the relay subscription receives a payload
      """
      {"user_id":42}
      """
    And within "20s" DESCRIBE INGESTOR "polled" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
