Feature: Websocket client ingestion
  Scenario Outline: Websocket client ingestor connects to a remote endpoint and delivers a JSON payload
    Given Kafka is running
    And the HTTP mock server is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And cluster peers are addressed by "DNS names"
    And a <cluster_size> node nervix cluster is started
    And the WebSocket mock endpoints are published under fixture DNS
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "notifications_out_{{test_id}}" is observed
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
      CREATE IF NOT EXISTS PARAMETRIZER by_ws_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_ws_notifications;

      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };

      CREATE WEBSOCKETS CLIENT ws_main
        CONFIG {
          'endpoint' = '{{mock_ws_dns_addr}}/ws/{{test_id}}'
        };

      CREATE KAFKA TOPIC EMITTER kafka_forward FROM notifications TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
      """
    And these Plexus commands are executed
      """
      CREATE WEBSOCKETS CONNECTION INGESTOR ws_notifications
        FROM ws_main MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        FILTER WHERE payload.bytes > (0 AS U64)
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_ws_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
      START;
      """
    Then within "10s" the observed broker receives payloads
      """
      {"user_id":42}
      """
    And the DNS fixture eventually receives a question for "websocket.nervix.test"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Websocket client ingestor reports transient source failures and recovers
    Given the HTTP mock server is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When ingestor "ws_notifications" enters fault mode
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
        CREATE IF NOT EXISTS PARAMETRIZER by_ws_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_ws_notifications;
        CREATE WEBSOCKETS CLIENT ws_main
        CONFIG {
          'endpoint' = '{{mock_ws_addr}}/ws/{{test_id}}'
        };
        CREATE WEBSOCKETS CONNECTION INGESTOR ws_notifications
        FROM ws_main MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_ws_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "5s" DESCRIBE INGESTOR "ws_notifications" on the leader node contains
      """
      transient error: ingestor fault injector failed intake
      """
    When ingestor "ws_notifications" leaves fault mode
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    And within "5s" DESCRIBE INGESTOR "ws_notifications" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @websocket_source_lifecycle @deloxide_stress
  Scenario Outline: Dropping a WebSocket ingestor sends its peer a Close frame on <cluster_size> nodes
    Given a WebSocket lifecycle peer closes its first 0 connections
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE WEBSOCKETS CLIENT ws_main CONFIG { 'endpoint' = '{{websocket_peer}}' };
      CREATE WEBSOCKETS CONNECTION INGESTOR ws_notifications
        FROM ws_main MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    When these Plexus statements are executed on the leader node
      """
      DROP INGESTOR ws_notifications;
      """
    Then the WebSocket lifecycle peer receives a Close frame

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @websocket_source_lifecycle @deloxide_stress
  Scenario Outline: A repeatedly closing WebSocket peer is reconnected with growing delays on <cluster_size> nodes
    Given a WebSocket lifecycle peer closes its first 3 connections
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE WEBSOCKETS CLIENT ws_main CONFIG { 'endpoint' = '{{websocket_peer}}' };
      CREATE WEBSOCKETS CONNECTION INGESTOR ws_notifications
        FROM ws_main MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then the WebSocket lifecycle peer observes growing reconnect delays
    And within "10s" DESCRIBE INGESTOR "ws_notifications" on the leader node contains
      """
      transient error: WebSocket peer closed with code 1013: fixture restart
      """
    And within "10s" DESCRIBE INGESTOR "ws_notifications" on the leader node contains
      """
      reconnect backoff: 1s
      """
    When the WebSocket lifecycle peer sends its payload
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    And within "10s" DESCRIBE INGESTOR "ws_notifications" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @websocket_source_lifecycle @deloxide_stress
  Scenario: Moving a WebSocket ingestor closes its former session gracefully
    Given a WebSocket lifecycle peer closes its first 0 connections
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE WEBSOCKETS CLIENT ws_main CONFIG { 'endpoint' = '{{websocket_peer}}' };
      CREATE WEBSOCKETS CONNECTION INGESTOR ws_notifications
        FROM ws_main MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    When these Plexus statements are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "ws_notifications" is saved as placeholder "original_ws_owner"
    When these Plexus statements are executed on the leader node
      """
      DRAIN NODE {{original_ws_owner}};
      """
    Then the WebSocket lifecycle peer receives a Close frame
    Then the relay subscription receives a payload
      """
      "user_id":42
      """

  # A server that answers the opening upgrade with 401 or 403 refuses the client access, and answers
  # every later attempt the same way until an operator changes the login or the permission. The
  # ingestor waits its node's longest reconnect wait between attempts and reads again by itself once
  # the server lets it in.
  @websocket_outcomes
  Scenario Outline: A WebSocket endpoint that refuses the upgrade with <refusal> is shown as misconfigured until it lets the client in on <cluster_size> nodes
    Given a WebSocket ending peer refuses every upgrade with HTTP status <status>
    And node-1 starts with runtime-reconnect-max = 4s
    And node-2 starts with runtime-reconnect-max = 4s
    And node-3 starts with runtime-reconnect-max = 4s
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE WEBSOCKETS CLIENT ws_main CONFIG { 'endpoint' = '{{websocket_peer}}' };
      CREATE WEBSOCKETS CONNECTION INGESTOR ws_notifications
        FROM ws_main MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      misconfigured: the WebSocket endpoint at {{websocket_peer_address}} refused the upgrade with HTTP status <refusal>
      """
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      reconnect backoff: 4s
      """
    And the last command output contains
      """
      transient error: -
      """
    And the WebSocket ending peer ends 2 connections at least "200ms" apart
    When the WebSocket ending peer lets the client in
    Then within "60s" the relay subscription receives a payload
      """
      "user_id":42
      """
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size | status | refusal          |
      | 1            | 401    | 401 Unauthorized |
      | 3            | 401    | 401 Unauthorized |
      | 1            | 403    | 403 Forbidden    |
      | 3            | 403    | 403 Forbidden    |

  # A peer that closes its connection with 1008 says the client broke a rule of it: a missing
  # subscription, a login it does not accept. No later attempt helps until an operator changes what
  # the client sends. The ingestor starts with its short reconnect wait, grows it on later failures,
  # and keeps the peer's code and reason in what it shows.
  @websocket_outcomes
  Scenario Outline: A WebSocket peer that closes with 1008 is shown as misconfigured with its code and reason until it lets the client in on <cluster_size> nodes
    Given a WebSocket ending peer closes every connection with code 1008 and reason "subscribe first"
    And node-1 starts with runtime-reconnect-max = 4s
    And node-2 starts with runtime-reconnect-max = 4s
    And node-3 starts with runtime-reconnect-max = 4s
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE WEBSOCKETS CLIENT ws_main CONFIG { 'endpoint' = '{{websocket_peer}}' };
      CREATE WEBSOCKETS CONNECTION INGESTOR ws_notifications
        FROM ws_main MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      misconfigured: WebSocket peer closed with code 1008: subscribe first
      """
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      reconnect backoff: 4s
      """
    And the last command output contains
      """
      transient error: -
      """
    And the WebSocket ending peer ends 2 connections at least "200ms" apart
    When the WebSocket ending peer lets the client in
    Then within "60s" the relay subscription receives a payload
      """
      "user_id":42
      """
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A peer that closes with 1008 before the client's signaling completes refuses the setup the same
  # way. The connection never became ready, so the ingestor is no longer shown as misconfigured once
  # one does, without waiting for a batch.
  @websocket_outcomes
  Scenario Outline: A WebSocket peer that closes with 1008 during signaling is shown as misconfigured until signaling completes on <cluster_size> nodes
    Given a WebSocket ending peer closes every connection with code 1008 and reason "unknown subscriber"
    And node-1 starts with runtime-reconnect-max = 4s
    And node-2 starts with runtime-reconnect-max = 4s
    And node-3 starts with runtime-reconnect-max = 4s
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE SIGNALING PROTOCOL subscribe_user FORMAT JSON ON CONNECT
        SEND JAQ '{op: "subscribe"}'
        WAIT JAQ '.user_id == 42' TIMEOUT 30s;
      CREATE WEBSOCKETS CLIENT ws_main WITH SIGNALING PROTOCOL subscribe_user
        CONFIG { 'endpoint' = '{{websocket_peer}}' };
      CREATE WEBSOCKETS CONNECTION INGESTOR ws_notifications
        FROM ws_main MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      misconfigured: peer closed before signaling completed with code 1008: unknown subscriber
      """
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      reconnect backoff: 4s
      """
    And the last command output contains
      """
      transient error: -
      """
    And the WebSocket ending peer ends 2 connections at least "200ms" apart
    When the WebSocket ending peer lets the client in
    Then within "60s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # An endpoint whose certificate the client does not trust fails the TLS of every attempt the same
  # way until an operator gives the client the authority that signed it, or corrects the endpoint.
  @websocket_outcomes
  Scenario Outline: A WebSocket endpoint whose certificate the client does not trust is shown as misconfigured until a client that trusts it is set on <cluster_size> nodes
    Given the HTTP mock server is running
    And node-1 starts with runtime-reconnect-max = 4s
    And node-2 starts with runtime-reconnect-max = 4s
    And node-3 starts with runtime-reconnect-max = 4s
    And cluster peers are addressed by "DNS names"
    And a <cluster_size> node nervix cluster is started
    And the WebSocket mock endpoints are published under fixture DNS
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has dev TLS resource directory "dev_tls"
    When these Plexus commands are executed
      """
      CREATE RESOURCE dev_tls;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE dev_tls VERSION "{{dev_tls}}";
      """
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

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;

      CREATE WEBSOCKETS CLIENT ws_untrusted
        CONFIG {
          'endpoint' = '{{mock_wss_dns_addr}}/ws/{{test_id}}'
        };

      CREATE WEBSOCKETS CLIENT ws_trusted
        MOUNT dev_tls VERSION 1
        CONFIG {
          'endpoint' = '{{mock_wss_dns_addr}}/ws/{{test_id}}',
          'tls_ca_file' = '{{dev_tls}}/ca.pem'
        };

      CREATE WEBSOCKETS CONNECTION INGESTOR ws_notifications
        FROM ws_untrusted MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;

      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      misconfigured: TLS with the WebSocket endpoint at
      """
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      failed: invalid peer certificate: UnknownIssuer
      """
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      reconnect backoff: 4s
      """
    And the last command output contains
      """
      transient error: -
      """
    When these Plexus commands are executed
      """
      ALTER WEBSOCKETS CONNECTION INGESTOR ws_notifications SET CLIENT ws_trusted;
      """
    Then within "60s" the relay subscription receives a payload
      """
      "user_id":42
      """
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A close with one of these codes says the connection is over for a while: a server that restarts,
  # is overloaded or failed. Nothing about the setup is wrong, so the ingestor reconnects on its
  # ordinary cadence and shows the peer's code and reason.
  @websocket_outcomes
  Scenario Outline: A WebSocket peer that closes with <code> is reconnected on the ordinary cadence and shown with its code and reason on <cluster_size> nodes
    Given a WebSocket ending peer closes every connection with code <code> and reason "<reason>"
    And node-1 starts with runtime-reconnect-max = 10m
    And node-2 starts with runtime-reconnect-max = 10m
    And node-3 starts with runtime-reconnect-max = 10m
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE WEBSOCKETS CLIENT ws_main CONFIG { 'endpoint' = '{{websocket_peer}}' };
      CREATE WEBSOCKETS CONNECTION INGESTOR ws_notifications
        FROM ws_main MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then the WebSocket ending peer ends 4 connections at least "250ms" apart
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      transient error: WebSocket peer closed with code <code>: <reason>
      """
    And the last command output contains
      """
      misconfigured: -
      """
    When the WebSocket ending peer lets the client in
    Then within "60s" the relay subscription receives a payload
      """
      "user_id":42
      """
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size | code | reason          |
      | 1            | 1011 | server failure  |
      | 1            | 1012 | service restart |
      | 3            | 1012 | service restart |
      | 1            | 1013 | try again later |

  # An upgrade refused with any other status says that this attempt failed and nothing about the
  # setup: a server that is restarting, overloaded or briefly wrong. The ingestor reconnects on its
  # ordinary cadence and shows the status.
  @websocket_outcomes
  Scenario Outline: A WebSocket endpoint that refuses the upgrade with <refusal> is retried on the ordinary cadence and shown with its status on <cluster_size> nodes
    Given a WebSocket ending peer refuses every upgrade with HTTP status <status>
    And node-1 starts with runtime-reconnect-max = 10m
    And node-2 starts with runtime-reconnect-max = 10m
    And node-3 starts with runtime-reconnect-max = 10m
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE WEBSOCKETS CLIENT ws_main CONFIG { 'endpoint' = '{{websocket_peer}}' };
      CREATE WEBSOCKETS CONNECTION INGESTOR ws_notifications
        FROM ws_main MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then the WebSocket ending peer ends 4 connections at least "250ms" apart
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      transient error: the WebSocket endpoint at {{websocket_peer_address}} refused the upgrade with HTTP status <refusal>
      """
    And the last command output contains
      """
      misconfigured: -
      """
    When the WebSocket ending peer lets the client in
    Then within "60s" the relay subscription receives a payload
      """
      "user_id":42
      """
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size | status | refusal                 |
      | 1            | 404    | 404 Not Found           |
      | 1            | 503    | 503 Service Unavailable |
      | 3            | 503    | 503 Service Unavailable |

  # A message the signaling protocol's own FAIL JAQ guard rejects is no answer of the transport. What
  # the protocol declares stays a transient failure, and the ingestor reconnects on its ordinary
  # cadence.
  @websocket_outcomes
  Scenario Outline: A WebSocket peer whose answer a FAIL JAQ guard rejects is reconnected on the ordinary cadence on <cluster_size> nodes
    Given a WebSocket ending peer answers the first message of every connection with '{"error":"subscription refused"}'
    And node-1 starts with runtime-reconnect-max = 10m
    And node-2 starts with runtime-reconnect-max = 10m
    And node-3 starts with runtime-reconnect-max = 10m
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE SIGNALING PROTOCOL subscribe_user FORMAT JSON ON CONNECT
        SEND JAQ '{op: "subscribe"}'
        WAIT JAQ '.user_id == 42' FAIL JAQ '.error' TIMEOUT 30s;
      CREATE WEBSOCKETS CLIENT ws_main WITH SIGNALING PROTOCOL subscribe_user
        CONFIG { 'endpoint' = '{{websocket_peer}}' };
      CREATE WEBSOCKETS CONNECTION INGESTOR ws_notifications
        FROM ws_main MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then the WebSocket ending peer ends 4 connections at least "250ms" apart
    And within "30s" DESCRIBE INGESTOR "ws_notifications" on every node contains
      """
      transient error: signaling rejected by FAIL JAQ matcher '.error': subscription refused
      """
    And the last command output contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
