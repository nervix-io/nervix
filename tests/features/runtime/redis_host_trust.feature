Feature: Redis trust in the host's certificates
  A Redis client that names no certificate authority trusts the host's trust store. A part of that
  store that cannot be read is reported and leaves the rest trusted, in the subscription and the
  command pool alike.

  Scenario Outline: Both Redis directions trust what could be read of the host's trust store on <cluster_size> server processes
    Given Redis is running
    And HTTP receiver "api" is running
    And HTTP receiver "api" answers requests for "/" with 'respond 200; header Content-Type: application/json; body {"user_id":42}'
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix-server process cluster is started with a host TLS trust store that holds the dev authority and cannot be read whole
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA polled_event (user_id I64);
      CREATE WIRE JSON SCHEMA polled_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC polled_codec FROM WIRE SCHEMA polled_wire TO SCHEMA polled_event;
      CREATE RELAY polled SCHEMA polled_event UNPARAMETRIZED;
      CREATE RELAY delivered SCHEMA polled_event UNPARAMETRIZED;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR poller FROM api METHOD 'GET' EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING polled_codec
        TO polled INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE REDIS CLIENT secure POOL SIZE MIN 0 MAX 1 CONFIG {
        'addr' = '{{redis_tls_addr}}',
        'subscription_buffer_messages' = '1024',
        'idle_timeout_ms' = '30000'
      };
      CREATE REDIS PUBSUB EMITTER published FROM polled
        TO secure CHANNEL 'trust_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 1s ENCODE USING polled_codec
        INHERIT ALL FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE REDIS PUBSUB INGESTOR subscribed
        FROM secure CHANNEL 'trust_{{test_id}}' MODE NO ACK
        ON QUIESCE DROP DECODE USING polled_codec
        TO delivered INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE HTTP REQUEST EMITTER observed FROM delivered
        TO api METHOD 'POST' PATH '/events'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s ENCODE USING polled_codec
        INHERIT ALL FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      START;
      """
    Then Redis channel "trust_{{test_id}}" eventually has 1 subscribers
    And HTTP receiver "api" eventually captures a request with request line "POST /events"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
