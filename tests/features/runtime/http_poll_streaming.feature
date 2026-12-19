Feature: HTTP poll answers read value by value
  An HTTP REQUEST ingestor whose codec reads value by value, JAQ JSON or JAQ CBOR, decodes each
  answer as it arrives: its messages move on before the answer ends, MAX BODY SIZE limits one
  value, timeout_ms bounds the wait until the answer starts and the client's idle_timeout_ms each
  silence after it.

  @http_poll_streaming
  Scenario Outline: An answer read value by value sends its first messages on before it ends, and the next poll waits for its end on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; part {"tenant":"acme","user_id":1}\n{"tenant":"globex","user_id":2}\n; hold body; part {"tenant":"acme","user_id":3}\n{"tenant":"globex","user_id":4}\n
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tenant_event ( tenant STRING, user_id I64 );
      CREATE JAQ JSON CODEC tenant_event_codec
        TO SCHEMA tenant_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tenant_events SCHEMA tenant_event PARAMETRIZED BY by_tenant;
      CREATE HTTP CLIENT feed CONFIG {
        'endpoint' = '{{http_receiver.api}}/feed',
        'timeout_ms' = 5000
      } INGESTOR { 'idle_timeout_ms' = 60000 };
      CREATE HTTP REQUEST INGESTOR feed_reader FROM feed METHOD 'GET' MAX BODY SIZE 64B ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING tenant_event_codec
        TO tenant_events INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION tenant_events_subscription TO tenant_events;
      START;
      """
    # The answer holds 4 values of about 33 bytes each, so it is larger than MAX BODY SIZE, which
    # limits one value. Its first two values arrive while the rest of it is still held back.
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "user_id":1
      key={"tenant":"globex"} | "user_id":2
      """
    And HTTP receiver "api" has captured exactly 1 request
    When HTTP receiver "api" continues its held bodies
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "user_id":3
      key={"tenant":"globex"} | "user_id":4
      """
    And HTTP receiver "api" eventually receives at least 2 requests
    And within "30s" DESCRIBE INGESTOR "feed_reader" on the leader node contains
      """
      body: read value by value, MAX BODY SIZE 64B for each value
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_poll_streaming
  Scenario Outline: An answer that streams for longer than timeout_ms without falling silent is read to its end on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; part {"tenant":"acme","user_id":1}\n; pause 400ms; part {"tenant":"globex","user_id":2}\n; pause 400ms; part {"tenant":"acme","user_id":3}\n; pause 400ms; part {"tenant":"globex","user_id":4}\n
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tenant_event ( tenant STRING, user_id I64 );
      CREATE JAQ JSON CODEC tenant_event_codec
        TO SCHEMA tenant_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tenant_events SCHEMA tenant_event PARAMETRIZED BY by_tenant;
      CREATE HTTP CLIENT feed CONFIG {
        'endpoint' = '{{http_receiver.api}}/feed',
        'timeout_ms' = 1000
      } INGESTOR { 'idle_timeout_ms' = 5000 };
      CREATE HTTP REQUEST INGESTOR feed_reader FROM feed METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1h
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING tenant_event_codec
        TO tenant_events INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION tenant_events_subscription TO tenant_events;
      START;
      """
    # The answer takes at least 1.2 s, longer than timeout_ms, which bounds only the wait until it
    # starts.
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "user_id":1
      key={"tenant":"globex"} | "user_id":2
      key={"tenant":"acme"} | "user_id":3
      key={"tenant":"globex"} | "user_id":4
      """
    And within "10s" DESCRIBE INGESTOR "feed_reader" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_poll_streaming
  Scenario Outline: A silent answer is ended by idle_timeout_ms and keeps the messages before the silence on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; part {"tenant":"acme","user_id":1}\n{"tenant":"globex","user_id":2}\n; stall body
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tenant_event ( tenant STRING, user_id I64 );
      CREATE JAQ JSON CODEC tenant_event_codec
        TO SCHEMA tenant_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tenant_events SCHEMA tenant_event PARAMETRIZED BY by_tenant;
      CREATE HTTP CLIENT feed CONFIG {
        'endpoint' = '{{http_receiver.api}}/feed',
        'timeout_ms' = 30000
      } INGESTOR { 'idle_timeout_ms' = 1000 };
      CREATE HTTP REQUEST INGESTOR feed_reader FROM feed METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1h
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING tenant_event_codec
        TO tenant_events INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION tenant_events_subscription TO tenant_events;
      START;
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "user_id":1
      key={"tenant":"globex"} | "user_id":2
      """
    And within "30s" DESCRIBE INGESTOR "feed_reader" on the leader node contains
      """
      waiting for the next bytes of the response body did not finish within idle_timeout_ms 1s
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_poll_streaming
  Scenario Outline: A value larger than MAX BODY SIZE ends the answer there as a decode rejection and keeps the messages before it on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; part {"tenant":"acme","user_id":1}\n{"tenant":"globex","user_id":2}\n{"tenant":"acme","user_id":3,"note":"this value is far longer than the sixty-four bytes MAX BODY SIZE allows"}\n{"tenant":"globex","user_id":4}\n
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tenant_event ( tenant STRING, user_id I64 );
      CREATE JAQ JSON CODEC tenant_event_codec
        TO SCHEMA tenant_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '{tenant: .tenant, user_id: .user_id}';
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tenant_events SCHEMA tenant_event PARAMETRIZED BY by_tenant;
      CREATE HTTP CLIENT feed CONFIG {
        'endpoint' = '{{http_receiver.api}}/feed',
        'timeout_ms' = 5000
      } INGESTOR { 'idle_timeout_ms' = 5000 };
      CREATE HTTP REQUEST INGESTOR feed_reader FROM feed METHOD 'GET' MAX BODY SIZE 64B ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1h
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING tenant_event_codec
        TO tenant_events INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION tenant_events_subscription TO tenant_events;
      START;
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "user_id":1
      key={"tenant":"globex"} | "user_id":2
      """
    And within "30s" the active session observes a server error
    And the last server error contains
      """
      read a value larger than MAX BODY SIZE 64B (input value 2)
      """
    And the relay subscription does not receive a payload within "3s"
    And within "10s" DESCRIBE INGESTOR "feed_reader" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_poll_streaming
  Scenario Outline: A malformed value ends an answer read value by value there and keeps the messages before it on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; part {"tenant":"acme","user_id":1}\n{"tenant":"globex","user_id":2}\n; pause 300ms; part {"tenant":"acme","user_id":}\n{"tenant":"globex","user_id":4}\n
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tenant_event ( tenant STRING, user_id I64 );
      CREATE JAQ JSON CODEC tenant_event_codec
        TO SCHEMA tenant_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tenant_events SCHEMA tenant_event PARAMETRIZED BY by_tenant;
      CREATE HTTP CLIENT feed CONFIG {
        'endpoint' = '{{http_receiver.api}}/feed',
        'timeout_ms' = 5000
      } INGESTOR { 'idle_timeout_ms' = 5000 };
      CREATE HTTP REQUEST INGESTOR feed_reader FROM feed METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1h
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING tenant_event_codec
        TO tenant_events INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION tenant_events_subscription TO tenant_events;
      START;
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "user_id":1
      key={"tenant":"globex"} | "user_id":2
      """
    And within "30s" the active session observes a server error
    And the last server error contains
      """
      (input value 2)
      """
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The value that does not fit the schema arrives after a pause; the ingestor's own arm keeps
  # exactly its bytes, without the space before it.
  @http_poll_streaming
  Scenario Outline: An ingestor's own arm keeps the bytes of the value that ended an answer read as it arrives on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; part {"tenant":"acme","user_id":1}\n; pause 300ms; part  {"tenant":"acme","user_id":"three"}\n{"tenant":"globex","user_id":4}\n
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tenant_event ( tenant STRING, user_id I64 );
      CREATE SCHEMA undecodable_value ( body BYTES OPTIONAL );
      CREATE JAQ JSON CODEC tenant_event_codec
        TO SCHEMA tenant_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY tenant_events SCHEMA tenant_event UNPARAMETRIZED;
      CREATE RELAY undecodable SCHEMA undecodable_value UNPARAMETRIZED;
      CREATE HTTP CLIENT feed CONFIG {
        'endpoint' = '{{http_receiver.api}}/feed', 'timeout_ms' = 5000
      } INGESTOR { 'idle_timeout_ms' = 5000 };
      CREATE HTTP REQUEST INGESTOR feed_reader FROM feed METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1h
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING tenant_event_codec
        ON CODEC ERROR SEND TO undecodable SET body = leak_sensitive(error.payload)
        TO tenant_events INHERIT ALL UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION undecodable_subscription TO undecodable;
      START;
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "body":"eyJ0ZW5hbnQiOiJhY21lIiwidXNlcl9pZCI6InRocmVlIn0="
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_poll_streaming
  Scenario Outline: A SUSPEND pause that meets an answer in flight delivers it whole and polls again only after it ends on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; part {"tenant":"acme","user_id":1}\n{"tenant":"globex","user_id":2}\n; hold body; part {"tenant":"acme","user_id":3}\n{"tenant":"globex","user_id":4}\n
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tenant_event ( tenant STRING, user_id I64 );
      CREATE JAQ JSON CODEC tenant_event_codec
        TO SCHEMA tenant_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tenant_events SCHEMA tenant_event PARAMETRIZED BY by_tenant;
      CREATE HTTP CLIENT feed CONFIG {
        'endpoint' = '{{http_receiver.api}}/feed',
        'timeout_ms' = 5000
      } INGESTOR { 'idle_timeout_ms' = 60000 };
      CREATE HTTP REQUEST INGESTOR feed_reader FROM feed METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING tenant_event_codec
        TO tenant_events INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION tenant_events_subscription TO tenant_events;
      START;
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "user_id":1
      key={"tenant":"globex"} | "user_id":2
      """
    # Changing the cadence pauses the ingestor: its answer in flight is work it admitted, so the
    # change waits for the answer's end.
    When these Plexus statements begin executing in the background
      """
      ALTER HTTP REQUEST INGESTOR feed_reader SET EVERY 2s;
      """
    Then the background Plexus execution is still running after "3s"
    And HTTP receiver "api" has captured exactly 1 request
    When HTTP receiver "api" continues its held bodies
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "user_id":3
      key={"tenant":"globex"} | "user_id":4
      """
    And HTTP receiver "api" eventually receives at least 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_poll_streaming
  Scenario Outline: A BUFFER pause keeps an answer polled meanwhile within its MAX SIZE and drops one that cannot fit on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; part {"tenant":"acme","user_id":1}\n{"tenant":"globex","user_id":2}\n
      respond 200; part {"tenant":"acme","user_id":3}\n; part {"tenant":"globex","user_id":4,"note":"this answer is larger than the pause buffer can ever hold"}\n{"tenant":"acme","user_id":5,"note":"so the whole answer is dropped and counted"}\n
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And ingestor "feed_reader" is held in an entity hold
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tenant_event ( tenant STRING, user_id I64 );
      CREATE JAQ JSON CODEC tenant_event_codec
        TO SCHEMA tenant_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '{tenant: .tenant, user_id: .user_id}';
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tenant_events SCHEMA tenant_event PARAMETRIZED BY by_tenant;
      CREATE HTTP CLIENT feed CONFIG {
        'endpoint' = '{{http_receiver.api}}/feed',
        'timeout_ms' = 5000
      } INGESTOR { 'idle_timeout_ms' = 5000 };
      CREATE HTTP REQUEST INGESTOR feed_reader FROM feed METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE BUFFER MAX SIZE 128B ON OVERFLOW DROP NEWEST
        DECODE USING tenant_event_codec
        TO tenant_events INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION tenant_events_subscription TO tenant_events;
      START;
      """
    # Both answers are polled while the hold lasts. The first, 62 bytes, fits the pause buffer; the
    # second, longer than 128 bytes, could never fit it.
    Then HTTP receiver "api" eventually receives at least 3 requests
    And the relay subscription does not receive a payload within "2s"
    When the entity hold of ingestor "feed_reader" is released
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "user_id":1
      key={"tenant":"globex"} | "user_id":2
      """
    And the relay subscription does not receive a payload within "3s"
    And within "30s" DESCRIBE INGESTOR "feed_reader" on the leader node contains
      """
      nervix_ingestor_quiesce_dropped_total: 1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @http_poll_streaming
  Scenario Outline: An ingestor whose codec reads its answers value by value needs its client's idle_timeout_ms and cannot read payload.bytes on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA tenant_event ( tenant STRING, user_id I64 );
      CREATE SCHEMA sized_event ( tenant STRING, user_id I64, size U64 OPTIONAL );
      CREATE JAQ JSON CODEC tenant_event_codec
        TO SCHEMA tenant_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE WIRE JSON SCHEMA tenant_event_wire MODE STRICT ( tenant string, user_id integer );
      CREATE WIRE JSON CODEC tenant_event_whole_codec FROM WIRE SCHEMA tenant_event_wire TO SCHEMA tenant_event;
      CREATE RELAY tenant_events SCHEMA tenant_event UNPARAMETRIZED;
      CREATE RELAY sized_events SCHEMA sized_event UNPARAMETRIZED;
      CREATE HTTP CLIENT silent_limit CONFIG {
        'endpoint' = '{{http_receiver.api}}/feed', 'timeout_ms' = 5000
      };
      CREATE HTTP CLIENT feed CONFIG {
        'endpoint' = '{{http_receiver.api}}/feed',
        'timeout_ms' = 5000
      } INGESTOR { 'idle_timeout_ms' = 5000 };
      """
    When these Plexus statements fail
      """
      CREATE HTTP REQUEST INGESTOR without_idle FROM silent_limit METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING tenant_event_codec
        TO tenant_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    Then the last command error contains
      """
      client 'silent_limit' does not set idle_timeout_ms
      """
    When these Plexus statements fail
      """
      CREATE HTTP REQUEST INGESTOR sized_reader FROM feed METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING tenant_event_codec
        TO sized_events INHERIT ALL SET size = payload.bytes UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    Then the last command error contains
      """
      reads payload.bytes in its route to 'sized_events'
      """
    When these Plexus statements are executed on the leader node
      """
      CREATE HTTP REQUEST INGESTOR whole_reader FROM silent_limit METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING tenant_event_whole_codec
        TO sized_events INHERIT ALL SET size = payload.bytes UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    Then within "10s" DESCRIBE INGESTOR "whole_reader" on the leader node contains
      """
      codec: tenant_event_whole_codec
      """
    When these Plexus statements fail
      """
      ALTER HTTP REQUEST INGESTOR whole_reader SET DECODE USING tenant_event_codec;
      """
    Then the last command error contains
      """
      client 'silent_limit' does not set idle_timeout_ms
      """
    When these Plexus statements fail
      """
      ALTER HTTP REQUEST INGESTOR whole_reader SET CLIENT feed;
      ALTER HTTP REQUEST INGESTOR whole_reader SET DECODE USING tenant_event_codec;
      """
    Then the last command error contains
      """
      reads payload.bytes in its route to 'sized_events'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
