Feature: Redis command-pool backpressure

  Scenario Outline: A publisher waits beyond the connection deadline for a busy Redis pool on <nodes> nodes
    Given a Redis endpoint at placeholder "redis_slow_publish" delays every publish by "250ms"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (event_id I64, tenant STRING);
      CREATE JAQ JSON CODEC incoming TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (event_id integer, tenant string);
      CREATE WIRE JSON CODEC outgoing FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge redis-pool-wait-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR accept_events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING incoming
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE REDIS CLIENT destination POOL SIZE MIN 1 MAX 1 CONFIG {
        'addr' = '{{redis_slow_publish}}', 'connect_timeout_ms' = 100
      };
      CREATE REDIS PUBSUB EMITTER first FROM events TO destination CHANNEL 'first'
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 1s GIVE UP AFTER 1s
        ENCODE USING outgoing INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE REDIS PUBSUB EMITTER second FROM events TO destination CHANNEL 'second'
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 1s GIVE UP AFTER 1s
        ENCODE USING outgoing INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE PLACEMENT first_local FROM events TO first REQUIRE COLOCATION;
      CREATE PLACEMENT second_local FROM events TO second REQUIRE COLOCATION;
      CREATE PLACEMENT pool_test_node DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      START;
      """
    Then node "node-1" eventually accepts http traffic for host "redis-pool-wait-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":1,"tenant":"north"},{"event_id":2,"tenant":"south"},{"event_id":3,"tenant":"north"},{"event_id":4,"tenant":"south"},{"event_id":5,"tenant":"north"},{"event_id":6,"tenant":"south"},{"event_id":7,"tenant":"north"},{"event_id":8,"tenant":"south"}]
      """
    And within "20s" DESCRIBE EMITTER "first" or "second" on the leader node contains
      """
      waiting for a connection from client 'destination'
      """
    And the last command output emitter is saved as placeholder "waiting_emitter"
    And DESCRIBE EMITTER "{{waiting_emitter}}" on the leader node reports no transient error for "2s"
    And the delayed Redis endpoint eventually answers 16 publishes

    Examples:
      | nodes |
      | 1     |
      | 3     |
