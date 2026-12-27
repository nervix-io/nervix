Feature: Shared request limits for outbound clients

  Scenario Outline: <connector> emitters share one request limit and take up changes to it on <nodes> nodes
    Given HTTP receiver "destination" is running
    And HTTP receiver "destination" answers with
      """
      hold response until released
      """
    And HTTP receiver "destination" answers unscripted requests with "respond 200"
    # A ClickHouse emitter reads its table definition before writing. The scripted receiver
    # answers that request immediately, and the counts below measure writes only.
    And a scripted ClickHouse server describes its table
    And HTTP receiver "destination" answers requests for "<lookup_target>" with "<lookup_answer>"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (event_id STRING, tenant STRING);
      CREATE JAQ JSON CODEC incoming TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge request-limit-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR accept_events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING incoming
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE <connector> CLIENT destination MAX REQUESTS 1 CONFIG { <config> };
      CREATE <entity> EMITTER first FROM outgoing TO destination <target>
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s GIVE UP AFTER 1s <lost_in_flight>
        <encoding> FLUSH IMMEDIATE;
      CREATE <entity> EMITTER second FROM outgoing TO destination <target>
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s GIVE UP AFTER 1s <lost_in_flight>
        <encoding> FLUSH IMMEDIATE;
      CREATE PLACEMENT first_local FROM outgoing TO first REQUIRE COLOCATION;
      CREATE PLACEMENT second_local FROM outgoing TO second REQUIRE COLOCATION;
      CREATE PLACEMENT pool_test_node DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      START;
      """
    # Both emitters are ready, a ClickHouse emitter with its table verified, before any row
    # arrives, so no lookup waits for a place behind a held insert.
    Then within "20s" DESCRIBE EMITTER "first" on the leader node contains
      """
      status: OK
      """
    And within "20s" DESCRIBE EMITTER "second" on the leader node contains
      """
      status: OK
      """
    And node "node-1" eventually accepts http traffic for host "request-limit-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"one","tenant":"north"},{"event_id":"two","tenant":"south"}]
      """
    And HTTP receiver "destination" eventually receives at least 1 request besides those for "<lookup_target>"
    And within "20s" DESCRIBE EMITTER "first" or "second" on the leader node contains
      """
      waiting for a request place from client 'destination'
      """
    And HTTP receiver "destination" has captured exactly 1 request besides those for "<lookup_target>"
    When these Plexus commands are executed on node "node-1"
      """
      DESCRIBE CLIENT destination;
      """
    Then the last command output contains
      """
      max requests: 1
      requests in use on this node: 1
      """
    And the last command output contains
      """
      requests waiting on this node: 1
      """
    When HTTP receiver "destination" releases its held responses with "respond 200"
    Then HTTP receiver "destination" eventually receives at least 4 requests besides those for "<lookup_target>"
    And HTTP receiver "destination" never had more than 1 request awaiting a response
    When these Plexus commands are executed on the leader node
      """
      ALTER <connector> CLIENT destination SET MAX REQUESTS 2;
      DESCRIBE CLIENT destination;
      """
    Then the last command output contains
      """
      max requests: 2
      """
    And within "20s" DESCRIBE EMITTER "first" on the leader node contains
      """
      status: OK
      """
    And within "20s" DESCRIBE EMITTER "second" on the leader node contains
      """
      status: OK
      """
    Given HTTP receiver "destination" holds scripted responses again
    And HTTP receiver "destination" answers with
      """
      hold response until released
      hold response until released
      """
    When http payload is posted to host "request-limit-{{test_id}}.example.com" path "/events"
      """
      [{"event_id":"three","tenant":"south"},{"event_id":"four","tenant":"north"}]
      """
    Then HTTP receiver "destination" eventually receives at least 6 requests besides those for "<lookup_target>"
    And HTTP receiver "destination" has captured exactly 6 requests besides those for "<lookup_target>"
    When these Plexus commands are executed on node "node-1"
      """
      DESCRIBE CLIENT destination;
      """
    Then the last command output contains
      """
      max requests: 2
      requests in use on this node: 2
      """
    When HTTP receiver "destination" releases its held responses with "respond 200"
    Then HTTP receiver "destination" eventually receives at least 8 requests besides those for "<lookup_target>"
    And HTTP receiver "destination" never had more than 2 requests awaiting a response

    Examples:
      | nodes | connector  | entity           | config                                                             | target                                                                  | encoding                                                                  | lookup_target                               | lookup_answer                           | lost_in_flight           |
      | 1     | HTTP       | HTTP REQUEST     | 'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 60000 | METHOD 'POST' PATH '/events' ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED | WITHOUT BODY                                                              | /never-requested                            | respond 404                             |                          |
      | 3     | HTTP       | HTTP REQUEST     | 'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 60000 | METHOD 'POST' PATH '/events' ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED | WITHOUT BODY                                                              | /never-requested                            | respond 404                             |                          |
      | 1     | CLICKHOUSE | CLICKHOUSE TABLE | 'addr' = '{{http_receiver.destination}}', 'timeout_ms' = 60000     | TABLE 'events'                                                          | VALUES { 'event_id' = input.event_id } BATCH MAX MESSAGES 1 MAX SIZE 1MiB | /?default_format=RowBinaryWithNamesAndTypes | {{clickhouse_table_description_answer}} | ON LOST IN FLIGHT RESEND |
      | 3     | CLICKHOUSE | CLICKHOUSE TABLE | 'addr' = '{{http_receiver.destination}}', 'timeout_ms' = 60000     | TABLE 'events'                                                          | VALUES { 'event_id' = input.event_id } BATCH MAX MESSAGES 1 MAX SIZE 1MiB | /?default_format=RowBinaryWithNamesAndTypes | {{clickhouse_table_description_answer}} | ON LOST IN FLIGHT RESEND |
