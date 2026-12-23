@web_console_operations
Feature: The web console ends a waiting operation
  The console shows the selected domain's waiting operations with a Cancel and an Enforce control,
  whoever requested them, and prints the id of its own statement when it begins to wait.

  Scenario: The web console cancels and enforces waiting STOPs, its own and another session's
    Given Kafka is running
    And HTTP receiver "held" is running
    And HTTP receiver "held" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And Kafka topic "operation_console_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'operation_console_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'operation_console_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT held_api CONFIG {
        'endpoint' = '{{http_receiver.held}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO held_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "operation_console_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "operation_console_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"globex","id":"2"}]
      """
    Then HTTP receiver "held" eventually receives at least 1 request
    When the web console is opened on the leader node
    Then selector ".summary-row" contains "RUNNING"
    When selector ".topbar-domain-state-button" is clicked
    Then selector ".terminal" contains "STOP waits since"
    And selector ".operation-wait" contains "STOP waits"
    When selector ".operation-cancel-button" is clicked
    Then selector ".terminal" contains "is called off and the domain runs on"
    And selector ".terminal" contains "was cancelled by the CANCEL requested as"
    And selector ".summary-row" contains "RUNNING"
    When these Plexus commands begin executing in the background as "stop"
      """
      STOP;
      """
    Then selector ".operation-wait" contains "STOP waits"
    When selector ".operation-enforce-button" is clicked
    Then selector ".terminal" contains "enforced STOP"
    And within "60s" background Plexus execution "stop" reaches a successful outcome
    And the last command output contains
      """
      enforced the stop
      """
    And selector ".summary-row" contains "STOPPED"

  # Three servers can keep two copies each, so a third copy waits for a server that is not there.
  Scenario: The web console cancels a waiting SYNC and offers no way to force it
    Given runtime replication is configured with replica count 3 and snapshot interval "10h"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment ( tenant STRING, payment_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE CLIENT PRODUCER INGESTOR intake FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When the web console is opened on the leader node
    Then selector ".summary-row" contains "RUNNING"
    When the web console submits "SYNC DURABLE TO ALL REPLICAS;" 1 times
    Then selector ".terminal" contains "SYNC waits since"
    And selector ".operation-wait" contains "SYNC waits"
    And selector ".operation-enforce-button" does not exist
    When selector ".operation-cancel-button" is clicked
    Then selector ".terminal" contains "is called off, and what was saved stays saved"
    And selector ".terminal" contains "was cancelled; 0 of 3 partitions had reached it, and what was saved stays saved"
    And selector ".operation-wait" eventually disappears
    When the web console submits "SYNC DURABLE TO OWNER;" 1 times
    Then selector ".terminal" contains "DURABLE TO OWNER: 3 partitions reached it"
    And selector ".summary-row" contains "RUNNING"
