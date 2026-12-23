@pause_buffer_restart
Feature: The records an ingestor keeps during a pause reach its next copy
  An ingestor with ON QUIESCE BUFFER keeps what arrives while a statement pauses it. Altering the
  ingestor pauses it, stops the copy that runs and starts a new one. The pause has a time limit,
  ENTITY_GATE_DEADLINE, and the new copy can start only after it has passed. The new copy delivers
  what the ingestor kept all the same, in the order it arrived, and then what arrives later.

  # The entity gate pauses once the ingestor is paused, so the scenario can publish into the pause.
  # The ingestor start then holds between the end of one copy and the start of the next, until the
  # pause has reached its limit. None of the brokers sends a record again that the ingestor took:
  # core NATS keeps none, and the MQTT broker has its acknowledgement.
  Scenario Outline: A <source> ingestor whose alteration outlasts its pause delivers what it kept on <nodes> nodes
    Given <broker> is running
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC next_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE <client>;
      CREATE <source> INGESTOR source FROM broker <input>
        ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 20s;
      CREATE SUBSCRIPTION observed TO events;
      """
    Then within "30s" DESCRIBE INGESTOR "source" on the leader node contains
      """
      ready: true
      """
    And the last command output owner is saved as placeholder "source_owner"
    When <message> is published to <address> "kept_{{test_id}}"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "30s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      acme: 1
      """
    Given the entity gate for domain "{{domain}}" pauses after engagement
    And the ingestor start of domain "{{domain}}" on node "{{source_owner}}" holds
    When these Plexus commands begin executing in the background
      """
      ALTER <source> INGESTOR source SET DECODE USING next_codec;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When <message> is published to <address> "kept_{{test_id}}"
      """
      {"tenant":"acme","seq":2}
      """
    And <message> is published to <address> "kept_{{test_id}}"
      """
      {"tenant":"globex","seq":1}
      """
    And <message> is published to <address> "kept_{{test_id}}"
      """
      {"tenant":"acme","seq":3}
      """
    Then within "15s" node "{{source_owner}}" eventually reports describe ingestor "source" as "nervix_ingestor_quiesce_buffered_records: 3"
    When the entity gate pause for domain "{{domain}}" is released
    Then the ingestor start of domain "{{domain}}" on node "{{source_owner}}" reaches its hold
    # The pause has reached its limit by now, and no copy of the ingestor runs.
    And within "60s" node "{{source_owner}}" eventually reports describe ingestor "source" as "status: stopped"
    When the ingestor start of domain "{{domain}}" on node "{{source_owner}}" leaves its hold
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      acme: 2 3
      globex: 1
      """
    And within "60s" node "{{source_owner}}" eventually reports describe ingestor "source" as "ready: true"
    When <message> is published to <address> "kept_{{test_id}}"
      """
      {"tenant":"globex","seq":2}
      """
    Then within "30s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      globex: 2
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | broker | source       | client                                                                                          | input                                                                                                                            | message            | address |
      | 1     | NATS   | NATS SUBJECT | NATS CLIENT broker CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 }            | SUBJECT 'kept_{{test_id}}' QUEUE GROUP 'kept_{{test_id}}' INSTANCES 1 MODE NO ACK                                                | One NATS message   | subject |
      | 3     | NATS   | NATS SUBJECT | NATS CLIENT broker CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 }            | SUBJECT 'kept_{{test_id}}' QUEUE GROUP 'kept_{{test_id}}' INSTANCES 1 MODE NO ACK                                                | One NATS message   | subject |
      | 1     | MQTT   | MQTT TOPIC   | MQTT CLIENT broker CONFIG { 'addr' = '{{mqtt_addr}}', 'client_id' = 'nervix-kept-{{test_id}}' } | TOPIC 'kept_{{test_id}}' SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms         | MQTT QoS 1 message | topic   |
      | 3     | MQTT   | MQTT TOPIC   | MQTT CLIENT broker CONFIG { 'addr' = '{{mqtt_addr}}', 'client_id' = 'nervix-kept-{{test_id}}' } | TOPIC 'kept_{{test_id}}' SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms         | MQTT QoS 1 message | topic   |

  # An ingestor that polls goes on polling during a pause and keeps the answers. The server gives
  # each scripted answer once, so an answer the ingestor lost would be gone.
  Scenario Outline: A polling ingestor whose alteration outlasts its pause delivers the answers it kept on <nodes> nodes
    Given HTTP receiver "readings" is running
    And HTTP receiver "readings" answers unscripted requests with "respond 204"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC next_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE HTTP CLIENT readings_api CONFIG {
        'endpoint' = '{{http_receiver.readings}}/readings', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR source FROM readings_api METHOD 'GET'
        ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 200ms
        MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST
        DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 20s;
      CREATE SUBSCRIPTION observed TO events;
      """
    Then within "30s" DESCRIBE INGESTOR "source" on the leader node contains
      """
      ready: true
      """
    And the last command output owner is saved as placeholder "source_owner"
    Given the entity gate for domain "{{domain}}" pauses after engagement
    And the ingestor start of domain "{{domain}}" on node "{{source_owner}}" holds
    When these Plexus commands begin executing in the background
      """
      ALTER HTTP REQUEST INGESTOR source SET DECODE USING next_codec;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    Given HTTP receiver "readings" answers with
      """
      respond 200; body {"tenant":"acme","seq":1}
      respond 200; body {"tenant":"globex","seq":1}
      respond 200; body {"tenant":"acme","seq":2}
      """
    Then within "15s" node "{{source_owner}}" eventually reports describe ingestor "source" as "nervix_ingestor_quiesce_buffered_records: 3"
    When the entity gate pause for domain "{{domain}}" is released
    Then the ingestor start of domain "{{domain}}" on node "{{source_owner}}" reaches its hold
    # The pause has reached its limit by now, and no copy of the ingestor runs.
    And within "60s" node "{{source_owner}}" eventually reports describe ingestor "source" as "status: stopped"
    # The new copy polls this answer once it has delivered the ones the ingestor kept.
    Given HTTP receiver "readings" answers with
      """
      respond 200; body {"tenant":"acme","seq":3}
      """
    When the ingestor start of domain "{{domain}}" on node "{{source_owner}}" leaves its hold
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      acme: 1 2 3
      globex: 1
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes |
      | 1     |
      | 3     |

  # A pause that reaches its limit before the statement went on leaves the copy that runs in place,
  # and it delivers what it kept itself. A stream's batch is an ingest group of its own, while what a
  # pause kept waits in the open group for the idle time this scenario stretches. So the message read
  # next finds the kept ones still there.
  Scenario Outline: A NATS STREAM ingestor delivers what a pause kept before the message it reads next on <nodes> nodes
    Given NATS is running
    And node-1 starts with runtime-ingest-group-idle-flush = 60s
    And node-2 starts with runtime-ingest-group-idle-flush = 60s
    And node-3 starts with runtime-ingest-group-idle-flush = 60s
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "kept_{{test_id}}" exists for subject "kept_{{test_id}}"
    And NATS JetStream durable pull consumer "nervix_{{test_id}}" exists on stream "kept_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC next_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE NATS CLIENT broker CONFIG {
        'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
      } INGESTOR { 'max_pull_bytes' = 1048576 };
      CREATE NATS STREAM INGESTOR source
        FROM broker STREAM 'kept_{{test_id}}' CONSUMER 'nervix_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 20s;
      CREATE SUBSCRIPTION observed TO events;
      """
    Then within "30s" DESCRIBE INGESTOR "source" on the leader node contains
      """
      ready: true
      """
    And the last command output owner is saved as placeholder "source_owner"
    When NATS JetStream message is published to subject "kept_{{test_id}}"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "30s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      acme: 1
      """
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      ALTER NATS STREAM INGESTOR source SET DECODE USING next_codec;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When NATS JetStream message is published to subject "kept_{{test_id}}"
      """
      {"tenant":"acme","seq":2}
      """
    And NATS JetStream message is published to subject "kept_{{test_id}}"
      """
      {"tenant":"acme","seq":3}
      """
    Then within "15s" node "{{source_owner}}" eventually reports describe ingestor "source" as "nervix_ingestor_quiesce_buffered_records: 2"
    # The pause reaches its limit, and the copy that still runs takes the two out of the buffer.
    And within "60s" node "{{source_owner}}" eventually reports describe ingestor "source" as "nervix_ingestor_quiesce_buffered_records: 0"
    When NATS JetStream message is published to subject "kept_{{test_id}}"
      """
      {"tenant":"acme","seq":4}
      """
    Then within "20s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      acme: 2 3 4
      """
    When the entity gate pause for domain "{{domain}}" is released
    Then within "90s" the background Plexus execution reaches a terminal outcome
    And within "30s" NATS JetStream consumer "nervix_{{test_id}}" of stream "kept_{{test_id}}" delivers each of its 4 messages once and acknowledges them all

    Examples:
      | nodes |
      | 1     |
      | 3     |
