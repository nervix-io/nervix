@inherited_partitions @chaos
Feature: Inherited partition growth with an unavailable state owner

  # The open window begins on partition 7. Once both sources have 16 partitions, the same
  # branch belongs to partition 3. Its result must carry the current origin even though the
  # first retained row still records the origin at which it arrived.
  Scenario: A leader restart during unequal source growth keeps a moving branch's open window
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "window_first_{{test_id}}" exists with 12 partitions
    And Kafka topic "window_second_{{test_id}}" exists with 12 partitions
    And Kafka topic "window_results_{{test_id}}" exists with 16 partitions
    And Kafka topic "window_results_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      CREATE SCHEMA reading (tenant STRING, value I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, value integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY totals SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR first_reader
        FROM broker TOPIC 'window_first_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR second_reader
        FROM broker TOPIC 'window_second_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR open_total FROM readings
        WIDTH 4 MESSAGES STEP 4 MESSAGES PARAMETRIZED BY by_tenant
        TO totals SET tenant = FIRST(input.tenant), value = SUM(input.value);
      CREATE KAFKA TOPIC EMITTER result_writer FROM totals INSTANCES PER PARTITION
        TO broker TOPIC 'window_results_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING reading_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      COMMIT;
      START;
      """
    Then the current leader node is saved as placeholder "leader_before_growth"
    And a node other than placeholder "leader_before_growth" is saved as placeholder "window_holder"
    And a node other than placeholders "leader_before_growth" and "window_holder" is saved as placeholder "result_receiver"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE WINDOW PROCESSOR open_total PARTITION 7 ONTO NODE {{window_holder}} IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR open_total PARTITION 3 ONTO NODE {{window_holder}} IGNORE PREFERENCES;
      RELOCATE RELAY totals PARTITION 3 ONTO NODE {{result_receiver}} IGNORE PREFERENCES;
      """
    When Kafka message is published to topic "window_first_{{test_id}}" partition 7
      """
      {"tenant":"beta","value":10}
      """
    And Kafka message is published to topic "window_second_{{test_id}}" partition 7
      """
      {"tenant":"beta","value":20}
      """
    Then within "60s" a client of every node sees window "open_total" hold 2 rows
    When Kafka topic "window_first_{{test_id}}" partition count is changed to 16
    Then within "60s" every instance of ingestor "first_reader" reports not ready on its scheduled owner with transient error "waiting for a coherent external partition topology"
    # The packaged chaos run kills the leader here; this focused fixture restarts its node task.
    When node "{{leader_before_growth}}" is stopped
    And node "{{leader_before_growth}}" is started
    Then within "60s" every instance of ingestor "second_reader" reports not ready on its scheduled owner with transient error "waiting for a coherent external partition topology"
    When Kafka topic "window_second_{{test_id}}" partition count is changed to 16
    Then within "60s" every instance of ingestor "first_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of ingestor "second_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "window_first_{{test_id}}" partition 3
      """
      {"tenant":"beta","value":30}
      """
    And Kafka message is published to topic "window_second_{{test_id}}" partition 3
      """
      {"tenant":"beta","value":40}
      """
    Then within "60s" a client of every node sees window "open_total" hold 0 rows
    Then within "60s" the observed broker receives exactly these partitioned messages
      | payload                       | key base64 | partition |
      | {"tenant":"beta","value":100} | none       | 3         |
    And the observed broker does not receive a payload within "500ms"

  Scenario Outline: Growing inherited Kafka partitions while a processor owner is down preserves keyed state
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "growing_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "growing_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "growing_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'growing_input_{{test_id}}'
        <offset_mode> INSTANCES <reader_instances>
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM unique_events INSTANCES PER PARTITION
        TO broker TOPIC 'growing_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When Kafka message is published to topic "growing_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "growing_input_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":1}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":1
      "tenant":"gamma" | "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the owner of every partition of deduplicator "distinct_events" is saved with placeholder prefix "state_owner"
    # Partition 7 holds alpha. Lose that exact owner after its replica catches up, including
    # leadership loss when that owner is the leader.
    When physical time passes for "3s"
    And node "{{state_owner_7}}" is stopped
    And Kafka topic "growing_input_{{test_id}}" partition count is changed to 16
    And Kafka message is published to topic "growing_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":1}
      """
    Then the leader of the running nodes is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 16
      partition epoch: 2
      previous partitions: 12
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When these Plexus commands are executed on node "{{topology_reader}}"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists <readers_after_growth> instances of ingestor "inherited_reader" on <reader_owners> distinct owners
    And the last cluster status lists 16 instances of emitter "inherited_writer" on <owners> distinct owners
    When Kafka message is published to topic "growing_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "growing_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":2}
      """
    And Kafka message is published to topic "growing_input_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":2}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":2
      "tenant":"gamma" | "seq":2
      """
    And the observed broker does not receive a payload within "500ms"

    Examples:
      | cluster_size | replicas | owners | offset_mode                                                      | reader_instances        | readers_after_growth | reader_owners |
      | 3            | 1        | 2      | OFFSET BY DOMAIN                                                 | PER TRANSPORT PARTITION | 16                   | 2             |
      | 3            | 1        | 2      | OFFSET BY CONSUMER GROUP 'growing_{{test_id}}' START AT EARLIEST | 1                       | 1                    | 1             |
