@inherited_partitions @inherited_partition_lifecycle @deloxide_stress
Feature: Co-producing inherited readers agree on their external partition count

  Scenario Outline: Unequal Kafka co-producers suspend until their native partition counts agree
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "inherited_first_{{test_id}}" exists with 12 partitions
    And Kafka topic "inherited_second_{{test_id}}" exists with 16 partitions
    And Kafka topic "inherited_agreed_{{test_id}}" exists with 16 partitions
    And Kafka topic "inherited_agreed_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR first_reader
        FROM broker TOPIC 'inherited_first_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR second_reader
        FROM broker TOPIC 'inherited_second_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER agreed_writer FROM events INSTANCES PER PARTITION
        TO broker TOPIC 'inherited_agreed_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      COMMIT;
      START;
      """
    Then within "60s" the active session observes a server error containing
      """
      observes different external partition counts
      """
    Then the current leader node is saved as placeholder "topology_reader"
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: awaiting topology
      """
    When Kafka message is published to topic "inherited_first_{{test_id}}" partition 7
      """
      {"tenant":"first","seq":1}
      """
    And Kafka message is published to topic "inherited_second_{{test_id}}" partition 13
      """
      {"tenant":"second","seq":1}
      """
    Then the observed broker does not receive a payload within "250ms"
    When Kafka topic "inherited_first_{{test_id}}" partition count is changed to 16
    Then within "60s" every instance of ingestor "first_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of ingestor "second_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "agreed_writer" reports running on its scheduled owner
    Then the current leader node is saved as placeholder "topology_reader"
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      external partitions: 16
      """
    And within "30s" the observed broker receives exactly these partitioned messages
      | payload                     | key base64 | partition |
      | {"tenant":"first","seq":1}  | none       | 7         |
      | {"tenant":"second","seq":1} | none       | 13        |
    And the observed broker does not receive a payload within "250ms"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # An operator grows two co-producing topics one after the other. While their counts disagree the
  # readers stop, and records keep arriving on both topics. Once both topics have 16 partitions, the
  # handoff that regroups the stopped readers from 12 units into 16 takes each stopped unit's state
  # as it committed it, so the grown epoch is published by its first attempt and every record
  # reaches the output once.
  Scenario Outline: Co-producing Kafka readers grown one after the other resume on the agreed epoch with every record delivered once
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "grown_first_{{test_id}}" exists with 12 partitions
    And Kafka topic "grown_second_{{test_id}}" exists with 12 partitions
    And Kafka topic "grown_agreed_{{test_id}}" exists with 16 partitions
    And Kafka topic "grown_agreed_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR first_reader
        FROM broker TOPIC 'grown_first_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR second_reader
        FROM broker TOPIC 'grown_second_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER agreed_writer FROM events INSTANCES PER PARTITION
        TO broker TOPIC 'grown_agreed_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      COMMIT;
      START;
      """
    Then within "60s" every instance of ingestor "first_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of ingestor "second_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "agreed_writer" reports running on its scheduled owner
    Then the current leader node is saved as placeholder "topology_reader"
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 12
      external partitions: 12
      partition epoch: 1
      """
    When Kafka message is published to topic "grown_first_{{test_id}}" partition 7
      """
      {"tenant":"first_kept","seq":1}
      """
    And Kafka message is published to topic "grown_second_{{test_id}}" partition 2
      """
      {"tenant":"second_kept","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                          | key base64 | partition |
      | {"tenant":"first_kept","seq":1}  | none       | 7         |
      | {"tenant":"second_kept","seq":1} | none       | 2         |
    When Kafka topic "grown_first_{{test_id}}" partition count is changed to 16
    Then within "60s" the active session observes a server error containing
      """
      observes different external partition counts
      """
    And within "60s" every instance of ingestor "first_reader" reports not ready on its scheduled owner with transient error "waiting for a coherent external partition topology"
    And within "60s" every instance of ingestor "second_reader" reports not ready on its scheduled owner with transient error "waiting for a coherent external partition topology"
    When Kafka message is published to topic "grown_first_{{test_id}}" partition 7
      """
      {"tenant":"first_kept","seq":2}
      """
    And Kafka message is published to topic "grown_first_{{test_id}}" partition 13
      """
      {"tenant":"first_grown","seq":1}
      """
    And Kafka message is published to topic "grown_second_{{test_id}}" partition 2
      """
      {"tenant":"second_kept","seq":2}
      """
    Then the observed broker does not receive a payload within "250ms"
    When Kafka topic "grown_second_{{test_id}}" partition count is changed to 16
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      """
    And within "60s" every instance of ingestor "first_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of ingestor "second_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "agreed_writer" reports running on its scheduled owner
    And within "30s" the observed broker receives exactly these partitioned messages
      | payload                          | key base64 | partition |
      | {"tenant":"first_kept","seq":2}  | none       | 7         |
      | {"tenant":"first_grown","seq":1} | none       | 13        |
      | {"tenant":"second_kept","seq":2} | none       | 2         |
    When Kafka message is published to topic "grown_first_{{test_id}}" partition 7
      """
      {"tenant":"first_kept","seq":3}
      """
    And Kafka message is published to topic "grown_second_{{test_id}}" partition 14
      """
      {"tenant":"second_grown","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                           | key base64 | partition |
      | {"tenant":"first_kept","seq":3}   | none       | 7         |
      | {"tenant":"second_grown","seq":1} | none       | 14        |
    And the observed broker does not receive a payload within "500ms"
    And within "30s" DESCRIBE INGESTOR "first_reader" metric "messages_total" "sent" relay "events" totals 4
    And within "30s" DESCRIBE INGESTOR "second_reader" metric "messages_total" "sent" relay "events" totals 3
    And the active session observes no server error containing "partition topology could not be published" within "1s"

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |
