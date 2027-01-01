@inherited_partitions
Feature: Parametrizers inherit their external producers' partitions
  A parametrizer with inherited partitions keeps the external partition as its routing provenance. Readers that follow
  partitions are placed with the corresponding relay partition, including after topology changes.

  Scenario Outline: An inherited partition declaration keeps its canonical form across restart
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS <partitioning> MAX BRANCHES 1024 EVICT LRU;
      """
    And these Plexus commands are executed on node "<reader>"
      """
      SHOW CREATE PARAMETRIZER by_tenant;
      """
    Then the last command output contains
      """
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS <partitioning> MAX BRANCHES 1024 EVICT LRU;
      """
    When the cluster is restarted
    And these Plexus commands are executed on node "<reader>"
      """
      SHOW CREATE PARAMETRIZER by_tenant;
      """
    Then the last command output contains
      """
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS <partitioning> MAX BRANCHES 1024 EVICT LRU;
      """

    Examples:
      | cluster_size | reader | partitioning |
      | 1            | node-1 | INHERITED    |
      | 3            | node-2 | INHERITED    |
      | 1            | node-1 | 4 INHERITED  |
      | 3            | node-2 | 4 INHERITED  |

  @inherited_partition_lifecycle @deloxide_stress
  Scenario Outline: A Kafka domain-offset reader runs one instance with each <partitioning> partition
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "inherited_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "inherited_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "inherited_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS <partitioning> MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker
        CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'inherited_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM events INSTANCES PER PARTITION
        TO broker TOPIC 'inherited_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists <instances> instances of ingestor "inherited_reader" on <owners> distinct owners
    And the last cluster status colocates every instance of ingestor "inherited_reader" with the corresponding partition of relay "events"
    And the last cluster status lists <instances> instances of emitter "inherited_writer" on <owners> distinct owners
    And the last cluster status colocates every instance of emitter "inherited_writer" with the corresponding partition of relay "events"
    Then the current leader node is saved as placeholder "topology_reader"
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      idle partitions: <idle>
      """
    When Kafka message is published to topic "inherited_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "inherited_input_{{test_id}}" partition 2
      """
      {"tenant":"beta","seq":2}
      """
    And Kafka message is published to topic "inherited_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":3}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition         |
      | {"tenant":"alpha","seq":1} | none       | <alpha_partition> |
      | {"tenant":"beta","seq":2}  | none       | 2                 |
      | {"tenant":"alpha","seq":3} | none       | <alpha_partition> |
    When Kafka message is published to topic "inherited_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":4}
      """
    And Kafka message is published to topic "inherited_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":5}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":4
      "tenant":"alpha" | "seq":5
      """
    And the observed broker does not receive a payload within "500ms"
    And cluster observability metric "nervix_interconnect_relay_admissions_total" with labels eventually totals 0
      """
      outcome="admitted"
      """

    Examples:
      | cluster_size | partitioning | instances | owners | alpha_partition | idle           |
      | 1            | INHERITED    | 12        | 1      | 7               | none           |
      | 3            | INHERITED    | 12        | 3      | 7               | none           |
      | 1            | 4 INHERITED  | 4         | 1      | 3               | none           |
      | 3            | 4 INHERITED  | 4         | 3      | 3               | none           |
      | 1            | 16 INHERITED | 16        | 1      | 7               | 12, 13, 14, 15 |
      | 3            | 16 INHERITED | 16        | 3      | 7               | 12, 13, 14, 15 |

  # A hop's class follows the declarations, so the rule accepted while the parametrizer awaits its
  # topic stays valid once the topic is observed, and no rule covers a route from error arms.
  Scenario Outline: A domain-wide colocation rule accepted before the topic is observed keeps every unit together after it on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "colocated_input_{{test_id}}" exists with 4 partitions
    And Kafka topic "colocated_audit_{{test_id}}" exists with 1 partitions
    And Kafka topic "colocated_output_{{test_id}}" exists with 4 partitions
    And Kafka topic "colocated_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY failed_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker
        CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR colocated_reader
        FROM broker TOPIC 'colocated_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER colocated_audit FROM events
        TO broker TOPIC 'colocated_audit_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events SET tenant = input.tenant, seq = input.seq;
      CREATE KAFKA TOPIC EMITTER colocated_writer FROM events INSTANCES PER PARTITION
        TO broker TOPIC 'colocated_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events SET tenant = input.tenant, seq = input.seq;
      CREATE PLACEMENT local DOMAIN WIDE REQUIRE COLOCATION;
      SHOW PLACEMENTS;
      """
    Then the last command output contains
      """
      class=fiber
      """
    And the last command output does not contain
      """
      failed_events
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    Then within "60s" every instance of ingestor "colocated_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "colocated_writer" reports running on its scheduled owner
    And within "30s" DESCRIBE EMITTER "colocated_audit" on the leader node contains
      """
      owner:
      """
    And the last command output owner is saved as placeholder "audit_owner"
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status places 4 partitions of relay "events" on node "{{audit_owner}}"
    And the last cluster status colocates every instance of ingestor "colocated_reader" with the corresponding partition of relay "events"
    And the last cluster status colocates every instance of emitter "colocated_writer" with the corresponding partition of relay "events"
    When Kafka message is published to topic "colocated_input_{{test_id}}" partition 0
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "colocated_input_{{test_id}}" partition 1
      """
      {"tenant":"beta","seq":2}
      """
    And Kafka message is published to topic "colocated_input_{{test_id}}" partition 0
      """
      {"tenant":"alpha","seq":3}
      """
    And Kafka message is published to topic "colocated_input_{{test_id}}" partition 1
      """
      {"tenant":"beta","seq":4}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":1} | none       | 0         |
      | {"tenant":"beta","seq":2}  | none       | 1         |
      | {"tenant":"alpha","seq":3} | none       | 0         |
      | {"tenant":"beta","seq":4}  | none       | 1         |
    Given Kafka topic "colocated_audit_{{test_id}}" is observed
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":1
      "tenant":"beta" | "seq":2
      "tenant":"alpha" | "seq":3
      "tenant":"beta" | "seq":4
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW PLACEMENTS;
      """
    Then the last command output contains
      """
      coverage=effective
      """
    And the last command output does not contain
      """
      failed_events
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Relocation is topology-specific: a unit moves onto another node.
  Scenario: RELOCATE moves the published partitions of an inherited parametrizer with their reader instances
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "inherited_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "inherited_output_{{test_id}}" exists with 12 partitions
    And Kafka topic "inherited_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker
        CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'inherited_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM events INSTANCES PER PARTITION
        TO broker TOPIC 'inherited_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 12 partitions of relay "events" on 3 distinct owners
    And the owner of every partition of relay "events" is saved with placeholder prefix "before"
    And a partition owner of relay "events" other than placeholder "before_3" is saved as placeholder "destination"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY events PARTITION 3 ONTO NODE {{destination}} IGNORE PREFERENCES;
      DESCRIBE RELOCATION RELAY events PARTITION 3 ONTO NODE {{destination}} IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      kind=relay name=events unit=partition:3
      """
    And the last command output contains
      """
      owner={{destination}} moves=no
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the owner of every partition of relay "events" is saved with placeholder prefix "after"
    And placeholder "after_3" equals placeholder "destination"
    And placeholder "after_7" equals placeholder "before_7"
    And the last cluster status colocates every instance of ingestor "inherited_reader" with the corresponding partition of relay "events"
    And the last cluster status colocates every instance of emitter "inherited_writer" with the corresponding partition of relay "events"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY events ONTO NODE {{destination}} IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 12 partitions of relay "events" on 1 distinct owners
    And the last cluster status lists 12 instances of ingestor "inherited_reader" on 1 distinct owners
    And the last cluster status colocates every instance of ingestor "inherited_reader" with the corresponding partition of relay "events"
    When Kafka message is published to topic "inherited_input_{{test_id}}" partition 3
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "inherited_input_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":2}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":1} | none       | 3         |
      | {"tenant":"beta","seq":2}  | none       | 7         |

    # The benchmark uses a counted emitter to put one branch across a server-to-server link
    # while keeping its reader and relay together. Check that layout and its Kafka output.
    When these Plexus commands are executed on the leader node
      """
      ALTER KAFKA TOPIC EMITTER inherited_writer SET INSTANCES 12;
      RELOCATE EMITTER inherited_writer INSTANCE 3 ONTO NODE {{before_3}} IGNORE PREFERENCES;
      RELOCATE EMITTER inherited_writer INSTANCE 7 ONTO NODE {{destination}} IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status colocates every instance of ingestor "inherited_reader" with the corresponding partition of relay "events"
    And the owner of every partition of relay "events" is saved with placeholder prefix "relay_owner"
    And the owner of every instance of emitter "inherited_writer" is saved with placeholder prefix "writer_owner"
    And placeholder "relay_owner_3" equals placeholder "destination"
    And placeholder "writer_owner_3" equals placeholder "before_3"
    And placeholder "relay_owner_7" equals placeholder "destination"
    And placeholder "writer_owner_7" equals placeholder "destination"
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When Kafka message is published to topic "inherited_input_{{test_id}}" partition 3
      """
      {"tenant":"alpha","seq":2}
      """
    And Kafka message is published to topic "inherited_input_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":3}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":2} | none       | 3         |
      | {"tenant":"beta","seq":3}  | none       | 7         |

  Scenario Outline: An HTTP producer cannot parametrize rows by an inherited parametrizer
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge inherited-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      """
    When these Plexus commands fail
      """
      CREATE HTTP ENDPOINT INGESTOR refused
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      """
    Then the last command error contains
      """
      requires an enumerable external partition set
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @inherited_partition_lifecycle @deloxide_stress
  Scenario Outline: A Pulsar <subscription_type> reader follows the inherited partition topics
    Given Pulsar is running
    And Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And Pulsar topic "inherited_pulsar_{{test_id}}" exists with 12 partitions
    And Kafka topic "inherited_pulsar_output_{{test_id}}" exists with 12 partitions
    And Kafka topic "inherited_pulsar_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE SCHEMA positioned_event ( tenant STRING, seq I64, native_partition I32 OPTIONAL );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON SCHEMA positioned_wire MODE STRICT ( tenant string, seq integer, native_partition integer OPTIONAL );
      CREATE WIRE JSON CODEC positioned_codec FROM WIRE SCHEMA positioned_wire TO SCHEMA positioned_event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA positioned_event PARAMETRIZED BY by_tenant;
      CREATE PULSAR CLIENT broker CONFIG { addr = '{{pulsar_addr}}', max_message_size = 1048576 };
      CREATE KAFKA CLIENT downstream CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE PULSAR TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'inherited_pulsar_{{test_id}}'
        SUBSCRIPTION 'inherited_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST
        TYPE <subscription_type> INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL SET native_partition = metadata.partition PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM events INSTANCES PER PARTITION
        TO downstream TOPIC 'inherited_pulsar_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING positioned_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 12 instances of ingestor "inherited_reader" on <owners> distinct owners
    And the last cluster status colocates every instance of ingestor "inherited_reader" with the corresponding partition of relay "events"
    When Pulsar message is published to topic "inherited_pulsar_{{test_id}}-partition-7"
      """
      {"tenant":"alpha","seq":1}
      """
    And Pulsar message is published to topic "inherited_pulsar_{{test_id}}-partition-2"
      """
      {"tenant":"beta","seq":2}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                                         | key base64 | partition |
      | {"tenant":"alpha","seq":1,"native_partition":7} | none       | 7         |
      | {"tenant":"beta","seq":2,"native_partition":2}  | none       | 2         |
    And the observed broker does not receive a payload within "500ms"
    And cluster observability metric "nervix_interconnect_relay_admissions_total" with labels eventually totals 0
      """
      outcome="admitted"
      """

    Examples:
      | cluster_size | subscription_type | owners |
      | 1            | EXCLUSIVE         | 1      |
      | 3            | EXCLUSIVE         | 3      |
      | 1            | FAILOVER          | 1      |
      | 3            | FAILOVER          | 3      |

  @inherited_partition_lifecycle @deloxide_stress
  Scenario Outline: A growing Kafka topology preserves keyed state when a producer moves a key to a new shard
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
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS <partitioning> MAX BRANCHES 1024 EVICT LRU;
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
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When Kafka topic "growing_input_{{test_id}}" partition count is changed to 16
    Then the entity gate pause for domain "{{domain}}" is reached
    Then the current leader node is saved as placeholder "topology_reader"
    And within "5s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: <partitions_before>
      external partitions: 12
      partition epoch: 1
      """
    When the entity gate pause for domain "{{domain}}" is released
    And Kafka message is published to topic "growing_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":1}
      """
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: <partitions_after>
      external partitions: 16
      partition epoch: 2
      previous partitions: <partitions_before>
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists <readers_after_growth> instances of ingestor "inherited_reader" on <reader_owners> distinct owners
    And the last cluster status lists <partitions_after> instances of emitter "inherited_writer" on <owners> distinct owners
    # The producer has yet to write gamma again, so the change of the partition count goes on while a
    # key that no server has seen before begins.
    When Kafka message is published to topic "growing_input_{{test_id}}" partition 14
      """
      {"tenant":"beta","seq":1}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"beta" | "seq":1
      """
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
    And within "30s" DESCRIBE INGESTOR "inherited_reader" metric "messages_total" "sent" relay "events" totals 7

    Examples:
      | cluster_size | replicas | owners | partitioning | partitions_before | partitions_after | offset_mode                                                      | reader_instances        | readers_after_growth | reader_owners |
      | 1            | 0        | 1      | INHERITED    | 12                | 16               | OFFSET BY DOMAIN                                                 | PER TRANSPORT PARTITION | 16                   | 1             |
      | 3            | 1        | 3      | INHERITED    | 12                | 16               | OFFSET BY DOMAIN                                                 | PER TRANSPORT PARTITION | 16                   | 3             |
      | 1            | 0        | 1      | INHERITED    | 12                | 16               | OFFSET BY CONSUMER GROUP 'growing_{{test_id}}' START AT EARLIEST | 1                       | 1                    | 1             |
      | 3            | 1        | 3      | INHERITED    | 12                | 16               | OFFSET BY CONSUMER GROUP 'growing_{{test_id}}' START AT EARLIEST | 1                       | 1                    | 1             |
      | 1            | 0        | 1      | 4 INHERITED  | 4                 | 4                | OFFSET BY DOMAIN                                                 | PER TRANSPORT PARTITION | 4                    | 1             |
      | 3            | 1        | 3      | 4 INHERITED  | 4                 | 4                | OFFSET BY DOMAIN                                                 | PER TRANSPORT PARTITION | 4                    | 3             |

  # Once the topic has grown, the producer writes the key to a new shard, and the junction drops every
  # record it sends there. None of them reaches the deduplicator, while they keep the key in use.
  Scenario Outline: A growing Kafka topology moves a key in use whose records a filter drops and lets the change end
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "in_use_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "in_use_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "in_use_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY accepted SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'in_use_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION positive FROM events FILTER WHERE input.seq > 0 PARAMETRIZED BY by_tenant
        TO accepted INHERIT ALL FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM accepted
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM unique_events INSTANCES PER PARTITION
        TO broker TOPIC 'in_use_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When Kafka message is published to topic "in_use_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":1
      """
    When Kafka topic "in_use_input_{{test_id}}" partition count is changed to 16
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      external partitions: 16
      partition epoch: 2
      previous partitions: 12
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition while this Kafka message keeps being published to topic "in_use_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":-1}
      """
    # The key is in its new partition now, and its deduplicator still knows sequence 1.
    When Kafka message is published to topic "in_use_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "in_use_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":2}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":2
      """
    And the observed broker does not receive a payload within "500ms"

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  # The topic grows, and acme's producer writes to the new external partition 2 from then on. Records
  # it wrote before still lie in external partition 1, ahead of another key's. No replica takes any
  # copy here, so partition 1 keeps its copy of acme's branch although partition 2 has the branch. A
  # record of acme that partition 1 still gets must not wait for a replica: the topic's one reader
  # hands over one record after another, so every record behind it would wait as well.
  Scenario: A record a grown topic's former partition still has of a moved key passes although no replica has the key
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And runtime state replicas skip their first synchronization
    And runtime state replicas decline every offer
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "older_input_{{test_id}}" exists with 2 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'older_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'older_{{test_id}}' START AT EARLIEST INSTANCES 1
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 30m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION seen TO unique_events;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "older_input_{{test_id}}" partition 1
      """
      {"tenant":"acme","seq":1}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"acme" | "seq":1
      """
    When Kafka topic "older_input_{{test_id}}" partition count is changed to 3
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 3
      external partitions: 3
      partition epoch: 2
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "older_input_{{test_id}}" partition 2
      """
      {"tenant":"acme","seq":1}
      """
    And Kafka message is published to topic "older_input_{{test_id}}" partition 2
      """
      {"tenant":"acme","seq":2}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"acme" | "seq":2
      """
    # Partition 2 has the branch, and partition 1 its copy of it.
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports these moves, whatever their owners
      """
      parametrizer by_tenant partition 1: held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: held=0 claiming=0 waiting=0 claimed=1
      """
    When Kafka message is published to topic "older_input_{{test_id}}" partition 1
      """
      {"tenant":"acme","seq":3}
      """
    And Kafka message is published to topic "older_input_{{test_id}}" partition 1
      """
      {"tenant":"beta","seq":1}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"acme" | "seq":3
      "tenant":"beta" | "seq":1
      """

  Scenario Outline: A growing Kafka topology moves a saved relay row with no new write on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "saved_profile_{{test_id}}" exists with 12 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY profiles SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'saved_profile_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION profile_updates FROM events FILTER WHERE input.seq = 1 PARAMETRIZED BY by_tenant
        TO profiles INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION seen TO events;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "saved_profile_{{test_id}}" partition 7
      """
      {"tenant":"acme","seq":1}
      """
    And Kafka message is published to topic "saved_profile_{{test_id}}" partition 8
      """
      {"tenant":"beta","seq":1}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"acme" | "seq":1
      "tenant":"beta" | "seq":1
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","seq":1}}
      """
    When Kafka topic "saved_profile_{{test_id}}" partition count is changed to 16
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      external partitions: 16
      partition epoch: 2
      previous partitions: 12
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","seq":1}}
      """
    When Kafka message is published to topic "saved_profile_{{test_id}}" partition 13
      """
      {"tenant":"acme","seq":2}
      """
    And Kafka message is published to topic "saved_profile_{{test_id}}" partition 8
      """
      {"tenant":"beta","seq":2}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"acme" | "seq":2
      "tenant":"beta" | "seq":2
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","seq":1}}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","seq":1}}
      """

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  # After the topic grew, a producer writes the newer orders of "alpha" to a new shard while older ones
  # still wait in the former shard. The junction holds a short order back until its batch is full and
  # passes a long one on at once. So the older order reaches the deduplicator first here, although the
  # new partition took "alpha" over before it. What the deduplicator remembers of "alpha" belongs to the
  # new partition by then, and the older order must not end it.
  Scenario Outline: An older order that overtakes a newer one leaves the new partition what a key remembered after a Kafka topology grew on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    # The units look for keys that moved once per scan, and this gives the orders below the time to
    # reach the deduplicator before the first one.
    And branch expiration scan interval is configured as "20s"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "overtaking_older_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "overtaking_older_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "overtaking_older_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64, note STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer, note string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY collected SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'overtaking_older_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION collector FROM events PARAMETRIZED BY by_tenant
        TO collected INHERIT ALL FLUSH EACH 10m MAX BATCH SIZE 128B;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM collected
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM unique_events INSTANCES PER PARTITION
        TO broker TOPIC 'overtaking_older_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When Kafka message is published to topic "overtaking_older_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1,"note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":1
      """
    When Kafka topic "overtaking_older_input_{{test_id}}" partition count is changed to 16
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      external partitions: 16
      partition epoch: 2
      previous partitions: 12
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When Kafka message is published to topic "overtaking_older_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":2,"note":"short"}
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports these moves, whatever their owners
      """
      parametrizer by_tenant partition 13: held=0 claiming=0 waiting=0 claimed=1
      """
    When Kafka message is published to topic "overtaking_older_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":3,"note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":3
      """
    # Order 1 is known in the new partition. It fills the batch in which order 2 waits.
    When Kafka message is published to topic "overtaking_older_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":1,"note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    And Kafka message is published to topic "overtaking_older_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":4,"note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":2
      "tenant":"alpha" | "seq":4
      """
    And the observed broker does not receive a payload within "500ms"
    And within "120s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  # The same orders the other way round. The older order is placed first, so "alpha" stays in its former
  # partition, and the new partition begins an "alpha" of its own for the newer order. That one reaches
  # the deduplicator first and must not take away what the deduplicator remembers for the former
  # partition.
  Scenario Outline: A newer order that overtakes an older one leaves the former partition what a key remembered after a Kafka topology grew on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    # The units look for keys that moved once per scan, and this gives the orders below the time to
    # reach the deduplicator before the first one.
    And branch expiration scan interval is configured as "20s"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "overtaking_newer_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "overtaking_newer_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "overtaking_newer_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64, note STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer, note string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY collected SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'overtaking_newer_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION collector FROM events PARAMETRIZED BY by_tenant
        TO collected INHERIT ALL FLUSH EACH 10m MAX BATCH SIZE 128B;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM collected
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM unique_events INSTANCES PER PARTITION
        TO broker TOPIC 'overtaking_newer_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When Kafka message is published to topic "overtaking_newer_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1,"note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":1
      """
    When Kafka topic "overtaking_newer_input_{{test_id}}" partition count is changed to 16
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      external partitions: 16
      partition epoch: 2
      previous partitions: 12
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When Kafka message is published to topic "overtaking_newer_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":2,"note":"short"}
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports these moves, whatever their owners
      """
      parametrizer by_tenant partition 7: held=0 claiming=0 waiting=0 claimed=0
      """
    When Kafka message is published to topic "overtaking_newer_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":3,"note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":3
      """
    # Order 1 is known in the former partition. It fills the batch in which order 2 waits.
    When Kafka message is published to topic "overtaking_newer_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1,"note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    And Kafka message is published to topic "overtaking_newer_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":4,"note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":2
      "tenant":"alpha" | "seq":4
      """
    And the observed broker does not receive a payload within "500ms"
    And within "120s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  # What a materialized relay keeps of a key follows the same rule. After the topic grew, an order of
  # "alpha" decides which partition the key lies in. The order reads the row "alpha" has and writes none.
  # The row belongs to that partition from then on, wherever it still lies. An update of "alpha" in the
  # other partition begins a row of its own there and must not take this one away.
  Scenario Outline: An update in partition <update_partition> leaves a key the materialized row it had when it was placed in partition <order_partition> of a grown Kafka topology on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "kept_row_input_{{test_id}}" exists with 4 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64, status STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer, status string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA profile ( tenant STRING, status STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY enriched SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'kept_row_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION update_profiles FROM events FILTER WHERE input.seq = 0 PARAMETRIZED BY by_tenant
        TO profiles INHERIT tenant, status FLUSH IMMEDIATE;
      CREATE JUNCTION enrich FROM events FILTER WHERE input.seq > 0 PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles DEFAULT { tenant = "nobody", status = "unknown" }
        TO enriched INHERIT tenant, seq SET status = relay_state.profiles.status
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION seen TO enriched;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "kept_row_input_{{test_id}}" partition 1
      """
      {"tenant":"alpha","seq":0,"status":"gold"}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","status":"gold"}}
      """
    When Kafka message is published to topic "kept_row_input_{{test_id}}" partition 1
      """
      {"tenant":"alpha","seq":1,"status":"an order"}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":1,"status":"gold"
      """
    When Kafka topic "kept_row_input_{{test_id}}" partition count is changed to 8
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      external partitions: 8
      partition epoch: 2
      previous partitions: 4
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "kept_row_input_{{test_id}}" partition <order_partition>
      """
      {"tenant":"alpha","seq":2,"status":"an order"}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":2,"status":"gold"
      """
    When Kafka message is published to topic "kept_row_input_{{test_id}}" partition <update_partition>
      """
      {"tenant":"alpha","seq":0,"status":"silver"}
      """
    # The change ends only once each partition has the rows that belong to it.
    Then within "120s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports no partition transition
    When Kafka message is published to topic "kept_row_input_{{test_id}}" partition <order_partition>
      """
      {"tenant":"alpha","seq":3,"status":"an order"}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":3,"status":"gold"
      """
    When Kafka message is published to topic "kept_row_input_{{test_id}}" partition <update_partition>
      """
      {"tenant":"alpha","seq":4,"status":"an order"}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":4,"status":"silver"
      """

    # Confirm the two branches one at a time. While the gold row still has its old
    # origin, the newer origin of the silver row must not replace it in a read.
    When Kafka topic "kept_row_input_{{test_id}}" partition count is changed to 16
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      external partitions: 16
      partition epoch: 3
      previous partitions: 8
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "kept_row_input_{{test_id}}" partition <update_partition>
      """
      {"tenant":"alpha","seq":5,"status":"an order"}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":5,"status":"silver"
      """
    # The gold branch and its saved row are both still pending.
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      keys pending: 2
      """
    When Kafka message is published to topic "kept_row_input_{{test_id}}" partition <order_partition>
      """
      {"tenant":"alpha","seq":6,"status":"an order"}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":6,"status":"gold"
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports no partition transition
    When Kafka message is published to topic "kept_row_input_{{test_id}}" partition <update_partition>
      """
      {"tenant":"alpha","seq":7,"status":"an order"}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":7,"status":"silver"
      """
    When Kafka message is published to topic "kept_row_input_{{test_id}}" partition <order_partition>
      """
      {"tenant":"alpha","seq":8,"status":"an order"}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":8,"status":"gold"
      """

    Examples:
      | cluster_size | replicas | order_partition | update_partition |
      | 1            | 0        | 5               | 1                |
      | 1            | 0        | 1               | 5                |
      | 3            | 1        | 5               | 1                |
      | 3            | 1        | 1               | 5                |

  # acme, beta, gamma and delta lie in partitions 0 to 3. The topic grows, and from then on their
  # producer writes them to 4 to 7. The leader runs the partitions they leave, a second node the ones
  # the change adds, and only the third node may run the windows. The leader goes on hearing both
  # others, so no unit moves to another node while the second one has lost the third. epsilon, zeta,
  # eta and theta are new, and each belongs to another added partition. Their windows show that the
  # third node knows the branches of all eight partitions, so it ends a window whose branch none of
  # them names. Only a record moves a key here, and one for the windows would wait until the third node
  # is back. So the producer writes a note of each key first, which passes the windows by. The former
  # partitions have given all four up once the leader reports no branch.
  Scenario: Windows go on when their node misses which partitions of a grown Kafka topology took their keys over
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "moving_input_{{test_id}}" exists with 4 partitions
    Then the current leader node is saved as placeholder "former"
    And a node other than placeholder "former" is saved as placeholder "added"
    And a node other than placeholders "former" and "added" is saved as placeholder "windows"
    And node "{{former}}" eventually reports interconnect to "{{added}}" as "connected"
    And node "{{former}}" eventually reports interconnect to "{{windows}}" as "connected"
    And node "{{added}}" eventually reports interconnect to "{{windows}}" as "connected"
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE {{added}};
      CORDON NODE {{windows}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( tenant STRING, kind STRING, value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( tenant string, kind string, value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA summary (
        tenant STRING,
        samples I64,
        first_value I32 OPTIONAL,
        last_value I32 OPTIONAL
      );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY notes SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR metric_reader
        FROM broker TOPIC 'moving_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO metrics INHERIT ALL WHERE message.kind = 'reading'
          PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE
        TO notes INHERIT ALL WHERE message.kind = 'note'
          PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE PLACEMENT graph_elsewhere FOR metric_reader, metrics, notes, summaries
        REQUIRE NODES WHERE node.name IN ('{{former}}', '{{added}}');
      UNCORDON NODE {{windows}};
      CREATE WINDOW PROCESSOR pair_window FROM metrics
        WIDTH 2 MESSAGES
        STEP 2 MESSAGES
        PARAMETRIZED BY by_tenant
        TO summaries
          SET tenant = FIRST(input.tenant), samples = COUNT(input.value),
              first_value = FIRST(input.value), last_value = LAST(input.value);
      CREATE PLACEMENT windows_alone FOR pair_window
        REQUIRE NODES WHERE node.name = '{{windows}}';
      START;
      """
    Then within "60s" every instance of ingestor "metric_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "moving_input_{{test_id}}" partition 0
      """
      {"tenant":"acme","kind":"reading","value":10}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 1
      """
      {"tenant":"beta","kind":"reading","value":11}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 2
      """
      {"tenant":"gamma","kind":"reading","value":12}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 3
      """
      {"tenant":"delta","kind":"reading","value":13}
      """
    Given client "reader" is connected to node "{{former}}"
    Then within "30s" client "reader" sees window "pair_window" hold 4 rows
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE {{added}};
      CORDON NODE {{former}};
      CREATE SUBSCRIPTION summaries_seen TO summaries;
      """
    And Kafka topic "moving_input_{{test_id}}" partition count is changed to 8
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{former}}" contains
      """
      partitions: 8
      external partitions: 8
      previous partitions: 4
      parametrizer by_tenant partition 0: owner={{former}} held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 1: owner={{former}} held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner={{former}} held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 3: owner={{former}} held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 4: owner={{added}} held=0 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 5: owner={{added}} held=0 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 6: owner={{added}} held=0 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 7: owner={{added}} held=0 claiming=0 waiting=0 claimed=0
      """
    And within "60s" every instance of ingestor "metric_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "moving_input_{{test_id}}" partition 4
      """
      {"tenant":"epsilon","kind":"reading","value":20}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 5
      """
      {"tenant":"zeta","kind":"reading","value":21}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 6
      """
      {"tenant":"eta","kind":"reading","value":22}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 7
      """
      {"tenant":"theta","kind":"reading","value":23}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 4
      """
      {"tenant":"epsilon","kind":"reading","value":80}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 5
      """
      {"tenant":"zeta","kind":"reading","value":81}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 6
      """
      {"tenant":"eta","kind":"reading","value":82}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 7
      """
      {"tenant":"theta","kind":"reading","value":83}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"epsilon" | "samples":2 | "first_value":20 | "last_value":80
      "tenant":"zeta" | "samples":2 | "first_value":21 | "last_value":81
      "tenant":"eta" | "samples":2 | "first_value":22 | "last_value":82
      "tenant":"theta" | "samples":2 | "first_value":23 | "last_value":83
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION notes_seen TO notes;
      """
    And application health probes from node "{{added}}" to node "{{windows}}" fail
    And gossip exchanges involving node "{{windows}}" are blocked with a "30s" send delay
    Then within "60s" node "{{added}}" omits node "{{windows}}" from its live interconnect targets
    When Kafka message is published to topic "moving_input_{{test_id}}" partition 4
      """
      {"tenant":"acme","kind":"note","value":40}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 5
      """
      {"tenant":"beta","kind":"note","value":41}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 6
      """
      {"tenant":"gamma","kind":"note","value":42}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 7
      """
      {"tenant":"delta","kind":"note","value":43}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"acme" | "kind":"note" | "value":40
      "tenant":"beta" | "kind":"note" | "value":41
      "tenant":"gamma" | "kind":"note" | "value":42
      "tenant":"delta" | "kind":"note" | "value":43
      """
    And node "{{added}}" observability metric "nervix_branches" with labels eventually equals 8
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And node "{{former}}" observability metric "nervix_branches" with labels eventually equals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    When gossip exchanges involving node "{{windows}}" are restored
    And application health probes from node "{{added}}" to node "{{windows}}" are restored
    Then node "{{added}}" eventually reports interconnect to "{{windows}}" as "connected"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION summaries_after_return TO summaries;
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 4
      """
      {"tenant":"acme","kind":"reading","value":70}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 5
      """
      {"tenant":"beta","kind":"reading","value":71}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 6
      """
      {"tenant":"gamma","kind":"reading","value":72}
      """
    And Kafka message is published to topic "moving_input_{{test_id}}" partition 7
      """
      {"tenant":"delta","kind":"reading","value":73}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"acme" | "samples":2 | "first_value":10 | "last_value":70
      "tenant":"beta" | "samples":2 | "first_value":11 | "last_value":71
      "tenant":"gamma" | "samples":2 | "first_value":12 | "last_value":72
      "tenant":"delta" | "samples":2 | "first_value":13 | "last_value":73
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{former}}" reports no partition transition

  # Only a producer decides where a key lies, so after the topic grows nobody knows whether a key
  # moved until its producer writes it again. "quiet" is not written again until the change is over:
  # the partition that held it before the growth keeps it until its TTL passes. The change retires
  # only once every unit let its state go, and the key then starts afresh. "acme" is written to a new
  # partition, before and after the change retires. Both leave once they idle again.
  Scenario Outline: Idle keys of a grown Kafka topology leave by TTL and let the change retire on <cluster_size> nodes
    Given Kafka is running
    And branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "idle_input_{{test_id}}" exists with 4 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 20s PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'idle_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION seen TO unique_events;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "idle_input_{{test_id}}" partition 1
      """
      {"tenant":"acme","seq":1}
      """
    And Kafka message is published to topic "idle_input_{{test_id}}" partition 2
      """
      {"tenant":"quiet","seq":1}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"acme" | "seq":1
      "tenant":"quiet" | "seq":1
      """
    When Kafka topic "idle_input_{{test_id}}" partition count is changed to 8
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 8
      external partitions: 8
      partition epoch: 2
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "idle_input_{{test_id}}" partition 5
      """
      {"tenant":"acme","seq":2}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"acme" | "seq":2
      """
    And within "120s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports no partition transition
    When Kafka message is published to topic "idle_input_{{test_id}}" partition 5
      """
      {"tenant":"acme","seq":3}
      """
    And Kafka message is published to topic "idle_input_{{test_id}}" partition 2
      """
      {"tenant":"quiet","seq":1}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"acme" | "seq":3
      "tenant":"quiet" | "seq":1
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  # Growing the topic from 12 to 16 partitions regroups a reader's 12 units into 16, which a
  # planned handoff moves before the new epoch is committed. Every checkpoint read of that handoff
  # is made slow here, as on a loaded cluster, and the handoff must still finish within one entity
  # gate deadline.
  @inherited_partition_lifecycle @deloxide_stress
  Scenario Outline: A growing Kafka topology is published within the entity gate deadline when every handoff checkpoint read is slow
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And entity gate deadline is configured as "10s"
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
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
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
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":1
      """
    Given every ownership handoff checkpoint read in domain "{{domain}}" takes "25ms"
    When Kafka topic "growing_input_{{test_id}}" partition count is changed to 16
    And Kafka message is published to topic "growing_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":2}
      """
    Then the current leader node is saved as placeholder "topology_reader"
    # DESCRIBE names the previous partitions only while the transition is under way, and the
    # handoff can finish before the first DESCRIBE, so the published epoch is what is asserted.
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":2
      """
    And the observed broker does not receive a payload within "500ms"

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  # While every checkpoint read takes 2 s, a move whose source units hold state needs more than a
  # minute to capture, so the publication attempt times out inside its entity gate deadline and the
  # leader reports it to its sessions. A failed attempt discards what it prepared and releases the
  # readers, which keep delivering. Once the reads are fast again, one later attempt publishes the
  # growth. The leader makes no further one until an input changes, so the deadline leaves room for
  # a handoff on a loaded machine. Send directly from the reader to the writer so any replay reaches
  # the broker.
  @inherited_partition_lifecycle @deloxide_stress
  Scenario Outline: A growing Kafka topology whose handoff times out is published by a later attempt with every record delivered once
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And entity gate deadline is configured as "20s"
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
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'growing_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM events INSTANCES PER PARTITION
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
      {"tenant":"beta","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":1} | none       | 7         |
      | {"tenant":"beta","seq":1}  | none       | 2         |
    And the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 12
      external partitions: 12
      partition epoch: 1
      """
    Given every ownership handoff checkpoint read in domain "{{domain}}" takes "2s"
    When Kafka topic "growing_input_{{test_id}}" partition count is changed to 16
    Then within "60s" the active session observes a server error containing
      """
      timed out capturing ingestor 'inherited_reader'
      """
    When Kafka message is published to topic "growing_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":2}
      """
    Then within "60s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":2} | none       | 7         |
    When every ownership handoff checkpoint read in domain "{{domain}}" takes "0ms"
    And Kafka message is published to topic "growing_input_{{test_id}}" partition 13
      """
      {"tenant":"gamma","seq":1}
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "growing_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":3}
      """
    And Kafka message is published to topic "growing_input_{{test_id}}" partition 2
      """
      {"tenant":"beta","seq":2}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":3} | none       | 7         |
      | {"tenant":"beta","seq":2}  | none       | 2         |
      | {"tenant":"gamma","seq":1} | none       | 13        |
    And the observed broker does not receive a payload within "500ms"

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  @inherited_partition_lifecycle @deloxide_stress
  Scenario Outline: Regrouping Kafka shards transfers committed next offsets before replacement readers consume
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "regroup_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "regroup_output_{{test_id}}" exists with 6 partitions
    And Kafka topic "regroup_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'regroup_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM events INSTANCES PER PARTITION
        TO broker TOPIC 'regroup_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When Kafka message is published to topic "regroup_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "regroup_input_{{test_id}}" partition 2
      """
      {"tenant":"beta","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":1} | none       | 3         |
      | {"tenant":"beta","seq":1}  | none       | 2         |
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 6 INHERITED;
      """
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 6
      partition epoch: 2
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 6 instances of ingestor "inherited_reader" on <owners> distinct owners
    And the last cluster status lists 6 instances of emitter "inherited_writer" on <owners> distinct owners
    When Kafka message is published to topic "regroup_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":2}
      """
    And Kafka message is published to topic "regroup_input_{{test_id}}" partition 2
      """
      {"tenant":"beta","seq":2}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":2} | none       | 1         |
      | {"tenant":"beta","seq":2}  | none       | 2         |
    And the observed broker does not receive a payload within "500ms"
    And within "30s" DESCRIBE INGESTOR "inherited_reader" metric "messages_total" "sent" relay "events" totals 4
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports no partition transition
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4 INHERITED;
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 4
      partition epoch: 3
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When Kafka message is published to topic "regroup_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":3}
      """
    And Kafka message is published to topic "regroup_input_{{test_id}}" partition 2
      """
      {"tenant":"beta","seq":3}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":3} | none       | 3         |
      | {"tenant":"beta","seq":3}  | none       | 2         |
    And the observed broker does not receive a payload within "500ms"
    And within "30s" DESCRIBE INGESTOR "inherited_reader" metric "messages_total" "sent" relay "events" totals 6

    Examples:
      | cluster_size | replicas | owners |
      | 1            | 0        | 1      |
      | 3            | 1        | 3      |

  # Leadership is topology-specific: the topic watchers run on the leader, and the supervisor's
  # poll interval is set far beyond the bound below, so only leadership's own announcement can
  # start them on the new leader in time.
  Scenario: A new leader's topic watchers start as leadership moves, not on the supervisor's poll
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-1 starts with connector-partition-topology-poll-interval = 10m
    And node-2 starts with connector-partition-topology-poll-interval = 10m
    And node-3 starts with connector-partition-topology-poll-interval = 10m
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "watched_input_{{test_id}}" exists with 12 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR watched_reader
        FROM broker TOPIC 'watched_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "first_leader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{first_leader}}" contains
      """
      partitions: 12
      external partitions: 12
      partition epoch: 1
      """
    And a node other than placeholder "first_leader" is saved as placeholder "next_leader"
    When leadership is transferred to node "{{next_leader}}"
    And Kafka topic "watched_input_{{test_id}}" partition count is changed to 16
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{next_leader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      """

  Scenario Outline: A Kafka topic grows beside a generator
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "sampled_input_{{test_id}}" exists with 12 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY samples SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'sampled_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE GENERATOR sampler USING MATERIALIZED STATE events EACH 200ms
        PARAMETRIZED BY by_tenant
        TO samples SET tenant = relay_state.events.tenant, seq = relay_state.events.seq
        FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION observed TO samples;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "sampled_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"alpha" | "seq":1
      """
    When Kafka topic "sampled_input_{{test_id}}" partition count is changed to 16
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      previous partitions: 12
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "sampled_input_{{test_id}}" partition 13
      """
      {"tenant":"beta","seq":1}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"beta" | "seq":1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A key moving to a new partition delivers rows a generator already buffered
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "buffered_gen_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "buffered_gen_live_{{test_id}}" exists with 1 partitions
    And Kafka topic "buffered_gen_live_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY live_samples SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY buffered_samples SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'buffered_gen_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE GENERATOR sampler USING MATERIALIZED STATE events EACH 200ms
        PARAMETRIZED BY by_tenant
        TO live_samples SET tenant = relay_state.events.tenant, seq = relay_state.events.seq
        FLUSH IMMEDIATE
        TO buffered_samples SET tenant = relay_state.events.tenant, seq = relay_state.events.seq
        FLUSH EACH 40s MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER live_writer
        FROM live_samples TO broker TOPIC 'buffered_gen_live_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "buffered_gen_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    Then within "15s" the observed broker receives payloads
      """
      {"tenant":"alpha","seq":1}
      """
    When Kafka topic "buffered_gen_input_{{test_id}}" partition count is changed to 16
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      previous partitions: 12
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    # Subscribe to buffered_samples only after growth has finished, so no pre-growth flush rows
    # enter the stream. During the quiet second below, partition 7's post-growth generator unit
    # ticks at 200ms and buffers fresh seq=1 rows on the 40s route without confirming alpha in
    # partition 7.
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed TO buffered_samples;
      """
    Then the relay subscription does not receive a payload within "1s"
    # Move alpha to partition 13 before the 40s flush deadline; partition 7's generator unit must
    # flush the post-growth buffered seq=1 rows instead of dropping them.
    When Kafka message is published to topic "buffered_gen_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":2}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"alpha" | "seq":1
      """
    And within "15s" the observed broker receives payloads
      """
      {"tenant":"alpha","seq":2}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A Kafka topic that starts with 1 partition and grows twice (1 -> 4 -> 8) while keys from the
  # original single partition are still idle keeps Unit::SINGLE scheduled as a lingering holding
  # unit that belongs to neither the current count (8) nor the previous count (4). Every node must
  # install the second growth, read all partitions, keep an idle key's state when it returns, and
  # retire the transition once remaining idle keys expire.
  Scenario Outline: A Kafka topic that began with one partition grows twice while a key stays idle on <cluster_size> nodes
    Given Kafka is running
    And branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "twice_input_{{test_id}}" exists with 1 partitions
    And Kafka topic "twice_output_{{test_id}}" exists with 8 partitions
    And Kafka topic "twice_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30s PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'twice_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM unique_events INSTANCES PER PARTITION
        TO broker TOPIC 'twice_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And the current leader node is saved as placeholder "topology_reader"
    When Kafka message is published to topic "twice_input_{{test_id}}" partition 0
      """
      {"tenant":"quiet","seq":1}
      """
    And Kafka message is published to topic "twice_input_{{test_id}}" partition 0
      """
      {"tenant":"dormant","seq":1}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"quiet" | "seq":1
      "tenant":"dormant" | "seq":1
      """
    When Kafka topic "twice_input_{{test_id}}" partition count is changed to 4
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 4
      external partitions: 4
      partition epoch: 2
      previous partitions: 1
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "twice_input_{{test_id}}" partition 3
      """
      {"tenant":"alpha","seq":1}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":1
      """
    When Kafka topic "twice_input_{{test_id}}" partition count is changed to 8
    Then within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 8
      external partitions: 8
      partition epoch: 3
      previous partitions: 4
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "twice_input_{{test_id}}" partition 6
      """
      {"tenant":"gamma","seq":1}
      """
    And Kafka message is published to topic "twice_input_{{test_id}}" partition 3
      """
      {"tenant":"alpha","seq":2}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"gamma" | "seq":1
      "tenant":"alpha" | "seq":2
      """
    # quiet stayed idle in Unit::SINGLE across both growths; returning to partition 6 must carry its
    # deduplicator state so seq 1 is dropped and seq 2 arrives.
    When Kafka message is published to topic "twice_input_{{test_id}}" partition 6
      """
      {"tenant":"quiet","seq":1}
      """
    And Kafka message is published to topic "twice_input_{{test_id}}" partition 6
      """
      {"tenant":"quiet","seq":2}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"quiet","seq":2} | none       | 6         |
    And the observed broker does not receive a payload within "500ms"
    # dormant stays idle in Unit::SINGLE until its TTL passes and lets the transition retire.
    And within "120s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports no partition transition

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  # Across two Kafka topic growths (4 -> 8 -> 16), a customer whose state still sits in partition 1
  # moves to partition 5 while its short order waits in a junction. A third partition (partition 13)
  # begins a fresh branch and its long order overtakes partition 5's order. Partition 1 must keep
  # both the deduplicator state and the materialized row for partition 5 instead of releasing or
  # forgetting them for partition 13.
  Scenario Outline: A third partition overtaking after two Kafka topic growths leaves the second partition what a key remembered on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And branch expiration scan interval is configured as "20s"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "three_part_input_{{test_id}}" exists with 4 partitions
    And Kafka topic "three_part_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "three_part_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64, status STRING, note STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer, status string, note string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA profile ( tenant STRING, status STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY collected SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY enriched SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'three_part_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION update_profiles FROM events FILTER WHERE input.status != "order" PARAMETRIZED BY by_tenant
        TO profiles INHERIT tenant, status FLUSH IMMEDIATE;
      CREATE JUNCTION collector FROM events PARAMETRIZED BY by_tenant
        TO collected INHERIT ALL FLUSH EACH 10m MAX BATCH SIZE 128B;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM collected
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION enrich FROM unique_events PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles DEFAULT { tenant = "nobody", status = "unknown" }
        TO enriched INHERIT tenant, seq, note SET status = relay_state.profiles.status
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM enriched INSTANCES PER PARTITION
        TO broker TOPIC 'three_part_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When Kafka message is published to topic "three_part_input_{{test_id}}" partition 1
      """
      {"tenant":"alpha","seq":1,"status":"gold","note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":1
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","status":"gold"}}
      """
    When Kafka topic "three_part_input_{{test_id}}" partition count is changed to 8
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      external partitions: 8
      partition epoch: 2
      previous partitions: 4
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka topic "three_part_input_{{test_id}}" partition count is changed to 16
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      external partitions: 16
      partition epoch: 3
      previous partitions: 8
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    # Partition 5 claims alpha in the parametrizer while seq 2 waits in the junction.
    When Kafka message is published to topic "three_part_input_{{test_id}}" partition 5
      """
      {"tenant":"alpha","seq":2,"status":"order","note":"short"}
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports these moves, whatever their owners
      """
      parametrizer by_tenant partition 5: held=0 claiming=0 waiting=0 claimed=1
      """
    # Partition 13 begins a fresh branch and overtakes partition 5 before partition 5 fetches state.
    When Kafka message is published to topic "three_part_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":3,"status":"silver","note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":3
      """
    # Partition 5 flushes seq 2 with repeated seq 1 (must be dropped) and new seq 4 (must see gold).
    When Kafka message is published to topic "three_part_input_{{test_id}}" partition 5
      """
      {"tenant":"alpha","seq":1,"status":"order","note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    And Kafka message is published to topic "three_part_input_{{test_id}}" partition 5
      """
      {"tenant":"alpha","seq":4,"status":"order","note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":2,"status":"gold"
      "tenant":"alpha" | "seq":4,"status":"gold"
      """
    And the observed broker does not receive a payload within "500ms"
    # Writing a profile update in partition 5 claims the held row from partition 1 so the transition retires.
    When Kafka message is published to topic "three_part_input_{{test_id}}" partition 5
      """
      {"tenant":"alpha","seq":5,"status":"platinum","note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":5
      """
    And within "120s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports no partition transition

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  Scenario Outline: A window that closes after a topic grew leaves the key free to move to its new partition on <cluster_size> nodes
    Given Kafka is running
    And branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "timer_rows_later_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "timer_rows_later_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "timer_rows_later_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30s PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY totals SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_totals SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY recalled_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'timer_rows_later_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR summing FROM events
        WIDTH 25s DURATION STEP 25s DURATION MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        TO totals SET tenant = FIRST(input.tenant), seq = LAST(input.seq) + 1000;
      CREATE DEDUPLICATOR distinct_totals FROM totals
        DEDUPLICATE ON SCHEMA distinct_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_totals INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION recall_total FROM unique_events
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE totals DEFAULT { tenant = 'forgotten', seq = -1 }
        TO recalled_events
          SET tenant = input.tenant,
              seq = CASE WHEN input.seq = 2 THEN relay_state.totals.seq + input.seq ELSE input.seq END
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER event_writer FROM recalled_events INSTANCES PER PARTITION
        TO broker TOPIC 'timer_rows_later_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER total_writer FROM unique_totals INSTANCES PER PARTITION
        TO broker TOPIC 'timer_rows_later_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "event_writer" reports running on its scheduled owner
    And within "60s" every instance of emitter "total_writer" reports running on its scheduled owner
    And the current leader node is saved as placeholder "topology_reader"
    # Two other customers come first, so "alpha" does not get the lifetime number 1 that every
    # partition gives the first customer it sees.
    When Kafka message is published to topic "timer_rows_later_input_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":1}
      """
    And Kafka message is published to topic "timer_rows_later_input_{{test_id}}" partition 7
      """
      {"tenant":"gamma","seq":1}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"beta" | "seq":1
      "tenant":"gamma" | "seq":1
      """
    When Kafka message is published to topic "timer_rows_later_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":1
      """
    When Kafka topic "timer_rows_later_input_{{test_id}}" partition count is changed to 16
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      external partitions: 16
      partition epoch: 2
      previous partitions: 12
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "event_writer" reports running on its scheduled owner
    And within "60s" every instance of emitter "total_writer" reports running on its scheduled owner
    # The windows close on their own, without any record arriving since the topic grew.
    And within "90s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"beta" | "seq":1001
      "tenant":"gamma" | "seq":1001
      "tenant":"alpha" | "seq":1001
      """
    # "alpha" now arrives in its new partition. Order 1 is dropped if its deduplicator state moved,
    # and order 2 observes the materialized window total (1001 + 2 = 1003) if the row moved too.
    When Kafka message is published to topic "timer_rows_later_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "timer_rows_later_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":2}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                       | key base64 | partition |
      | {"tenant":"alpha","seq":1003} | none       | 13        |
    And the observed broker does not receive a payload within "500ms"
    # "beta" and "gamma" received no new record after the topic grew (only their closing windows),
    # so they still expire after TTL and let the partition transition retire.
    And within "120s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports no partition transition

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A restarted node keeps a customer in its new partition after a Kafka topic grew
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "restarted_partition_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "restarted_partition_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "restarted_partition_output_{{test_id}}" is observed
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
        FROM broker TOPIC 'restarted_partition_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM unique_events INSTANCES PER PARTITION
        TO broker TOPIC 'restarted_partition_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    # "beta" and "gamma" stay quiet after growth so the transition stays open across the restart.
    When Kafka message is published to topic "restarted_partition_input_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":1}
      """
    And Kafka message is published to topic "restarted_partition_input_{{test_id}}" partition 7
      """
      {"tenant":"gamma","seq":1}
      """
    And Kafka message is published to topic "restarted_partition_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"beta" | "seq":1
      "tenant":"gamma" | "seq":1
      "tenant":"alpha" | "seq":1
      """
    When Kafka topic "restarted_partition_input_{{test_id}}" partition count is changed to 16
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      external partitions: 16
      partition epoch: 2
      previous partitions: 12
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When Kafka message is published to topic "restarted_partition_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":2}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":2
      """
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports these moves, whatever their owners
      """
      parametrizer by_tenant partition 7: held=2 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 13: held=0 claiming=0 waiting=0 claimed=1
      deduplicator distinct_events partition 7: held=2 claiming=0 waiting=0 claimed=0
      deduplicator distinct_events partition 13: held=0 claiming=0 waiting=0 claimed=1
      """
    When the cluster is restarted
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports these moves, whatever their owners
      """
      parametrizer by_tenant partition 7: held=2 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 13: held=0 claiming=0 waiting=0 claimed=0
      deduplicator distinct_events partition 7: held=2 claiming=0 waiting=0 claimed=0
      deduplicator distinct_events partition 13: held=0 claiming=0 waiting=0 claimed=0
      """
    When Kafka message is published to topic "restarted_partition_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":3}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":3
      """
    When Kafka message is published to topic "restarted_partition_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "restarted_partition_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":4}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":4
      """
    And the observed broker does not receive a payload within "500ms"

  Scenario: A planned move of the new partition keeps a customer there on three nodes after a Kafka topic grew
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "moved_new_partition_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "moved_new_partition_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "moved_new_partition_output_{{test_id}}" is observed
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
        FROM broker TOPIC 'moved_new_partition_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER inherited_writer FROM unique_events INSTANCES PER PARTITION
        TO broker TOPIC 'moved_new_partition_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    And the current leader node is saved as placeholder "leader"
    When Kafka message is published to topic "moved_new_partition_input_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":1}
      """
    And Kafka message is published to topic "moved_new_partition_input_{{test_id}}" partition 7
      """
      {"tenant":"gamma","seq":1}
      """
    And Kafka message is published to topic "moved_new_partition_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"beta" | "seq":1
      "tenant":"gamma" | "seq":1
      "tenant":"alpha" | "seq":1
      """
    When Kafka topic "moved_new_partition_input_{{test_id}}" partition count is changed to 16
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" contains
      """
      external partitions: 16
      partition epoch: 2
      previous partitions: 12
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    When Kafka message is published to topic "moved_new_partition_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":2}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":2
      """
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" reports these moves, whatever their owners
      """
      parametrizer by_tenant partition 7: held=2 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 13: held=0 claiming=0 waiting=0 claimed=1
      deduplicator distinct_events partition 7: held=2 claiming=0 waiting=0 claimed=0
      deduplicator distinct_events partition 13: held=0 claiming=0 waiting=0 claimed=1
      """
    And the owner of partition 13 of parametrizer "by_tenant" in the last command output is saved as placeholder "moved_from"
    When these Plexus commands are executed on the leader node
      """
      DRAIN NODE {{moved_from}};
      """
    Then within "90s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "inherited_writer" reports running on its scheduled owner
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" reports these moves, whatever their owners
      """
      parametrizer by_tenant partition 7: held=2 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 13: held=0 claiming=0 waiting=0 claimed=0
      deduplicator distinct_events partition 7: held=2 claiming=0 waiting=0 claimed=0
      deduplicator distinct_events partition 13: held=0 claiming=0 waiting=0 claimed=0
      """
    When Kafka message is published to topic "moved_new_partition_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":3}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":3
      """
    When Kafka message is published to topic "moved_new_partition_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "moved_new_partition_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":4}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":4
      """
    And the observed broker does not receive a payload within "500ms"

  # When a topic grows a first time, one key can become active in both its former and its new
  # partition, both carrying origins of epoch 2:
  # - alpha receives its first post-growth order on the new partition (Claimed) and then an older
  #   order on the former partition (Begun);
  # - beta receives its first post-growth order on the former partition (Retained) and then a newer
  #   order on the new partition (Begun).
  # After a second growth, a third partition must continue at once from the new-partitioning branch
  # of the first growth in both cases (Claimed > Begun > Retained), drop a repeat that branch
  # remembers, read that branch's materialized row, forget the outdated copy, and retire the
  # transition without waiting for the 3-minute TTL.
  Scenario Outline: A key active in two partitions after a growth goes on at once from the new-partitioning branch after a second growth on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "second_growth_input_{{test_id}}" exists with 8 partitions
    And Kafka topic "second_growth_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "second_growth_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64, order_name STRING );
      CREATE SCHEMA order_row ( tenant STRING, order_name STRING );
      CREATE SCHEMA delivered_event ( tenant STRING, seq I64, order_name STRING, row_order STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer, order_name string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON SCHEMA delivered_wire MODE STRICT ( tenant string, seq integer, order_name string, row_order string );
      CREATE WIRE JSON CODEC delivered_codec FROM WIRE SCHEMA delivered_wire TO SCHEMA delivered_event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 3m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY rows SCHEMA order_row PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY delivered SCHEMA delivered_event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'second_growth_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_key ( order_name STRING );
      CREATE DEDUPLICATOR distinct_events FROM events
        ATTACHED
        DEDUPLICATE ON SCHEMA distinct_key INHERIT order_name MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION note_row FROM events
        ATTACHED
        FILTER WHERE input.seq < 4 OR input.seq = 6
        PARAMETRIZED BY by_tenant
        TO rows INHERIT tenant, order_name FLUSH IMMEDIATE;
      CREATE JUNCTION attach_row FROM unique_events
        ATTACHED
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE rows DEFAULT { tenant = 'forgotten', order_name = 'forgotten' }
        TO delivered
          INHERIT ALL
          SET row_order = relay_state.rows.order_name
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER event_writer FROM delivered INSTANCES PER PARTITION
        TO broker TOPIC 'second_growth_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING delivered_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "event_writer" reports running on its scheduled owner
    And the current leader node is saved as placeholder "topology_reader"
    # Epoch 1 (8 partitions): alpha lives in partition 3, beta lives in partition 2.
    When Kafka message is published to topic "second_growth_input_{{test_id}}" partition 3
      """
      {"tenant":"alpha","seq":1,"order_name":"a-1"}
      """
    And Kafka message is published to topic "second_growth_input_{{test_id}}" partition 2
      """
      {"tenant":"beta","seq":1,"order_name":"b-1"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":1
      "tenant":"beta" | "seq":1
      """
    # First growth: 8 -> 12 partitions (epoch 2).
    When Kafka topic "second_growth_input_{{test_id}}" partition count is changed to 12
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 12
      external partitions: 12
      partition epoch: 2
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    # Case A (alpha): newer partition 9 claims from partition 3 first, then older partition 3 begins fresh.
    When Kafka message is published to topic "second_growth_input_{{test_id}}" partition 9
      """
      {"tenant":"alpha","seq":2,"order_name":"a-2"}
      """
    # Case B (beta): former partition 2 retains in place first, then newer partition 10 begins fresh.
    And Kafka message is published to topic "second_growth_input_{{test_id}}" partition 2
      """
      {"tenant":"beta","seq":2,"order_name":"b-2"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":2
      "tenant":"beta" | "seq":2
      """
    When Kafka message is published to topic "second_growth_input_{{test_id}}" partition 3
      """
      {"tenant":"alpha","seq":3,"order_name":"a-3"}
      """
    And Kafka message is published to topic "second_growth_input_{{test_id}}" partition 10
      """
      {"tenant":"beta","seq":3,"order_name":"b-3"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":3
      "tenant":"beta" | "seq":3
      """
    And within "120s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports no partition transition
    # Second growth: 12 -> 16 partitions (epoch 3).
    When Kafka topic "second_growth_input_{{test_id}}" partition count is changed to 16
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 3
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    # alpha arrives in partition 13: must continue from partition 9 (Claimed > Begun), dropping a-1
    # and reading row_order "a-2".
    When Kafka message is published to topic "second_growth_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":4,"order_name":"a-1"}
      """
    And Kafka message is published to topic "second_growth_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":5,"order_name":"a-5"}
      """
    # beta arrives in partition 14: must continue from partition 10 (Begun > Retained), dropping b-3
    # and reading row_order "b-3".
    And Kafka message is published to topic "second_growth_input_{{test_id}}" partition 14
      """
      {"tenant":"beta","seq":4,"order_name":"b-3"}
      """
    And Kafka message is published to topic "second_growth_input_{{test_id}}" partition 14
      """
      {"tenant":"beta","seq":5,"order_name":"b-5"}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                                                         | key base64 | partition |
      | {"tenant":"alpha","seq":5,"order_name":"a-5","row_order":"a-2"} | none       | 13        |
      | {"tenant":"beta","seq":5,"order_name":"b-5","row_order":"b-3"}  | none       | 14        |
    And the observed broker does not receive a payload within "500ms"
    # Write one order per key to the materialized relay on partitions 13 and 14 so the relay also
    # claims from partitions 9 and 10, forgets the outdated copies on partitions 3 and 2, and lets
    # the epoch-3 transition retire without waiting for the 3-minute TTL.
    When Kafka message is published to topic "second_growth_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":6,"order_name":"a-6"}
      """
    And Kafka message is published to topic "second_growth_input_{{test_id}}" partition 14
      """
      {"tenant":"beta","seq":6,"order_name":"b-6"}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"alpha" | "seq":6
      "tenant":"beta" | "seq":6
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports no partition transition

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  # Order 1 opens a 20-second window in partition 7. After the Kafka topic grows to 16 partitions,
  # order 2 moves "alpha" to partition 13 in the parametrizer while waiting in the junction, and no
  # further order arrives. The owed total must arrive once on partition 13 promptly (well before the
  # 60-second expiration scan), and the partition-count change must still end.
  Scenario Outline: A window that closes after its customer moved to a new partition still delivers its total on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And branch expiration scan interval is configured as "60s"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "moved_timer_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "moved_timer_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "moved_timer_output_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64, note STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer, note string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY collected SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY totals SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_totals SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'moved_timer_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION collector FROM events PARAMETRIZED BY by_tenant
        TO collected INHERIT ALL FLUSH EACH 10m MAX BATCH SIZE 128B;
      CREATE WINDOW PROCESSOR summing FROM collected
        WIDTH 20s DURATION STEP 20s DURATION MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        TO totals SET tenant = FIRST(input.tenant), seq = LAST(input.seq) + 1000, note = 'total';
      CREATE SCHEMA distinct_key (seq I64);
      CREATE DEDUPLICATOR distinct_totals FROM totals
        DEDUPLICATE ON SCHEMA distinct_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_totals INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER total_writer FROM unique_totals INSTANCES PER PARTITION
        TO broker TOPIC 'moved_timer_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "total_writer" reports running on its scheduled owner
    And the current leader node is saved as placeholder "topology_reader"
    When Kafka message is published to topic "moved_timer_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1,"note":"this note is longer than the batch the junction collects, so the junction passes the order on at once and never holds it back"}
      """
    And Kafka topic "moved_timer_input_{{test_id}}" partition count is changed to 16
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      external partitions: 16
      partition epoch: 2
      previous partitions: 12
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "total_writer" reports running on its scheduled owner
    # Partition 13 takes "alpha" over while order 2 waits in the junction. No further order arrives.
    # Prompt handover moves the open window to partition 13 right away, so the partition-count
    # change can end even before the 20-second window closes, and the owed total arrives once on
    # partition 13 (with seq 1001, proving order 2 stayed held in the junction).
    When Kafka message is published to topic "moved_timer_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","seq":2,"note":"short"}
      """
    Then within "45s" the observed broker receives exactly these partitioned messages
      | payload                                      | key base64 | partition |
      | {"tenant":"alpha","seq":1001,"note":"total"} | none       | 13        |
    And the observed broker does not receive a payload within "5s"
    And within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports no partition transition

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  # Order 1 opens a 20-second WASM guest period in partition 7. After the Kafka topic grows to 16
  # partitions, order 2 moves "alpha" to partition 13 in the parametrizer while waiting in the
  # junction, and no further order arrives. Host-scheduled WASM timeouts move with the branch's
  # state, so the owed period total must arrive once on partition 13 promptly (well before the
  # 60-second expiration scan), and the partition-count change must still end.
  Scenario Outline: A WASM guest timeout that falls due after its customer moved to a new partition still delivers its total on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And branch expiration scan interval is configured as "60s"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "moved_wasm_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "moved_wasm_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "moved_wasm_output_{{test_id}}" is observed
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_summary;
      UPLOAD RESOURCE wasm_summary VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA purchase ( tenant STRING, amount I64, period_secs I64, note STRING );
      CREATE WIRE JSON SCHEMA purchase_wire MODE STRICT ( tenant string, amount integer, period_secs integer, note string );
      CREATE WIRE JSON CODEC purchase_codec FROM WIRE SCHEMA purchase_wire TO SCHEMA purchase;
      CREATE SCHEMA summary ( period_total I64 );
      CREATE WIRE JSON SCHEMA summary_wire MODE STRICT ( period_total integer );
      CREATE WIRE JSON CODEC summary_codec FROM WIRE SCHEMA summary_wire TO SCHEMA summary;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY purchases SCHEMA purchase PARAMETRIZED BY by_tenant;
      CREATE RELAY collected SCHEMA purchase PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'moved_wasm_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING purchase_codec
        TO purchases INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION collector FROM purchases PARAMETRIZED BY by_tenant
        TO collected INHERIT ALL FLUSH EACH 10m MAX BATCH SIZE 128B;
      CREATE WASM PROCESSOR summarizing FROM collected
        USING RESOURCE wasm_summary VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO summaries SET period_total = period_total;
      CREATE SCHEMA distinct_total ( period_total I64 );
      CREATE DEDUPLICATOR distinct_summaries FROM summaries
        DEDUPLICATE ON SCHEMA distinct_total INHERIT period_total MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_summaries INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER summary_writer FROM unique_summaries INSTANCES PER PARTITION
        TO broker TOPIC 'moved_wasm_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING summary_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "summary_writer" reports running on its scheduled owner
    And the current leader node is saved as placeholder "topology_reader"
    When Kafka message is published to topic "moved_wasm_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","amount":42,"period_secs":20,"note":"this note is longer than the batch the junction collects, so the junction passes the purchase on at once and never holds it back"}
      """
    And Kafka topic "moved_wasm_input_{{test_id}}" partition count is changed to 16
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      external partitions: 16
      partition epoch: 2
      previous partitions: 12
      """
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "summary_writer" reports running on its scheduled owner
    # Partition 13 takes "alpha" over while purchase 2 waits in the junction. No further purchase
    # arrives. Prompt handover moves the branch and its persisted host-scheduled timeout to
    # partition 13 right away, so the partition-count change can end even before the 20-second
    # period elapses, and the owed period total (42, not 42+99) arrives once on partition 13.
    When Kafka message is published to topic "moved_wasm_input_{{test_id}}" partition 13
      """
      {"tenant":"alpha","amount":99,"period_secs":20,"note":"short"}
      """
    Then within "45s" the observed broker receives exactly these partitioned messages
      | payload             | key base64 | partition |
      | {"period_total":42} | none       | 13        |
    And the observed broker does not receive a payload within "5s"
    And within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" reports no partition transition

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  # After a Kafka topic grows from 2 partitions to 4, an older record of acme waits at partition 0
  # while beta moves from partition 1 to partition 3. node-2 leads and owns every parametrizer
  # partition (replicated to node-1), while node-3 owns every window_processor partition
  # (replicated to node-1). Cutting node-1 and node-3 leaves the claimant's replica unreachable while
  # the parametrizer still replicates and expires idle branches. Because the claimant's holder_waits
  # flag is set, beta's holder drops beta locally and waits for a follow-up Replicated forget once
  # the claimant's replica has beta. Beta stays quiet and expires past TTL before node-1 and node-3
  # reconnect; once they do, the transition must still retire rather than leaving partition 1
  # counting beta forever.
  Scenario: A grown topic's partition change still ends when a moved branch expires before its replica saves it
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "ended_moved_key_{{test_id}}" exists with 2 partitions
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 20s PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY totals SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'ended_moved_key_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'ended_moved_{{test_id}}' START AT EARLIEST INSTANCES 1
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR open_total FROM readings
        WIDTH 4 MESSAGES STEP 4 MESSAGES PARAMETRIZED BY by_tenant
        TO totals SET tenant = FIRST(input.tenant), value = SUM(input.value);
      CREATE PLACEMENT intake_node FOR inherited_reader REQUIRE NODES WHERE node.name = 'node-2';
      START;
      """
    Then within "60s" node "node-2" eventually reports status containing "kind=window_processor name=open_total unit=partition:1 owner=node-2"
    And within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "ended_moved_key_{{test_id}}" partition 0
      """
      {"tenant":"acme","value":10}
      """
    And Kafka message is published to topic "ended_moved_key_{{test_id}}" partition 1
      """
      {"tenant":"beta","value":10}
      """
    Then within "30s" a client of every node sees window "open_total" hold 2 rows
    When Kafka topic "ended_moved_key_{{test_id}}" partition count is changed to 4
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      partitions: 4
      external partitions: 4
      partition epoch: 2
      """
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-2;
      UNCORDON NODE node-1;
      UNCORDON NODE node-3;
      RELOCATE WINDOW PROCESSOR open_total ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then within "60s" node "node-2" eventually reports status containing "kind=window_processor name=open_total unit=partition:3 owner=node-3 replicas=node-1"
    And within "60s" node "node-2" eventually reports status containing "kind=window_processor name=open_total unit=partition:1 owner=node-3 replicas=node-1"
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE node-2;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    When application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-3" to node "node-1" fail
    And gossip exchanges involving node "node-1" are blocked with a "0s" send delay
    Then within "60s" node "node-1" omits node "node-3" from its live interconnect targets
    And within "60s" node "node-3" omits node "node-1" from its live interconnect targets
    # Hold acme's claim on partition 3 so an older record of acme waiting on partition 0 sets
    # holder_waits on partition 3 before beta settles from partition 1.
    When the next partition install of window processor "open_total" is held
    And Kafka message is published to topic "ended_moved_key_{{test_id}}" partition 3
      """
      {"tenant":"acme","value":20}
      """
    Then within "60s" the partition install of window processor "open_total" reaches its hold
    When Kafka message is published to topic "ended_moved_key_{{test_id}}" partition 0
      """
      {"tenant":"acme","value":30}
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" reports these moves, whatever their owners
      """
      window_processor open_total partition 0: held=1 claiming=0 waiting=1 claimed=0
      """
    When Kafka message is published to topic "ended_moved_key_{{test_id}}" partition 3
      """
      {"tenant":"beta","value":20}
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" reports these moves, whatever their owners
      """
      window_processor open_total partition 1: held=1 claiming=0 waiting=0 claimed=0
      window_processor open_total partition 3: held=0 claiming=1 waiting=1 claimed=1
      """
    When the held partition install of window processor "open_total" is released
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" reports these moves, whatever their owners
      """
      window_processor open_total partition 3: held=0 claiming=0 waiting=0 claimed=2
      """
    # Let both moved branches expire past TTL while the claimant's replica (node-1) is unreachable.
    Given client "operator" is connected to node "node-2" with cluster seeds
    Then within "45s" client "operator" sees window "open_total" hold 0 rows
    When gossip exchanges involving node "node-1" are restored
    And application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-3" to node "node-1" are restored
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" reports no partition transition
