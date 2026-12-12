Feature: Capability-derived execution capacity
  A node sizes its CPU semaphores, its blocking threads and its transient memory from its resolved
  CPU and memory capabilities. Explicit capacities pass the same validation as derived
  defaults.

  Scenario Outline: A one-GiB node starts with execution capacity derived from its claim on a cluster of <cluster_size>
    Given node-1 starts with cpu-count = 8
    And node-1 starts with memory-limit = 1GiB
    And a <cluster_size> node nervix cluster is started
    Then node "node-1" eventually observes a stable leader
    And node "node-<cluster_size>" eventually describes node "node-1" with CPU count 8 and memory "1GiB"
    And node "node-1" observability metric "nervix_execution_permits" with labels eventually equals 1
      """
      nervix_execution_permits{semaphore="control"}
      """
    # Data and the four extras are 70% of the node's memory: Data takes 80% of that and each extra
    # 5%, each share rounded down to a byte.
    And node "node-1" observability metric "nervix_data_limit_bytes" with labels eventually equals 601295420
      """
      nervix_data_limit_bytes
      """
    And node "node-1" observability metric "nervix_data_extra_bytes" with labels eventually equals 37580963
      """
      nervix_data_extra_bytes{extra="quiesce"}
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      blocking execution: threads=512 connector_permits=256 data_path_permits=8 password_permits=1 control_permits=1
      """
    And the last command output contains
      """
      data memory: data=601295420 completion_extra=37580963 transfer_extra=37580963 emitting_extra=37580963 quiesce_extra=37580963
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Explicit data-path, password and control permits size their semaphores on a cluster of <cluster_size>
    Given node-1 starts with cpu-count = 8
    And node-1 starts with execution-data-path-permits = 3
    And node-1 starts with execution-password-permits = 2
    And node-1 starts with execution-control-permits = 2
    And a <cluster_size> node nervix cluster is started
    Then node "node-1" eventually observes a stable leader
    And node "node-1" observability metric "nervix_execution_permits" with labels eventually equals 3
      """
      nervix_execution_permits{semaphore="data_path"}
      """
    And node "node-1" observability metric "nervix_execution_permits" with labels eventually equals 2
      """
      nervix_execution_permits{semaphore="password"}
      """
    And node "node-1" observability metric "nervix_execution_permits" with labels eventually equals 2
      """
      nervix_execution_permits{semaphore="control"}
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      blocking execution: threads=512 connector_permits=256 data_path_permits=3 password_permits=2 control_permits=2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An explicit connector limit grows blocking capacity on a cluster of <cluster_size>
    Given node-1 starts with cpu-count = 8
    And node-1 starts with execution-connector-blocking-permits = 400
    And a <cluster_size> node nervix cluster is started
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      blocking execution: threads=800 connector_permits=400
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A node given a management memory budget below one consensus vote refuses to start on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And node "node-<cluster_size>" is stopped
    And node-<cluster_size> starts with execution-management-memory-bytes = 128KiB
    When node "node-<cluster_size>" attempts to start
    Then node "node-<cluster_size>" refused to start because "the management memory budget of 131072 bytes cannot hold its largest consensus vote or metadata write of 278528 bytes"
    Given node-<cluster_size> starts with execution-management-memory-bytes = 272KiB
    When node "node-<cluster_size>" is started
    Then node "node-<cluster_size>" eventually observes a stable leader
    And node "node-<cluster_size>" observability metric "nervix_execution_memory_capacity_bytes" with labels eventually equals 278528
      """
      nervix_execution_memory_capacity_bytes{class="management"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @connector_blocking_isolation
  Scenario Outline: Another Kafka connector delivers while two calls to a stalled broker are blocked on <cluster_size> nodes
    Given Kafka is running
    And a mock Kafka broker serves topic "slow_one_{{test_id}}"
    And the mock Kafka broker also serves topic "slow_two_{{test_id}}"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "live_{{test_id}}" exists with 1 partitions
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC resume_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT slow_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}',
        'socket.timeout.ms' = '90000'
      };
      CREATE KAFKA CLIENT live_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}',
        'socket.timeout.ms' = '10000'
      };
      CREATE KAFKA TOPIC INGESTOR slow_one
        FROM slow_kafka TOPIC 'slow_one_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC INGESTOR slow_two
        FROM slow_kafka TOPIC 'slow_two_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE PLACEMENT one_node DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      CREATE SUBSCRIPTION observed TO events;
      START;
      """
    When mock Kafka message is published to topic "slow_one_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "seq":1
      """
    When mock Kafka message is published to topic "slow_two_{{test_id}}"
      """
      {"seq":2}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "seq":2
      """
    Given the mock Kafka broker holds every answer
    When these Plexus statements are executed on the leader node
      """
      ALTER KAFKA TOPIC INGESTOR slow_one SET DECODE USING resume_codec;
      ALTER KAFKA TOPIC INGESTOR slow_two SET DECODE USING resume_codec;
      """
    Then within "20s" node "node-1" sees at least 2 connector calls running
    And node "node-1" eventually observes a stable leader
    When these Plexus statements are executed on the leader node
      """
      CREATE KAFKA TOPIC INGESTOR live_input
        FROM live_kafka TOPIC 'live_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      """
    And Kafka message is published to topic "live_{{test_id}}"
      """
      {"seq":42}
      """
    Then within "15s" the relay subscription receives a payload
      """
      "seq":42
      """
    And within "1s" node "node-1" sees at least 2 connector calls running
    When the mock Kafka broker releases its answers

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
