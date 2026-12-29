Feature: Node settings

  A node reads every setting it is given, and the relationships between them, before it opens a
  store or binds a listener. A setting that breaks a relationship with another refuses the node's
  start with a typed message naming both, and leaves the rest of the cluster as it was.

  Scenario Outline: A node restarts with a large fractional snapshot interval after another setting is applied on a cluster of <cluster_size>
    Given runtime replication is configured with replica count 0 and snapshot interval "<snapshot_interval>"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      ALTER CLUSTER SET COMMAND_OUTCOME_RETENTION_CAPACITY = 64;
      """
    When node "node-1" is stopped
    And node "node-1" is started
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports status containing "node=node-1 runtime-state-snapshot-interval running=<reported_interval> revision="

    Examples:
      | cluster_size | snapshot_interval       | reported_interval                             |
      | 1            | 4294967294s 601538000ns | 136years 1month 5days 19h 54m 38s 601ms 538us |
      | 3            | 4294967294s 601538000ns | 136years 1month 5days 19h 54m 38s 601ms 538us |
      | 1            | 4294967294s 601000000ns | 136years 1month 5days 19h 54m 38s 601ms       |
      | 3            | 4294967294s 601000000ns | 136years 1month 5days 19h 54m 38s 601ms       |

  Scenario Outline: A node given a heartbeat below the millisecond consensus runs timings at refuses to start on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And node "node-<cluster_size>" is stopped
    And node-<cluster_size> starts with raft-heartbeat-interval = 500us
    When node "node-<cluster_size>" attempts to start
    Then node "node-<cluster_size>" refused to start because "raft-heartbeat-interval (500µs) must be at least 1ms, the resolution consensus runs timings at"
    Given node-<cluster_size> starts with raft-heartbeat-interval = 200ms
    When node "node-<cluster_size>" is started
    Then node "node-<cluster_size>" eventually observes a stable leader

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A node given an interconnect connection receive window below the 65,535 bytes HTTP/2 opens every connection with refuses to start on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And node "node-<cluster_size>" is stopped
    And node-<cluster_size> starts with interconnect-connection-receive-window = 16KiB
    When node "node-<cluster_size>" attempts to start
    Then node "node-<cluster_size>" refused to start because "interconnect-connection-receive-window (16KiB) must be from 65535 through 2147483647 bytes"
    Given node-<cluster_size> starts with interconnect-connection-receive-window = 65535B
    When node "node-<cluster_size>" is started
    Then node "node-<cluster_size>" eventually observes a stable leader

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A node without enough extra memory to receive a state copy while full refuses to start on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And node "node-<cluster_size>" is stopped
    And node-<cluster_size> starts with interconnect-bulk-receive-window = 1MiB
    And node-<cluster_size> starts with execution-transfer-extra-bytes = 512KiB
    When node "node-<cluster_size>" attempts to start
    Then node "node-<cluster_size>" refused to start because "execution-transfer-extra-bytes (512KiB) cannot back"
    Given node-<cluster_size> starts with execution-transfer-extra-bytes = 16MiB
    When node "node-<cluster_size>" is started
    Then node "node-<cluster_size>" eventually observes a stable leader

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Settings named for the service they configure seed, change and report under that name on a cluster of <cluster_size>
    Given node-1 starts with node-cpu-count = 3
    And node-1 starts with node-database-cache-bytes = 48MiB
    And node-1 starts with node-database-journal-bytes = 96MiB
    And node-1 starts with node-database-workers = 3
    And node-1 starts with node-database-max-open-files = 600
    And node-1 starts with connector-reconnect-max-delay = 20s
    And node-1 starts with shutdown-task-grace-period = 4s
    And node-1 starts with runtime-state-replica-count = 2
    And a <cluster_size> node nervix cluster is started
    Then node "node-<cluster_size>" eventually describes node "node-1" with "node database: cache-bytes=50331648 journal-bytes=100663296 workers=3 max-open-files=600"
    And node "node-1" eventually reports status containing "runtime-state-replica-count committed=2"
    When these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      node-cpu-count=3 memory-bytes=
      """
    And the last command output contains
      """
      connector-reconnect-max-delay=20s
      """
    And the last command output contains
      """
      shutdown-task-grace-period=4s
      """
    When these Plexus statements are executed on the leader node
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 1,
        RUNTIME_STATE_SNAPSHOT_INTERVAL = 750ms,
        EMITTER_BATCH_MAX_MESSAGES = 1000,
        COMMAND_OUTCOME_RETENTION_CAPACITY = 1000,
        USER_PASSWORD_PBKDF2_ITERATIONS = 200000,
        CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES = 16KiB,
        CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS = 64,
        OWNERSHIP_FORCED_RECOVERY_BUDGET = 9s,
        OUTWARD_TLS_CIPHER_SUITES = ('TLS13_AES_256_GCM_SHA384'),
        OUTWARD_TLS_KEY_EXCHANGE_GROUPS = ('X25519MLKEM768');
      """
    Then node "node-<cluster_size>" eventually reports status containing "runtime-state-replica-count committed=1"
    And node "node-<cluster_size>" eventually reports status containing "node=node-<cluster_size> runtime-state-snapshot-interval running=750ms"
    And node "node-<cluster_size>" eventually reports status containing "emitter-batch-max-messages committed=1000"
    And node "node-<cluster_size>" eventually reports status containing "command-outcome-retention-capacity committed=1000"
    And node "node-<cluster_size>" eventually reports status containing "user-password-pbkdf2-iterations committed=200000"
    And node "node-<cluster_size>" eventually reports status containing "connector-http-request-max-header-bytes committed=16384B"
    And node "node-<cluster_size>" eventually reports status containing "connector-http-request-max-header-fields committed=64"
    And node "node-<cluster_size>" eventually reports status containing "ownership-forced-recovery-budget committed=9s"
    And node "node-<cluster_size>" eventually reports status containing "outward-tls-cipher-suites committed=('TLS13_AES_256_GCM_SHA384')"
    And node "node-<cluster_size>" eventually reports status containing "outward-tls-key-exchange-groups committed=('X25519MLKEM768')"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
