Feature: Server command-line values

  Scenario: A native session listener starts with its named header limit
    Given a nervix-server process is started with these command-line options
      | option                                             | value |
      | --client-session-grpc-server-max-header-list-bytes | 16KiB |
    When these Plexus commands are executed on the server process
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      node-1
      """

  Scenario: A native session listener validates its named environment value
    When a nervix-server process is started with environment variable "NERVIX_CLIENT_SESSION_GRPC_SERVER_MAX_HEADER_LIST_BYTES" set to "0B"
    Then the server process exits with status 1
    And the server process log contains "client-session-grpc-server-max-header-list-bytes"

  Scenario: A native session command-line value wins over its environment value
    Given a nervix-server process is started with these launch inputs
      | source      | name                                                    | value |
      | environment | NERVIX_CLIENT_SESSION_GRPC_SERVER_MAX_HEADER_LIST_BYTES | 0B    |
      | option      | --client-session-grpc-server-max-header-list-bytes      | 16KiB |
    When these Plexus commands are executed on the server process
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      node-1
      """

  Scenario: The endpoint and public listeners start with their named bounds
    Given a nervix-server process is started with these command-line options
      | option                                 | value  |
      | --endpoint-http-max-request-body-bytes | 320KiB |
      | --public-listener-http1-max-headers    | 64     |
    When these Plexus commands are executed on the server process
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      http_body_bytes: 327680
      """
    And the last command output contains
      """
      max_headers: 64
      """

  Scenario: An endpoint listener reads its named environment value
    Given a nervix-server process is started with these launch inputs
      | source      | name                                        | value  |
      | environment | NERVIX_ENDPOINT_HTTP_MAX_REQUEST_BODY_BYTES | 320KiB |
    When these Plexus commands are executed on the server process
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      http_body_bytes: 327680
      """

  Scenario: A public listener command-line value wins over its environment value
    Given a nervix-server process is started with these launch inputs
      | source      | name                                     | value |
      | environment | NERVIX_PUBLIC_LISTENER_HTTP1_MAX_HEADERS | 0     |
      | option      | --public-listener-http1-max-headers      | 64    |
    When these Plexus commands are executed on the server process
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      max_headers: 64
      """

  Scenario: A node reads the options named for the service they configure and reports each value under that name
    Given a nervix-server process is started with these command-line options
      | option                                       | value                    |
      | --node-cpu-count                             | 2                        |
      | --node-memory-limit                          | 6GiB                     |
      | --node-property-detection-timeout            | 45s                      |
      | --node-database-cache-bytes                  | 48MiB                    |
      | --node-database-journal-bytes                | 96MiB                    |
      | --node-database-workers                      | 3                        |
      | --node-database-max-open-files               | 600                      |
      | --state-inspection-max-rows                  | 900                      |
      | --state-inspection-max-sections              | 7                        |
      | --state-inspection-read-timeout              | 40s                      |
      | --state-replica-catch-up-concurrency         | 3                        |
      | --state-replica-catch-up-pages-per-pass      | 5                        |
      | --state-replica-retained-catalog-removals    | 900                      |
      | --connector-reconnect-initial-delay          | 300ms                    |
      | --connector-reconnect-max-delay              | 20s                      |
      | --connector-partition-topology-poll-interval | 7s                       |
      | --execution-async-worker-threads             | 2                        |
      | --execution-thread-stack-bytes               | 4MiB                     |
      | --shutdown-task-grace-period                 | 4s                       |
      | --node-trace-export-service-name             | nervix-scoped-names      |
      | --node-trace-export-sample-ratio             | 0.5                      |
      | --node-trace-export-timeout                  | 9s                       |
      | --node-trace-export-interval                 | 3s                       |
      | --node-trace-export-queue-capacity           | 4096                     |
      | --node-trace-export-batch-spans              | 256                      |
      | --runtime-state-replica-count                | 2                        |
      | --runtime-state-snapshot-interval            | 750ms                    |
      | --emitter-batch-max-messages                 | 1000                     |
      | --outward-tls-cipher-suites                  | TLS13_AES_256_GCM_SHA384 |
      | --outward-tls-key-exchange-groups            | X25519MLKEM768           |
      | --command-outcome-retention-capacity         | 1000                     |
      | --user-password-pbkdf2-iterations            | 200000                   |
      | --connector-http-request-max-header-bytes    | 16KiB                    |
      | --connector-http-request-max-header-fields   | 64                       |
      | --ownership-forced-recovery-budget           | 9s                       |
    When these Plexus commands are executed on the server process
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      node-cpu-count=2 memory-bytes=6442450944
      """
    And the last command output contains
      """
      node database: cache-bytes=50331648 journal-bytes=100663296 workers=3 max-open-files=600
      """
    And the last command output contains
      """
      connector-partition-topology-poll-interval=7s
      """
    And the last command output contains
      """
      connector-reconnect-initial-delay=300ms connector-reconnect-max-delay=20s
      """
    And the last command output contains
      """
      state-replica-catch-up-concurrency=3 state-replica-catch-up-pages-per-pass=5 state-replica-retained-catalog-removals=900
      """
    And the last command output contains
      """
      shutdown-task-grace-period=4s
      """
    And the last command output contains
      """
      node-trace-export-sample-ratio=0.5 node-trace-export-timeout=9s node-trace-export-interval=3s node-trace-export-queue-capacity=4096 node-trace-export-batch-spans=256
      """
    And the last command output contains
      """
      runtime-state-replica-count committed=2
      """
    And the last command output contains
      """
      runtime-state-snapshot-interval committed=750ms
      """
    And the last command output contains
      """
      emitter-batch-max-messages committed=1000
      """
    And the last command output contains
      """
      outward-tls-cipher-suites committed=('TLS13_AES_256_GCM_SHA384')
      """
    And the last command output contains
      """
      outward-tls-key-exchange-groups committed=('X25519MLKEM768')
      """
    And the last command output contains
      """
      command-outcome-retention-capacity committed=1000
      """
    And the last command output contains
      """
      user-password-pbkdf2-iterations committed=200000
      """
    And the last command output contains
      """
      connector-http-request-max-header-bytes committed=16384B
      """
    And the last command output contains
      """
      connector-http-request-max-header-fields committed=64
      """
    And the last command output contains
      """
      ownership-forced-recovery-budget committed=9s
      """

  Scenario: A node reads the options named for the service they configure from their environment variables
    Given a nervix-server process is started with these launch inputs
      | source      | name                                              | value  |
      | environment | NERVIX_NODE_CPU_COUNT                             | 2      |
      | environment | NERVIX_NODE_DATABASE_CACHE_BYTES                  | 48MiB  |
      | environment | NERVIX_NODE_DATABASE_JOURNAL_BYTES                | 96MiB  |
      | environment | NERVIX_NODE_DATABASE_WORKERS                      | 3      |
      | environment | NERVIX_NODE_DATABASE_MAX_OPEN_FILES               | 600    |
      | environment | NERVIX_STATE_REPLICA_CATCH_UP_PAGES_PER_PASS      | 5      |
      | environment | NERVIX_CONNECTOR_RECONNECT_INITIAL_DELAY          | 300ms  |
      | environment | NERVIX_CONNECTOR_PARTITION_TOPOLOGY_POLL_INTERVAL | 7s     |
      | environment | NERVIX_SHUTDOWN_TASK_GRACE_PERIOD                 | 4s     |
      | environment | NERVIX_RUNTIME_STATE_SNAPSHOT_INTERVAL            | 750ms  |
      | environment | NERVIX_OWNERSHIP_FORCED_RECOVERY_BUDGET           | 9s     |
      | environment | NERVIX_USER_PASSWORD_PBKDF2_ITERATIONS            | 200000 |
    When these Plexus commands are executed on the server process
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      node-cpu-count=2
      """
    And the last command output contains
      """
      node database: cache-bytes=50331648 journal-bytes=100663296 workers=3 max-open-files=600
      """
    And the last command output contains
      """
      state-replica-catch-up-pages-per-pass=5
      """
    And the last command output contains
      """
      connector-reconnect-initial-delay=300ms
      """
    And the last command output contains
      """
      connector-partition-topology-poll-interval=7s
      """
    And the last command output contains
      """
      shutdown-task-grace-period=4s
      """
    And the last command output contains
      """
      runtime-state-snapshot-interval committed=750ms
      """
    And the last command output contains
      """
      ownership-forced-recovery-budget committed=9s
      """
    And the last command output contains
      """
      user-password-pbkdf2-iterations committed=200000
      """

  Scenario: A node refuses an unreadable value of an option named for its service from its environment variable and names the option
    When a nervix-server process is started with environment variable "NERVIX_STATE_INSPECTION_MAX_ROWS" set to "0"
    Then the server process exits with status 2
    And the server process log contains "--state-inspection-max-rows"
    And the server process log does not contain "panicked"

  Scenario: A command-line value of an option named for its service wins over its environment value
    Given a nervix-server process is started with these launch inputs
      | source      | name                             | value |
      | environment | NERVIX_STATE_INSPECTION_MAX_ROWS | 0     |
      | option      | --state-inspection-max-rows      | 900   |
    When these Plexus commands are executed on the server process
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      node-1
      """

  Scenario Outline: A node refuses a duration option it cannot read and says why
    When a nervix-server process is started with command-line option "<option>" set to "<value>"
    Then the server process exits with status 2
    And the server process log contains "invalid value '<value>' for '<option>"
    And the server process log contains "invalid duration: <reason>"
    And the server process log does not contain "panicked"

    Examples:
      | option                    | value                              | reason                              |
      | --raft-heartbeat-interval | 18446744073709551615.5s500000000ns | it is longer than a duration can be |
      | --shutdown-timeout        | oops                               | expected number at 0                |

  Scenario: A server reports the AWS-LC module it runs without any node option
    When the nervix-server crypto-module command runs without any node option
    Then the command reports the AWS-LC module this build links and exits with status 0

  Scenario: A node started without a shutdown timeout reports a ten-minute shutdown timeout
    Given a nervix-server process is started
    When these Plexus commands are executed on the server process
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      shutdown-timeout=10m
      """

  Scenario: A starting node reports its runtime capacity and its listeners under their option names
    When a nervix-server process is started
    Then the server process log eventually contains "the web console is listening over HTTP web_console_listen_addr="
    And the server process log contains "the native runtime capacity was resolved execution_async_worker_threads="
    And the server process log contains " execution_connector_blocking_permits="
    And the server process log contains " execution_data_path_permits="
    And the server process log contains " execution_password_permits="
    And the server process log contains " execution_control_permits="
    And the server process log contains " execution_thread_stack_bytes=8MiB"
    And the server process log contains "the client-session gRPC server is listening client_session_grpc_server_listen_addr="
    And the server process log contains "the endpoints are listening over HTTP endpoint_http_listen_addr="
    And the server process log contains "the endpoints are listening over HTTPS endpoint_https_listen_addr="
    And the server process log contains "the observability server is listening observability_listen_addr="

  Scenario: A node refuses a duration setting from its environment that it cannot read
    When a nervix-server process is started with environment variable "NERVIX_TRANSACTION_IDLE_TIMEOUT" set to "18446744073709551615s 1000000000ns"
    Then the server process exits with status 2
    And the server process log contains "invalid value '18446744073709551615s 1000000000ns' for '--transaction-idle-timeout"
    And the server process log contains "invalid duration: it is longer than a duration can be"
    And the server process log does not contain "panicked"

  Scenario Outline: A node refuses <option> when it breaks the setting's relationship with another and names both
    When a nervix-server process is started with command-line option "<option>" set to "<value>"
    Then the server process exits with status 1
    And the server process log contains "<refusal>"
    And the server process log does not contain "panicked"

    Examples:
      | option                          | value | refusal                                                                                      |
      | --raft-heartbeat-interval       | 0s    | raft-heartbeat-interval (0ns) must be at least 1ms, the resolution consensus runs timings at |
      | --gossip-interval               | 0s    | gossip-interval (0ns) must be at least 1ms                                                   |
      | --clock-skew-tolerance          | 0s    | clock-skew-tolerance (0ns) must be at least 1ms                                              |
      | --node-memory-limit             | 0B    | node-memory-limit must be greater than zero                                                  |
      | --node-trace-export-batch-spans | 4096  | node-trace-export-batch-spans (4096) must not exceed node-trace-export-queue-capacity (2048) |
      | --web-console-retry-max-backoff | 100ms | web-console-retry-max-backoff (100ms) must be at least web-console-retry-backoff (250ms)     |

  Scenario: A node refuses an empty trace collector endpoint and names the option
    When a nervix-server process is started with command-line option "--node-trace-export-otlp-endpoint" set to ""
    Then the server process exits with status 1
    And the server process log contains "node-trace-export-otlp-endpoint"
    And the server process log does not contain "panicked"

  Scenario Outline: A node refuses a gossip capability <option> outside its bounds and names it
    When a nervix-server process is started with command-line option "<option>" set to "<value>"
    Then the server process exits with status 1
    And the server process log contains "<refusal>"
    And the server process log does not contain "panicked"

    Examples:
      | option                          | value               | refusal                                                                                                   |
      | --gossip-receive-queue-capacity | 2305843009213693952 | gossip-receive-queue-capacity (2305843009213693952) exceeds the 2305843009213693951 items a channel holds |
      | --gossip-tombstone-grace-period | 0s                  | gossip-tombstone-grace-period (0ns) must be positive and at most 4294967295s                              |

  Scenario Outline: A node refuses a capacity of no items for <option> as a value it cannot read
    When a nervix-server process is started with command-line option "<option>" set to "0"
    Then the server process exits with status 2
    And the server process log contains "invalid value '0' for '<option>"
    And the server process log contains "number would be zero for non-zero type"
    And the server process log does not contain "panicked"

    Examples:
      | option                          |
      | --gossip-receive-queue-capacity |

  Scenario Outline: A native node refuses an execution capacity that cannot back its runtime
    When a nervix-server process is started with command-line option "<option>" set to "<value>"
    Then the server process exits with status 1
    And the server process log contains "<refusal>"
    And the server process log does not contain "panicked"

    Examples:
      | option                         | value | refusal                          |
      | --execution-thread-stack-bytes | 0B    | must be positive and addressable |
      | --execution-data-memory-bytes  | 0B    | execution-data-memory-bytes      |

  Scenario: A native node refuses an unaddressable connector permit count before startup
    When a nervix-server process is started with command-line option "--execution-connector-blocking-permits" set to "18446744073709551615"
    Then the server process exits with status 1
    And the server process log contains "exceeds the primitive"
    And the server process log does not contain "panicked"
