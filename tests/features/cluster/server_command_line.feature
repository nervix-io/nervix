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
      | --memory-limit                  | 0B    | memory-limit must be greater than zero                                                       |
      | --otel-trace-export-batch-spans | 4096  | otel-trace-export-batch-spans (4096) must not exceed otel-trace-queue-capacity (2048)        |
      | --web-console-retry-max-backoff | 100ms | web-console-retry-max-backoff (100ms) must be at least web-console-retry-backoff (250ms)     |

  Scenario: A node refuses an empty trace collector endpoint and names the option
    When a nervix-server process is started with command-line option "--otel-otlp-endpoint" set to ""
    Then the server process exits with status 1
    And the server process log contains "otel-otlp-endpoint"
    And the server process log does not contain "panicked"

  Scenario Outline: A node refuses a gossip or MQTT read-ahead capability <option> outside its bounds and names it
    When a nervix-server process is started with command-line option "<option>" set to "<value>"
    Then the server process exits with status 1
    And the server process log contains "<refusal>"
    And the server process log does not contain "panicked"

    Examples:
      | option                          | value               | refusal                                                                                                   |
      | --gossip-receive-queue-capacity | 2305843009213693952 | gossip-receive-queue-capacity (2305843009213693952) exceeds the 2305843009213693951 items a channel holds |
      | --gossip-tombstone-grace-period | 0s                  | gossip-tombstone-grace-period (0ns) must be positive and at most 4294967295s                              |
      | --mqtt-read-ahead-headroom      | 2305843009213693952 | mqtt-read-ahead-headroom (2305843009213693952) exceeds the 2305843009213628416 publishes                  |

  Scenario Outline: A node refuses a capacity of no items for <option> as a value it cannot read
    When a nervix-server process is started with command-line option "<option>" set to "0"
    Then the server process exits with status 2
    And the server process log contains "invalid value '0' for '<option>"
    And the server process log contains "number would be zero for non-zero type"
    And the server process log does not contain "panicked"

    Examples:
      | option                          |
      | --gossip-receive-queue-capacity |
      | --mqtt-read-ahead-headroom      |

  Scenario Outline: A native node refuses an execution capacity that cannot back its runtime
    When a nervix-server process is started with command-line option "<option>" set to "<value>"
    Then the server process exits with status 1
    And the server process log contains "<refusal>"
    And the server process log does not contain "panicked"

    Examples:
      | option                         | value | refusal                          |
      | --runtime-thread-stack-size    | 0B    | must be positive and addressable |
      | --execution-relay-memory-bytes | 0B    | execution-relay-memory-bytes     |

  Scenario: A native node refuses an unaddressable connector permit count before startup
    When a nervix-server process is started with command-line option "--execution-connector-blocking-permits" set to "18446744073709551615"
    Then the server process exits with status 1
    And the server process log contains "exceeds the primitive"
    And the server process log does not contain "panicked"
