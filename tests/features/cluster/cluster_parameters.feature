@cluster_parameters
Feature: Committed cluster parameters

  Nervix commits one parameter record for the cluster. A parameter change is validated against
  the current record and graph, then applied on every node without a process restart.

  @multi_span_cluster_duration
  Scenario Outline: A multi-span duration commits and applies on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    When these Plexus statements are executed on the leader node
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 13m 49s;
      """
    Then node "node-1" eventually reports status containing "node-unavailability-timeout committed=13m 49s"
    And node "node-<cluster_size>" eventually reports status containing "node=node-<cluster_size> node-unavailability-timeout running=13m 49s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @cluster_parameter_preview_fence
  Scenario Outline: A parameter change invalidates an inspected transaction preview on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA committed_parameter_schema (id U32);
      """
    And client "owner" is connected to the leader node
    And client "administrator" is connected to the leader node
    When client "owner" executes these Plexus commands
      """
      BEGIN;
      CREATE SCHEMA parameter_preview (id U32);
      """
    Then client "owner" transaction id is saved as placeholder "transaction_id"
    When client "owner" executes these Plexus commands
      """
      DESCRIBE TRANSACTION OPERATION 1 FORMAT JSON;
      """
    Then the last inspection reports
      """
      transaction: {{transaction_id}}
      domain: {{domain}}
      state: OPEN
      accepted operations: 1
      applied operations: 0
      selected operation: 1
      report operations: 1
      """
    When client "administrator" executes these Plexus commands
      """
      ALTER CLUSTER SET UDF_CODE_BYTES = 1KiB;
      """
    And client "owner" attempts to commit its transaction
    Then client "owner" commit was refused because its expected preview is stale
    And client "owner" transaction state is "OPEN"
    And transaction "{{transaction_id}}" eventually has state "OPEN"
    When client "administrator" fails to execute these Plexus commands
      """
      SHOW CREATE SCHEMA parameter_preview;
      """
    Then the last command error contains
      """
      schema 'parameter_preview' does not exist in domain '{{domain}}'
      """
    When client "owner" executes these Plexus commands
      """
      DESCRIBE TRANSACTION OPERATION 1 FORMAT JSON;
      """
    Then the last inspection reports
      """
      transaction: {{transaction_id}}
      domain: {{domain}}
      state: OPEN
      accepted operations: 1
      applied operations: 0
      selected operation: 1
      report operations: 1
      """
    When client "owner" executes these Plexus commands
      """
      COMMIT;
      """
    Then client "owner" transaction state is "COMMITTED"
    And transaction "{{transaction_id}}" eventually has state "COMMITTED"
    When client "administrator" executes these Plexus commands
      """
      SHOW CREATE SCHEMA parameter_preview;
      """
    Then the last command output contains
      """
      CREATE SCHEMA parameter_preview (
        id U32
      );
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A committed parameter change applies on every node without restarting on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    When these Plexus statements are executed on the leader node
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 15s;
      """
    Then node "node-1" eventually reports status containing "node-unavailability-timeout committed=15s"
    And node "node-<cluster_size>" eventually reports status containing "node=node-<cluster_size> node-unavailability-timeout running=15s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: First bootstrap seeds the parameter record for every node on a cluster of <cluster_size>
    Given node-1 starts with node-unavailability-timeout = 17s
    And a <cluster_size> node nervix cluster is started
    Then node "node-1" eventually reports status containing "node-unavailability-timeout committed=17s"
    And node "node-<cluster_size>" eventually reports status containing "node=node-<cluster_size> node-unavailability-timeout running=17s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An existing cluster refuses parameter seed options at a later node start on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And node "node-<cluster_size>" is stopped
    And node-<cluster_size> starts with node-unavailability-timeout = 17s
    When node "node-<cluster_size>" attempts to start
    Then node "node-<cluster_size>" refused to start because "node-unavailability-timeout is a first-bootstrap seed; use ALTER CLUSTER SET"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @websocket_cluster_limits
  Scenario Outline: WebSocket receive limits are shared and a live change must fit every node on a cluster of <cluster_size>
    Given node-1 starts with endpoint-websocket-max-frame-bytes = 1MiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 2MiB
    And node-1 starts with execution-data-memory-bytes = 5MiB
    And node-1 starts with execution-relay-encoded-bytes = 1MiB
    And node-1 starts with execution-relay-decoded-bytes = 1MiB
    And node-1 starts with execution-relay-scratch-bytes = 512KiB
    And node-1 starts with endpoint-http-max-request-body-bytes = 1MiB
    And a <cluster_size> node nervix cluster is started
    Then node "node-<cluster_size>" eventually reports status containing "node=node-<cluster_size> endpoint-websocket-max-frame-bytes running=1048576B"
    And node "node-<cluster_size>" eventually reports status containing "node=node-<cluster_size> endpoint-websocket-max-message-bytes running=2097152B"
    When these Plexus statements fail with "endpoint WebSocket limits require 7MiB of Data on node 'node-1', which has 5MiB"
      """
      ALTER CLUSTER SET ENDPOINT_WEBSOCKET_MAX_MESSAGE_BYTES = 3MiB;
      """
    Then node "node-<cluster_size>" eventually reports status containing "endpoint-websocket-max-message-bytes committed=2097152B"
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET ENDPOINT_WEBSOCKET_MAX_FRAME_BYTES = 512KiB, ENDPOINT_WEBSOCKET_MAX_MESSAGE_BYTES = 1MiB;
      """
    Then node "node-<cluster_size>" eventually reports status containing "node=node-<cluster_size> endpoint-websocket-max-message-bytes running=1048576B"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @websocket_cluster_limits
  Scenario: A returning node cannot override the cluster's WebSocket frame limit
    Given a 3 node nervix cluster is started
    And node "node-3" is stopped
    And node-3 starts with endpoint-websocket-max-frame-bytes = 8MiB
    When node "node-3" attempts to start
    Then node "node-3" refused to start because "endpoint-websocket-max-frame-bytes is a first-bootstrap seed; use ALTER CLUSTER SET"
    And node "node-1" eventually reports status containing "endpoint-websocket-max-frame-bytes committed=16777216B"

  @websocket_cluster_limits
  Scenario Outline: A returning server cannot start with too little Data for the cluster's WebSocket limits on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And node "node-<cluster_size>" is stopped
    And node-<cluster_size> starts with execution-data-memory-bytes = 5MiB
    And node-<cluster_size> starts with execution-relay-encoded-bytes = 1MiB
    And node-<cluster_size> starts with execution-relay-decoded-bytes = 1MiB
    And node-<cluster_size> starts with execution-relay-scratch-bytes = 512KiB
    And node-<cluster_size> starts with endpoint-http-max-request-body-bytes = 1MiB
    When node "node-<cluster_size>" attempts to start
    Then node "node-<cluster_size>" refused to start because "endpoint WebSocket limits require 144MiB of Data on node 'node-<cluster_size>', which has 5MiB"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A committed parameter survives a node restart on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 15s;
      """
    When node "node-<cluster_size>" is stopped
    And node "node-<cluster_size>" is started
    Then node "node-<cluster_size>" eventually reports status containing "node=node-<cluster_size> node-unavailability-timeout running=15s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A node down during a parameter change adopts the committed record when it returns
    Given a 3 node nervix cluster is started
    When these Plexus commands are executed on node "node-1"
      """
      DESCRIBE CLUSTER;
      """
    And node "node-3" is stopped
    # A refused finalization leaves the committed change recoverable under its original
    # reference. The returning node must install that same revision before recovery completes.
    # The leader also resumes an applying execution on its own. A lapsed lease or a leadership
    # move on a loaded machine can end the request's attempt before it records the outcome, and
    # that resumption then meets the refusal first. Held on every node, it leaves the refusal to
    # this scenario's requests, whichever node leads when they record the outcome.
    Given command reconciliation of execution reference "parameter-change" pauses on node "node-1"
    And command reconciliation of execution reference "parameter-change" pauses on node "node-2"
    And command reconciliation of execution reference "parameter-change" pauses on node "node-3"
    And the leader refuses the finalization of execution reference "parameter-change" as a leader whose lease lapsed
    When the active session begins this Plexus command request with execution reference "parameter-change" in the background
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 15s, RUNTIME_STATE_SNAPSHOT_INTERVAL = 250ms;
      """
    Then the background command request reports an unknown outcome because the leader could not confirm its lease
    And the leader refused the finalization of execution reference "parameter-change" as a leader whose lease lapsed
    And node "node-1" eventually reports status containing "node-unavailability-timeout committed=15s revision=2"
    When node "node-3" is started with live parameter discovery paused
    Then node "node-3" eventually reports status containing "node.initialization=initializing"
    And node "node-3" eventually reports status containing "node=node-3 cluster parameters running=not installed"
    And node "node-3" observability path "/livez" eventually responds with 200 and "live"
    And node "node-3" observability path "/readyz" eventually responds with 503 and "waiting for live cluster parameters"
    When this Plexus command request with execution reference "parameter-change" is sent once to node "node-3"
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 15s, RUNTIME_STATE_SNAPSHOT_INTERVAL = 250ms;
      """
    Then the last command request reports that its outcome is not yet authoritative
    When these Plexus commands fail through the client on node "node-3" with "waiting for a live cluster parameter publication"
      """
      SHOW TRANSACTIONS;
      """
    And live parameter discovery on node "node-3" is released
    Then node "node-3" eventually reports status containing "node=node-3 node-unavailability-timeout running=15s revision=2"
    And node "node-3" eventually reports status containing "node=node-3 runtime-state-snapshot-interval running=250ms revision=2"
    And node "node-3" eventually reports status containing "node.initialization=ready"
    And node "node-3" observability path "/readyz" eventually responds with 200 and "ready"

    When this Plexus command request with execution reference "parameter-change" is executed on the leader node
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 15s, RUNTIME_STATE_SNAPSHOT_INTERVAL = 250ms;
      """
    Then the last command request succeeded
    And node "node-1" eventually reports status containing "node-unavailability-timeout committed=15s revision=2"

  Scenario: A parameter change whose leader moves after admitting it still reports its refused finalization as unknown
    Given a 3 node nervix cluster is started
    Then the current leader node is saved as placeholder "admitting_leader"
    And a node other than placeholder "admitting_leader" is saved as placeholder "next_leader"
    # The move ends the admitting leader's attempt before it records the outcome, while the next
    # leader would resume the applying execution on its own. With that resumption held on every
    # node, the request's retry meets the refusal on the next leader and learns no outcome.
    Given command reconciliation of execution reference "moved-parameter-change" pauses on node "node-1"
    And command reconciliation of execution reference "moved-parameter-change" pauses on node "node-2"
    And command reconciliation of execution reference "moved-parameter-change" pauses on node "node-3"
    And the leader refuses the finalization of execution reference "moved-parameter-change" as a leader whose lease lapsed
    And leadership moves from node "{{admitting_leader}}" to node "{{next_leader}}" under its next durably admitted command
    When this Plexus command request with execution reference "moved-parameter-change" begins executing in the background on the leader node
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 15s;
      """
    Then the background command request reports an unknown outcome because the leader could not confirm its lease
    And the leader refused the finalization of execution reference "moved-parameter-change" as a leader whose lease lapsed
    And the leadership move under the durably admitted command completed
    When this Plexus command request with execution reference "moved-parameter-change" is executed on the leader node
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 15s;
      """
    Then the last command request succeeded
    And node "node-1" eventually reports status containing "node-unavailability-timeout committed=15s revision=2"

  Scenario Outline: Lowering a cap refuses the existing model that exceeds it on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UDF keep_value
        WITH ROTO_0_13
        ARGS (value I64)
        RETURNS I64
        CODE $roto$
          fn keep_value(value: I64Column) -> I64Column { value }
        $roto$;
      """
    When these Plexus statements fail with "udf-code-bytes"
      """
      ALTER CLUSTER SET UDF_CODE_BYTES = 1B;
      """
    Then the last command error contains
      """
      keep_value
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @resource_quota_volume
  Scenario Outline: A resource quota above a node's database volume is refused, naming the node, on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    When these Plexus statements fail with "resource-max-extracted-bytes (8EiB) exceeds node 'node-1' database volume"
      """
      ALTER CLUSTER SET RESOURCE_MAX_EXTRACTED_BYTES = 8EiB;
      """
    Then node "node-1" eventually reports status containing "resource-max-extracted-bytes committed=17179869184B revision=1"
    When these Plexus commands are executed through the client on node "node-<cluster_size>"
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      database-volume-bytes=
      """
    When node "node-<cluster_size>" is stopped
    And node "node-<cluster_size>" is started
    Then node "node-<cluster_size>" eventually reports status containing "node=node-<cluster_size> resource-max-extracted-bytes running=17179869184B"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Health observations stay fresh for the unavailability timeout, and each node probes every peer
  # once per health-probe interval with a probe timeout of a tenth of that timeout. A timeout that
  # does not exceed both together leaves every observation stale before the next one arrives.
  @node_unavailability_health_probes
  Scenario Outline: An unavailability timeout a node's health probes cannot observe within is refused, naming the node, on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    When these Plexus statements fail with "node-unavailability-timeout (1s) must exceed node 'node-1' control-plane-health-probe-interval (1s) plus probe-timeout (100ms), a tenth of node-unavailability-timeout"
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 1s;
      """
    Then node "node-1" eventually reports status containing "node-unavailability-timeout committed=10s revision=1"
    Given node "node-<cluster_size>" is stopped
    And node-<cluster_size> starts with control-plane-health-probe-interval = 9s
    When node "node-<cluster_size>" attempts to start
    Then node "node-<cluster_size>" refused to start because "node-unavailability-timeout (10s) must exceed node 'node-<cluster_size>' control-plane-health-probe-interval (9s) plus probe-timeout (1s), a tenth of node-unavailability-timeout"
    Given node-<cluster_size> starts with control-plane-health-probe-interval = 1s
    When node "node-<cluster_size>" is started
    Then node "node-<cluster_size>" eventually reports status containing "node=node-<cluster_size> node-unavailability-timeout running=10s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A parameter change refuses a nonpositive snapshot interval on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    When these Plexus statements fail with "runtime-state-snapshot-interval must be greater than zero"
      """
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 0s;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The test block counts to a hundred million, which no node does within a millisecond, so the
  # lowered budget refuses the UDF whatever the load of the node that compiles it.
  @udf_compile_budget
  Scenario Outline: The UDF compile budget refuses a UDF whose test blocks outlast it on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    Then node "node-1" eventually reports status containing "udf-compile-budget committed=10s"
    When these Plexus statements fail with "udf-compile-budget must be greater than zero"
      """
      ALTER CLUSTER SET UDF_COMPILE_BUDGET = 0s;
      """
    And these Plexus statements are executed on the leader node
      """
      ALTER CLUSTER SET UDF_COMPILE_BUDGET = 1ms;
      """
    Then node "node-<cluster_size>" eventually reports status containing "node=node-<cluster_size> udf-compile-budget running=1ms"
    When these Plexus commands fail with "Roto compile and test budget udf-compile-budget (1ms) was exceeded"
      """
      CREATE UDF counted
        WITH ROTO_0_13
        ARGS (value I64)
        RETURNS I64
        CODE $roto$
          fn counted(value: I64Column) -> I64Column {
              value
          }

          fn count_to(limit: i64) -> i64 {
              let count = 0;
              while count < limit {
                  count = count + 1;
              }
              count
          }

          test counts_to_its_limit {
              if count_to(100000000) == 100000000 {
                  accept
              } else {
                  reject
              }
          }
        $roto$;
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW UDFS;
      """
    Then the last command output does not contain
      """
      counted
      """
    When these Plexus statements are executed on the leader node
      """
      ALTER CLUSTER SET UDF_COMPILE_BUDGET = 1m;
      """
    Then node "node-<cluster_size>" eventually reports status containing "node=node-<cluster_size> udf-compile-budget running=1m"
    When these Plexus commands are executed on the leader node
      """
      CREATE UDF counted
        WITH ROTO_0_13
        ARGS (value I64)
        RETURNS I64
        CODE $roto$
          fn counted(value: I64Column) -> I64Column {
              value
          }

          fn count_to(limit: i64) -> i64 {
              let count = 0;
              while count < limit {
                  count = count + 1;
              }
              count
          }

          test counts_to_its_limit {
              if count_to(100000000) == 100000000 {
                  accept
              } else {
                  reject
              }
          }
        $roto$;
      SHOW UDFS;
      """
    Then the last command output contains
      """
      counted
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @cluster_parameter_completion
  Scenario Outline: Completing a parameter change offers only the parameters it has not assigned on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When the active session collects completion pages for "ALTER CLUSTER SET domain_drain_timeout = 13m 49s, Runtime_State_Replica_Count = 2, UDF_CODE_BYTES = 1KiB, " at byte 106 with page size 8
    Then the collected completion candidates are
      """
      CLIENT_BATCH_ROWS
      CLIENT_CONSUMER_SESSION_BYTES
      CLIENT_PRODUCER_SESSION_BYTES
      COMMAND_OUTCOME_RETENTION_CAPACITY
      COMMAND_RETRY_VALIDITY
      CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES
      CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS
      EMITTER_BATCH_MAX_MESSAGES
      ENDPOINT_WEBSOCKET_MAX_FRAME_BYTES
      ENDPOINT_WEBSOCKET_MAX_MESSAGE_BYTES
      ENTITY_GATE_DEADLINE
      ENTITY_LABELS_MAX_BYTES
      ENTITY_LABELS_MAX_COUNT
      ENTITY_LABELS_MAX_KEY_BYTES
      ENTITY_LABELS_MAX_VALUE_BYTES
      LICENSING_REQUEST_TIMEOUT
      LICENSING_RETRY_BACKOFF_MAX
      LICENSING_STREAM_IDLE_TIMEOUT
      NODE_UNAVAILABILITY_TIMEOUT
      OUTWARD_TLS_CIPHER_SUITES
      OUTWARD_TLS_KEY_EXCHANGE_GROUPS
      OWNERSHIP_FORCED_RECOVERY_BUDGET
      OWNERSHIP_HANDOFF_POLL_INTERVAL
      REMOTE_ACK_ALIVE_INTERVAL
      REMOTE_ACK_SWEEP_INTERVAL
      REMOTE_RELAY_TOTAL_TIMEOUT
      RESOURCE_MAX_ARCHIVE_BYTES
      RESOURCE_MAX_EXTRACTED_BYTES
      RESOURCE_MAX_FILE_COUNT
      RUNTIME_READINESS_PROPAGATION_BOUND
      RUNTIME_STATE_SNAPSHOT_INTERVAL
      TRANSACTION_IDLE_TIMEOUT
      TRANSACTION_MAX_OPEN
      TRANSACTION_MAX_SOURCE_BYTES
      TRANSACTION_MAX_STATEMENTS
      TRANSACTION_TOMBSTONE_RETENTION
      UDF_COMPILE_BUDGET
      USER_PASSWORD_PBKDF2_ITERATIONS
      """
    When the active session collects completion pages for "ALTER CLUSTER SET CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES = 8KiB, connector_http_request_max_header_" at byte 100 with page size 8
    Then the collected completion candidates are
      """
      CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @cluster_parameter_completion
  Scenario Outline: A parameter change refuses a repeated parameter where the repeat is written on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And client "administration" is connected to the leader node
    When client "administration" submits this Plexus command request
      """
      ALTER CLUSTER SET DOMAIN_DRAIN_TIMEOUT = 13m 49s, RUNTIME_STATE_REPLICA_COUNT = 2, domain_drain_timeout = 100ms;
      """
    Then the last client request failed with one diagnostic spanning bytes 84 to 104
    And the last client request diagnostic underlines "domain_drain_timeout"
    And the last client request diagnostic message contains "ALTER CLUSTER SET assigns domain-drain-timeout more than once"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A live producer byte cap changes new grants and retains admitted credit on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA input_schema (id I64);
      CREATE RELAY input_relay SCHEMA input_schema UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR input_in
        FROM SCHEMA input_schema
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO input_relay INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And client "policy" is connected to the leader node
    Then client "policy" cannot open a producer on ingestor "input_in" expecting fields "id I64" with a window of 1 batch and "48MiB" because "invalid limits"
    When these Plexus statements are executed on the leader node
      """
      ALTER CLUSTER SET CLIENT_PRODUCER_SESSION_BYTES = 64MiB;
      """
    And client "policy" opens producer "retained" on ingestor "input_in" expecting fields "id I64" with a window of 1 batch and "48MiB"
    Then producer "retained" eventually reports admission "open"
    When these Plexus statements are executed on the leader node
      """
      ALTER CLUSTER SET CLIENT_PRODUCER_SESSION_BYTES = 32MiB;
      """
    Then producer "retained" eventually reports admission "open"
    And client "policy" cannot open a producer on ingestor "input_in" expecting fields "id I64" with a window of 1 batch and "33MiB" because "invalid limits"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A lower HTTP request header <parameter> cap protects stored and new emitters on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event_schema (id STRING);
      CREATE RELAY outgoing SCHEMA event_schema UNPARAMETRIZED;
      CREATE HTTP CLIENT api CONFIG {
        endpoint = 'http://127.0.0.1:9', timeout_ms = 60000
      };
      CREATE HTTP REQUEST EMITTER two_headers FROM outgoing
        TO api METHOD 'POST' PATH '/events' HEADERS { 'x-first' = '1', 'x-second' = '2' }
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When these Plexus statements fail with "<refusal>"
      """
      ALTER CLUSTER SET <parameter> = <limit>;
      """
    Then the last command error contains
      """
      two_headers
      """
    And node "node-1" eventually reports status containing "<refusal> committed=<initial>"
    When these Plexus statements are executed on the leader node
      """
      DROP EMITTER two_headers;
      ALTER CLUSTER SET <parameter> = <limit>;
      """
    And these Plexus statements fail with "<refusal>"
      """
      CREATE HTTP REQUEST EMITTER two_headers FROM outgoing
        TO api METHOD 'POST' PATH '/events' HEADERS { 'x-first' = '1', 'x-second' = '2' }
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    # An emitter within the lower cap is held to it when ALTER changes its HEADERS.
    When these Plexus statements are executed on the leader node
      """
      CREATE HTTP REQUEST EMITTER one_header FROM outgoing
        TO api METHOD 'POST' PATH '/events' HEADERS { 'x-first' = '1' }
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    And these Plexus statements fail with "<refusal>"
      """
      ALTER HTTP REQUEST EMITTER one_header SET HEADERS { 'x-first' = '1', 'x-second' = '2' };
      """

    Examples:
      | cluster_size | parameter                                | limit | refusal                                  | initial |
      | 1            | CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS | 1     | connector-http-request-max-header-fields | 128     |
      | 3            | CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS | 1     | connector-http-request-max-header-fields | 128     |
      | 1            | CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES  | 16B   | connector-http-request-max-header-bytes  | 32768B  |
      | 3            | CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES  | 16B   | connector-http-request-max-header-bytes  | 32768B  |

  Scenario Outline: A lower HTTP request header <parameter> cap protects stored and new ingestors on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event_schema (id STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (id string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event_schema;
      CREATE RELAY incoming SCHEMA event_schema UNPARAMETRIZED;
      CREATE HTTP CLIENT api CONFIG {
        endpoint = 'http://127.0.0.1:9', timeout_ms = 60000
      };
      CREATE HTTP REQUEST INGESTOR two_headers FROM api
        METHOD 'GET' HEADERS { 'x-first' = '1', 'x-second' = '2' }
        ON RESPONSE 2xx OK
        ON RESPONSE ANY RETRY
        EVERY 1s MODE NO ACK ON QUIESCE SUSPEND
        DECODE USING event_codec TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """
    When these Plexus statements fail with "<refusal>"
      """
      ALTER CLUSTER SET <parameter> = <limit>;
      """
    Then the last command error contains
      """
      two_headers
      """
    And node "node-1" eventually reports status containing "<refusal> committed=<initial>"
    When these Plexus statements are executed on the leader node
      """
      DROP INGESTOR two_headers;
      ALTER CLUSTER SET <parameter> = <limit>;
      """
    And these Plexus statements fail with "<refusal>"
      """
      CREATE HTTP REQUEST INGESTOR two_headers FROM api
        METHOD 'GET' HEADERS { 'x-first' = '1', 'x-second' = '2' }
        ON RESPONSE 2xx OK
        ON RESPONSE ANY RETRY
        EVERY 1s MODE NO ACK ON QUIESCE SUSPEND
        DECODE USING event_codec TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size | parameter                                | limit | refusal                                  | initial |
      | 1            | CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS | 1     | connector-http-request-max-header-fields | 128     |
      | 3            | CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS | 1     | connector-http-request-max-header-fields | 128     |
      | 1            | CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES  | 16B   | connector-http-request-max-header-bytes  | 32768B  |
      | 3            | CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES  | 16B   | connector-http-request-max-header-bytes  | 32768B  |

  Scenario Outline: A parameter change reserves transport capacity in the HTTP header count on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    When these Plexus statements fail with "connector-http-request-max-header-fields"
      """
      ALTER CLUSTER SET CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS = 16385;
      """
    Then the last command error contains
      """
      16384
      """
    And node "node-1" eventually reports status containing "connector-http-request-max-header-fields committed=128"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A lower WebSocket upgrade header <parameter> cap protects stored and new ingestors on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event_schema (id STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (id string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event_schema;
      CREATE RELAY incoming SCHEMA event_schema UNPARAMETRIZED;
      CREATE WEBSOCKETS CLIENT api CONFIG {
        endpoint = 'ws://127.0.0.1:9', connect_timeout_ms = 60000
      };
      CREATE WEBSOCKETS CONNECTION INGESTOR two_headers FROM api
        HEADERS { 'x-first' = '1', 'x-second' = '2' }
        MODE NO ACK ON QUIESCE DROP
        DECODE USING event_codec TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """
    When these Plexus statements fail with "<refusal>"
      """
      ALTER CLUSTER SET <parameter> = <limit>;
      """
    Then the last command error contains
      """
      two_headers
      """
    And node "node-1" eventually reports status containing "<refusal> committed=<initial>"
    When these Plexus statements are executed on the leader node
      """
      DROP INGESTOR two_headers;
      ALTER CLUSTER SET <parameter> = <limit>;
      """
    And these Plexus statements fail with "<refusal>"
      """
      CREATE WEBSOCKETS CONNECTION INGESTOR two_headers FROM api
        HEADERS { 'x-first' = '1', 'x-second' = '2' }
        MODE NO ACK ON QUIESCE DROP
        DECODE USING event_codec TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size | parameter                                | limit | refusal                                  | initial |
      | 1            | CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS | 1     | connector-http-request-max-header-fields | 128     |
      | 3            | CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS | 1     | connector-http-request-max-header-fields | 128     |
      | 1            | CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES  | 16B   | connector-http-request-max-header-bytes  | 32768B  |
      | 3            | CONNECTOR_HTTP_REQUEST_MAX_HEADER_BYTES  | 16B   | connector-http-request-max-header-bytes  | 32768B  |

  @restore_parameter_fence
  Scenario Outline: A restore refuses models above a cap committed while runtime installation waits on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event_schema (id STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (id string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event_schema;
      CREATE RELAY incoming SCHEMA event_schema UNPARAMETRIZED;
      CREATE HTTP CLIENT api CONFIG {
        endpoint = 'http://127.0.0.1:9', timeout_ms = 60000
      };
      CREATE HTTP REQUEST INGESTOR two_headers FROM api
        METHOD 'GET' HEADERS { 'x-first' = '1', 'x-second' = '2' }
        ON RESPONSE 2xx OK
        ON RESPONSE ANY RETRY
        EVERY 1s MODE NO ACK ON QUIESCE SUSPEND
        DECODE USING event_codec TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "parameter-capture.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    Given restore step "apply models" of domain "{{domain}}_copy" on node "{{leader}}" pauses before it applies
    When restore "domain {{domain}} AS {{domain}}_copy" of backup archive "parameter-capture.nvxb" is streamed to node "{{leader}}" under execution reference "restore-parameter-capture" in the background
    Then the restore pauses at step "apply models" of domain "{{domain}}_copy" on node "{{leader}}"
    When runtime installation on node "{{leader}}" is paused
    And this Plexus command request begins executing in the background on the leader node
      """
      ALTER CLUSTER SET CONNECTOR_HTTP_REQUEST_MAX_HEADER_FIELDS = 1;
      """
    Then node "{{leader}}" reaches its runtime installation pause
    And node "{{leader}}" eventually reports status containing "connector-http-request-max-header-fields committed=1 revision=2"
    And node "{{leader}}" eventually reports status containing "node={{leader}} connector-http-request-max-header-fields running=128 revision=1"
    When the restore step pause on node "{{leader}}" is released
    Then node "{{leader}}" records the restore's lower header cap refusal before publishing ingestor "two_headers" in domain "{{domain}}_copy"
    And the background command request succeeds
    And the background restore stream's outcome is "failed" as "executed"
    And the restore stream's outcome message contains "connector-http-request-max-header-fields"
    And the restore stream's outcome message contains "two_headers"
    Given the active domain is "{{domain}}_copy"
    When these Plexus commands fail with "ingestor 'two_headers' does not exist"
      """
      SHOW CREATE INGESTOR two_headers;
      """
    And these Plexus commands fail with "schema 'event_schema' does not exist"
      """
      SHOW CREATE SCHEMA event_schema;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
