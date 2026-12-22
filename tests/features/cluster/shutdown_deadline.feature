@shutdown_qualification
Feature: Process shutdown and its timeout

  Scenario: A node reports its default fatal shutdown deadline
    Given a nervix-server process is started
    When these Plexus commands are executed on the server process
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      shutdown-fatal-timeout=30s
      """

  Scenario: A node reads its fatal shutdown deadline from the pod environment
    Given a nervix-server process is started with these launch inputs
      | source      | name                          | value |
      | environment | NERVIX_SHUTDOWN_FATAL_TIMEOUT | 45s   |
      | option      | --shutdown-timeout            | 60s   |
    When these Plexus commands are executed on the server process
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      shutdown-fatal-timeout=45s
      """
    And the last command output contains
      """
      shutdown-timeout=1m
      """

  Scenario: A node's fatal shutdown deadline option wins over its environment
    Given a nervix-server process is started with these launch inputs
      | source      | name                          | value |
      | environment | NERVIX_SHUTDOWN_FATAL_TIMEOUT | 45s   |
      | option      | --shutdown-fatal-timeout      | 55s   |
    When these Plexus commands are executed on the server process
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      shutdown-fatal-timeout=55s
      """

  Scenario Outline: Graceful shutdown cancels an accepted resource upload <progress>
    Given a nervix-server process is started
    And the server process is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE held_archive;
      """
    And an authenticated upload of resource "held_archive" <progress> is held open on the server process
    When the server process receives SIGTERM
    Then the server process exits with status 0 within "60s" of the last signal
    And the held resource upload ended with status "Unavailable"
    And the server process log contains "shutdown admission phase finished outcome=Completed"
    And the server process log contains "shutdown terminal-teardown phase finished outcome=Completed"
    And the server process log does not contain "the process did not exit within the task grace period"

    Examples:
      | progress                      |
      | waiting for its first message |
      | waiting for its next chunk    |
      | sending chunks slowly         |

  Scenario: A node exits once its teardown has finished, though a read of its files never returned
    # SIGHUP asks the node to reload its files, and its interconnect private key has become a FIFO
    # that nothing writes to, so the read that opens it waits for as long as the process lives. The
    # stop abandons the reload at once, so the teardown finishes, and the native runtime's blocking
    # thread that runs the read is still waiting when the process exits.
    Given a nervix-server process is started
    When a read of the server process's interconnect TLS files never returns
    And the server process receives SIGTERM
    Then the server process exits with status 0 within "30s" of the last signal
    And the server process log contains "node file reload abandoned because the node is stopping"
    And the server process log contains "shutdown terminal-teardown phase finished outcome=Completed"
    And the server process log contains "the process did not exit within the task grace period after its node stopped; exiting now"
    And the server process log contains "step=stopping the native runtime and its blocking threads shutdown_task_grace_period=2s exit_status=0"

  Scenario: A node exits within its task grace period once its teardown has finished, though an exit handler never returns
    # The C library runs the exit handlers of the libraries a process loaded once main returns.
    # ONNX Runtime's once waited there for its telemetry upload, which the server now keeps off
    # (the next scenario); a handler that never returns must still not keep a stopped node alive.
    # This process registers an exit handler that never returns.
    Given a nervix-server process is started with these launch inputs
      | source      | name                                   | value |
      | environment | NERVIX_TEST_EXIT_HANDLER_NEVER_RETURNS | 1     |
      | option      | --shutdown-task-grace-period           | 3s    |
    When the server process receives SIGTERM
    Then the server process exits with status 0 within "30s" of the last signal
    And the server process log contains "shutdown terminal-teardown phase finished outcome=Completed"
    And the server process log contains "the process did not exit within the task grace period after its node stopped; exiting now"
    And the server process log contains "step=running the exit handlers of the libraries the process loaded shutdown_task_grace_period=3s exit_status=0"

  Scenario: A node keeps ONNX Runtime's telemetry off, so it sends nothing and its exit waits for no upload
    # Every node loads ONNX Runtime to detect what it can run, and the official build sends
    # telemetry to Microsoft by default: about nine seconds after the library starts, it uploads a
    # report over HTTPS, and at exit its clean-up waits, without a limit, for an upload that has
    # not finished. Every upload here goes through a proxy that never answers, so none would ever
    # finish, and nothing in the server's environment turns the telemetry off: only the server
    # can. The node runs past the first upload before it is stopped.
    Given HTTP proxy "telemetry" is running and never answers
    And a nervix-server process is started whose environment names HTTP proxy "telemetry" and holds no variable that turns ONNX Runtime's telemetry off
    When physical time passes for "15s"
    And the server process receives SIGTERM
    Then the server process exits with status 0 within "30s" of the last signal
    And the server process log contains "shutdown terminal-teardown phase finished outcome=Completed"
    And the server process log does not contain "the process did not exit within the task grace period"
    And HTTP proxy "telemetry" has carried no request
    And the server process wrote nothing to its cache directory

  Scenario Outline: A node with nowhere to move saves what it holds and stops in a <pace> domain
    Given a nervix-server process is started with shutdown timeout "5s"
    And the server process is configured with these Plexus commands
      """
      <domain>
      """
    And the server process is configured with these Plexus commands
      """
      CREATE SCHEMA held_event ( sequence I64 );
      CREATE WIRE JSON SCHEMA held_event_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC held_event_codec
        FROM WIRE SCHEMA held_event_wire
        TO SCHEMA held_event;
      CREATE RELAY held_events SCHEMA held_event UNPARAMETRIZED;
      CREATE VHOST edge held-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT held_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR held_ingestor
        FROM held_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING held_event_codec
        TIMESTAMP NOW
        TO held_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE SYSLOG CLIENT unreachable_sink CONFIG {
        'protocol' = 'tcp',
        'addr' = '{{syslog_emit_addr}}'
      };
      CREATE SYSLOG COLLECTOR EMITTER held_output FROM held_events
        TO unreachable_sink MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        ENCODE USING held_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      <start>
      """
    When http payload is posted to the server process with host "held-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1}
      """
    And the server process receives SIGTERM
    Then the server process exits with status 0 within "4s" of the last signal
    And the server process log contains "graceful shutdown cut held work that has no saved form yet"
    And the server process log contains "entity=held_output kind=emitter_undelivered items=1"
    And the server process log contains "no other node can take this node's units, so they stay saved here and a restart restores them"

    Examples:
      | pace                                   | domain                                                       | start                             |
      | unpaced                                | CREATE UNPACED DOMAIN {{domain}};                            | START;                            |
      | paced a million times slower than real | CREATE PACED DOMAIN {{domain}} WITH PERIOD 1000h SKEW 1000h; | START AT NOW TIME RATE 0.000001;  |
      | paced a million times faster than real | CREATE PACED DOMAIN {{domain}} WITH PERIOD 1000h SKEW 1000h; | START AT NOW TIME RATE 1000000.0; |
