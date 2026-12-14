@shutdown_qualification
Feature: Process shutdown and its timeout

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
    # The node rereads its interconnect TLS files on an interval. Its private key becomes a FIFO
    # that nothing writes to, so the read that opens it waits for as long as the process lives.
    # That read's task cannot stop within its grace period, so the teardown abandons it, and the
    # native runtime's blocking thread that runs the read is still waiting when the process exits.
    Given a nervix-server process is started
    When a read of the server process's interconnect TLS files never returns
    And the server process receives SIGTERM
    Then the server process exits with status 0 within "30s" of the last signal
    And the server process log contains "shutdown terminal-teardown phase finished outcome=Abandoned"
    And the server process log contains "the process did not exit within the task grace period after its node stopped; exiting now"
    And the server process log contains "step=stopping the native runtime and its blocking threads shutdown_task_grace_period=2s exit_status=0"

  Scenario: A node exits within its task grace period once its teardown has finished, though an exit handler never returns
    # Every node loads ONNX Runtime to detect what it can run. Once, the exit handler that library
    # registers, which the C library runs after main returns, waited for a thread of the library
    # that was stuck, and kept a stopped node alive. This process registers an exit handler that
    # never returns in its place.
    Given a nervix-server process is started with these launch inputs
      | source      | name                                   | value |
      | environment | NERVIX_TEST_EXIT_HANDLER_NEVER_RETURNS | 1     |
      | option      | --shutdown-task-grace-period           | 3s    |
    When the server process receives SIGTERM
    Then the server process exits with status 0 within "30s" of the last signal
    And the server process log contains "shutdown terminal-teardown phase finished outcome=Completed"
    And the server process log contains "the process did not exit within the task grace period after its node stopped; exiting now"
    And the server process log contains "step=running the exit handlers of the libraries the process loaded shutdown_task_grace_period=3s exit_status=0"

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
