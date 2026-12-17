Feature: ZeroMQ client declarations
  Nervix validates the client's socket settings before storing the configuration.

  Scenario Outline: ZeroMQ clients refuse invalid socket configuration at CREATE
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "invalid client config key '<key>'"
      """
      CREATE ZEROMQ CLIENT checked CONFIG {
        'addr' = '<address>',
        'bind' = '<bind>',
        'max_message_size' = '16777216'
      };
      """

    Examples:
      | cluster_size | address               | bind  | key  |
      | 1            | tcp://127.0.0.1:5555  | yes   | bind |
      | 3            | tcp://127.0.0.1:5555  | yes   | bind |
      | 1            | 127.0.0.1:5555        | false | addr |
      | 3            | 127.0.0.1:5555        | false | addr |
      | 1            | http://127.0.0.1:5555 | false | addr |
      | 3            | http://127.0.0.1:5555 | false | addr |
      | 1            | tcp://127.0.0.1       | false | addr |
      | 3            | tcp://127.0.0.1       | false | addr |

  # Every socket of a client holds what its peers send to the client's max_message_size, which has
  # no default: a client without it, or with a size no socket can honor, is refused before it is
  # stored.
  Scenario Outline: ZeroMQ clients refuse a missing or unusable max_message_size at CREATE
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "missing required client config key 'max_message_size'"
      """
      CREATE ZEROMQ CLIENT checked CONFIG {
        'addr' = 'tcp://127.0.0.1:5555',
        'bind' = 'true',
        'handshake_timeout_ms' = '5000',
        'max_connections' = '16'
      };
      """
    And these Plexus commands fail with "<refusal>"
      """
      CREATE ZEROMQ CLIENT checked CONFIG {
        'addr' = 'tcp://127.0.0.1:5555',
        'max_message_size' = '<size>'
      };
      """

    Examples:
      | cluster_size | size                | refusal                                                                 |
      | 1            | 0                   | invalid client config key 'max_message_size': expected positive integer |
      | 3            | 0                   | invalid client config key 'max_message_size': expected positive integer |
      | 1            | 16MiB               | invalid client config key 'max_message_size': expected positive integer |
      | 3            | 16MiB               | invalid client config key 'max_message_size': expected positive integer |
      | 1            | 9223372036854775808 | invalid client config key 'max_message_size'                            |
      | 3            | 9223372036854775808 | invalid client config key 'max_message_size'                            |

  # A listening client's sockets hold at most max_connections connections from the peers that
  # connect to them, so a listening client states it, with no default. A connecting client opens
  # its one connection itself, so it refuses the key.
  Scenario Outline: ZeroMQ clients require max_connections exactly when they listen
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "missing required client config key 'max_connections'"
      """
      CREATE ZEROMQ CLIENT checked CONFIG {
        'addr' = 'tcp://127.0.0.1:5555',
        'bind' = 'TRUE',
        'handshake_timeout_ms' = '5000',
        'max_message_size' = '16777216'
      };
      """
    And these Plexus commands fail with "client config key 'max_connections' requires 'bind' to be true"
      """
      CREATE ZEROMQ CLIENT checked CONFIG {
        'addr' = 'tcp://127.0.0.1:5555',
        'bind' = 'false',
        'max_connections' = '16',
        'max_message_size' = '16777216'
      };
      """
    And these Plexus commands fail with "client config key 'max_connections' requires 'bind' to be true"
      """
      CREATE ZEROMQ CLIENT checked CONFIG {
        'addr' = 'tcp://127.0.0.1:5555',
        'max_connections' = '16',
        'max_message_size' = '16777216'
      };
      """
    And these Plexus commands fail with "invalid client config key 'max_connections': expected positive integer"
      """
      CREATE ZEROMQ CLIENT checked CONFIG {
        'addr' = 'tcp://127.0.0.1:5555',
        'bind' = 'true',
        'handshake_timeout_ms' = '5000',
        'max_connections' = '0',
        'max_message_size' = '16777216'
      };
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Each peer that connects to a listening client's socket has handshake_timeout_ms from its accept
  # to complete its ZMTP handshake, so a listening client states it, with no default. A connecting
  # client accepts no peer, so it refuses the key. The key is a client deadline.
  Scenario Outline: ZeroMQ clients require handshake_timeout_ms exactly when they listen
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "missing required client config key 'handshake_timeout_ms'"
      """
      CREATE ZEROMQ CLIENT checked CONFIG {
        'addr' = 'tcp://127.0.0.1:5555',
        'bind' = 'TRUE',
        'max_connections' = '16',
        'max_message_size' = '16777216'
      };
      """
    And these Plexus commands fail with "client config key 'handshake_timeout_ms' requires 'bind' to be true"
      """
      CREATE ZEROMQ CLIENT checked CONFIG {
        'addr' = 'tcp://127.0.0.1:5555',
        'bind' = 'false',
        'handshake_timeout_ms' = '5000',
        'max_message_size' = '16777216'
      };
      """
    And these Plexus commands fail with "client config key 'handshake_timeout_ms' requires 'bind' to be true"
      """
      CREATE ZEROMQ CLIENT checked CONFIG {
        'addr' = 'tcp://127.0.0.1:5555',
        'handshake_timeout_ms' = '5000',
        'max_message_size' = '16777216'
      };
      """
    And these Plexus commands fail with "invalid client config key 'handshake_timeout_ms': expected positive, schedulable whole milliseconds"
      """
      CREATE ZEROMQ CLIENT checked CONFIG {
        'addr' = 'tcp://127.0.0.1:5555',
        'bind' = 'true',
        'handshake_timeout_ms' = '0',
        'max_connections' = '16',
        'max_message_size' = '16777216'
      };
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: ZeroMQ clients preserve their socket settings through SHOW CREATE
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE ZEROMQ CLIENT checked CONFIG {
        'addr' = '<address>',
        'bind' = 'false',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ CLIENT listening CONFIG {
        'addr' = '<address>',
        'bind' = 'true',
        'handshake_timeout_ms' = '7500',
        'max_connections' = '64',
        'max_message_size' = '16777216'
      };
      SHOW CREATE CLIENT checked;
      """
    Then the last command output contains
      """
      'addr' = '<address>'
      """
    And the last command output contains
      """
      'bind' = 'false'
      """
    And the last command output contains
      """
      'max_message_size' = '16777216'
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT listening;
      """
    Then the last command output contains
      """
      'bind' = 'true'
      """
    And the last command output contains
      """
      'handshake_timeout_ms' = '7500'
      """
    And the last command output contains
      """
      'max_connections' = '64'
      """

    Examples:
      | cluster_size | address                 |
      | 1            | tcp://127.0.0.1:5555    |
      | 3            | ipc:///tmp/checked.sock |

  Scenario Outline: Typed ZeroMQ bind and connect clients round-trip and deliver through PULL and PUSH
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE ZEROMQ CLIENT incoming CONFIG {
        'addr' = '{{zeromq_ingest_addr}}',
        'bind' = 'true',
        'handshake_timeout_ms' = '30000',
        'max_connections' = '16',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PULL INGESTOR receive FROM incoming MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT outgoing CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER send FROM notifications TO outgoing
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ENCODE USING notification_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And ZeroMQ message is published
      """
      {"user_id":42}
      """
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT incoming;
      """
    Then the last command output contains
      """
      'bind' = 'true'
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT outgoing;
      """
    Then the last command output contains
      """
      'bind' = 'false'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
