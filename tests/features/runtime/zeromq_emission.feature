Feature: ZeroMQ emission
  Scenario Outline: ZeroMQ emitter publishes JSON payloads from a relay
    Given MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingress-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'notifications_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };
        CREATE ZEROMQ PUSH EMITTER zeromq_notifications FROM notifications TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    And emitter "zeromq_notifications" enters stall mode
    And MQTT message is published to topic "notifications_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "5s" DESCRIBE EMITTER "zeromq_notifications" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    And the last command output contains
      """
      reconnect backoff:
      """
    And emitter "zeromq_notifications" leaves fault mode
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: ZeroMQ emitter filter-map reads materialized relay state
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        source STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        source string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_state_source SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY state_notifications
        SCHEMA notification PARAMETRIZED BY by_state_source
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_state_source;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT state_ingress
        ON edge
        PATH '/state';
        CREATE HTTP ENDPOINT notifications_ingress
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR state_ingestor
        FROM state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO state_notifications
        INHERIT ALL
        PARAMETRIZED BY by_state_source
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE HTTP ENDPOINT INGESTOR notifications_ingestor
        FROM notifications_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_state_source
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };
        CREATE ZEROMQ PUSH EMITTER zeromq_notifications
        FROM notifications
        USING MATERIALIZED STATE state_notifications REQUIRED WAIT TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL EXCEPT source
        SET source = relay_state.state_notifications.source
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/state"
      """
      {"user_id":42,"source":"state"}
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "state_notifications" containing
      """
      {"branch":{"user_id":42},"fields":{"source":"state","user_id":42}}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42,"source":"input"}
      """
    Then the observed broker receives a payload
      """
      {"source":"state","user_id":42}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  # The emitter's client connects to an address whose port refuses every connection, so the driver
  # retries the connection until the client's connect_timeout_ms ends the attempt.
  @zeromq_emitter_open_deadline @deloxide_stress
  Scenario Outline: A connect-mode ZeroMQ emitter whose peer never accepts is reported within connect_timeout_ms and delivers once the peer appears
    Given a <cluster_size> node nervix cluster is started
    And the ZeroMQ emission endpoint refuses connections
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge zeromq-open-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notifications_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT zeromq_main CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'connect_timeout_ms' = '1000',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER zeromq_out FROM notifications
        TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 2s
        ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "zeromq-open-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":42}
      """
    Then within "20s" DESCRIBE EMITTER "zeromq_out" on the leader node contains
      """
      connecting to the ZeroMQ peer did not finish within connect_timeout_ms 1s
      """
    When a ZeroMQ peer starts listening on the emission endpoint
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The emitter's client binds the emission endpoint and no peer ever connects to it, so the driver
  # hands every message back unsent and the emitter reports that its socket has no peer.
  Scenario Outline: A bound ZeroMQ emitter that no peer has connected to reports that no peer is connected
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge zeromq-no-peer-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notifications_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT zeromq_main CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'true',
        'handshake_timeout_ms' = '30000',
        'max_connections' = '16',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER zeromq_out FROM notifications
        TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 1s MAX 2s
        ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "zeromq-no-peer-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":42}
      """
    Then within "20s" DESCRIBE EMITTER "zeromq_out" on the leader node contains
      """
      transient error: no peer is connected to the ZEROMQ PUSH socket
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A ZeroMQ peer answers nothing, so the emitter declares no outcome and no code for an answer: a
  # socket that cannot bind its address is the emitter's transient error, never a
  # misconfiguration. The IPC path lies in a directory that does not exist, so every bind of it
  # fails at once, and the emitter's status shows the failed step with the driver's cause.
  @zeromq_answers
  Scenario Outline: A ZeroMQ emitter shows a socket that cannot bind as its transient error, since its peer answers nothing
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE ZEROMQ CLIENT zeromq_main CONFIG {
        'addr' = 'ipc:///nonexistent-{{test_id}}/push.sock',
        'bind' = 'true',
        'handshake_timeout_ms' = '30000',
        'max_connections' = '16',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER zeromq_out FROM notifications
        TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 2s
        ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "20s" DESCRIBE EMITTER "zeromq_out" on the leader node contains
      """
      transient error: failed to bind the ZEROMQ PUSH socket to 'ipc:///nonexistent-{{test_id}}/push.sock': Network Error: No such file or directory (os error 2)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A peer the emitter connects to sends its handshake through the same decoder that reads a PULL
  # socket's messages. A READY that announces more than the client's max_message_size fails the
  # connect before anything is reserved for it, where reserving the terabyte announced here would
  # abort the node. The emitter shows the refusal as its transient error, and delivers once a
  # well-behaved peer listens at the address.
  Scenario Outline: A ZeroMQ emitter refuses a peer whose handshake announces more than max_message_size and delivers once a well-behaved peer listens
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a scripted ZeroMQ peer on the emission endpoint answers each connection with a READY command announcing 1099511627776 bytes
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge zeromq-handshake-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notifications_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT zeromq_main CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'max_message_size' = '1024'
      };
      CREATE ZEROMQ PUSH EMITTER zeromq_out FROM notifications
        TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 2s
        ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "zeromq-handshake-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":42}
      """
    Then the emitter closes a connection the scripted ZeroMQ peer on the emission endpoint answered within "30s"
    And within "30s" DESCRIBE EMITTER "zeromq_out" on the leader node contains
      """
      transient error: failed to connect the ZEROMQ PUSH socket to '{{zeromq_emit_addr}}': Codec Error: a message of at least 1099511627808 bytes exceeds the maximum message size of 1024 bytes
      """
    When the scripted ZeroMQ peer on the emission endpoint stops listening
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A peer that answers the emitter's handshake with a command the emitter cannot parse, an empty
  # command where its READY belongs, is refused without a panic: the emitter closes the connection,
  # shows the refusal as its transient error, and delivers once a well-behaved peer listens.
  Scenario Outline: A ZeroMQ emitter refuses a peer that answers its handshake with a malformed command and delivers once a well-behaved peer listens
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a scripted ZeroMQ peer on the emission endpoint answers each connection with an empty command
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge zeromq-malformed-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notifications_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT zeromq_main CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'max_message_size' = '1024'
      };
      CREATE ZEROMQ PUSH EMITTER zeromq_out FROM notifications
        TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 2s
        ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "zeromq-malformed-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":43}
      """
    Then the emitter closes a connection the scripted ZeroMQ peer on the emission endpoint answered within "30s"
    And within "30s" DESCRIBE EMITTER "zeromq_out" on the leader node contains
      """
      transient error: failed to connect the ZEROMQ PUSH socket to '{{zeromq_emit_addr}}': Codec Error: Missing command length
      """
    When the scripted ZeroMQ peer on the emission endpoint stops listening
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    Then the observed broker receives a payload
      """
      {"user_id":43}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A listening ZeroMQ emitter's socket holds at most its client's max_connections connections.
  # One more is closed before the node sends it anything, and the peer it holds keeps receiving.
  Scenario Outline: A listening ZeroMQ emitter closes a connection beyond max_connections and keeps sending to the peer it holds
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge zeromq-limit-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notifications_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT zeromq_main CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'true',
        'handshake_timeout_ms' = '30000',
        'max_connections' = '1',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER zeromq_out FROM notifications
        TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 1s MAX 2s
        ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And a ZeroMQ PULL peer connects to the emission endpoint
    Then a ZeroMQ peer connecting to the emission endpoint is closed before the node sends anything within "10s"
    When http payload is posted to host "zeromq-limit-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":42}
      """
    Then the ZeroMQ PULL peer on the emission endpoint receives a payload containing '"user_id":42' within "30s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A ZeroMQ peer with heartbeats on, as libzmq has once ZMQ_HEARTBEAT_IVL is set, sends a PING
  # command with its handshake and then at every interval. The emitter's socket skips each one
  # without answering, so the peer keeps its one connection while records flow.
  Scenario Outline: A listening ZeroMQ emitter keeps sending to a peer that sends heartbeats
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge zeromq-heartbeat-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notifications_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT zeromq_main CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'true',
        'handshake_timeout_ms' = '30000',
        'max_connections' = '1',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER zeromq_out FROM notifications
        TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 1s MAX 2s
        ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And a scripted ZeroMQ PULL peer that sends heartbeats connects to the emission endpoint
    And http payload is posted to host "zeromq-heartbeat-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":41}
      """
    Then the scripted ZeroMQ PULL peer receives a payload containing '"user_id":41' within "30s"
    When the scripted ZeroMQ PULL peer has sent 5 more heartbeats
    And http payload is posted to host "zeromq-heartbeat-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":42}
      """
    Then the scripted ZeroMQ PULL peer receives a payload containing '"user_id":42' within "30s"
    And the node still holds the scripted ZeroMQ PULL peer's first connection

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The same peer listens, and the emitter connects to it. The peer's first PING arrives with its
  # handshake, and the emitter keeps the one connection it opened.
  Scenario Outline: A connect-mode ZeroMQ emitter keeps sending to a peer that sends heartbeats
    Given a <cluster_size> node nervix cluster is started
    And a scripted ZeroMQ PULL peer that sends heartbeats listens on the emission endpoint
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge zeromq-heartbeat-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notifications_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT zeromq_main CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER zeromq_out FROM notifications
        TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 1s MAX 2s
        ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "zeromq-heartbeat-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":41}
      """
    Then the scripted ZeroMQ PULL peer receives a payload containing '"user_id":41' within "30s"
    When the scripted ZeroMQ PULL peer has sent 5 more heartbeats
    And http payload is posted to host "zeromq-heartbeat-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":42}
      """
    Then the scripted ZeroMQ PULL peer receives a payload containing '"user_id":42' within "30s"
    And the node still holds the scripted ZeroMQ PULL peer's first connection

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A listening ZeroMQ emitter gives each peer that connects to it the client's handshake_timeout_ms,
  # from its accept, to complete its ZMTP handshake. A peer that connects and never sends its
  # greeting is closed no sooner than that, while the emitter keeps sending to its other peers, and
  # its place under max_connections frees for the next peer, which receives the node's greeting.
  Scenario Outline: A listening ZeroMQ emitter closes a peer that never completes its handshake at handshake_timeout_ms and keeps sending to its other peers
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge zeromq-handshake-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notifications_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT zeromq_main CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'true',
        'handshake_timeout_ms' = '2000',
        'max_connections' = '2',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER zeromq_out FROM notifications
        TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 1s MAX 2s
        ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And a ZeroMQ PULL peer connects to the emission endpoint
    And a silent ZeroMQ peer connects to the emission endpoint
    And http payload is posted to host "zeromq-handshake-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":42}
      """
    Then the ZeroMQ PULL peer on the emission endpoint receives a payload containing '"user_id":42' within "30s"
    And the silent ZeroMQ peer's connection ends after the node's greeting, no sooner than "2s" after it connected, within "30s"
    And a ZeroMQ peer connecting to the emission endpoint receives the node's greeting within "30s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
