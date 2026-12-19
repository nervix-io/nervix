Feature: ZeroMQ ingestion
  Scenario Outline: ZeroMQ ingestor delivers JSON payloads to a subscribed relay
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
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
        CREATE IF NOT EXISTS PARAMETRIZER by_zeromq_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_zeromq_notifications;
        CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_ingest_addr}}',
          'bind' = 'true',
          'handshake_timeout_ms' = '30000',
          'max_connections' = '16',
          'max_message_size' = '16777216'
        };
        CREATE ZEROMQ PULL INGESTOR zeromq_notifications
        FROM zeromq_main MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING notification_codec
        FILTER WHERE payload.bytes > (CAST::< U64 >(0))
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_zeromq_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And ZeroMQ message is published
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    And the last relay subscription payload contains key fragment '{"user_id":42}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: ZeroMQ ingestor reports transient source failures and recovers
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When ingestor "zeromq_notifications" enters fault mode
    And these Plexus commands are executed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_zeromq_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_zeromq_notifications;
        CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_ingest_addr}}',
          'bind' = 'true',
          'handshake_timeout_ms' = '30000',
          'max_connections' = '16',
          'max_message_size' = '16777216'
        };
        CREATE ZEROMQ PULL INGESTOR zeromq_notifications
        FROM zeromq_main MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_zeromq_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "5s" DESCRIBE INGESTOR "zeromq_notifications" on the leader node contains
      """
      transient error: ingestor fault injector failed intake
      """
    When ingestor "zeromq_notifications" leaves fault mode
    And ZeroMQ message is published
      """
      {"user_id":43}
      """
    Then the relay subscription receives a payload
      """
      "user_id":43
      """
    And within "5s" DESCRIBE INGESTOR "zeromq_notifications" on the leader node contains
      """
      transient error: -
      """
    # A ZeroMQ ingestor keeps no transport position, so its reconnect discards nothing for the
    # broker to redeliver.
    And within "5s" DESCRIBE INGESTOR "zeromq_notifications" on the leader node contains
      """
      nervix_ingestor_transport_redeliveries_total: 0
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: ZeroMQ ingestor renders its client address over a mounted resource
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "zeromq_feed_dir" containing
      """
      {
        "feed.txt": "ZeroMQ notifications feed\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE zeromq_feed;
      UPLOAD RESOURCE zeromq_feed VERSION '{{zeromq_feed_dir}}';
      """
    And these Plexus commands are executed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_zeromq_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_zeromq_notifications;
        CREATE ZEROMQ CLIENT zeromq_main
        MOUNT zeromq_feed VERSION 1
        CONFIG {
          'addr' = '{% if zeromq_feed %}{{zeromq_ingest_addr}}{% endif %}',
          'bind' = 'true',
          'handshake_timeout_ms' = '30000',
          'max_connections' = '16',
          'max_message_size' = '16777216'
        };
        CREATE ZEROMQ PULL INGESTOR zeromq_notifications
        FROM zeromq_main MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_zeromq_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "30s" DESCRIBE INGESTOR "zeromq_notifications" on the leader node contains
      """
      ready: true
      """
    When ZeroMQ message is published
      """
      {"user_id":44}
      """
    Then the relay subscription receives a payload
      """
      "user_id":44
      """
    And the last relay subscription payload contains key fragment '{"user_id":44}'
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE RESOURCE zeromq_feed;
      """
    Then the last command output contains
      """
      usages:
      - kind=client name=zeromq_main version=1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The harness draws the ingest port when the scenario starts, and the node binds it only once
  # its ingestor starts after START. A socket that took the port in between fails every bind the
  # ingestor retries, so the address moves to a fresh port when a statement first names it.
  @node_bound_port_taken
  Scenario Outline: A ZeroMQ ingestor binds a fresh port when another socket took the port the scenario drew for it
    Given a <cluster_size> node nervix cluster is started
    And another socket listens on the port the scenario drew for its ZeroMQ ingest address
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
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
        CREATE IF NOT EXISTS PARAMETRIZER by_zeromq_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_zeromq_notifications;
        CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_ingest_addr}}',
          'bind' = 'true',
          'handshake_timeout_ms' = '30000',
          'max_connections' = '16',
          'max_message_size' = '16777216'
        };
        CREATE ZEROMQ PULL INGESTOR zeromq_notifications
        FROM zeromq_main MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_zeromq_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "30s" DESCRIBE INGESTOR "zeromq_notifications" on the leader node contains
      """
      ready: true
      """
    When ZeroMQ message is published
      """
      {"user_id":45}
      """
    Then the relay subscription receives a payload
      """
      "user_id":45
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A ZeroMQ peer answers nothing, so the ingestor declares no outcome for an answer: a socket that
  # cannot bind its address is the ingestor's transient error, never a misconfiguration. The IPC
  # path lies in a directory that does not exist, so every bind of it fails at once, and the
  # ingestor's status shows the most specific cause beneath the failed resume.
  @zeromq_answers
  Scenario Outline: A ZeroMQ ingestor shows a socket that cannot bind as its transient error, since its peers answer nothing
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
        'addr' = 'ipc:///nonexistent-{{test_id}}/pull.sock',
        'bind' = 'true',
        'handshake_timeout_ms' = '30000',
        'max_connections' = '16',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PULL INGESTOR zeromq_notifications
        FROM zeromq_main MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      START;
      """
    Then within "20s" DESCRIBE INGESTOR "zeromq_notifications" on the leader node contains
      """
      transient error: No such file or directory (os error 2)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A peer that announces a frame taking its message past the client's max_message_size loses its
  # connection before anything is reserved for the frame: the terabyte this peer announces in a
  # nine-byte header would abort the node if it were reserved. The ingestor keeps reading its other
  # peers.
  Scenario Outline: A ZeroMQ ingestor drops a peer that announces more than max_message_size and keeps receiving from its other peers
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
        'addr' = '{{zeromq_ingest_addr}}',
        'bind' = 'true',
        'handshake_timeout_ms' = '30000',
        'max_connections' = '16',
        'max_message_size' = '1024'
      };
      CREATE ZEROMQ PULL INGESTOR zeromq_notifications FROM zeromq_main MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    And a scripted ZeroMQ PUSH peer connects to the ingest endpoint and announces a message of 1099511627776 bytes
    Then the ingest endpoint closes the scripted ZeroMQ peer's connection within "30s"
    When ZeroMQ message is published
      """
      {"user_id":44}
      """
    Then the relay subscription receives a payload
      """
      "user_id":44
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A peer that breaks the protocol once its handshake is done loses its connection: a second
  # READY, an empty command the socket cannot parse, or more empty frames than max_message_size
  # admits, thousands of them in one write, which the socket decodes one after another. Nothing
  # panics the ingestor's task or overflows its stack, and it keeps reading its other peers.
  Scenario Outline: A ZeroMQ ingestor drops a peer that breaks the protocol after its handshake and keeps receiving from its other peers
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
        'addr' = '{{zeromq_ingest_addr}}',
        'bind' = 'true',
        'handshake_timeout_ms' = '30000',
        'max_connections' = '16',
        'max_message_size' = '262144'
      };
      CREATE ZEROMQ PULL INGESTOR zeromq_notifications FROM zeromq_main MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    And a scripted ZeroMQ PUSH peer connects to the ingest endpoint and sends <frames>
    Then the ingest endpoint closes the scripted ZeroMQ peer's connection within "30s"
    When ZeroMQ message is published
      """
      {"user_id":45}
      """
    Then the relay subscription receives a payload
      """
      "user_id":45
      """

    Examples:
      | cluster_size | frames                          |
      | 1            | a second READY                  |
      | 1            | an empty command                |
      | 1            | 16384 empty frames in one write |
      | 3            | a second READY                  |
      | 3            | an empty command                |
      | 3            | 16384 empty frames in one write |

  # A listening ZeroMQ ingestor's socket holds at most its client's max_connections connections.
  # One more is closed before the node sends it anything, and the peers it holds keep delivering.
  Scenario Outline: A listening ZeroMQ ingestor closes a connection beyond max_connections and keeps receiving from the peers it holds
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
        'addr' = '{{zeromq_ingest_addr}}',
        'bind' = 'true',
        'handshake_timeout_ms' = '30000',
        'max_connections' = '2',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PULL INGESTOR zeromq_notifications
        FROM zeromq_main MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    And 2 ZeroMQ PUSH peers connect to the ingest endpoint
    Then a ZeroMQ peer connecting to the ingest endpoint is closed before the node sends anything within "10s"
    When ZeroMQ PUSH peer 1 publishes
      """
      {"user_id":41}
      """
    Then the relay subscription receives a payload
      """
      "user_id":41
      """
    When ZeroMQ PUSH peer 2 publishes
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A listening ZeroMQ ingestor gives each peer that connects to it the client's handshake_timeout_ms,
  # from its accept, to complete its ZMTP handshake. A peer that connects and never sends its
  # greeting, as a port scanner or a health check that only opens the port does, is closed no
  # sooner than that, while the ingestor keeps receiving from its other peers, and its place under
  # max_connections frees for a real peer.
  Scenario Outline: A listening ZeroMQ ingestor closes a peer that never completes its handshake at handshake_timeout_ms and keeps receiving from its other peers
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
        'addr' = '{{zeromq_ingest_addr}}',
        'bind' = 'true',
        'handshake_timeout_ms' = '2000',
        'max_connections' = '2',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PULL INGESTOR zeromq_notifications
        FROM zeromq_main MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    And 1 ZeroMQ PUSH peer connects to the ingest endpoint
    And a silent ZeroMQ peer connects to the ingest endpoint
    And ZeroMQ PUSH peer 1 publishes
      """
      {"user_id":41}
      """
    Then the relay subscription receives a payload
      """
      "user_id":41
      """
    And the silent ZeroMQ peer's connection ends after the node's greeting, no sooner than "2s" after it connected, within "30s"
    When 1 ZeroMQ PUSH peer connects to the ingest endpoint
    And ZeroMQ PUSH peer 2 publishes
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
