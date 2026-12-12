@connector_held_memory
Feature: Connector buffers contribute to the node's held memory

  Scenario Outline: A partial Syslog frame is counted until the connection releases it on <nodes> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA syslog_message (message STRING);
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_message;
      CREATE RELAY events SCHEMA syslog_message UNPARAMETRIZED;
      CREATE SYSLOG CLIENT syslog_listener CONFIG {
        'protocol' = 'tcp', 'addr' = '{{syslog_ingest_addr}}'
      } INGESTOR {
        'max_message_size' = '512', 'max_connections' = '64'
      };
      CREATE SYSLOG LISTENER INGESTOR intake
        FROM syslog_listener MODE NO ACK ON QUIESCE SUSPEND DECODE USING syslog_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION received TO events;
      START;
      """
    Then within "10s" node "node-1" eventually reports describe ingestor "intake" as "status: running"
    And the last command output owner is saved as placeholder "owner"
    When a Syslog TCP sender writes to "{{syslog_ingest_addr}}" one octet-counted frame and another split "inside its payload"
      """
      {{syslog_pri}}1 2003-10-11T22:14:15.003Z edge app 101 ID50 - before the split
      {{syslog_pri}}1 2003-10-11T22:14:15.003Z edge app 102 ID51 - across the split
      """
    Then within "10s" the relay subscription receives payloads in order
      """
      "message":"before the split"
      """
    And node "{{owner}}" eventually reports held memory "ingest" between 1 and 4096 bytes
    And node "{{owner}}" eventually reports held memory "total" between 1 and 4096 bytes
    When the Syslog sender writes the rest of the split frame
    Then within "10s" the relay subscription receives payloads in order
      """
      "message":"across the split"
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "total" between 0 and 0 bytes

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario Outline: A whole HTTP response is counted while its next part is still coming on <nodes> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers with
      """
      respond 200; part {"user_id":; hold body; part 42}
      """
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (user_id I64);
      CREATE WIRE JSON SCHEMA wire_event MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA wire_event TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}/events', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST INGESTOR intake FROM api METHOD 'GET' MAX BODY SIZE 1KiB EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION received TO events;
      START;
      """
    Then within "10s" node "node-1" eventually reports describe ingestor "intake" as "status: running"
    And the last command output owner is saved as placeholder "owner"
    And HTTP receiver "api" eventually receives at least 1 request
    And node "{{owner}}" eventually reports held memory "ingest" between 11 and 64 bytes
    And node "{{owner}}" eventually reports held memory "total" between 11 and 64 bytes
    When HTTP receiver "api" continues its held bodies
    Then within "10s" the relay subscription receives payloads in order
      """
      "user_id":42
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "total" between 0 and 0 bytes

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario Outline: A pending OTLP export counts both owned copies of its request on <nodes> nodes
    Given OTLP receiver "collector" is running for "http/protobuf"
    And HTTP receiver "collector" answers with
      """
      hold response until released
      """
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (body STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR input
        FROM SCHEMA event MODE ACK SEQUENTIAL ACK TIMEOUT 1m
        RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE OTEL CLIENT otel_main CONFIG {
        'endpoint' = '{{otlp_receiver.collector}}', 'protocol' = 'http/protobuf', 'timeout_ms' = 60000
      };
      CREATE OTEL LOGS EMITTER output FROM events TO otel_main
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s VALUES {'time' = now(), 'body' = input.body}
        RESOURCE {'service.name' = 'nervix-cucumber'} SCOPE 'memory' VERSION '1.0'
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      RELOCATE EMITTER output ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Given client "app" is connected to node "node-1"
    When client "app" opens producer "input" on ingestor "input" expecting fields "body STRING"
    And producer "input" submits batch "held" with rows
      | body                 |
      | a single log message |
    Then OTLP receiver "collector" eventually receives at least 1 export request
    And node "node-1" counts both owned copies of the request held by HTTP receiver "collector"
    When HTTP receiver "collector" releases its held responses with "respond 200"
    Then batch "held" completes
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "total" between 0 and 0 bytes

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario Outline: A Prometheus query response is counted before the body ends on <nodes> nodes
    Given HTTP receiver "prometheus" is running
    And HTTP receiver "prometheus" answers with
      """
      respond 200; part {"status":"success","data":; hold body; part {"resultType":"vector","result":[{"metric":{},"value":[123,"42"]}]}}
      """
    And HTTP receiver "prometheus" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA sample (value I64);
      CREATE WIRE JSON SCHEMA wire_sample MODE LOOSE (value integer);
      CREATE WIRE JSON CODEC sample_codec FROM WIRE SCHEMA wire_sample TO SCHEMA sample;
      CREATE RELAY samples SCHEMA sample UNPARAMETRIZED;
      CREATE PROMETHEUS CLIENT prometheus CONFIG {
        'addr' = '{{http_receiver.prometheus}}', 'timeout_ms' = 60000
      };
      CREATE PROMETHEUS QUERY INGESTOR intake FROM prometheus QUERY 'up' EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING sample_codec
        TO samples INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION received TO samples;
      START;
      """
    Then within "10s" node "node-1" eventually reports describe ingestor "intake" as "status: running"
    And the last command output owner is saved as placeholder "owner"
    And HTTP receiver "prometheus" eventually receives at least 1 request
    And node "{{owner}}" eventually reports held memory "ingest" between 25 and 64 bytes
    And node "{{owner}}" eventually reports held memory "total" between 25 and 64 bytes
    When HTTP receiver "prometheus" continues its held bodies
    Then within "10s" the relay subscription receives payloads in order
      """
      "value":42
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "total" between 0 and 0 bytes

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario Outline: <broker> read-ahead is counted while the previous message is held on <nodes> nodes
    Given <broker> is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64, body STRING);
      CREATE WIRE JSON SCHEMA wire_event MODE STRICT (seq integer, body string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA wire_event TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      <client>
      CREATE <kind> INGESTOR intake FROM broker <locator> MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION received TO events;
      START;
      """
    Then within "10s" node "node-1" eventually reports describe ingestor "intake" as "status: running"
    And the last command output owner is saved as placeholder "owner"
    Given ingestor "intake" pauses inside dispatch
    When <broker> message is published to <destination> "held_{{test_id}}"
      """
      {"seq":1,"body":"first"}
      """
    Then ingestor "intake" reaches the dispatch pause
    And node "{{owner}}" eventually reports held memory "ingest" between 1 and 64 bytes
    When <broker> message is published to <destination> "held_{{test_id}}"
      """
      {"seq":2,"body":"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz"}
      """
    Then node "{{owner}}" eventually reports held memory "ingest" between 300 and 4096 bytes
    And node "{{owner}}" eventually reports held memory "total" between 300 and 4096 bytes
    When ingestor "intake" leaves the dispatch pause
    Then within "10s" the relay subscription receives payloads in order
      """
      "seq":1
      "seq":2
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "total" between 0 and 0 bytes

    Examples:
      | nodes | broker | client                                                                                               | kind       | locator                                      | destination |
      | 1     | MQTT   | CREATE MQTT CLIENT broker CONFIG {'addr' = '{{mqtt_addr}}', 'client_id' = 'read-ahead-{{test_id}}'}; | MQTT TOPIC | TOPIC 'held_{{test_id}}' SESSION CLEAN QOS 0 | topic       |
      | 3     | MQTT   | CREATE MQTT CLIENT broker CONFIG {'addr' = '{{mqtt_addr}}', 'client_id' = 'read-ahead-{{test_id}}'}; | MQTT TOPIC | TOPIC 'held_{{test_id}}' SESSION CLEAN QOS 0 | topic       |

  Scenario Outline: Redis reads no message ahead of intake while the previous one is held on <nodes> nodes
    Given Redis is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64, body STRING);
      CREATE WIRE JSON SCHEMA wire_event MODE STRICT (seq integer, body string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA wire_event TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE REDIS CLIENT broker POOL SIZE MIN 1 MAX 1 CONFIG {'addr' = '{{redis_addr}}', 'max_message_size' = '4096', 'idle_timeout_ms' = '60000'};
      CREATE REDIS PUBSUB INGESTOR intake FROM broker CHANNEL 'held_{{test_id}}' MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION received TO events;
      START;
      """
    Then within "10s" node "node-1" eventually reports describe ingestor "intake" as "status: running"
    And the last command output owner is saved as placeholder "owner"
    And Redis channel "held_{{test_id}}" eventually has 1 subscribers
    Given ingestor "intake" pauses inside dispatch
    When Redis message is published to channel "held_{{test_id}}"
      """
      {"seq":1,"body":"first"}
      """
    Then ingestor "intake" reaches the dispatch pause
    And node "{{owner}}" eventually reports held memory "ingest" between 1 and 64 bytes
    When Redis message is published to channel "held_{{test_id}}"
      """
      {"seq":2,"body":"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz"}
      """
    # The ingestor reads only the batch the host asks for, so the second message waits in Redis's
    # connection instead of in the node's held memory.
    Then node "{{owner}}" keeps reporting held memory "ingest" between 1 and 64 bytes for "2s"
    When ingestor "intake" leaves the dispatch pause
    Then within "10s" the relay subscription receives payloads in order
      """
      "seq":1
      "seq":2
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "total" between 0 and 0 bytes

    Examples:
      | nodes |
      | 1     |
      | 3     |
