Feature: Verification of provisioned connector entities
  An emitter checks that its destination exists before it starts sending records.

  Background:
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"

  Scenario Outline: An emitter distinguishes a missing topic, a refused one and an interrupted check, and recovers
    Given a <cluster_size> node nervix cluster is started
    And fake Kafka emitter "checked" sees topic "orders" as <state>
    And constructions of emitter "checked" are observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR events_in
        FROM SCHEMA event MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT destination CONFIG { 'bootstrap.servers' = '127.0.0.1:1' };
      CREATE KAFKA TOPIC EMITTER checked FROM events ATTACHED
        TO destination TOPIC 'orders' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "12s" DESCRIBE EMITTER "checked" on the leader node contains
      """
      <status>: <message>
      """
    Given client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64"
    And producer "events" submits batch "held" with rows
      | seq |
      | 1   |
    And the topic for fake Kafka emitter "checked" becomes available
    Then batch "held" completes
    And emitter "checked" has been constructed exactly 1 times

    Examples:
      | cluster_size | state       | status          | message                                                                                           |
      | 1            | missing     | misconfigured   | topic 'orders' does not exist                                                                     |
      | 3            | missing     | misconfigured   | topic 'orders' does not exist                                                                     |
      | 1            | refused     | misconfigured   | access to topic 'orders' was refused: the fake broker does not let the client read topic 'orders' |
      | 3            | refused     | misconfigured   | access to topic 'orders' was refused: the fake broker does not let the client read topic 'orders' |
      | 1            | unreachable | transient error | could not verify topic 'orders'                                                                   |
      | 3            | unreachable | transient error | could not verify topic 'orders'                                                                   |

  Scenario Outline: An emitter checks its topic once before retrying a missing-entity write
    Given a <cluster_size> node nervix cluster is started
    And fake Kafka emitter "checked" sees topic "orders" as available
    And constructions of emitter "checked" are observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR events_in
        FROM SCHEMA event MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT destination CONFIG { 'bootstrap.servers' = '127.0.0.1:1' };
      CREATE KAFKA TOPIC EMITTER checked FROM events ATTACHED
        TO destination TOPIC 'orders' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64"
    And producer "events" submits batch "initial" with rows
      | seq |
      | 1   |
    Then batch "initial" completes
    When the topic for fake Kafka emitter "checked" is reported missing on its next write
    And producer "events" submits batch "retry" with rows
      | seq |
      | 2   |
    Then batch "retry" completes
    And fake Kafka emitter "checked" has attempted 2 topic checks and 3 writes
    When producer "events" submits batch "steady" with rows
      | seq |
      | 3   |
    Then batch "steady" completes
    And fake Kafka emitter "checked" has attempted 2 topic checks and 4 writes
    And emitter "checked" has been constructed exactly 1 times

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
