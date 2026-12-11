Feature: Pulsar outcomes
  A Pulsar broker's answer decides what a Pulsar emitter or ingestor does next. Nervix creates no
  topic and no subscription itself: a broker whose namespace creates topics and subscriptions
  creates them when a producer or a consumer first uses them, and one whose namespace creates none
  answers that they do not exist. The entity reports what is missing as misconfigured. It retries
  from BACKOFF, grows the delay up to MAX, and goes on once an operator creates it. A message the
  broker refuses for a reason the emitter's outcomes do not name is retried.

  # The namespace's policy lets its broker create no topic, so the emitter's producer finds none to
  # register on. The emitter reports the topic it writes to as missing, as its setup, and writes
  # once an operator creates it.
  Scenario Outline: A Pulsar emitter names a topic its broker does not have and creates none of
    Given Pulsar is running
    And Pulsar namespace "strict_{{test_id}}" creates no topics or subscriptions
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge strict-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE PULSAR CLIENT pulsar_sink CONFIG { 'addr' = '{{pulsar_addr}}', 'namespace' = 'public/strict_{{test_id}}' };
      CREATE PULSAR TOPIC EMITTER orders FROM events
        TO pulsar_sink TOPIC 'orders'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    Then within "60s" DESCRIBE EMITTER "orders" on the leader node contains
      """
      misconfigured: topic 'persistent://public/strict_{{test_id}}/orders' does not exist
      """
    When Pulsar topic "orders" of namespace "strict_{{test_id}}" is created
    And http payload is posted to host "strict-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then within "60s" DESCRIBE EMITTER "orders" on the leader node reports "messages_total" "sent" relay "events" totalling "1"
    And within "30s" DESCRIBE EMITTER "orders" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The namespace's policy lets its broker create neither the topic nor the subscription the
  # ingestor owns, which a broker of another namespace would create when the ingestor joins. The
  # ingestor names each in turn as its setup, and reads once an operator has created both.
  Scenario Outline: A Pulsar ingestor names the topic and the subscription its broker does not have and creates none of
    Given Pulsar is running
    And Pulsar namespace "strict_{{test_id}}" creates no topics or subscriptions
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE PULSAR CLIENT pulsar_ingress CONFIG { 'addr' = '{{pulsar_addr}}', 'namespace' = 'public/strict_{{test_id}}' };
      CREATE PULSAR TOPIC INGESTOR orders_in
        FROM pulsar_ingress TOPIC 'orders'
          SUBSCRIPTION 'readers' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then within "60s" DESCRIBE INGESTOR "orders_in" on the leader node contains
      """
      misconfigured: PULSAR topic 'persistent://public/strict_{{test_id}}/orders' does not exist
      """
    When Pulsar topic "orders" of namespace "strict_{{test_id}}" is created
    Then within "60s" DESCRIBE INGESTOR "orders_in" on the leader node contains
      """
      misconfigured: PULSAR subscription 'readers' of topic 'persistent://public/strict_{{test_id}}/orders' does not exist
      """
    When Pulsar subscription "readers" of topic "orders" of namespace "strict_{{test_id}}" is created
    And Pulsar message is published to topic "orders" of namespace "strict_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "user_id":42
      """
    And within "30s" DESCRIBE INGESTOR "orders_in" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A shadow topic takes its messages from its source alone, so its broker refuses every message a
  # producer sends it with a NotAllowedError whose reason the emitter's outcomes do not name. The
  # refusal says nothing about the record, so the emitter keeps it and tries again on its RETRY
  # POLICY instead of sending it to its error arms.
  Scenario Outline: A Pulsar emitter retries a message its broker refuses for a reason its outcomes do not name
    Given Pulsar is running
    And Pulsar topic "shadow_{{test_id}}" is a shadow topic of "source_{{test_id}}"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA rejected_event ( seq I64, error_code STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE VHOST edge shadow-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE PULSAR CLIENT pulsar_main CONFIG { 'addr' = '{{pulsar_addr}}' };
      CREATE PULSAR TOPIC EMITTER shadowed FROM events
        TO pulsar_main TOPIC 'shadow_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_events
          SET seq = input.seq,
              error_code = error.class
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    And http payload is posted to host "shadow-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then within "60s" DESCRIBE EMITTER "shadowed" on the leader node contains
      """
      Cannot send messages to a shadow topic
      """
    And within "30s" DESCRIBE EMITTER "shadowed" on the leader node reports a transient error with its next attempt at most "1s" away

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
