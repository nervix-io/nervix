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
        FLUSH IMMEDIATE;
      CREATE PULSAR CLIENT pulsar_sink CONFIG { 'addr' = '{{pulsar_addr}}', 'namespace' = 'public/strict_{{test_id}}', 'max_message_size' = 1048576 };
      CREATE PULSAR TOPIC EMITTER orders FROM events
        TO pulsar_sink TOPIC 'orders'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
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
      CREATE PULSAR CLIENT pulsar_ingress CONFIG { 'addr' = '{{pulsar_addr}}', 'namespace' = 'public/strict_{{test_id}}', 'max_message_size' = 1048576 };
      CREATE PULSAR TOPIC INGESTOR orders_in
        FROM pulsar_ingress TOPIC 'orders'
          SUBSCRIPTION 'readers' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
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
        FLUSH IMMEDIATE;
      CREATE PULSAR CLIENT pulsar_main CONFIG { 'addr' = '{{pulsar_addr}}', 'max_message_size' = 1048576 };
      CREATE PULSAR TOPIC EMITTER shadowed FROM events
        TO pulsar_main TOPIC 'shadow_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_events
          SET seq = input.seq,
              error_code = error.class;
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

  # A Pulsar client receives messages of at most its own max_message_size, which no broker
  # announcement raises. When a connection opens, the broker announces the largest message it
  # accepts; one announcing more than the client allows, as after a restart with a larger limit, is
  # refused as soon as it answers, and the ingestor using the client stops at once with a client
  # error naming both sizes. It opens no further connection, and reads nothing more.
  @pulsar_receive_limit
  Scenario Outline: A Pulsar ingestor stops with a client error once its broker announces a larger maximum message size than its client allows
    Given Pulsar is running
    And a stallable Pulsar endpoint is configured
    And the stallable endpoint "pulsar" announces a Pulsar maximum message size of 65536 bytes
    And a <cluster_size> node nervix cluster is started
    And a Pulsar domain graph whose client receives at most 65536 bytes reads through "{{pulsar_stallable_addr}}"
    And client "observer" is connected to the leader node
    When Pulsar message is published to topic "announced_{{test_id}}"
      """
      {"user_id":1}
      """
    And these Plexus statements are executed
      """
      CREATE SUBSCRIPTION observed TO output;
      """
    And Pulsar ingestor "events" reads subscription "announced_{{test_id}}" of topic "announced_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    Then within "60s" the relay subscription receives a payload
      """
      "user_id":1
      """
    When the stallable endpoint "pulsar" announces the Pulsar broker's own maximum message size
    And the stallable endpoint "pulsar" resets its connections
    Then within "60s" client "observer" receives a runtime error containing "announced a maximum message size of 1048576 bytes, configured maximum is 65536 bytes"
    And the stallable endpoint "pulsar" accepts no further connection within "5s"
    When Pulsar message is published to topic "announced_{{test_id}}"
      """
      {"user_id":2}
      """
    Then the relay subscription does not receive a payload containing fragments within "5s"
      """
      "user_id":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A broker that sends a larger message than it announced, as one whose limit was raised behind a
  # proxy that still announces the old one, cannot make the client hold more than its own
  # max_message_size and 10 KiB of room for the frame's command and metadata: the connection
  # refuses the frame from its length, before reading it, and the ingestor stops at once with a
  # client error naming the frame's size and the client's limit.
  @pulsar_receive_limit
  Scenario Outline: A Pulsar ingestor stops with a client error on a frame above its client's limit, whatever its broker announced
    Given Pulsar is running
    And a stallable Pulsar endpoint is configured
    And the stallable endpoint "pulsar" announces a Pulsar maximum message size of 1024 bytes
    And a <cluster_size> node nervix cluster is started
    And a Pulsar domain graph whose client receives at most 65536 bytes reads through "{{pulsar_stallable_addr}}"
    And client "observer" is connected to the leader node
    When Pulsar message is published to topic "framed_{{test_id}}"
      """
      {"user_id":1}
      """
    And a Pulsar message for user 2 padded to 32768 bytes is published to topic "framed_{{test_id}}"
    And these Plexus statements are executed
      """
      CREATE SUBSCRIPTION observed TO output;
      """
    And Pulsar ingestor "events" reads subscription "framed_{{test_id}}" of topic "framed_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    # The second message is larger than the 1024 bytes the endpoint announces, but within the
    # client's own limit, so it is read.
    Then within "60s" the relay subscription receives payloads in order
      """
      "user_id":1
      "user_id":2
      """
    When a Pulsar message for user 3 padded to 131072 bytes is published to topic "framed_{{test_id}}"
    Then within "60s" client "observer" receives a runtime error containing "configured maximum is 75776 bytes"
    And the stallable endpoint "pulsar" accepts no further connection within "5s"
    And the relay subscription does not receive a payload containing fragments within "5s"
      """
      "user_id":3
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A client-level stop ends the emitter that uses the client wherever it is, here while it waits
  # for its broker to confirm a message: the broker comes back announcing a larger maximum message
  # size than the client allows, so the emitter stops at once with a client error naming both
  # sizes, opens no further connection, and publishes nothing more.
  @pulsar_receive_limit
  Scenario Outline: A Pulsar emitter waiting for its broker's reply stops with a client error once its broker announces a larger maximum message size than its client allows
    Given Pulsar is running
    And a stallable Pulsar endpoint is configured
    And the stallable endpoint "pulsar" announces a Pulsar maximum message size of 65536 bytes
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And client "observer" is connected to the leader node
    And Pulsar topic "replied_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge replied-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE PULSAR CLIENT pulsar_sink CONFIG { 'addr' = '{{pulsar_stallable_addr}}', 'max_message_size' = 65536 };
      CREATE PULSAR TOPIC EMITTER replied FROM events
        TO pulsar_sink TOPIC 'replied_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 200ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And the Pulsar endpoint pauses after its producer is ready within "30s"
    And http payload is posted to host "replied-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    And the stallable endpoint "pulsar" announces the Pulsar broker's own maximum message size
    And the stallable endpoint "pulsar" resets its connections and each one ends
    And the stallable endpoint "pulsar" is resumed
    Then within "60s" client "observer" receives a runtime error containing "announced a maximum message size of 1048576 bytes, configured maximum is 65536 bytes"
    And the stallable endpoint "pulsar" accepts no further connection within "5s"
    When http payload is posted to host "replied-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    Then the observed broker does not receive a payload within "5s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
