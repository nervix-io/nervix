Feature: Ingestor acknowledgement and lifecycle interactions

  An ingestor counts how each acknowledgement tree it waited on ended, times every acknowledgement
  and rejection its transport answered, counts every suspension of its connector by its cause and
  every resume by its outcome, counts the positions it stopped before its transport confirmed them,
  and shows whether its current task has a transient failure.

  Scenario Outline: A Kafka ingestor counts acknowledged trees and timed transport acknowledgements on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "ack_outcomes_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR measured
        FROM broker TOPIC 'ack_outcomes_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'ack_outcomes_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    And these Kafka messages are rapidly published to topic "ack_outcomes_{{test_id}}"
      """
      {"user_id":1}
      {"user_id":2}
      {"user_id":3}
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"user_id":1}
      {"user_id":2}
      {"user_id":3}
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR measured;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 3
      """
      domain="{{domain}}"
      ingestor="measured"
      connector="KAFKA"
      entity="TOPIC"
      outcome="acknowledged"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_transport_acknowledgements_total" with labels eventually equals 3
      """
      ingestor="measured"
      connector="KAFKA"
      entity="TOPIC"
      operation="acknowledge"
      outcome="succeeded"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_transport_acknowledgement_duration_seconds_count" with labels eventually equals 3
      """
      ingestor="measured"
      connector="KAFKA"
      entity="TOPIC"
      operation="acknowledge"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_resumes_total" with labels eventually equals 1
      """
      ingestor="measured"
      connector="KAFKA"
      entity="TOPIC"
      outcome="ready"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_transient_failure" with labels eventually equals 0
      """
      ingestor="measured"
      connector="KAFKA"
      entity="TOPIC"
      """
    And within "30s" DESCRIBE INGESTOR "measured" on the leader node contains
      """
      entity="TOPIC",outcome="acknowledged"} total=3
      """
    And within "30s" DESCRIBE INGESTOR "measured" on the leader node contains
      """
      entity="TOPIC",operation="acknowledge",outcome="succeeded"} total=3
      """
    And within "30s" DESCRIBE INGESTOR "measured" on the leader node contains
      """
      entity="TOPIC",operation="acknowledge"} count=3
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A REQUIRED WAIT keeps a message whose materialized state is absent, and its acknowledgement
  # share parks while it waits, so the tree reports nothing until the ACK TIMEOUT expires. The
  # placement keeps the junction on the ingestor's node, where no remote owner reports progress on
  # the parked share.
  Scenario Outline: An expired ACK TIMEOUT is counted as a timeout and not as a failed tree on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "ack_timeout_{{test_id}}" exists with 1 partitions
    And Kafka topic "ack_timeout_settings_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA event ( tenant STRING, user_id I64 );
      CREATE SCHEMA setting ( tenant STRING, limit_value I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, user_id integer );
      CREATE WIRE JSON SCHEMA setting_wire MODE STRICT ( tenant string, limit_value integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC setting_codec FROM WIRE SCHEMA setting_wire TO SCHEMA setting;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY settings SCHEMA setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY resolved SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR measured
        FROM broker TOPIC 'ack_timeout_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'ack_timeout_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 2s RETRY POLICY BACKOFF 200ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR setting_source
        FROM broker TOPIC 'ack_timeout_settings_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'ack_timeout_settings_{{test_id}}' START AT EARLIEST
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING setting_codec
        TO settings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION gate FROM events
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO resolved INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT keep_gate_local FROM measured TO gate REQUIRE COLOCATION;
      CREATE SUBSCRIPTION resolved_subscription TO resolved;
      START;
      """
    And Kafka message is published to topic "ack_timeout_{{test_id}}"
      """
      {"tenant":"acme","user_id":7}
      """
    Then within "30s" the active session observes a server error containing
      """
      ingestor ACK chain for ingestor 'measured' in domain '{{domain}}' timed out: no acknowledgement progress within ACK TIMEOUT 2s
      """
    # The rejected record is read again and waits beside the first delivery. Once the tenant's
    # setting is present, the junction passes both, which acknowledges the record read again.
    When Kafka message is published to topic "ack_timeout_settings_{{test_id}}"
      """
      {"tenant":"acme","limit_value":5}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "user_id":7
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR measured;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 1
      """
      ingestor="measured"
      connector="KAFKA"
      entity="TOPIC"
      outcome="timed_out"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_transport_acknowledgements_total" with labels eventually equals 1
      """
      ingestor="measured"
      connector="KAFKA"
      entity="TOPIC"
      operation="reject"
      outcome="succeeded"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 1
      """
      ingestor="measured"
      connector="KAFKA"
      entity="TOPIC"
      outcome="acknowledged"
      """
    And within "30s" DESCRIBE INGESTOR "measured" on the leader node contains
      """
      entity="TOPIC",outcome="timed_out"} total=1
      """
    And within "30s" DESCRIBE INGESTOR "measured" on the leader node contains
      """
      entity="TOPIC",outcome="failed"} total=0
      """
    And within "30s" DESCRIBE INGESTOR "measured" on the leader node contains
      """
      entity="TOPIC",operation="reject"} count=1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A quiesce suspends an ingestor's connector and its release resumes it on <cluster_size> nodes
    Given Kafka is running
    And entity gate deadline is configured as "30s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "quiesce_suspend_{{test_id}}" exists with 1 partitions
    And the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands are executed
      """
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC event_codec_v2 FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR measured
        FROM broker TOPIC 'quiesce_suspend_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'quiesce_suspend_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    And Kafka message is published to topic "quiesce_suspend_{{test_id}}"
      """
      {"user_id":1}
      """
    Then within "30s" the relay subscription receives a payload
      """
      {"user_id":1}
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR measured;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_suspends_total" with labels eventually equals 0
      """
      ingestor="measured"
      connector="KAFKA"
      entity="TOPIC"
      cause="quiesce"
      """
    When these Plexus commands begin executing in the background
      """
      ALTER KAFKA TOPIC INGESTOR measured SET DECODE USING event_codec_v2;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    And within "30s" DESCRIBE INGESTOR "measured" on the leader node contains
      """
      quiesce state: entity hold
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_suspends_total" with labels eventually equals 1
      """
      ingestor="measured"
      connector="KAFKA"
      entity="TOPIC"
      cause="quiesce"
      """
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_resumes_total" with labels eventually reaches at least 2
      """
      ingestor="measured"
      connector="KAFKA"
      entity="TOPIC"
      outcome="ready"
      """
    And within "30s" DESCRIBE INGESTOR "measured" on the leader node contains
      """
      entity="TOPIC",cause="quiesce"} total=1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The stallable endpoint drops the consumer's connection and holds every new one unanswered, so
  # the read fails, the connector needs a resume and every resume fails until the endpoint resumes.
  Scenario Outline: A RabbitMQ ingestor that loses its broker counts failed resumes and shows its transient failure on <cluster_size> nodes
    Given RabbitMQ is running
    And a stallable RabbitMQ endpoint is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "lost_broker_{{test_id}}" exists
    When these Plexus commands are executed
      """
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG {
        'addr' = '{{rabbitmq_stallable_addr}}',
        'connect_timeout_ms' = '1000'
      } INGESTOR { 'max_message_size' = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR rabbit_in
        FROM rabbit_main QUEUE 'lost_broker_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    Then RabbitMQ queue "lost_broker_{{test_id}}" eventually has 1 consumers
    When RabbitMQ message is published to queue "lost_broker_{{test_id}}"
      """
      {"user_id":1}
      """
    Then the relay subscription receives a payload
      """
      {"user_id":1}
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR rabbit_in;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_transient_failure" with labels eventually equals 0
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      """
    When the stallable endpoint "rabbitmq" is paused
    And the stallable endpoint "rabbitmq" resets its connections
    Then node "{{ingestor_owner}}" observability metric "nervix_ingestor_suspends_total" with labels eventually equals 1
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      cause="read_failure"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_resumes_total" with labels eventually reaches at least 1
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      outcome="failed"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_transient_failure" with labels eventually equals 1
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      """
    When the stallable endpoint "rabbitmq" is resumed
    Then RabbitMQ queue "lost_broker_{{test_id}}" eventually has 1 consumers
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_resumes_total" with labels eventually equals 2
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      outcome="ready"
      """
    # A broker ingestor's transient status clears once its transport confirms a position again.
    When RabbitMQ message is published to queue "lost_broker_{{test_id}}"
      """
      {"user_id":2}
      """
    Then the relay subscription receives a payload
      """
      {"user_id":2}
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_transient_failure" with labels eventually equals 0
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      """
    And within "30s" DESCRIBE INGESTOR "rabbit_in" on the leader node contains
      """
      entity="QUEUE",cause="read_failure"} total=1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The emitter's fault mode fails every tree the ingestor waits on, so each delivery is rejected and
  # requeued until the fault clears. Its stall mode then keeps a later delivery's tree alive,
  # unconfirmed, until STOP ends the domain. Whichever node applies STOP first, the ingestor stops
  # with one unconfirmed position, closes its RabbitMQ consumer, and returns the message to the queue.
  Scenario Outline: A RabbitMQ ingestor counts failed trees and the positions it stopped before confirming on <cluster_size> nodes
    Given RabbitMQ is running
    And HTTP receiver "api" is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "failed_trees_{{test_id}}" exists
    When these Plexus commands are executed
      """
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { 'addr' = '{{rabbitmq_addr}}' }
        INGESTOR { 'max_message_size' = 1048576 };
      CREATE HTTP CLIENT receiver_api CONFIG { 'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000 };
      CREATE RABBITMQ QUEUE INGESTOR rabbit_in
        FROM rabbit_main QUEUE 'failed_trees_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER forwarded FROM events
        TO receiver_api METHOD 'POST' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    Then RabbitMQ queue "failed_trees_{{test_id}}" eventually has 1 consumers
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR rabbit_in;
      """
    Then the last command output owner is saved as placeholder "ingestor_owner"
    When emitter "forwarded" enters fault mode
    And RabbitMQ message is published to queue "failed_trees_{{test_id}}"
      """
      {"user_id":1}
      """
    Then node "{{ingestor_owner}}" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually reaches at least 1
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      outcome="failed"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_transport_acknowledgements_total" with labels eventually reaches at least 1
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      operation="reject"
      outcome="succeeded"
      """
    When emitter "forwarded" leaves fault mode
    Then HTTP receiver "api" eventually receives at least 1 request
    And RabbitMQ queue "failed_trees_{{test_id}}" eventually has 0 unacknowledged deliveries
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 1
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      outcome="acknowledged"
      """
    When emitter "forwarded" enters stall mode
    And RabbitMQ message is published to queue "failed_trees_{{test_id}}"
      """
      {"user_id":2}
      """
    Then the relay subscription receives a payload
      """
      {"user_id":2}
      """
    And RabbitMQ queue "failed_trees_{{test_id}}" eventually has 1 unacknowledged deliveries
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then RabbitMQ queue "failed_trees_{{test_id}}" eventually has 0 consumers
    And RabbitMQ queue "failed_trees_{{test_id}}" holds 1 messages
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_unconfirmed_stop_positions_total" with labels eventually equals 1
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 1
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      outcome="shutdown"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 0
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      outcome="timed_out"
      """
    And node "{{ingestor_owner}}" observability metric "nervix_ingestor_transient_failure" with labels eventually equals 0
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # On three nodes, the remote emitter's node may apply DomainStatus::Stopped and tear down its
  # retrying buffer before the ingestor's node installs the stop. Holding node-1's runtime
  # installation after STOP has quiesced intake forces node-3 to tear down first while node-1 still
  # runs the ingestor across an intermediate relay on node-2. The ingestor must still treat that
  # stop teardown as a clean shutdown rather than a failed tree, close its consumer, return the
  # unconfirmed delivery to RabbitMQ, take no work while stopped, and redeliver it after START.
  @rabbitmq_stop_remote_teardown
  Scenario: A RabbitMQ ingestor closes its consumer cleanly when a remote emitter tears down first for STOP
    Given RabbitMQ is running
    And HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "stop_remote_teardown_{{test_id}}" exists
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { 'addr' = '{{rabbitmq_addr}}' }
        INGESTOR { 'max_message_size' = 1048576 };
      CREATE HTTP CLIENT receiver_api CONFIG { 'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 60000 };
      CREATE RABBITMQ QUEUE INGESTOR rabbit_in
        FROM rabbit_main QUEUE 'stop_remote_teardown_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER forwarded FROM events
        TO receiver_api METHOD 'POST' PATH '/events'
        ON RESPONSE 2xx OK
        ON RESPONSE 403 MISCONFIGURED
        ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
        ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
        ON RESPONSE ANY REFUSED
        MODE ACK RETRY POLICY BACKOFF 10s MAX 10s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      RELOCATE INGESTOR rabbit_in ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER forwarded ONTO NODE node-3 IGNORE PREFERENCES;
      START;
      """
    Then RabbitMQ queue "stop_remote_teardown_{{test_id}}" eventually has 1 consumers
    When RabbitMQ message is published to queue "stop_remote_teardown_{{test_id}}"
      """
      {"user_id":1}
      """
    Then HTTP receiver "api" eventually receives at least 1 request
    And RabbitMQ queue "stop_remote_teardown_{{test_id}}" eventually has 1 unacknowledged deliveries
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "30s" DESCRIBE INGESTOR "rabbit_in" on the leader node contains
      """
      status: quiesced
      """
    When runtime installation on node "node-1" is paused
    And HTTP receiver "api" answers unscripted requests with "respond 503"
    And HTTP receiver "api" releases its held responses with "respond 503"
    Then node "node-1" reaches its runtime installation pause
    And RabbitMQ queue "stop_remote_teardown_{{test_id}}" eventually has 0 consumers
    And RabbitMQ queue "stop_remote_teardown_{{test_id}}" holds 1 messages
    And node "node-1" observability metric "nervix_ingestor_unconfirmed_stop_positions_total" with labels eventually equals 1
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      """
    And node "node-1" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 1
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      outcome="shutdown"
      """
    And node "node-1" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 0
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      outcome="failed"
      """
    And node "node-1" observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually equals 0
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      outcome="timed_out"
      """
    And node "node-1" observability metric "nervix_ingestor_transient_failure" with labels eventually equals 0
      """
      ingestor="rabbit_in"
      connector="RABBITMQ"
      entity="QUEUE"
      """
    When runtime installation on node "node-1" is released
    Then the background Plexus execution succeeds
    When RabbitMQ message is published to queue "stop_remote_teardown_{{test_id}}"
      """
      {"user_id":2}
      """
    Then RabbitMQ queue "stop_remote_teardown_{{test_id}}" eventually has 0 consumers
    And RabbitMQ queue "stop_remote_teardown_{{test_id}}" holds 2 messages
    When HTTP receiver "api" answers unscripted requests with "respond 204"
    And these Plexus commands are executed on the leader node
      """
      START;
      """
    Then RabbitMQ queue "stop_remote_teardown_{{test_id}}" eventually has 1 consumers
    And HTTP receiver "api" eventually receives at least 3 requests
    And RabbitMQ queue "stop_remote_teardown_{{test_id}}" eventually has 0 unacknowledged deliveries
    And RabbitMQ queue "stop_remote_teardown_{{test_id}}" holds 0 messages
