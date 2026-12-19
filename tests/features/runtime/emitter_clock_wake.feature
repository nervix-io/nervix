Feature: An emitter whose domain clock cannot be read waits for the clock to change

  # An emitter that flushes on its domain's logical cadence holds its rows while it cannot read the
  # domain's clock. It is woken when the clock is installed again, not by the beat that keeps its
  # acknowledgements alive, and that beat goes on while it waits.

  @emitter_clock_wake
  Scenario Outline: An emitter publishes its held rows as soon as its clock is installed again on a cluster of <cluster_size>
    # The beat is four minutes. The held row's eight-second cadence passes while the clock is
    # withdrawn, so the row is due the moment the clock is installed again, and only the clock's
    # change can publish it within the bound.
    Given HTTP receiver "api" is running
    And a <cluster_size> node nervix cluster is started
    When these Plexus statements are executed on the leader node
      """
      ALTER CLUSTER SET REMOTE_ACK_ALIVE_INTERVAL = 4m;
      """
    Then node "node-1" eventually reports status containing "node=node-1 remote-ack-alive-interval running=4m"
    Given the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (id STRING);
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge clock-wake-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec TIMESTAMP NOW
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL
        FLUSH EACH 8s MAX BATCH SIZE 1MiB;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      flush:
      """
    And the last command output owner is saved as placeholder "emitter_owner"
    When http payload is posted to host "clock-wake-{{test_id}}.example.com" path "/events"
      """
      [{"id":"1"}]
      """
    Then node "{{emitter_owner}}" observability metric "nervix_emitter_work_messages" with labels eventually equals 1
      """
      emitter="published"
      state="buffered"
      """
    When the current time is saved as timestamp placeholder "held"
    And the domain clock emitter "published" reads is withdrawn
    Then within "10s" DESCRIBE EMITTER "published" on the leader node contains
      """
      is not installed
      """
    Given at least "9s" have passed since timestamp placeholder "held"
    When the domain clock emitter "published" reads is installed again
    Then within "5s" HTTP receiver "api" receives at least 1 request
    And HTTP receiver "api" request 1 followed the emitter clock's installation within "5s"
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"id": "1"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @emitter_clock_wake
  Scenario Outline: An emitter keeps its source's acknowledgements alive while it waits for its clock on a cluster of <cluster_size>
    # The source delivers a message again when its acknowledgement reports no progress for a
    # second. The emitter holds the message's row through a withdrawal of its clock three times as
    # long, so only the beat it keeps while it waits, every 100 milliseconds by default, stops that
    # second delivery.
    Given Kafka is running
    And HTTP receiver "api" is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    And Kafka topic "clock_wake_in_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (id STRING);
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR held_source
        FROM kafka_main TOPIC 'clock_wake_in_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 1s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING event_codec TIMESTAMP NOW
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL
        FLUSH EACH 8s MAX BATCH SIZE 1MiB;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      flush:
      """
    And the last command output owner is saved as placeholder "emitter_owner"
    When Kafka message is published to topic "clock_wake_in_{{test_id}}"
      """
      [{"id":"1"}]
      """
    Then node "{{emitter_owner}}" observability metric "nervix_emitter_work_messages" with labels eventually equals 1
      """
      emitter="published"
      state="buffered"
      """
    When the current time is saved as timestamp placeholder "held"
    And the domain clock emitter "published" reads is withdrawn
    Then within "10s" DESCRIBE EMITTER "published" on the leader node contains
      """
      is not installed
      """
    Given at least "3s" have passed since timestamp placeholder "held"
    When the domain clock emitter "published" reads is installed again
    Then within "15s" HTTP receiver "api" receives at least 1 request
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually totals 1
      """
      ingestor="held_source"
      outcome="acknowledged"
      """
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels totals 0 throughout "1s"
      """
      ingestor="held_source"
      outcome="timed_out"
      """
    And HTTP receiver "api" has captured exactly 1 request
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"id": "1"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
