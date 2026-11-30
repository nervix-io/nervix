Feature: Ingestor retry cadence
  An ingestor whose transport fails waits and tries again on one cadence, whatever failed: taking the
  transport up, reading from it, or confirming a record on it. The wait starts at its declared
  RETRY POLICY BACKOFF, grows after each failure and stops at MAX, and nothing makes it longer or
  shorter. A MODE NO ACK ingestor declares no policy and waits on its node's reconnect policy instead.
  DESCRIBE INGESTOR shows the failure and the wait before the next attempt.

  # The receiver plays the SQS service. It answers the queue lookup, or does not, and refuses every
  # later request, so what fails is either the lookup the ingestor resumes with or each receive after
  # it. Both declare a policy far below a tenth of a second, which the wait must not exceed.
  @ingestor_retry_cadence
  Scenario Outline: An ingestor whose <failed> fails tries again on its declared RETRY POLICY, however short, on <cluster_size> nodes
    Given HTTP receiver "sqs" is running
    And HTTP receiver "sqs" answers with
      """
      <first_answer>
      """
    And HTTP receiver "sqs" answers unscripted requests with "respond 500; after 20ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SQS CLIENT sqs_main CONFIG {
        'endpoint' = '{{http_receiver.sqs}}',
        'region' = 'us-east-1',
        'access_key_id' = 'scenario-key',
        'secret_access_key' = 'scenario-secret',
        'timeout_ms' = 5000
      };
      CREATE SQS QUEUE INGESTOR cadence_in
        FROM sqs_main QUEUE 'cadence_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 10ms MAX 40ms
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "cadence_in" on the leader node contains
      """
      reconnect backoff: 40ms
      """
    Given HTTP receiver "sqs" answers unscripted requests with 'respond 200; after 100ms; header Content-Type: application/x-amz-json-1.0; body {"QueueUrl":"http://sqs.test/cadence","Messages":[{"MessageId":"1","ReceiptHandle":"1","Body":"{\"user_id\":42}"}],"Successful":[],"Failed":[]}'
    Then within "30s" the relay subscription receives a payload
      """
      "user_id":42
      """
    And within "30s" DESCRIBE INGESTOR "cadence_in" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | failed       | cluster_size | first_answer                                                                                                  |
      | queue lookup | 1            | respond 500                                                                                                   |
      | queue lookup | 3            | respond 500                                                                                                   |
      | read         | 1            | respond 200; header Content-Type: application/x-amz-json-1.0; body {"QueueUrl":"http://sqs.test/cadence"}       |
      | read         | 3            | respond 200; header Content-Type: application/x-amz-json-1.0; body {"QueueUrl":"http://sqs.test/cadence"}       |

  # Only the first request, the lookup, is answered, so every request after it is a receive that
  # fails: the gaps between them are the waits of the policy.
  @ingestor_retry_cadence
  Scenario Outline: The wait between failed reads grows on the declared RETRY POLICY and DESCRIBE shows the next attempt on <cluster_size> nodes
    Given HTTP receiver "sqs" is running
    And HTTP receiver "sqs" answers with
      """
      respond 200; header Content-Type: application/x-amz-json-1.0; body {"QueueUrl":"http://sqs.test/cadence"}
      """
    And HTTP receiver "sqs" answers unscripted requests with "respond 500"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SQS CLIENT sqs_main CONFIG {
        'endpoint' = '{{http_receiver.sqs}}',
        'region' = 'us-east-1',
        'access_key_id' = 'scenario-key',
        'secret_access_key' = 'scenario-secret',
        'timeout_ms' = 5000
      };
      CREATE SQS QUEUE INGESTOR growing_in
        FROM sqs_main QUEUE 'growing_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 500ms MAX 2s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      START;
      """
    Then HTTP receiver "sqs" eventually receives at least 5 requests
    And within "30s" DESCRIBE INGESTOR "growing_in" on the leader node contains
      """
      reconnect backoff: 2s
      """
    And within "30s" DESCRIBE INGESTOR "growing_in" on the leader node reports a transient error with its next attempt at most "2s" away
    And HTTP receiver "sqs" request 3 arrived at least "500ms" after request 2
    And HTTP receiver "sqs" request 4 arrived at least "1s" after request 3
    And HTTP receiver "sqs" request 5 arrived at least "2s" after request 4

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The broker refuses every commit, so the graph delivers each record and its confirmation fails.
  # The same record is read again after each wait.
  @ingestor_retry_cadence
  Scenario Outline: An ingestor whose broker refuses its acknowledgements tries again on its declared RETRY POLICY, however short, on <cluster_size> nodes
    Given a mock Kafka broker serves topic "cadence_{{test_id}}"
    And the mock Kafka broker refuses every offset commit
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR cadence_in
        FROM kafka_main TOPIC 'cadence_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'cadence_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 10ms MAX 40ms
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    And mock Kafka message is published to topic "cadence_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "60s" DESCRIBE INGESTOR "cadence_in" on the leader node contains
      """
      transient error: GroupAuthorizationFailed (Broker: Group authorization failed)
      """
    And within "30s" DESCRIBE INGESTOR "cadence_in" on the leader node contains
      """
      reconnect backoff: 40ms
      """
    When the mock Kafka broker accepts offset commits again
    Then within "30s" mock Kafka consumer group "cadence_group_{{test_id}}" next offset for topic "cadence_{{test_id}}" partition 0 is "at least 1"
    And within "30s" DESCRIBE INGESTOR "cadence_in" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The broker is down when the ingestor starts, so every attempt to take up the topic's partitions
  # fails within the client's half-second socket timeout.
  @ingestor_retry_cadence
  Scenario Outline: A NO ACK ingestor whose broker is down tries again on its node's reconnect policy, however short, on <cluster_size> nodes
    Given a mock Kafka broker serves topic "cadence_{{test_id}}"
    And the mock Kafka broker goes down
    And node-1 starts with runtime-reconnect-initial = 10ms
    And node-2 starts with runtime-reconnect-initial = 10ms
    And node-3 starts with runtime-reconnect-initial = 10ms
    And node-1 starts with runtime-reconnect-max = 40ms
    And node-2 starts with runtime-reconnect-max = 40ms
    And node-3 starts with runtime-reconnect-max = 40ms
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}',
        'socket.timeout.ms' = '500'
      };
      CREATE KAFKA TOPIC INGESTOR cadence_in
        FROM kafka_main TOPIC 'cadence_{{test_id}}'
        OFFSET BY DOMAIN MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    Then within "60s" DESCRIBE INGESTOR "cadence_in" on the leader node contains
      """
      reconnect backoff: 40ms
      """
    When the mock Kafka broker comes back up
    And mock Kafka message is published to topic "cadence_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "user_id":42
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A polled ingestor takes its transport up before its first poll. The test peer refuses that, as a
  # peer that is down does, so every attempt is a failed resume.
  @ingestor_retry_cadence
  Scenario Outline: A polled ingestor whose peer refuses it tries again on its node's reconnect policy on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with 'respond 200; body {"user_id":42}'
    And a <cluster_size> node nervix cluster is started
    When ingestor "polled" has its connection refused by the test peer
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT source CONFIG {
        'endpoint' = '{{http_receiver.api}}/poll', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled FROM source METHOD 'GET' EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    # Without a declared policy the ingestor waits 250 ms after its first failure and doubles the
    # wait after each one, so the wait reaches two seconds after four failures.
    Then within "30s" DESCRIBE INGESTOR "polled" on the leader node contains
      """
      transient error: the test peer refused the ingestor's connection
      """
    And within "30s" DESCRIBE INGESTOR "polled" on the leader node reports a reconnect backoff of at least "2s"
    And within "30s" DESCRIBE INGESTOR "polled" on the leader node reports a transient error with its next attempt at most "30s" away
    When ingestor "polled" leaves fault mode
    Then within "60s" the relay subscription receives a payload
      """
      "user_id":42
      """
    And within "30s" DESCRIBE INGESTOR "polled" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
