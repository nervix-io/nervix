Feature: Kafka read failures

  @kafka_batch_fetch_failure
  Scenario Outline: Kafka reports a fetch failure and hands over the record it already gathered
    Given a mock Kafka broker serves topic "batch_fetch_{{test_id}}"
    And the mock Kafka broker fails its second fetch
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When mock Kafka message is published to topic "batch_fetch_{{test_id}}"
      """
      {"seq":1}
      """
    And mock Kafka message is published to topic "batch_fetch_{{test_id}}"
      """
      {"seq":2}
      """
    And these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA fetch_event ( seq I64 );
      CREATE WIRE JSON SCHEMA fetch_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC fetch_codec FROM WIRE SCHEMA fetch_wire TO SCHEMA fetch_event;
      CREATE RELAY fetched_events SCHEMA fetch_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT fetch_client CONFIG { 'bootstrap.servers' = '{{mock_kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR fetch_ingestor
        FROM fetch_client TOPIC 'batch_fetch_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK PARALLEL MAX 2 BATCH TIMEOUT 40s ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 30s MAX 30s
        ON QUIESCE SUSPEND DECODE USING fetch_codec
        TO fetched_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION fetch_subscription TO fetched_events;
      START;
      """
    Then within "20s" DESCRIBE INGESTOR "fetch_ingestor" on the leader node contains
      """
      transient error: Message consumption error: MessageSizeTooLarge (Broker: Message size too large)
      """
    And within "10s" the relay subscription receives a payload
      """
      "seq":1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
