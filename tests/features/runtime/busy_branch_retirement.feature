Feature: A branch whose batches are still on their way is not ended by its parametrizer's limit

  A parametrizer that has reached its MAX BRANCHES retires its least recently used branch to make
  room for a new key. An ingestor's or a reingestor's entry point that is still handing that
  branch's batches to their relay delivers them before it ends the branch, and a later batch of the
  same key waits behind them. Ending the branch at once refused those batches, and an acknowledging
  source sent every refused record again, so a path that had already taken a record took it twice.

  # The HTTP receiver holds every response, so the emitter holds acme's first batch and reads no
  # further. The relay keeps one batch, so the entry point's next delivery of acme waits for room,
  # and acme's later batches wait behind it. globex's record then takes the parametrizer's one
  # branch while acme's branch is still on its way. Each Kafka message is acknowledged once its
  # records are delivered, so a refused record shows as a failed acknowledgement. The pauses outlast
  # the ingestor's batch timeout, so each of acme's messages reaches the route as a batch of its own.
  @busy_branch_retirement
  Scenario Outline: A branch the limit retires while its relay is full delivers every record once on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "rotated" is running
    And HTTP receiver "rotated" answers unscripted requests with "hold response until released"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "busy_retirement_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1 EVICT LRU;
      CREATE RELAY rotated SCHEMA event PARAMETRIZED BY by_tenant CAPACITY 1;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'busy_retirement_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'busy_retirement_group_{{test_id}}' START AT EARLIEST
          MODE ACK PARALLEL MAX 32 BATCH TIMEOUT 100ms ACK TIMEOUT 5m
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO rotated INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT rotated_api CONFIG {
        'endpoint' = '{{http_receiver.rotated}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM rotated
        ATTACHED
        TO rotated_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "busy_retirement_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "busy_retirement_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"}]
      """
    Then HTTP receiver "rotated" eventually receives at least 1 request
    When Kafka message is published to topic "busy_retirement_{{test_id}}"
      """
      [{"tenant":"acme","id":"2"}]
      """
    And physical time passes for "300ms"
    And Kafka message is published to topic "busy_retirement_{{test_id}}"
      """
      [{"tenant":"acme","id":"3"}]
      """
    And physical time passes for "300ms"
    And Kafka message is published to topic "busy_retirement_{{test_id}}"
      """
      [{"tenant":"acme","id":"4"}]
      """
    And physical time passes for "300ms"
    And Kafka message is published to topic "busy_retirement_{{test_id}}"
      """
      [{"tenant":"acme","id":"5"}]
      """
    And physical time passes for "300ms"
    And Kafka message is published to topic "busy_retirement_{{test_id}}"
      """
      [{"tenant":"acme","id":"6"}]
      """
    And physical time passes for "300ms"
    And Kafka message is published to topic "busy_retirement_{{test_id}}"
      """
      [{"tenant":"globex","id":"7"}]
      """
    And physical time passes for "1s"
    And HTTP receiver "rotated" releases its held responses with "respond 204"
    Then cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually totals 7
      """
      domain="{{domain}}"
      ingestor="ingestor"
      outcome="acknowledged"
      """
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels totals 0 throughout "1s"
      """
      domain="{{domain}}"
      ingestor="ingestor"
      outcome="failed"
      """
    And HTTP receiver "rotated" eventually captures requests that are
      """
      POST /events

      {"id":"7","tenant":"globex"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
