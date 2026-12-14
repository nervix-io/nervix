Feature: Pulsar idle instances
  An ingestor that deals a Pulsar topic's partition topics to its instances leaves an instance idle
  when it is dealt none. An idle instance reads nothing and hands its host nothing until its host
  stops, pauses or replaces it, and a change of the topic's partitions deals the topics again.

  Background:
    Given Pulsar is running

  @pulsar_idle_instance
  Scenario Outline: A Pulsar instance dealt no partition topic hands its host no empty read, stops at once and reads once it is dealt one, on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Pulsar topic "idle_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE PULSAR CLIENT broker CONFIG { 'addr' = '{{pulsar_addr}}', 'max_message_size' = 1048576 };
      CREATE PULSAR TOPIC INGESTOR idle_reader
        FROM broker TOPIC 'idle_{{test_id}}'
        SUBSCRIPTION 'idle_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST
        TYPE EXCLUSIVE INSTANCES PER TRANSPORT PARTITION
        MODE ACK PARALLEL MAX 4 BATCH TIMEOUT 50ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    Then within "60s" every instance of ingestor "idle_reader" reports running and ready on its scheduled owner
    # An instance dealt no partition topic used to wake once a batch timeout to hand its host an
    # empty read; the instance dealt one waits for its first message and reads none empty either.
    And cluster observability metric "nervix_ingestor_reads_total" with labels totals 0 throughout "2s"
      """
      domain="{{domain}}"
      ingestor="idle_reader"
      outcome="empty"
      """
    And within "10s" these Plexus commands complete on the leader node
      """
      STOP;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restarted_subscription TO events;
      START;
      """
    Then within "60s" every instance of ingestor "idle_reader" reports running and ready on its scheduled owner
    When Pulsar topic "idle_{{test_id}}" partition count is changed to 2
    And Pulsar message is published to topic "idle_{{test_id}}-partition-1"
      """
      {"tenant":"alpha","seq":1}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "seq":1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
