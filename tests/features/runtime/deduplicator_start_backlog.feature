Feature: START delivers a backlog of thousands of waiting branches exactly once

  # A domain can start while thousands of records, each of its own branch, already wait in Kafka:
  # START then opens all of those branches at once. Three thousand records wait for an acknowledged
  # source and three thousand more, of other branches, for an unacknowledged one. The branch limit is
  # above the number of waiting keys, so no branch is removed while its records are in flight. Every
  # record comes through the deduplicator exactly once, the acknowledged source's records are all
  # committed, and nothing is reported as an internal error, which every negative answer a relay
  # gives a forwarded batch also produces.
  @long_running
  Scenario Outline: START delivers 6000 waiting branches through a deduplicator exactly once on <cluster_size> nodes
    Given Kafka is running
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "backlog_acked_{{test_id}}" exists with 1 partitions
    And Kafka topic "backlog_unacked_{{test_id}}" exists with 1 partitions
    And Kafka topic "backlog_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "backlog_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When 3000 Kafka messages with distinct tenants and sequence 1 are published to topic "backlog_acked_{{test_id}}"
    And 3000 Kafka messages with distinct tenants and sequence 2 are published to topic "backlog_unacked_{{test_id}}"
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA backlog_record (tenant STRING, seq I64);
      CREATE WIRE JSON SCHEMA backlog_wire MODE STRICT (tenant string, seq integer);
      CREATE WIRE JSON CODEC backlog_codec FROM WIRE SCHEMA backlog_wire TO SCHEMA backlog_record;
      CREATE SCHEMA backlog_branch_key (tenant STRING, seq I64);
      CREATE PARAMETRIZER backlog_branch SCHEMA backlog_branch_key TTL 1h MAX BRANCHES 8192 EVICT LRU;
      CREATE RELAY backlog_incoming SCHEMA backlog_record PARAMETRIZED BY backlog_branch CAPACITY 64;
      CREATE RELAY backlog_unique SCHEMA backlog_record PARAMETRIZED BY backlog_branch CAPACITY 64;
      CREATE KAFKA CLIENT backlog_source CONFIG {'bootstrap.servers' = '{{kafka_addr}}'};
      CREATE KAFKA CLIENT backlog_destination CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}',
        'enable.idempotence' = 'true'
      };
      CREATE KAFKA TOPIC INGESTOR backlog_acked
        FROM backlog_source TOPIC 'backlog_acked_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'backlog_acked_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 200ms MAX 5s
          ON QUIESCE SUSPEND DECODE USING backlog_codec
        TO backlog_incoming INHERIT ALL
          PARAMETRIZED BY backlog_branch SET tenant = message.tenant, seq = message.seq
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR backlog_unacked
        FROM backlog_source TOPIC 'backlog_unacked_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'backlog_unacked_{{test_id}}' START AT EARLIEST
          MODE NO ACK
          ON QUIESCE SUSPEND DECODE USING backlog_codec
        TO backlog_incoming INHERIT ALL
          PARAMETRIZED BY backlog_branch SET tenant = message.tenant, seq = message.seq
          FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA backlog_dedup_key (tenant STRING);
      CREATE DEDUPLICATOR backlog_dedup
        FROM backlog_incoming ATTACHED
        DEDUPLICATE ON SCHEMA backlog_dedup_key INHERIT tenant MAX TIME 10m
        PARAMETRIZED BY backlog_branch
        TO backlog_unique INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER backlog_output
        FROM backlog_unique ATTACHED
        TO backlog_destination TOPIC 'backlog_output_{{test_id}}'
          MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m RETRY POLICY BACKOFF 200ms MAX 5s
          ENCODE USING backlog_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "600s" the observed broker receives every generated payload exactly once
    And within "60s" Kafka consumer group "backlog_acked_{{test_id}}" next offset for topic "backlog_acked_{{test_id}}" partition 0 is "at least 3000"
    And the active session observes no server error containing "{{domain}}" within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
