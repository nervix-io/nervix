Feature: A failed output route answers only the rows it could not forward

  # Kafka can replay every message in one read batch when one message fails. The healthy and
  # refused rows therefore come from different Kafka topics and ingestors. The reorderer brings
  # their rows together downstream, where the junction must answer each source's shares correctly.
  Scenario Outline: An output forward failure keeps both healthy routes exact with <mode_name> on <cluster_size> nodes
    Given Kafka is running
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "output_ack_healthy_input_{{test_id}}" exists with 1 partitions
    And Kafka topic "output_ack_failed_input_{{test_id}}" exists with 1 partitions
    And Kafka topic "output_ack_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "output_ack_output_{{test_id}}" is observed
    And Kafka topic "output_ack_failed_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA output_ack_event (event_id STRING, branch_name STRING, lane STRING);
      CREATE WIRE JSON SCHEMA output_ack_wire MODE STRICT (
        event_id string, branch_name string, lane string
      );
      CREATE WIRE JSON CODEC output_ack_codec
        FROM WIRE SCHEMA output_ack_wire TO SCHEMA output_ack_event;
      CREATE SCHEMA output_ack_key (branch_name STRING);
      CREATE PARAMETRIZER output_ack_parametrizer SCHEMA output_ack_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY output_ack_input SCHEMA output_ack_event PARAMETRIZED BY output_ack_parametrizer;
      CREATE RELAY output_ack_joined SCHEMA output_ack_event PARAMETRIZED BY output_ack_parametrizer;
      CREATE RELAY output_ack_first SCHEMA output_ack_event PARAMETRIZED BY output_ack_parametrizer;
      CREATE RELAY output_ack_failed SCHEMA output_ack_event PARAMETRIZED BY output_ack_parametrizer;
      CREATE RELAY output_ack_last SCHEMA output_ack_event PARAMETRIZED BY output_ack_parametrizer;
      CREATE KAFKA CLIENT output_ack_kafka CONFIG {'bootstrap.servers' = '{{kafka_addr}}'};
      CREATE KAFKA TOPIC INGESTOR output_ack_healthy_source
        FROM output_ack_kafka TOPIC 'output_ack_healthy_input_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'output_ack_healthy_group_{{test_id}}' START AT EARLIEST
          <source_mode>
          ON QUIESCE SUSPEND DECODE USING output_ack_codec
        TO output_ack_input INHERIT ALL
          PARAMETRIZED BY output_ack_parametrizer SET branch_name = message.branch_name
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC INGESTOR output_ack_failed_source
        FROM output_ack_kafka TOPIC 'output_ack_failed_input_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'output_ack_failed_group_{{test_id}}' START AT EARLIEST
          <source_mode>
          ON QUIESCE SUSPEND DECODE USING output_ack_codec
        TO output_ack_input INHERIT ALL
          PARAMETRIZED BY output_ack_parametrizer SET branch_name = message.branch_name
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE SCHEMA output_ack_order ( event_id STRING );
      CREATE REORDERER output_ack_combine
        FROM output_ack_input ATTACHED BY SCHEMA output_ack_order INHERIT event_id MAX TIME 1m
          PARAMETRIZED BY output_ack_parametrizer
        TO output_ack_joined INHERIT ALL FLUSH EACH 10s MAX BATCH SIZE 1MiB;
      CREATE JUNCTION output_ack_split
        FROM output_ack_joined ATTACHED PARAMETRIZED BY output_ack_parametrizer
        TO output_ack_first INHERIT ALL WHERE output.lane = 'first' FLUSH IMMEDIATE
        TO output_ack_failed INHERIT ALL WHERE output.lane = 'failed' FLUSH IMMEDIATE
        TO output_ack_last INHERIT ALL WHERE output.lane = 'last' FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER output_ack_first_emitter
        FROM output_ack_first ATTACHED
        TO output_ack_kafka TOPIC 'output_ack_output_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING output_ack_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER output_ack_failed_emitter
        FROM output_ack_failed ATTACHED
        TO output_ack_kafka TOPIC 'output_ack_failed_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING output_ack_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER output_ack_last_emitter
        FROM output_ack_last ATTACHED
        TO output_ack_kafka TOPIC 'output_ack_output_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING output_ack_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the next forward from processor "output_ack_split" to relay "output_ack_failed" in domain "{{domain}}" is refused
    And these Kafka messages are rapidly published to topic "output_ack_failed_input_{{test_id}}"
      """
      {"event_id":"a-failed","branch_name":"a","lane":"failed"}
      {"event_id":"b-failed","branch_name":"b","lane":"failed"}
      """
    And these Kafka messages are rapidly published to topic "output_ack_healthy_input_{{test_id}}"
      """
      {"event_id":"a-first","branch_name":"a","lane":"first"}
      {"event_id":"b-first","branch_name":"b","lane":"first"}
      {"event_id":"a-last","branch_name":"a","lane":"last"}
      {"event_id":"b-last","branch_name":"b","lane":"last"}
      """
    Then the forward from processor "output_ack_split" to relay "output_ack_failed" in domain "{{domain}}" was refused
    And within "30s" the active session observes a server error containing
      """
      junction 'output_ack_split' internal error in domain '{{domain}}': failed to forward output to relay 'output_ack_failed': the fault injector refused the forward
      """
    And within "45s" Kafka consumer group "output_ack_healthy_group_{{test_id}}" next offset for topic "output_ack_healthy_input_{{test_id}}" partition 0 is "at least 4"
    And within "45s" the observed broker receives exactly these payloads
      """
      {"event_id":"a-first","branch_name":"a","lane":"first"}
      {"event_id":"b-first","branch_name":"b","lane":"first"}
      {"event_id":"a-last","branch_name":"a","lane":"last"}
      {"event_id":"b-last","branch_name":"b","lane":"last"}
      """

    Examples:
      | cluster_size | mode_name | source_mode                                                                                    |
      | 1            | ACK       | MODE ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s |
      | 3            | ACK       | MODE ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s |
      | 1            | NO ACK    | MODE NO ACK                                                                                    |
      | 3            | NO ACK    | MODE NO ACK                                                                                    |
