Feature: Memory pressure

  @memory_pressure_pause @deloxide_stress
  Scenario Outline: Memory high watermark pauses scheduled ingestors
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And memory pressure is configured with high watermark "1B" and low watermark "0B"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_memory_pressure_source SCHEMA user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_memory_pressure_source;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT memory_pressure_ingress
        ON edge
        PATH '/memory-pressure';
      CREATE HTTP ENDPOINT INGESTOR memory_pressure_ingestor
        FROM memory_pressure_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 3s DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_memory_pressure_source
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        START;
      """
    Then within "5s" node "node-1" eventually reports describe ingestor "memory_pressure_ingestor" as "status: quiesced"
    And within "5s" node "node-1" eventually reports describe ingestor "memory_pressure_ingestor" as "quiesce: REJECT RETRY AFTER 3s"
    And within "5s" node "node-1" eventually reports describe ingestor "memory_pressure_ingestor" as "quiesce state: memory pressure"
    And within "5s" node "node-1" eventually reports describe ingestor "memory_pressure_ingestor" as "memory-backpressure: active"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/memory-pressure" and fails
      """
      {"user_id":1}
      """
    Then within "5s" node "node-1" eventually reports describe ingestor "memory_pressure_ingestor" as "nervix_ingestor_quiesce_rejected_total"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
