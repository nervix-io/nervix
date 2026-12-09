Feature: Runtime persistence
  Scenario Outline: Persisted rules are reapplied after a full cluster restart
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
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
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        START;
      """
    When the cluster is restarted
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR http_notifications;
      """
    Then the last command output contains
      """
      CREATE HTTP ENDPOINT INGESTOR http_notifications
      """
    Then within "5s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY notifications WHERE (user_id = 901);
      """
    And node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":901}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":901}
      """
    Then within "30s" node "node-1" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (user_id = 901);
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  # With three nodes, the first relay forwards to the reingestor on node-2.
  # The output relay on node-2 then forwards to the subscription on node-1.
  Scenario Outline: Persisted ingestors and reingestors run their planned routes after a full cluster restart
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( tenant STRING, sensor STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, sensor string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_restart_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE IF NOT EXISTS SCHEMA sensor_branch ( sensor STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_restart_sensor SCHEMA sensor_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_restart_tenant;
      CREATE RELAY sensor_readings SCHEMA reading PARAMETRIZED BY by_restart_sensor;
      CREATE VHOST edge http-{{test_id}}-restart-readings.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings
        INHERIT ALL
        PARAMETRIZED BY by_restart_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE REINGESTOR sensor_partition
        FROM readings
        FILTER WHERE input.value > 10
        TO sensor_readings
        INHERIT ALL
        PARAMETRIZED BY by_restart_sensor
        SET sensor = message.sensor
        FLUSH IMMEDIATE;
      CREATE PLACEMENT restart_ingress_owner FOR readings REQUIRE NODES WHERE node.name = 'node-1';
      CREATE PLACEMENT restart_sensor_owner FOR sensor_partition, sensor_readings REQUIRE NODES WHERE node.name = '<sensor_node>';
      START;
      """
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION sensor_readings_subscription TO sensor_readings;
      """
    When http payload is posted to host "http-{{test_id}}-restart-readings.example.com" path "/readings"
      """
      {"tenant":"acme","sensor":"warmup","value":11}
      """
    Then the relay subscription receives a payload within "10s" after it was published
      """
      key={"sensor":"warmup"} payload={"sensor":"warmup","tenant":"acme","value":11}
      """
    When http payload is posted to host "http-{{test_id}}-restart-readings.example.com" path "/readings"
      """
      {"tenant":"acme","sensor":"dropped","value":1}
      """
    Then the relay subscription does not receive a payload containing fragments within "3s"
      """
      "sensor":"dropped"
      """
    When http payload is posted to host "http-{{test_id}}-restart-readings.example.com" path "/readings"
      """
      {"tenant":"beta","sensor":"kept","value":20}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"sensor":"kept"} payload={"sensor":"kept","tenant":"beta","value":20}
      """

    Examples:
      | cluster_size | replica_count | sensor_node |
      | 1            | 0             | node-1      |
      | 3            | 0             | node-2      |

  Scenario Outline: Persisted models reload from the on-disk tables a node flushed them into
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( tenant STRING, sensor STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, sensor string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_flushed_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE IF NOT EXISTS SCHEMA sensor_branch ( sensor STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_flushed_sensor SCHEMA sensor_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_flushed_tenant;
      CREATE RELAY sensor_readings SCHEMA reading PARAMETRIZED BY by_flushed_sensor;
      CREATE VHOST edge http-{{test_id}}-flushed-readings.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings
        INHERIT ALL
        PARAMETRIZED BY by_flushed_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE REINGESTOR sensor_partition
        FROM readings
        FILTER WHERE input.value > 10
        TO sensor_readings
        INHERIT ALL
        PARAMETRIZED BY by_flushed_sensor
        SET sensor = message.sensor
        FLUSH IMMEDIATE;
      START;
      """
    When the cluster is restarted from state its nodes moved into on-disk tables
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE REINGESTOR sensor_partition;
      """
    Then the last command output contains
      """
      CREATE REINGESTOR sensor_partition
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION sensor_readings_subscription TO sensor_readings;
      """
    Then within "10s" repeatedly posting http payload to host "http-{{test_id}}-flushed-readings.example.com" path "/readings" yields a relay subscription payload
      """
      {"tenant":"acme","sensor":"warmup","value":11}
      """
    When http payload is posted to host "http-{{test_id}}-flushed-readings.example.com" path "/readings"
      """
      {"tenant":"beta","sensor":"kept","value":20}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"sensor":"kept"} | "tenant":"beta" | "value":20
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
