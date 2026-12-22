Feature: Iceberg emission
  Scenario Outline: Iceberg catalog and object storage resolve through the node DNS fixture
    Given MQTT is running
    And Iceberg dependencies are running
    And cluster peers are addressed by "DNS names"
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "dns_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/dns_notifications_{{test_id}}" with columns
      """
      user_id I64
      """
    And the Iceberg endpoints are published under fixture DNS
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When the DNS fixture answers "iceberg-catalog.nervix.test" with "name not found"
    And these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_ingress CONFIG {
        'addr' = '{{mqtt_addr}}',
        'client_id' = 'nervix-cucumber-iceberg-dns-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
      FROM mqtt_ingress TOPIC 'iceberg_dns_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
      ON QUIESCE DROP DECODE USING notification_codec
      TO notifications
      INHERIT ALL
      UNPARAMETRIZED
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE S3 CLIENT s3_main CONFIG {
        'endpoint' = '{{rustfs_dns_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG {
        'uri' = '{{iceberg_rest_dns_addr}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications TO s3_main TABLE 'dns_notifications_{{test_id}}' NAMESPACE '{{domain}}'
      LOCATION 's3://nervix-iceberg/tables/dns_notifications_{{test_id}}'
      CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "iceberg_notifications" on the leader node contains
      """
      resolving 'iceberg-catalog.nervix.test' failed: the name does not exist
      """
    Given the Iceberg endpoints are published under fixture DNS
    When the DNS fixture answers "iceberg-objects.nervix.test" with "name not found"
    And MQTT message is published to topic "iceberg_dns_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "30s" DESCRIBE EMITTER "iceberg_notifications" on the leader node contains
      """
      resolving 'iceberg-objects.nervix.test' failed: the name does not exist
      """
    Given the Iceberg endpoints are published under fixture DNS
    Then the Iceberg table "dns_notifications_{{test_id}}" eventually contains a row
      """
      {"user_id":42}
      """
    And within "5s" DESCRIBE EMITTER "iceberg_notifications" on the leader node contains
      """
      data file target: 512MiB
      """
    And the DNS fixture eventually receives Iceberg catalog and object-store questions

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Iceberg emitter accepts GCS object storage configuration
    Given GCS is running
    And Iceberg dependencies are running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;

      CREATE GCS CLIENT gcs_main
        CONFIG {
          'service_path' = '{{gcs_addr}}',
          'no_auth' = true
        };

      CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_rest_addr}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };

      CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications TO gcs_main TABLE 'gcs_notifications_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 'gs://nervix-iceberg/tables/gcs_notifications_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      SHOW CREATE EMITTER iceberg_notifications;
      """
    Then the last command output contains
      """
      TO gcs_main TABLE 'gcs_notifications_{{test_id}}'
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: An Iceberg GCS client signs its object requests and reports rejected credentials
    Given HTTP receiver "gcs_catalog" is running
    And HTTP receiver "gcs_objects" is running
    And HTTP receiver "gcs_catalog" answers requests for "/v1/config" with 'respond 200; header Content-Type: application/json; body {"defaults":{},"overrides":{}}'
    And HTTP receiver "gcs_catalog" answers requests for "/v1/namespaces/{{domain}}/tables/events" with 'respond 200; header Content-Type: application/json; body {"metadata-location":"gs://nervix-gcs/tables/events/metadata/00000-6f0a3c0e-0d5b-4f0e-9a43-3a1c2b4d5e6f.metadata.json","metadata":{"format-version":2,"table-uuid":"6f0a3c0e-0d5b-4f0e-9a43-3a1c2b4d5e6f","location":"gs://nervix-gcs/tables/events","last-sequence-number":0,"last-updated-ms":1767225600000,"last-column-id":1,"current-schema-id":0,"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"user_id","required":false,"type":"long"}]}],"default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"last-partition-id":999,"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}],"properties":{},"current-snapshot-id":-1,"refs":{},"snapshots":[],"snapshot-log":[],"metadata-log":[]},"config":{}}'
    And HTTP receiver "gcs_catalog" answers unscripted requests with "respond 503"
    And HTTP receiver "gcs_objects" answers unscripted requests with "respond 401"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge iceberg-gcs-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notification_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notification_input
        FROM notification_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE GCS CLIENT gcs_main CONFIG {
        'service_path' = '{{http_receiver.gcs_objects}}',
        'token' = 'fixture-token',
        'no_auth' = false
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG {
        'uri' = '{{http_receiver.gcs_catalog}}'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_output FROM notifications
        TO gcs_main TABLE 'events' NAMESPACE '{{domain}}'
        LOCATION 'gs://nervix-gcs/tables/events'
        CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 5s
        VALUES { 'user_id' = input.user_id }
        FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "iceberg_output" on the leader node contains
      """
      status: OK
      """
    When http payload is posted to host "iceberg-gcs-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":43}
      """
    Then HTTP receiver "gcs_objects" eventually receives at least 1 request
    And HTTP receiver "gcs_objects" request 1 has header "authorization" with value "Bearer fixture-token"
    And within "20s" DESCRIBE EMITTER "iceberg_output" on the leader node contains
      """
      misconfigured: failed to commit Iceberg staged batches
      """
    And the last command output contains
      """
      failed to write Iceberg data files
      """
    And the last command output contains
      """
      status: 401
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @domain_execution_time
  Scenario Outline: Iceberg VALUES errors reject only the poison record before staging
    Given MQTT is running
    And Iceberg dependencies are running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "values_error_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/values_error_notifications_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      clock_class STRING
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        denominator I64,
        action STRING
      );
      CREATE SCHEMA emitter_error (
        error_code STRING,
        error_operation STRING,
        source_user_id I64
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        denominator integer,
        action string
      );
      CREATE WIRE JSON CODEC notification_codec
      FROM WIRE SCHEMA notification_wire
      TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY emitter_errors SCHEMA emitter_error UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_ingress
      CONFIG {
        'addr' = '{{mqtt_addr}}',
        'client_id' = 'nervix-cucumber-iceberg-values-error-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
      FROM mqtt_ingress TOPIC 'iceberg_values_error_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
      ON QUIESCE DROP DECODE USING notification_codec
      TIMESTAMP NOW
      TO notifications
      INHERIT ALL
      UNPARAMETRIZED
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE S3 CLIENT s3_main
      CONFIG {
        'endpoint' = '{{rustfs_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog
      CONFIG {
        'uri' = '{{iceberg_rest_addr}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_notifications
      FROM notifications
      TO s3_main TABLE 'values_error_notifications_{{test_id}}' NAMESPACE '{{domain}}'
      LOCATION 's3://nervix-iceberg/tables/values_error_notifications_{{test_id}}'
      CATALOG iceberg_catalog
      COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES {
        'user_id' = input.user_id / input.denominator,
        'action' = LOWER(input.action),
        'clock_class' = CASE
          WHEN now() < (PARSE::< DATETIME >('2001-01-01T00:00:00Z')) THEN 'historical'
          ELSE 'physical'
        END
      } FLUSH EACH 100ms MAX BATCH SIZE 1MiB
      ON ANY ERROR SEND TO emitter_errors
      SET error_code = error.class,
          error_operation = error.operation,
          source_user_id = input.user_id;
      CREATE SUBSCRIPTION emitter_errors_subscription TO emitter_errors;
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    When these MQTT messages are rapidly published to topic "iceberg_values_error_in_{{test_id}}"
      """
      {"user_id":10,"denominator":2,"action":"HEALTHY_A"}
      {"user_id":11,"denominator":0,"action":"POISON"}
      {"user_id":12,"denominator":3,"action":"HEALTHY_B"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      "error_code":"evaluation","error_operation":"values","source_user_id":11
      """
    And the relay subscription does not receive a payload within "1s"
    And the Iceberg table "values_error_notifications_{{test_id}}" eventually contains a row
      """
      {"user_id":5,"action":"healthy_a","clock_class":"historical"}
      """
    And the Iceberg table "values_error_notifications_{{test_id}}" eventually contains a row
      """
      {"user_id":4,"action":"healthy_b","clock_class":"historical"}
      """
    And the Iceberg table "values_error_notifications_{{test_id}}" does not contain a row within "1s"
      """
      {"action":"poison"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Iceberg emitter accepts Azure Blob object storage configuration
    Given Azure Blob is running
    And Iceberg dependencies are running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;

      CREATE AZURE_BLOB CLIENT azure_main
        CONFIG {
          'account_name' = 'devstoreaccount1',
          'account_key' = 'local-key'
        };

      CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_rest_addr}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };

      CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications TO azure_main TABLE 'azure_notifications_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 'wasb://nervix-iceberg@input.input.input.input.net/tables/azure_notifications_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      SHOW CREATE EMITTER iceberg_notifications;
      """
    Then the last command output contains
      """
      TO azure_main TABLE 'azure_notifications_{{test_id}}'
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Iceberg emitter flushes a disk-backed batch to S3
    Given MQTT is running
    And Iceberg dependencies are running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/notifications_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      created_at DATETIME
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING,
        created_at DATETIME
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string,
        created_at string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification
        ENCODE created_at AS RFC3339;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-iceberg-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'iceberg_notifications_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
        CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_rest_addr}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };
        CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications TO s3_main TABLE 'notifications_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/notifications_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action, 'created_at' = input.created_at } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    And MQTT message is published to topic "iceberg_notifications_in_{{test_id}}"
      """
      {"user_id":42,"action":"OPEN","created_at":"2026-06-04T00:00:00.123456Z"}
      """
    Then the Iceberg table "notifications_{{test_id}}" eventually contains a row
      """
      {"user_id":42,"action":"OPEN"}
      """
    When MQTT message is published to topic "iceberg_notifications_in_{{test_id}}"
      """
      {"user_id":42,"action":"CLOSE","created_at":"2026-06-04T00:00:01.123456Z"}
      """
    Then the Iceberg table "notifications_{{test_id}}" eventually contains a row
      """
      {"user_id":42,"action":"CLOSE"}
      """
    And the Iceberg table "notifications_{{test_id}}" metadata does not contain "timestamptz_ns"
    And the object storage path "s3://nervix-iceberg/catalogs/notifications_{{test_id}}.catalog.json" does not exist

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: An Iceberg emitter that declares BATCH commits every row at its data-file and commit boundaries
    Given Iceberg dependencies are running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "batched_{{test_id}}" exists at "s3://nervix-iceberg/tables/batched_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
      CREATE WIRE JSON CODEC notification_codec
      FROM WIRE SCHEMA notification_wire
      TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge iceberg-batch-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notification_ingress
      ON edge
      PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notification_ingestor
      FROM notification_ingress MODE NO ACK
      ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
      TO notifications
      INHERIT ALL
      UNPARAMETRIZED
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE S3 CLIENT s3_main
      CONFIG {
        'endpoint' = '{{rustfs_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog
      CONFIG {
        'uri' = '{{iceberg_rest_addr}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications TO s3_main TABLE 'batched_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/batched_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action } BATCH MAX MESSAGES 2 MAX SIZE 1MiB
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    When http payload is posted to host "iceberg-batch-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":41,"action":"OPEN"}
      """
    And http payload is posted to host "iceberg-batch-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":42,"action":"UPDATE"}
      """
    And http payload is posted to host "iceberg-batch-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":43,"action":"CLOSE"}
      """
    Then the Iceberg table "batched_{{test_id}}" eventually contains a row
      """
      {"user_id":41,"action":"OPEN"}
      """
    And the Iceberg table "batched_{{test_id}}" eventually contains a row
      """
      {"user_id":42,"action":"UPDATE"}
      """
    And the Iceberg table "batched_{{test_id}}" eventually contains a row
      """
      {"user_id":43,"action":"CLOSE"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @iceberg_batch_bounds @deloxide_stress @emitter_payload_observations
  Scenario Outline: Iceberg BATCH MAX MESSAGES rolls one produced row batch into bounded data files
    Given Iceberg dependencies are running
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "row_bounded_{{test_id}}" exists at "s3://nervix-iceberg/tables/row_bounded_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification (user_id I64, action STRING);
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR notifications_in
        FROM SCHEMA notification
          MODE ACK SEQUENTIAL ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE S3 CLIENT s3_main CONFIG {
        'endpoint' = '{{rustfs_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG {
        'uri' = '{{iceberg_rest_addr}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications
        TO s3_main TABLE 'row_bounded_{{test_id}}' NAMESPACE '{{domain}}'
        LOCATION 's3://nervix-iceberg/tables/row_bounded_{{test_id}}'
        CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { 'user_id' = input.user_id, 'action' = input.action }
        BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And client "app" is connected to node "node-1"
    When client "app" opens producer "input" on ingestor "notifications_in" expecting fields "user_id I64, action STRING"
    And producer "input" submits batch "rows" with rows
      | user_id | action |
      | 41      | open   |
      | 42      | update |
      | 43      | close  |
      | 44      | done   |
    Then within "30s" the Iceberg table "row_bounded_{{test_id}}" has 2 data files holding 4 rows, each with at most 2 rows and 1048576 bytes
    And within "30s" DESCRIBE EMITTER "iceberg_notifications" on the leader node contains
      """
      batch container: Parquet data file
      """
    And within "30s" DESCRIBE EMITTER "iceberg_notifications" on the leader node contains
      """
      payloads: 2 source_messages=4
      """
    And the last command output owner is saved as placeholder "metrics_owner"
    And node "{{metrics_owner}}" observability metric "nervix_emitter_payload_encoded_bytes_total" with labels eventually reaches at least 1
      """
      emitter="iceberg_notifications"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @iceberg_batch_bounds @deloxide_stress
  Scenario Outline: Iceberg BATCH MAX SIZE rolls Parquet files and rejects an oversized row
    Given Iceberg dependencies are running
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "byte_bounded_{{test_id}}" exists at "s3://nervix-iceberg/tables/byte_bounded_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification (user_id I64, action STRING);
      CREATE SCHEMA emitter_error (error_code STRING, error_operation STRING, source_user_id I64);
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY emitter_errors SCHEMA emitter_error UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR notifications_in
        FROM SCHEMA notification
          MODE ACK SEQUENTIAL ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE S3 CLIENT s3_main CONFIG {
        'endpoint' = '{{rustfs_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG {
        'uri' = '{{iceberg_rest_addr}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications
        TO s3_main TABLE 'byte_bounded_{{test_id}}' NAMESPACE '{{domain}}'
        LOCATION 's3://nervix-iceberg/tables/byte_bounded_{{test_id}}'
        CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { 'user_id' = input.user_id, 'action' = input.action }
        BATCH MAX MESSAGES 10 MAX SIZE 3KiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON ANY ERROR SEND TO emitter_errors
          SET error_code = error.class,
              error_operation = error.operation,
              source_user_id = input.user_id;
      CREATE SUBSCRIPTION emitter_errors_subscription TO emitter_errors;
      START;
      """
    And client "app" is connected to node "node-1"
    When client "app" opens producer "input" on ingestor "notifications_in" expecting fields "user_id I64, action STRING"
    # One source batch has two incompressible 1800-byte values and one 8192-byte value.
    # Each of the first two fits a 3 KiB Parquet file, while both together and the last alone do not.
    And producer "input" submits Iceberg file-bound batch "rows"
    Then within "30s" the Iceberg table "byte_bounded_{{test_id}}" has 2 data files holding 2 rows, each with at most 10 rows and 3072 bytes
    And within "30s" the relay subscription receives a payload
      """
      "error_code":"limit","error_operation":"encode","source_user_id":43
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @iceberg_batch_carriers
  Scenario Outline: An Iceberg emitter commits the carriers of one flush in one commit, in data files within its BATCH limits
    Given Iceberg dependencies are running
    And temporary files use a custom temp directory
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "carriers_{{test_id}}" exists at "s3://nervix-iceberg/tables/carriers_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And the Iceberg REST catalog is reached through a gate that holds every commit to table "carriers_{{test_id}}"
    # Each submitted batch reaches the emitter as a carrier of its own two rows, unless the ingestor
    # joins it with a neighbour into a larger carrier, and the emitter's flush releases all six rows
    # to it in one write. However the rows arrive, BATCH MAX MESSAGES 2 divides them into three
    # data files of two rows and the default writes one data file.
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification (user_id I64, action STRING);
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR notifications_in
        FROM SCHEMA notification
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE S3 CLIENT s3_main CONFIG {
        'endpoint' = '{{rustfs_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG {
        'uri' = '{{iceberg_catalog_gate}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_carriers FROM notifications
        TO s3_main TABLE 'carriers_{{test_id}}' NAMESPACE '{{domain}}'
        LOCATION 's3://nervix-iceberg/tables/carriers_{{test_id}}'
        CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { 'user_id' = input.user_id, 'action' = input.action }
        <batch>
        FLUSH EACH 20s MAX BATCH SIZE 1MiB;
      START;
      """
    And client "app" is connected to node "node-1"
    When client "app" opens producer "input" on ingestor "notifications_in" expecting fields "user_id I64, action STRING"
    And producer "input" submits batch "first" with rows
      | user_id | action |
      | 61      | open   |
      | 62      | open   |
    And producer "input" submits batch "second" with rows
      | user_id | action |
      | 63      | update |
      | 64      | update |
    And producer "input" submits batch "third" with rows
      | user_id | action |
      | 65      | close  |
      | 66      | close  |
    # The flush cadence starts with the first carrier and releases every one of them together.
    Then within "10s" DESCRIBE EMITTER "iceberg_carriers" on the leader node reports "messages_total" "received" relay "notifications" totalling "6"
    # The write stages every carrier in one staging file, and the commit that publishes them holds
    # their acknowledgements until the catalog has every row.
    And within "60s" the Iceberg catalog gate holds a commit
    And the temp directory holds 1 Iceberg staging files
    And batch "first" remains pending for "1s"
    When the Iceberg catalog gate passes every commit
    Then batch "first" completes
    And batch "second" completes
    And batch "third" completes
    And within "60s" the Iceberg table "carriers_{{test_id}}" has <files> data files holding 6 rows, each with at most <file_rows> rows and 1048576 bytes
    And the latest commit to the Iceberg table "carriers_{{test_id}}" appended <files> data files holding 6 rows
    And within "30s" the Iceberg table "carriers_{{test_id}}" holds exactly these rows
      """
      {"user_id":61,"action":"open"}
      {"user_id":62,"action":"open"}
      {"user_id":63,"action":"update"}
      {"user_id":64,"action":"update"}
      {"user_id":65,"action":"close"}
      {"user_id":66,"action":"close"}
      """
    And within "30s" DESCRIBE EMITTER "iceberg_carriers" on the leader node reports "messages_total" "sent" relay "notifications" totalling "6"
    # The commit returned every byte it charged to the bulk memory class for the staged rows.
    And within "30s" every node reserves only the bulk memory the scenario holds

    Examples:
      | cluster_size | batch                              | files | file_rows |
      | 1            | BATCH MAX MESSAGES 2 MAX SIZE 1MiB | 3     | 2         |
      | 3            | BATCH MAX MESSAGES 2 MAX SIZE 1MiB | 3     | 2         |
      | 1            |                                    | 1     | 6         |
      | 3            |                                    | 1     | 6         |

  # A timestamptz column holds whole microseconds, so an instant with finer digits, at any depth of a
  # nested list, refuses its row before the write instead of losing those digits.
  @store_encodings
  Scenario Outline: An Iceberg emitter stores nested datetime lists of whole microseconds and refuses a row holding a finer instant
    Given MQTT is running
    And Iceberg dependencies are running
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "nested_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/nested_notifications_{{test_id}}" with columns
      """
      user_id I64
      observed <table_type>
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (user_id I64, observed <nested_type>);
      CREATE SCHEMA emitter_error (user_id I64, error_class STRING, error_operation STRING, error_message STRING);
      CREATE RELAY emitter_errors SCHEMA emitter_error UNPARAMETRIZED;
      CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_ingress CONFIG {
        'addr' = '{{mqtt_addr}}',
        'client_id' = 'nervix-cucumber-iceberg-nested-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
      FROM mqtt_ingress TOPIC 'iceberg_nested_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
      ON QUIESCE DROP DECODE USING notification_codec
      TO notifications INHERIT ALL UNPARAMETRIZED
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE S3 CLIENT s3_main CONFIG {
        'endpoint' = '{{rustfs_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG {
        'uri' = '{{iceberg_rest_addr}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications TO s3_main TABLE 'nested_notifications_{{test_id}}' NAMESPACE '{{domain}}'
      LOCATION 's3://nervix-iceberg/tables/nested_notifications_{{test_id}}'
      CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'observed' = input.observed } FLUSH EACH 100ms MAX BATCH SIZE 1MiB
      ON ANY ERROR SEND TO emitter_errors
      SET user_id = input.user_id, error_class = error.class, error_operation = error.operation,
          error_message = error.message;
      CREATE SUBSCRIPTION emitter_errors_subscription TO emitter_errors;
      START;
      """
    And MQTT message is published to topic "iceberg_nested_in_{{test_id}}"
      """
      {"user_id":42,"observed":[["1970-01-01T00:00:00.000001Z","1969-12-31T23:59:59.999999Z"],["1970-01-01T00:00:01.000001Z"]]}
      """
    And MQTT message is published to topic "iceberg_nested_in_{{test_id}}"
      """
      {"user_id":43,"observed":[["1970-01-01T00:00:00.000002Z"],["1970-01-01T00:00:01.000001999Z"]]}
      """
    Then the Iceberg table "nested_notifications_{{test_id}}" eventually contains a row
      """
      {"user_id":42,"observed":[[1,-1],[1000001]]}
      """
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "user_id":43 | "error_class":"validation" | "error_operation":"values" | "error_message":"ICEBERG VALUES key 'observed' holds a DATETIME finer than whole microseconds, which the store does not hold"
      """
    And the Iceberg table "nested_notifications_{{test_id}}" does not contain a row within "2s"
      """
      {"user_id":43}
      """

    Examples:
      | cluster_size | table_type           | nested_type        |
      | 1            | LIST<LIST<DATETIME>> | VEC<VEC<DATETIME>> |
      | 3            | LIST<LIST<DATETIME>> | VEC<VEC<DATETIME>> |

  @iceberg_provisioning
  Scenario Outline: An Iceberg emitter reports the catalog namespace and then the table it lacks until an operator provisions them
    Given Iceberg dependencies are running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
      CREATE WIRE JSON CODEC notification_codec
      FROM WIRE SCHEMA notification_wire
      TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge iceberg-provisioning-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notification_ingress
      ON edge
      PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notification_ingestor
      FROM notification_ingress MODE NO ACK
      ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
      TO notifications
      INHERIT ALL
      UNPARAMETRIZED
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE S3 CLIENT s3_main
      CONFIG {
        'endpoint' = '{{rustfs_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog
      CONFIG {
        'uri' = '{{iceberg_rest_addr}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications TO s3_main TABLE 'pending_{{test_id}}' NAMESPACE 'Pending_{{test_id}}.Events' LOCATION 's3://nervix-iceberg/tables/pending_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'user_id' = input.user_id, 'action' = input.action }
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And http payload is posted to host "iceberg-provisioning-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":51,"action":"BEFORE"}
      """
    Then within "30s" DESCRIBE EMITTER "iceberg_notifications" on the leader node contains
      """
      misconfigured: namespace 'Pending_{{test_id}}.Events' does not exist
      """
    When the operator provisions Iceberg namespace "Pending_{{test_id}}.Events"
    Then within "30s" DESCRIBE EMITTER "iceberg_notifications" on the leader node contains
      """
      misconfigured: table 'Pending_{{test_id}}.Events.pending_{{test_id}}' does not exist
      """
    When the operator provisions Iceberg table "pending_{{test_id}}" in namespace "Pending_{{test_id}}.Events" at "s3://nervix-iceberg/tables/pending_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And http payload is posted to host "iceberg-provisioning-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":52,"action":"AFTER"}
      """
    Then the Iceberg table "pending_{{test_id}}" in namespace "Pending_{{test_id}}.Events" eventually contains a row
      """
      {"user_id":51,"action":"BEFORE"}
      """
    And the Iceberg table "pending_{{test_id}}" in namespace "Pending_{{test_id}}.Events" eventually contains a row
      """
      {"user_id":52,"action":"AFTER"}
      """
    And within "30s" DESCRIBE EMITTER "iceberg_notifications" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Iceberg emitter refuses a mapped column the table cannot write at open
    Given Iceberg dependencies are running
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "incompatible_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/incompatible_notifications_{{test_id}}" with columns
      """
      user_id I64
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (user_id STRING);
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE S3 CLIENT s3_main CONFIG {
        'endpoint' = '{{rustfs_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG {
        'uri' = '{{iceberg_rest_addr}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications DETACHED TO s3_main TABLE 'incompatible_notifications_{{test_id}}' NAMESPACE '{{domain}}'
      LOCATION 's3://nervix-iceberg/tables/incompatible_notifications_{{test_id}}'
      CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "iceberg_notifications" on the leader node contains
      """
      misconfigured: table '{{domain}}.incompatible_notifications_{{test_id}}' cannot be used as configured
      """
    And the last command output contains
      """
      mapped column 'user_id' has Iceberg type string, but the table requires long
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An Iceberg emitter writes each mapped column into the table column of its name and null into each optional column VALUES leaves out
    Given MQTT is running
    And Iceberg dependencies are running
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "by_name_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/by_name_notifications_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      note STRING
      attempts I32
      readings <readings_column_type>
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (user_id I64, action STRING, attempts U16, readings <readings_type>);
      CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_ingress CONFIG {
        'addr' = '{{mqtt_addr}}',
        'client_id' = 'nervix-cucumber-iceberg-by-name-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
      FROM mqtt_ingress TOPIC 'iceberg_by_name_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
      ON QUIESCE DROP DECODE USING notification_codec
      TO notifications INHERIT ALL UNPARAMETRIZED
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE S3 CLIENT s3_main CONFIG {
        'endpoint' = '{{rustfs_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG {
        'uri' = '{{iceberg_rest_addr}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications TO s3_main TABLE 'by_name_notifications_{{test_id}}' NAMESPACE '{{domain}}'
      LOCATION 's3://nervix-iceberg/tables/by_name_notifications_{{test_id}}'
      CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
      VALUES { 'readings' = input.readings, 'action' = input.action, 'attempts' = input.attempts, 'user_id' = input.user_id }
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And MQTT message is published to topic "iceberg_by_name_in_{{test_id}}"
      """
      {"user_id":42,"action":"OPEN","attempts":3,"readings":[7,8]}
      """
    Then the Iceberg table "by_name_notifications_{{test_id}}" eventually contains a row
      """
      {"user_id":42,"action":"OPEN","note":null,"attempts":3,"readings":[7,8]}
      """

    Examples:
      | cluster_size | readings_column_type | readings_type |
      | 1            | LIST<I64>            | ARRAY<I64, 2> |
      | 3            | LIST<I64>            | ARRAY<I64, 2> |

  Scenario Outline: An Iceberg emitter refuses at open a required table column that VALUES could leave without a value
    Given Iceberg dependencies are running
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "required_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/required_notifications_{{test_id}}" with columns
      """
      user_id I64 REQUIRED
      action STRING
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (user_id <user_id_type>, action STRING);
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE S3 CLIENT s3_main CONFIG {
        'endpoint' = '{{rustfs_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG {
        'uri' = '{{iceberg_rest_addr}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications DETACHED TO s3_main TABLE 'required_notifications_{{test_id}}' NAMESPACE '{{domain}}'
      LOCATION 's3://nervix-iceberg/tables/required_notifications_{{test_id}}'
      CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
      VALUES { <values> }
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "iceberg_notifications" on the leader node contains
      """
      <refusal>
      """

    Examples:
      | cluster_size | user_id_type | values                                             | refusal                                                                                         |
      | 1            | I64          | 'action' = input.action                            | table column 'user_id' is required, but VALUES does not map it                                  |
      | 3            | I64          | 'action' = input.action                            | table column 'user_id' is required, but VALUES does not map it                                  |
      | 1            | I64 OPTIONAL | 'user_id' = input.user_id, 'action' = input.action | table column 'user_id' is required, but the VALUES expression mapped into it can produce a null |
      | 3            | I64 OPTIONAL | 'user_id' = input.user_id, 'action' = input.action | table column 'user_id' is required, but the VALUES expression mapped into it can produce a null |

  Scenario Outline: Iceberg emitters use explicitly provisioned catalog tables
    Given MQTT is running
    And Iceberg dependencies are running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "namespace_notifications_a_{{test_id}}" exists at "s3://nervix-iceberg/tables/namespace_notifications_a_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And Iceberg table "namespace_notifications_b_{{test_id}}" exists at "s3://nervix-iceberg/tables/namespace_notifications_b_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And Iceberg table "namespace_notifications_c_{{test_id}}" exists at "s3://nervix-iceberg/tables/namespace_notifications_c_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And Iceberg table "namespace_notifications_d_{{test_id}}" exists at "s3://nervix-iceberg/tables/namespace_notifications_d_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-iceberg-namespace-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'iceberg_namespace_notifications_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
        CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_rest_addr}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };
        CREATE ICEBERG TABLE EMITTER iceberg_notifications_a FROM notifications TO s3_main TABLE 'namespace_notifications_a_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/namespace_notifications_a_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE ICEBERG TABLE EMITTER iceberg_notifications_b FROM notifications TO s3_main TABLE 'namespace_notifications_b_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/namespace_notifications_b_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE ICEBERG TABLE EMITTER iceberg_notifications_c FROM notifications TO s3_main TABLE 'namespace_notifications_c_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/namespace_notifications_c_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE ICEBERG TABLE EMITTER iceberg_notifications_d FROM notifications TO s3_main TABLE 'namespace_notifications_d_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/namespace_notifications_d_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    And MQTT message is published to topic "iceberg_namespace_notifications_in_{{test_id}}"
      """
      {"user_id":46,"action":"NAMESPACE"}
      """
    Then the Iceberg table "namespace_notifications_a_{{test_id}}" eventually contains a row
      """
      {"user_id":46,"action":"NAMESPACE"}
      """
    And the Iceberg table "namespace_notifications_b_{{test_id}}" eventually contains a row
      """
      {"user_id":46,"action":"NAMESPACE"}
      """
    And the Iceberg table "namespace_notifications_c_{{test_id}}" eventually contains a row
      """
      {"user_id":46,"action":"NAMESPACE"}
      """
    And the Iceberg table "namespace_notifications_d_{{test_id}}" eventually contains a row
      """
      {"user_id":46,"action":"NAMESPACE"}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Iceberg emitter stages batches under the configured temp directory
    Given MQTT is running
    And Iceberg dependencies are running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And temporary files use a custom temp directory
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "temp_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/temp_notifications_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-iceberg-temp-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'iceberg_temp_notifications_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
        CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_rest_addr}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };
        CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications TO s3_main TABLE 'temp_notifications_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/temp_notifications_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 10s MAX SIZE 512MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    And MQTT message is published to topic "iceberg_temp_notifications_in_{{test_id}}"
      """
      {"user_id":44,"action":"STAGED"}
      """
    Then the temp directory eventually contains an Iceberg staging file
    And the temp directory does not contain an Iceberg Parquet staging file
    And the Iceberg table "temp_notifications_{{test_id}}" does not contain a row within "500ms"
      """
      {"user_id":44,"action":"STAGED"}
      """
    Then the Iceberg table "temp_notifications_{{test_id}}" eventually contains a row
      """
      {"user_id":44,"action":"STAGED"}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  @planned-graceful-handoff
  Scenario Outline: Iceberg emitter commits staged IPC batches during graceful shutdown
    Given MQTT is running
    And Iceberg dependencies are running
    Given graceful shutdown drain is enabled
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And temporary files use a custom temp directory
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "shutdown_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/shutdown_notifications_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-iceberg-shutdown-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'iceberg_shutdown_notifications_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
        CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_rest_addr}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };
        CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications TO s3_main TABLE 'shutdown_notifications_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/shutdown_notifications_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 1h MAX SIZE 512MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action } <batch> FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    And MQTT message is published to topic "iceberg_shutdown_notifications_in_{{test_id}}"
      """
      {"user_id":46,"action":"SHUTDOWN_STAGED"}
      """
    Then the temp directory eventually contains an Iceberg staging file
    And the Iceberg table "shutdown_notifications_{{test_id}}" does not contain a row within "500ms"
      """
      {"user_id":46,"action":"SHUTDOWN_STAGED"}
      """
    When all nodes are gracefully stopped
    Then the Iceberg table "shutdown_notifications_{{test_id}}" eventually contains a row
      """
      {"user_id":46,"action":"SHUTDOWN_STAGED"}
      """

    Examples:
      | cluster_size | replica_count | batch                              |
      | 1            | 0             |                                    |
      | 3            | 0             |                                    |
      | 1            | 0             | BATCH MAX MESSAGES 2 MAX SIZE 1MiB |
      | 3            | 0             | BATCH MAX MESSAGES 2 MAX SIZE 1MiB |

  Scenario Outline: Iceberg emitter distinguishes refused catalog access from a catalog outage
    Given MQTT is running
    And Iceberg dependencies are running
    And HTTP receiver "broken_catalog" is running
    And HTTP receiver "broken_catalog" answers requests for "/v1/config" with 'respond 200; header Content-Type: application/json; body {"defaults":{},"overrides":{}}'
    And HTTP receiver "broken_catalog" answers unscripted requests with "respond <status>"
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
        CREATE SCHEMA failed_notification (user_id I64, external_code STRING OPTIONAL);
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
        CREATE RELAY failed_notifications SCHEMA failed_notification UNPARAMETRIZED;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-iceberg-init-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'iceberg_init_notifications_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
        CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{http_receiver.broken_catalog}}'
        };
        CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications DETACHED TO s3_main TABLE 'init_notifications_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/init_notifications_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 2s GIVE UP AFTER 5s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON ANY ERROR SEND TO failed_notifications
          SET user_id = input.user_id, external_code = error.external_code;
        CREATE SUBSCRIPTION failed_notifications_subscription TO failed_notifications;
        START;
      """
    Then within "30s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      ready: true
      """
    When MQTT message is published to topic "iceberg_init_notifications_in_{{test_id}}"
      """
      {"user_id":45,"action":"INIT"}
      """
    Then within "30s" DESCRIBE EMITTER "iceberg_notifications" on the leader node contains
      """
      <error_class> <table_diagnostic>
      """
    And the last command output contains
      """
      <catalog_answer>
      """
    And HTTP receiver "broken_catalog" eventually receives at least 2 requests
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      "user_id":45 | "external_code":"<status>"
      """

    Examples:
      | cluster_size | replica_count | status | error_class      | table_diagnostic                                                        | catalog_answer          |
      | 1            | 0             | 401    | misconfigured:   | access to table '{{domain}}.init_notifications_{{test_id}}' was refused | 401 Unauthorized        |
      | 3            | 0             | 401    | misconfigured:   | access to table '{{domain}}.init_notifications_{{test_id}}' was refused | 401 Unauthorized        |
      | 1            | 0             | 403    | misconfigured:   | access to table '{{domain}}.init_notifications_{{test_id}}' was refused | 403 Forbidden           |
      | 3            | 0             | 403    | misconfigured:   | access to table '{{domain}}.init_notifications_{{test_id}}' was refused | 403 Forbidden           |
      | 1            | 0             | 503    | transient error: | could not verify table '{{domain}}.init_notifications_{{test_id}}'      | 503 Service Unavailable |
      | 3            | 0             | 503    | transient error: | could not verify table '{{domain}}.init_notifications_{{test_id}}'      | 503 Service Unavailable |

  # The catalog's port refuses every connection, so nothing answers the emitter's table check: the
  # emitter stays unready, holds the rows of both branches and gives each of them up once GIVE UP
  # AFTER passes. A failure that got no answer has no code of an outside system to carry.
  Scenario Outline: An Iceberg emitter whose catalog refuses every connection gives up the rows of every branch with no external code
    Given MQTT is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
      CREATE SCHEMA failed_notification (
        user_id I64,
        action STRING,
        external_code STRING OPTIONAL,
        no_external_code BOOL
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
      CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
      CREATE RELAY failed_notifications SCHEMA failed_notification PARAMETRIZED BY by_mqtt_notifications;
      CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-iceberg-unanswered-{{test_id}}'
        };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'iceberg_unanswered_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE S3 CLIENT s3_down
        CONFIG {
          'endpoint' = 'http://127.0.0.1:1',
          'region' = 'us-east-1',
          'access_key_id' = 'unanswered',
          'secret_access_key' = 'unanswered'
        };
      CREATE ICEBERG_REST CLIENT catalog_down
        CONFIG {
          'uri' = 'http://127.0.0.1:1'
        };
      CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications DETACHED TO s3_down TABLE 'unanswered_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/unanswered_{{test_id}}' CATALOG catalog_down COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 2s GIVE UP AFTER 5s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON ANY ERROR SEND TO failed_notifications
          SET user_id = input.user_id,
              action = input.action,
              external_code = error.external_code,
              no_external_code = is_null(error.external_code);
      CREATE SUBSCRIPTION failed_notifications_subscription TO failed_notifications;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      ready: true
      """
    When MQTT message is published to topic "iceberg_unanswered_in_{{test_id}}"
      """
      {"user_id":45,"action":"first of 45"}
      """
    And MQTT message is published to topic "iceberg_unanswered_in_{{test_id}}"
      """
      {"user_id":46,"action":"first of 46"}
      """
    And MQTT message is published to topic "iceberg_unanswered_in_{{test_id}}"
      """
      {"user_id":45,"action":"second of 45"}
      """
    And MQTT message is published to topic "iceberg_unanswered_in_{{test_id}}"
      """
      {"user_id":46,"action":"second of 46"}
      """
    Then within "30s" DESCRIBE EMITTER "iceberg_notifications" on the leader node contains
      """
      transient error: could not verify table '{{domain}}.unanswered_{{test_id}}'
      """
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      "user_id":45 | "action":"first of 45" | "no_external_code":true
      "user_id":46 | "action":"first of 46" | "no_external_code":true
      "user_id":45 | "action":"second of 45" | "no_external_code":true
      "user_id":46 | "action":"second of 46" | "no_external_code":true
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Iceberg emitter holds ACK until the append succeeds
    Given MQTT is running
    And Iceberg dependencies are running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And cluster peers are addressed by "DNS names"
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "ack_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/ack_notifications_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And the Iceberg endpoints are published under fixture DNS
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-iceberg-ack-{{test_id}}'
        };
        CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_dns_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
        CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_rest_dns_addr}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'iceberg_ack_notifications_in_{{test_id}}' SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE ICEBERG TABLE EMITTER iceberg_notifications FROM notifications TO s3_main TABLE 'ack_notifications_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/ack_notifications_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And emitter "iceberg_notifications" enters stall mode
    And MQTT QoS 1 message is published to topic "iceberg_ack_notifications_in_{{test_id}}"
      """
      {"user_id":43,"action":"FAULTED"}
      """
    Then the relay subscription receives a payload
      """
      "user_id":43
      """
    And the relay subscription does not receive a payload within "1s"
    And the Iceberg table "ack_notifications_{{test_id}}" does not contain a row within "500ms"
      """
      {"user_id":43,"action":"FAULTED"}
      """
    When emitter "iceberg_notifications" leaves stall mode
    Then the Iceberg table "ack_notifications_{{test_id}}" eventually contains a row
      """
      {"user_id":43,"action":"FAULTED"}
      """
    And the DNS fixture eventually receives Iceberg catalog and object-store questions

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  @iceberg_commit_memory @deloxide_stress
  Scenario Outline: An Iceberg commit the bulk memory class has no room for keeps its row and commits once the room is there
    Given Iceberg dependencies are running
    And temporary files use a custom temp directory
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "memory_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/memory_notifications_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64, action STRING);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer, action string);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge iceberg-memory-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notifications_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
      CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_rest_addr}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };
      CREATE ICEBERG TABLE EMITTER iceberg_memory FROM notifications TO s3_main TABLE 'memory_notifications_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/memory_notifications_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 30s MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And http payload is posted to host "iceberg-memory-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":61,"action":"held"}
      """
    Then the temp directory eventually contains an Iceberg staging file
    # The row is staged and its commit comes due 30 seconds later. Loading the staged file charges
    # every byte of it, and the commit waits for that charge, showing the wait, while the class has
    # no room for it.
    When bulk memory on every node keeps only "64" bytes free
    Then within "90s" DESCRIBE EMITTER "iceberg_memory" on the leader node reports an Iceberg commit waiting for bulk memory, whose staged bytes are saved as placeholder "commit_bytes"
    And the Iceberg table "memory_notifications_{{test_id}}" does not contain a row within "1s"
      """
      {"user_id":61,"action":"held"}
      """
    When bulk memory on every node is released
    Then the Iceberg table "memory_notifications_{{test_id}}" eventually contains a row
      """
      {"user_id":61,"action":"held"}
      """
    And within "10s" DESCRIBE EMITTER "iceberg_memory" on the leader node reports "bytes_total" "sent" relay "notifications" totalling "{{commit_bytes}}"
    And within "30s" every node reserves only the bulk memory the scenario holds

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An Iceberg emitter refuses a table that declares an encryption key and commits the row it kept once the key is gone
    Given Iceberg dependencies are running
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "encrypted_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/encrypted_notifications_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And Iceberg table "encrypted_notifications_{{test_id}}" declares table property "encryption.key-id" as "nervix-master-key"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64, action STRING);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer, action string);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge iceberg-encrypted-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notifications_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
      CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_rest_addr}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };
      CREATE ICEBERG TABLE EMITTER iceberg_encrypted FROM notifications TO s3_main TABLE 'encrypted_notifications_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/encrypted_notifications_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And http payload is posted to host "iceberg-encrypted-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":71,"action":"held"}
      """
    # The emitter writes no encrypted files, so every commit refuses the table before it writes a
    # data file, and keeps the staged row for its retry.
    Then within "30s" DESCRIBE EMITTER "iceberg_encrypted" on the leader node contains
      """
      transient error: the Iceberg table declares an encryption key, and the emitter writes no encrypted files
      """
    And the Iceberg table "encrypted_notifications_{{test_id}}" does not contain a row within "1s"
      """
      {"user_id":71,"action":"held"}
      """
    When the operator removes table property "encryption.key-id" from Iceberg table "encrypted_notifications_{{test_id}}"
    Then the Iceberg table "encrypted_notifications_{{test_id}}" eventually contains a row
      """
      {"user_id":71,"action":"held"}
      """
    And within "30s" DESCRIBE EMITTER "iceberg_encrypted" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @iceberg_refused_append
  Scenario Outline: An Iceberg commit its catalog refused retries what it began with, and rows staged during its backoff are acknowledged only once a catalog commit of their own holds them
    Given Iceberg dependencies are running
    And temporary files use a custom temp directory
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "refused_notifications_{{test_id}}" exists at "s3://nervix-iceberg/tables/refused_notifications_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And the Iceberg REST catalog is reached through a gate that holds every commit to table "refused_notifications_{{test_id}}"
    # Each row is a branch of its own, which the emitter collects apart and publishes one branch at a
    # time. Every published batch reaches its flush and commit boundaries at once, so a refused
    # commit is retried by the emitter's retry wake, which first stages what was collected meanwhile.
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification (user_id I64, action STRING);
      CREATE SCHEMA user_key (user_id I64);
      CREATE PARAMETRIZER by_user SCHEMA user_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_user;
      CREATE CLIENT PRODUCER INGESTOR notifications_in
        FROM SCHEMA notification
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_user SET user_id = message.user_id
          FLUSH IMMEDIATE;
      CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
      CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_catalog_gate}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };
      CREATE ICEBERG TABLE EMITTER iceberg_refused FROM notifications
        COLLECT FOR 5s
        TO s3_main TABLE 'refused_notifications_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/refused_notifications_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 1h MAX SIZE 1B MODE ACK RETRY POLICY BACKOFF 10s MAX 10s VALUES { 'user_id' = input.user_id, 'action' = input.action } <batch> FLUSH EACH 1h MAX BATCH SIZE 1B;
      START;
      """
    And client "app" is connected to node "node-1"
    When client "app" opens producer "input" on ingestor "notifications_in" expecting fields "user_id I64, action STRING"
    And producer "input" submits batch "rows" with rows
      | user_id | action |
      | 71      | first  |
      | 72      | second |
    Then within "60s" the Iceberg catalog gate holds a commit
    # The retry backoff bounds the emitter's wait from above only: a node that applies a newer
    # runtime revision meanwhile, as every node does after a failover, flushes the emitter, which
    # publishes what its retry holds at once.
    When the runtime revision each node applied is recorded
    And the Iceberg catalog gate refuses the commit it holds
    Then within "30s" DESCRIBE EMITTER "iceberg_refused" on the leader node contains
      """
      transient error: failed to commit Iceberg staged batches
      """
    And the last command output contains
      """
      reconnect backoff: 10s
      """
    # The retry comes no sooner than its backoff, and it staged the other branch's row before it
    # commits again: the file the refused commit began with and the newer one are both staged.
    And within "120s" the Iceberg catalog gate holds a commit no sooner than "10s" after it refused one, unless a node applied a newer runtime revision
    And the temp directory holds 2 Iceberg staging files
    And batch "rows" remains pending for "1s"
    # The retried commit appends only what it began with. The newer row waits for a commit of its
    # own, and the batch that carries it stays unacknowledged until the catalog holds that row too.
    When the Iceberg catalog gate passes the commit it holds
    Then within "60s" the Iceberg catalog gate holds a commit
    And the Iceberg table "refused_notifications_{{test_id}}" holds 1 rows
    And batch "rows" remains pending for "1s"
    When the Iceberg catalog gate passes every commit
    Then batch "rows" completes
    And within "60s" the Iceberg table "refused_notifications_{{test_id}}" holds exactly these rows
      """
      {"user_id":71,"action":"first"}
      {"user_id":72,"action":"second"}
      """
    And within "30s" DESCRIBE EMITTER "iceberg_refused" on the leader node reports "messages_total" "sent" relay "notifications" totalling "2"
    # The retry appends the data file the refused commit had already written, once.
    And within "30s" the Iceberg table "refused_notifications_{{test_id}}" has 2 data files holding 2 rows, each with at most 1 rows and 1048576 bytes

    Examples:
      | cluster_size | batch                              |
      | 1            |                                    |
      | 3            |                                    |
      | 1            | BATCH MAX MESSAGES 2 MAX SIZE 1MiB |
      | 3            | BATCH MAX MESSAGES 2 MAX SIZE 1MiB |

  @iceberg_drop_staged
  Scenario Outline: DROP EMITTER counts and acknowledges Iceberg rows after their catalog refuses the commit
    Given Iceberg dependencies are running
    And temporary files use a custom temp directory
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "drop_staged_{{test_id}}" exists at "s3://nervix-iceberg/tables/drop_staged_{{test_id}}" with columns
      """
      user_id I64
      """
    And the Iceberg REST catalog is reached through a gate that holds every commit to table "drop_staged_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification (user_id I64);
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR notifications_in
        FROM SCHEMA notification
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE S3 CLIENT s3_main CONFIG {
        'endpoint' = '{{rustfs_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG {
        'uri' = '{{iceberg_catalog_gate}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_drop FROM notifications
        COLLECT FOR 1h MAX BATCH SIZE 1B
        TO s3_main TABLE 'drop_staged_{{test_id}}' NAMESPACE '{{domain}}'
        LOCATION 's3://nervix-iceberg/tables/drop_staged_{{test_id}}' CATALOG iceberg_catalog
        COMMIT EACH 1h MAX SIZE 1B MODE ACK RETRY POLICY BACKOFF 10s MAX 10s GIVE UP AFTER 10m
        VALUES { 'user_id' = input.user_id } FLUSH EACH 1h MAX BATCH SIZE 1B;
      START;
      """
    And client "app" is connected to node "node-1"
    And client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And client "app" opens producer "input" on ingestor "notifications_in" expecting fields "user_id I64"
    And producer "input" submits batch "rows" with rows
      | user_id |
      | 71      |
      | 72      |
    Then within "60s" the Iceberg catalog gate holds a commit
    And the temp directory holds 1 Iceberg staging files
    When the Iceberg catalog gate refuses the commit it holds
    Then within "30s" DESCRIBE EMITTER "iceberg_drop" on the leader node contains
      """
      transient error: failed to commit Iceberg staged batches
      """
    When within "15s" client "operator" executes these Plexus commands
      """
      DROP EMITTER iceberg_drop;
      """
    Then the last command output contains
      """
      undelivered records (2)
      """
    And batch "rows" completes
    And the Iceberg table "drop_staged_{{test_id}}" holds 0 rows

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @iceberg_commit_whole_class @slots_2
  Scenario Outline: An Iceberg staged batch larger than the bulk memory class commits only once the whole class is free
    Given Iceberg dependencies are running
    And node-1 starts with execution-bulk-memory-bytes = 32MiB
    And node-2 starts with execution-bulk-memory-bytes = 32MiB
    And node-3 starts with execution-bulk-memory-bytes = 32MiB
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "oversized_messages_{{test_id}}" exists at "s3://nervix-iceberg/tables/oversized_messages_{{test_id}}" with columns
      """
      value I64
      message STRING
      """
    # One small two-row input batch crosses the relay while bulk memory is held. Collection
    # releases that whole batch; VALUES constructs both original 17 MiB messages on the emitter
    # owner before staging, so input transfer needs no memory the commit is meant to wait for.
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA large_message (value I64, message STRING);
      CREATE RELAY large_messages SCHEMA large_message UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR large_messages_in
        FROM SCHEMA large_message MODE ACK PARALLEL MAX 2 ACK TIMEOUT 5m
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO large_messages INHERIT ALL UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
      CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_rest_addr}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };
      CREATE ICEBERG TABLE EMITTER iceberg_oversized FROM large_messages
        COLLECT FOR 1h MAX BATCH SIZE 1B
        TO s3_main TABLE 'oversized_messages_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/oversized_messages_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 1h MAX SIZE 1B MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'value' = input.value, 'message' = repeat(input.message, 17825792) } FLUSH EACH 100ms MAX BATCH SIZE 64MiB;
      START;
      """
    # The scenario holds half of every node's bulk memory class before any row arrives, so the
    # commit can read the staged batch only once the scenario gives that half back.
    When bulk memory on every node keeps only "16777216" bytes free
    Given client "large_app" is connected to node "node-1"
    When client "large_app" opens producer "large_input" on ingestor "large_messages_in" expecting fields "value I64, message STRING"
    And producer "large_input" submits batch "oversized_rows" with rows
      | value | message |
      | 81    | x       |
      | 82    | x       |
    Then within "120s" DESCRIBE EMITTER "iceberg_oversized" on the leader node reports an Iceberg commit waiting for the whole bulk memory class, whose staged batch bytes are saved as placeholder "staged_bytes"
    And the Iceberg table "oversized_messages_{{test_id}}" holds 0 rows
    When bulk memory on every node is released
    Then within "120s" the Iceberg table "oversized_messages_{{test_id}}" holds 2 rows
    And within "30s" DESCRIBE EMITTER "iceberg_oversized" on the leader node reports "bytes_total" "sent" relay "large_messages" totalling "{{staged_bytes}}"
    And batch "oversized_rows" completes
    And within "30s" every node reserves only the bulk memory the scenario holds

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @iceberg_staging_file
  Scenario Outline: Iceberg appends every batch one commit publishes to one staging file, across flushes and branches
    Given Iceberg dependencies are running
    And temporary files use a custom temp directory
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "one_staging_file_{{test_id}}" exists at "s3://nervix-iceberg/tables/one_staging_file_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And the Iceberg REST catalog is reached through a gate that holds every commit to table "one_staging_file_{{test_id}}"
    # Each user is a branch of its own, so each submitted batch reaches the emitter as one released
    # batch per user. Both submissions are staged long before the commit cadence, measured from the
    # first staged rows, begins the commit that publishes all five of them.
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification (user_id I64, action STRING);
      CREATE SCHEMA user_key (user_id I64);
      CREATE PARAMETRIZER by_user SCHEMA user_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_user;
      CREATE CLIENT PRODUCER INGESTOR notifications_in
        FROM SCHEMA notification
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_user SET user_id = message.user_id
          FLUSH IMMEDIATE;
      CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
      CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_catalog_gate}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };
      CREATE ICEBERG TABLE EMITTER iceberg_one_staging_file FROM notifications
        TO s3_main TABLE 'one_staging_file_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/one_staging_file_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 20s MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 1s MAX 10s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And client "app" is connected to node "node-1"
    When client "app" opens producer "input" on ingestor "notifications_in" expecting fields "user_id I64, action STRING"
    And producer "input" submits batch "first" with rows
      | user_id | action |
      | 81      | open   |
      | 82      | open   |
      | 83      | open   |
    And producer "input" submits batch "second" with rows
      | user_id | action |
      | 84      | close  |
      | 85      | close  |
    # The gate holds the commit once it has begun, which seals the staging file it publishes.
    Then within "90s" the Iceberg catalog gate holds a commit
    And the temp directory holds 1 Iceberg staging files
    When the Iceberg catalog gate passes every commit
    Then batch "first" completes
    And batch "second" completes
    And within "60s" the Iceberg table "one_staging_file_{{test_id}}" holds exactly these rows
      """
      {"user_id":81,"action":"open"}
      {"user_id":82,"action":"open"}
      {"user_id":83,"action":"open"}
      {"user_id":84,"action":"close"}
      {"user_id":85,"action":"close"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The catalog applies a commit before the emitter removes the staging file that held its rows, so
  # by then the rows are in the table. A drop that ends the emitter while it removes that file finds
  # the rows already acknowledged: the sender hears them done, and the drop discards nothing.
  @iceberg_drop_during_staging_removal
  Scenario Outline: DROP EMITTER while an Iceberg emitter removes the staging file of a commit its catalog applied leaves the rows acknowledged and discards nothing, on <cluster_size> nodes
    Given Iceberg dependencies are running
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "cleanup_drop_{{test_id}}" exists at "s3://nervix-iceberg/tables/cleanup_drop_{{test_id}}" with columns
      """
      user_id I64
      action STRING
      """
    And Iceberg emitter "iceberg_cleanup" holds the removal of the staging files of its first applied commit
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification (user_id I64, action STRING);
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR notifications_in
        FROM SCHEMA notification
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE S3 CLIENT s3_main
        CONFIG {
          'endpoint' = '{{rustfs_addr}}',
          'region' = 'us-east-1',
          'access_key_id' = 'rustfsadmin',
          'secret_access_key' = 'rustfsadmin',
          'path_style_access' = true
        };
      CREATE ICEBERG_REST CLIENT iceberg_catalog
        CONFIG {
          'uri' = '{{iceberg_rest_addr}}',
          'warehouse' = 's3://nervix-iceberg/warehouse'
        };
      CREATE ICEBERG TABLE EMITTER iceberg_cleanup FROM notifications
        TO s3_main TABLE 'cleanup_drop_{{test_id}}' NAMESPACE '{{domain}}' LOCATION 's3://nervix-iceberg/tables/cleanup_drop_{{test_id}}' CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'user_id' = input.user_id, 'action' = input.action } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And client "app" is connected to node "node-1"
    When client "app" opens producer "input" on ingestor "notifications_in" expecting fields "user_id I64, action STRING"
    And producer "input" submits batch "rows" with rows
      | user_id | action |
      | 91      | first  |
      | 92      | second |
    Then within "90s" Iceberg emitter "iceberg_cleanup" holds the removal of the staging files of a commit its catalog applied
    And within "30s" the Iceberg table "cleanup_drop_{{test_id}}" holds exactly these rows
      """
      {"user_id":91,"action":"first"}
      {"user_id":92,"action":"second"}
      """
    # The emitter waits at the hold until the drop ends its commit there.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP EMITTER iceberg_cleanup;
      """
    Then the last command output contains
      """
      emitter 'iceberg_cleanup' discarded nothing, state removed
      """
    And batch "rows" completes
    And within "30s" the Iceberg table "cleanup_drop_{{test_id}}" holds exactly these rows
      """
      {"user_id":91,"action":"first"}
      {"user_id":92,"action":"second"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
