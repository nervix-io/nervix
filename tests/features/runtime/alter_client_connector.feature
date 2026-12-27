Feature: Altering a client names its connector kind

  Scenario Outline: Every connector client is altered by its connector kind on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE HTTP CLIENT http_c CONFIG { 'endpoint' = 'http://127.0.0.1:8080', 'timeout_ms' = '5000' };
      CREATE WEBSOCKETS CLIENT ws_c CONFIG { 'endpoint' = 'ws://127.0.0.1:8080', 'idle_timeout_ms' = '500' };
      CREATE KAFKA CLIENT kafka_c CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      CREATE PULSAR CLIENT pulsar_c CONFIG { 'addr' = 'pulsar://127.0.0.1:6650', 'max_message_size' = '1048576' };
      CREATE RABBITMQ CLIENT rabbit_c CONFIG { 'addr' = 'amqp://127.0.0.1:5672', 'connect_timeout_ms' = '1000' };
      CREATE REDIS CLIENT redis_c POOL SIZE MIN 0 MAX 2 CONFIG { 'addr' = 'redis://127.0.0.1:6379/' };
      CREATE MQTT CLIENT mqtt_c CONFIG { 'addr' = 'mqtt://127.0.0.1:1883', 'client_id' = 'mqtt-1' };
      CREATE NATS CLIENT nats_c CONFIG { 'addr' = 'nats://127.0.0.1:4222', 'max_message_size' = '1048576' };
      CREATE ZEROMQ CLIENT zmq_c CONFIG { 'addr' = 'tcp://127.0.0.1:5555', 'bind' = 'false', 'max_message_size' = '1048576' };
      CREATE SQS CLIENT sqs_c CONFIG { 'endpoint' = 'http://127.0.0.1:4566', 'region' = 'us-east-1', 'access_key_id' = 'k1', 'secret_access_key' = 's1' };
      CREATE SYSLOG CLIENT syslog_c CONFIG { 'protocol' = 'udp', 'addr' = '127.0.0.1:5514' };
      CREATE PROMETHEUS CLIENT prom_c CONFIG { 'addr' = 'http://127.0.0.1:9090', 'timeout_ms' = '5000' };
      CREATE SENTRY CLIENT sentry_c CONFIG { 'dsn' = 'http://public@127.0.0.1:8000/1', 'timeout_ms' = '5000' };
      CREATE OTEL CLIENT otel_c CONFIG { 'endpoint' = 'http://127.0.0.1:4317', 'protocol' = 'grpc', 'timeout_ms' = '5000' };
      CREATE CLICKHOUSE CLIENT ch_c CONFIG { 'addr' = 'http://127.0.0.1:8123', 'timeout_ms' = '5000' };
      CREATE POSTGRES CLIENT pg_c POOL SIZE MIN 0 MAX 2 CONFIG { 'addr' = 'postgresql://nervix:nervix@127.0.0.1:5432/nervix?sslmode=disable' };
      CREATE MYSQL CLIENT mysql_c POOL SIZE MIN 0 MAX 2 CONFIG { 'addr' = 'mysql://nervix:nervix@127.0.0.1:3306/nervix' };
      CREATE MONGODB CLIENT mongo_c POOL SIZE MIN 0 MAX 2 CONFIG { 'addr' = 'mongodb://127.0.0.1:27017/events' };
      CREATE S3 CLIENT s3_c CONFIG { 'endpoint' = 'http://127.0.0.1:9000', 'region' = 'us-east-1', 'access_key_id' = 'k1', 'secret_access_key' = 's1' };
      CREATE GCS CLIENT gcs_c CONFIG { 'service_path' = 'http://127.0.0.1:4443', 'no_auth' = 'true' };
      CREATE AZURE_BLOB CLIENT az_c CONFIG { 'account_name' = 'fixture', 'account_key' = 'ZmFrZS1hY2NvdW50LWtleQ==' };
      CREATE ICEBERG_REST CLIENT ice_c CONFIG { 'uri' = 'http://127.0.0.1:8181', 'warehouse' = 's3://bucket/w1' };
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER HTTP CLIENT http_c SET CONFIG { 'timeout_ms' = '10000' };
      ALTER HTTP CLIENT http_c SET MAX REQUESTS 2;
      SHOW CREATE CLIENT http_c;
      """
    Then the last command output contains
      """
      'timeout_ms' = '10000'
      """
    And the last command output contains
      """
      MAX REQUESTS 2
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER WEBSOCKETS CLIENT ws_c SET CONFIG { 'idle_timeout_ms' = '1000' };
      SHOW CREATE CLIENT ws_c;
      """
    Then the last command output contains
      """
      'idle_timeout_ms' = '1000'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER KAFKA CLIENT kafka_c SET CONFIG { 'client.id' = 'altered-kafka' };
      SHOW CREATE CLIENT kafka_c;
      """
    Then the last command output contains
      """
      'client.id' = 'altered-kafka'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PULSAR CLIENT pulsar_c SET CONFIG { 'max_message_size' = '2097152' };
      SHOW CREATE CLIENT pulsar_c;
      """
    Then the last command output contains
      """
      'max_message_size' = '2097152'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER RABBITMQ CLIENT rabbit_c SET CONFIG { 'connect_timeout_ms' = '2000' };
      SHOW CREATE CLIENT rabbit_c;
      """
    Then the last command output contains
      """
      'connect_timeout_ms' = '2000'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER REDIS CLIENT redis_c SET CONFIG { 'connect_timeout_ms' = '2000' };
      SHOW CREATE CLIENT redis_c;
      """
    Then the last command output contains
      """
      'connect_timeout_ms' = '2000'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER MQTT CLIENT mqtt_c SET CONFIG { 'client_id' = 'mqtt-2' };
      SHOW CREATE CLIENT mqtt_c;
      """
    Then the last command output contains
      """
      'client_id' = 'mqtt-2'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER NATS CLIENT nats_c SET CONFIG { 'max_message_size' = '2097152' };
      SHOW CREATE CLIENT nats_c;
      """
    Then the last command output contains
      """
      'max_message_size' = '2097152'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER ZEROMQ CLIENT zmq_c SET CONFIG { 'max_message_size' = '2097152' };
      SHOW CREATE CLIENT zmq_c;
      """
    Then the last command output contains
      """
      'max_message_size' = '2097152'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER SQS CLIENT sqs_c SET CONFIG { 'region' = 'us-west-2' };
      SHOW CREATE CLIENT sqs_c;
      """
    Then the last command output contains
      """
      'region' = 'us-west-2'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER SYSLOG CLIENT syslog_c SET CONFIG { 'addr' = '127.0.0.1:5515' };
      SHOW CREATE CLIENT syslog_c;
      """
    Then the last command output contains
      """
      'addr' = '127.0.0.1:5515'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PROMETHEUS CLIENT prom_c SET CONFIG { 'timeout_ms' = '6000' };
      SHOW CREATE CLIENT prom_c;
      """
    Then the last command output contains
      """
      'timeout_ms' = '6000'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER SENTRY CLIENT sentry_c SET CONFIG { 'timeout_ms' = '6000' };
      SHOW CREATE CLIENT sentry_c;
      """
    Then the last command output contains
      """
      'timeout_ms' = '6000'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER OTEL CLIENT otel_c SET CONFIG { 'timeout_ms' = '6000' };
      SHOW CREATE CLIENT otel_c;
      """
    Then the last command output contains
      """
      'timeout_ms' = '6000'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLICKHOUSE CLIENT ch_c SET CONFIG { 'timeout_ms' = '6000' };
      ALTER CLICKHOUSE CLIENT ch_c SET MAX REQUESTS 3;
      SHOW CREATE CLIENT ch_c;
      """
    Then the last command output contains
      """
      'timeout_ms' = '6000'
      """
    And the last command output contains
      """
      MAX REQUESTS 3
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER POSTGRES CLIENT pg_c SET CONFIG { 'pool_acquire_timeout_ms' = '15000' };
      SHOW CREATE CLIENT pg_c;
      """
    Then the last command output contains
      """
      'pool_acquire_timeout_ms' = '15000'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER MYSQL CLIENT mysql_c SET CONFIG { 'pool_acquire_timeout_ms' = '15000' };
      SHOW CREATE CLIENT mysql_c;
      """
    Then the last command output contains
      """
      'pool_acquire_timeout_ms' = '15000'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER MONGODB CLIENT mongo_c SET CONFIG { 'database' = 'events_altered' };
      SHOW CREATE CLIENT mongo_c;
      """
    Then the last command output contains
      """
      'database' = 'events_altered'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER S3 CLIENT s3_c SET CONFIG { 'region' = 'us-west-2' };
      SHOW CREATE CLIENT s3_c;
      """
    Then the last command output contains
      """
      'region' = 'us-west-2'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER GCS CLIENT gcs_c SET CONFIG { 'service_path' = 'http://127.0.0.1:4444' };
      SHOW CREATE CLIENT gcs_c;
      """
    Then the last command output contains
      """
      'service_path' = 'http://127.0.0.1:4444'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER AZURE_BLOB CLIENT az_c SET CONFIG { 'account_name' = 'fixture2' };
      SHOW CREATE CLIENT az_c;
      """
    Then the last command output contains
      """
      'account_name' = 'fixture2'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER ICEBERG_REST CLIENT ice_c SET CONFIG { 'warehouse' = 's3://bucket/w2' };
      SHOW CREATE CLIENT ice_c;
      """
    Then the last command output contains
      """
      'warehouse' = 's3://bucket/w2'
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario Outline: A mismatched connector kind, unsupported request limit, or connector-less ALTER CLIENT is refused on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE HTTP CLIENT orders_api CONFIG { 'endpoint' = 'http://127.0.0.1:8080', 'timeout_ms' = '5000' };
      CREATE KAFKA CLIENT events CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      """
    When these Plexus commands fail
      """
      ALTER KAFKA CLIENT orders_api SET CONFIG { 'client.id' = 'wrong-kind' };
      """
    Then the last command error contains
      """
      orders_api
      """
    And the last command error contains
      """
      KAFKA
      """
    And the last command error contains
      """
      HTTP
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT orders_api;
      """
    Then the last command output contains
      """
      'timeout_ms' = '5000'
      """
    When these Plexus commands fail
      """
      ALTER KAFKA CLIENT events SET MAX REQUESTS 4;
      """
    Then the last command error contains
      """
      parse error
      """
    When these Plexus commands fail
      """
      ALTER CLIENT orders_api SET CONFIG { 'timeout_ms' = '9000' };
      """
    Then the last command error contains
      """
      parse error
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |
