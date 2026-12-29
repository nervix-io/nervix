Feature: Client Nervix settings are written without quotes and checked at the word

  Scenario Outline: Every connector client accepts unquoted Nervix settings and renders them in SHOW CREATE CLIENT on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE HTTP CLIENT http_c CONFIG { endpoint = 'http://127.0.0.1:8080', timeout_ms = 5000, 'secret.api_key' = 's1' };
      CREATE WEBSOCKETS CLIENT ws_c CONFIG { endpoint = 'ws://127.0.0.1:8080', idle_timeout_ms = 500 };
      CREATE KAFKA CLIENT kafka_c CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      CREATE PULSAR CLIENT pulsar_c CONFIG { addr = 'pulsar://127.0.0.1:6650', max_message_size = 1048576 };
      CREATE RABBITMQ CLIENT rabbit_c CONFIG { addr = 'amqp://127.0.0.1:5672', connect_timeout_ms = 1000 } INGESTOR { max_message_size = 1048576 };
      CREATE REDIS CLIENT redis_c POOL SIZE MIN 0 MAX 2 CONFIG { addr = 'redis://127.0.0.1:6379/', connect_timeout_ms = 1000 } EMITTER { timeout_ms = 2000 };
      CREATE MQTT CLIENT mqtt_c CONFIG { addr = 'mqtt://127.0.0.1:1883', client_id = 'mqtt-1' } INGESTOR { max_packet_size = 65536 };
      CREATE NATS CLIENT nats_c CONFIG { addr = 'nats://127.0.0.1:4222', max_message_size = 1048576 } INGESTOR { max_pull_bytes = 65536 };
      CREATE ZEROMQ CLIENT zmq_c CONFIG { addr = 'tcp://127.0.0.1:5555', bind = false, max_message_size = 1048576 };
      CREATE SQS CLIENT sqs_c CONFIG { endpoint = 'http://127.0.0.1:4566', region = 'us-east-1', access_key_id = 'k1', secret_access_key = 's1' };
      CREATE SYSLOG CLIENT syslog_c CONFIG { protocol = 'udp', addr = '127.0.0.1:5514' } INGESTOR { max_message_size = 8192 } EMITTER { timeout_ms = 3000 };
      CREATE PROMETHEUS CLIENT prom_c CONFIG { addr = 'http://127.0.0.1:9090', timeout_ms = 5000 };
      CREATE SENTRY CLIENT sentry_c CONFIG { dsn = 'http://public@127.0.0.1:8000/1', timeout_ms = 5000 };
      CREATE OTEL CLIENT otel_c CONFIG { endpoint = 'http://127.0.0.1:4317', protocol = 'grpc', timeout_ms = 5000 };
      CREATE CLICKHOUSE CLIENT ch_c CONFIG { addr = 'http://127.0.0.1:8123', timeout_ms = 5000 };
      CREATE POSTGRES CLIENT pg_c POOL SIZE MIN 0 MAX 2 CONFIG { addr = 'postgresql://nervix:nervix@127.0.0.1:5432/nervix?sslmode=disable', timeout_ms = 5000 };
      CREATE MYSQL CLIENT mysql_c POOL SIZE MIN 0 MAX 2 CONFIG { addr = 'mysql://nervix:nervix@127.0.0.1:3306/nervix', timeout_ms = 5000 };
      CREATE MONGODB CLIENT mongo_c POOL SIZE MIN 0 MAX 2 CONFIG { addr = 'mongodb://127.0.0.1:27017/events', database = 'events' };
      CREATE S3 CLIENT s3_c CONFIG { endpoint = 'http://127.0.0.1:9000', region = 'us-east-1', access_key_id = 'k1', secret_access_key = 's1', 's3.sse.type' = 'kms' };
      CREATE GCS CLIENT gcs_c CONFIG { service_path = 'http://127.0.0.1:4443', no_auth = true, 'gcs.project' = 'demo' };
      CREATE AZURE_BLOB CLIENT az_c CONFIG { account_name = 'fixture', account_key = 'ZmFrZS1hY2NvdW50LWtleQ==', 'adls.retry' = '2' };
      CREATE ICEBERG_REST CLIENT ice_c CONFIG { uri = 'http://127.0.0.1:8181', warehouse = 's3://bucket/w1', 'oauth2-server-uri' = 'http://127.0.0.1:8181/oauth', 'scope' = 'catalog', 'header.x-custom' = 'v1' };
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT http_c;
      """
    Then the last command output contains
      """
      endpoint = 'http://127.0.0.1:8080'
      """
    And the last command output contains
      """
      timeout_ms = '5000'
      """
    And the last command output contains
      """
      'secret.api_key' = '********'
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT s3_c;
      """
    Then the last command output contains
      """
      region = 'us-east-1'
      """
    And the last command output contains
      """
      's3.sse.type' = '********'
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT ice_c;
      """
    Then the last command output contains
      """
      uri = 'http://127.0.0.1:8181'
      """
    And the last command output contains
      """
      'oauth2-server-uri' = 'http://127.0.0.1:8181/oauth'
      """
    And the last command output contains
      """
      'scope' = 'catalog'
      """
    And the last command output contains
      """
      'header.x-custom' = '********'
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT kafka_c;
      """
    Then the last command output contains
      """
      'bootstrap.servers' = '127.0.0.1:9092'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER HTTP CLIENT http_c SET CONFIG { timeout_ms = 10000 };
      SHOW CREATE CLIENT http_c;
      """
    Then the last command output contains
      """
      timeout_ms = '10000'
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE CLIENT http_c;
      """
    Then the last command output contains
      """
      timeout_ms: 10000
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario Outline: Quoted Nervix keys, unknown keys, wrong letter case, misplaced block keys, duplicate keys and disallowed quoted keys are refused at the key on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE HTTP CLIENT orders_api CONFIG { endpoint = 'http://127.0.0.1:8080', timeout_ms = 5000 };
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { addr = 'amqp://127.0.0.1:5672' };
      CREATE S3 CLIENT lake CONFIG { endpoint = 'http://127.0.0.1:9000', region = 'us-east-1', access_key_id = 'k1', secret_access_key = 's1' };
      """
    When these Plexus commands fail
      """
      CREATE HTTP CLIENT bad_quoted CONFIG { 'endpoint' = 'http://127.0.0.1:8080' };
      """
    Then the last command error contains
      """
      parse error
      """
    And the last command error contains
      """
      endpoint
      """
    When these Plexus commands fail
      """
      CREATE S3 CLIENT bad_quoted_mixed CONFIG { 'region' = 'us-east-1' };
      """
    Then the last command error contains
      """
      parse error
      """
    And the last command error contains
      """
      region
      """
    When these Plexus commands fail
      """
      CREATE HTTP CLIENT bad_unknown CONFIG { endpoint = 'http://127.0.0.1:8080', timeout_sm = 5000 };
      """
    Then the last command error contains
      """
      parse error
      """
    And the last command error contains
      """
      timeout_sm
      """
    And the last command error contains
      """
      timeout_ms
      """
    When these Plexus commands fail
      """
      CREATE HTTP CLIENT bad_upper CONFIG { endpoint = 'http://127.0.0.1:8080', TIMEOUT_MS = 5000 };
      """
    Then the last command error contains
      """
      parse error
      """
    And the last command error contains
      """
      TIMEOUT_MS
      """
    And the last command error contains
      """
      timeout_ms
      """
    When these Plexus commands fail
      """
      CREATE RABBITMQ CLIENT bad_block CONFIG { addr = 'amqp://127.0.0.1:5672', max_message_size = 1048576 };
      """
    Then the last command error contains
      """
      parse error
      """
    And the last command error contains
      """
      max_message_size
      """
    And the last command error contains
      """
      INGESTOR
      """
    When these Plexus commands fail
      """
      CREATE HTTP CLIENT bad_dup CONFIG { endpoint = 'http://127.0.0.1:8080', timeout_ms = 5000, timeout_ms = 6000 };
      """
    Then the last command error contains
      """
      parse error
      """
    And the last command error contains
      """
      timeout_ms
      """
    When these Plexus commands fail
      """
      CREATE HTTP CLIENT bad_strict_quote CONFIG { endpoint = 'http://127.0.0.1:8080', 'custom.key' = 'v' };
      """
    Then the last command error contains
      """
      parse error
      """
    And the last command error contains
      """
      custom.key
      """
    When these Plexus commands fail
      """
      ALTER HTTP CLIENT orders_api SET CONFIG { 'timeout_ms' = 9000 };
      """
    Then the last command error contains
      """
      parse error
      """
    When these Plexus commands fail
      """
      ALTER HTTP CLIENT orders_api SET CONFIG { timeout_sm = 9000 };
      """
    Then the last command error contains
      """
      parse error
      """
    When these Plexus commands fail
      """
      ALTER HTTP CLIENT orders_api SET CONFIG { TIMEOUT_MS = 9000 };
      """
    Then the last command error contains
      """
      parse error
      """
    When these Plexus commands fail
      """
      ALTER HTTP CLIENT orders_api SET CONFIG { timeout_ms = 9000, timeout_ms = 9500 };
      """
    Then the last command error contains
      """
      parse error
      """
    When these Plexus commands fail
      """
      ALTER RABBITMQ CLIENT rabbit_main SET CONFIG { max_message_size = 1048576 };
      """
    Then the last command error contains
      """
      parse error
      """
    And the last command error contains
      """
      INGESTOR
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT orders_api;
      """
    Then the last command output contains
      """
      timeout_ms = '5000'
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |
