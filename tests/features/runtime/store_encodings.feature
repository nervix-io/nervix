@store_encodings
Feature: Row emitters store each value exactly or refuse its row
  Each row store declares, for every Nervix type, the representation its emitter writes and the
  values that representation holds exactly. A value the store does not hold refuses its row before
  the write, as a validation error naming the field, and the emitter's error arms receive the
  record; a type the store holds no value of is refused when the statement is created. Records of
  two branches are interleaved, so a refusal touches only its own row.

  Background:
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"

  # Postgres float columns read NaN, Infinity and -Infinity, so the emitter writes them as they are.
  Scenario Outline: A Postgres emitter stores NaN and the infinities in a float column
    Given Postgres is running
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And Postgres table "floats_{{test_id}}" exists with columns "tenant text, id text, ratio double precision"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, id STRING, ratio STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, id string, ratio string );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE VHOST edge store-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE POSTGRES CLIENT postgres_client POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };
      CREATE POSTGRES TABLE EMITTER to_pg FROM readings TO postgres_client TABLE 'floats_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "tenant" = input.tenant, "id" = input.id, "ratio" = input.ratio AS F64 }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    When endpoint request "alpha nan" is posted on node "node-1" host "store-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"alpha-nan","ratio":"NaN"}
      """
    And endpoint request "beta finite" is posted on node "node-1" host "store-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"beta-finite","ratio":"1.5"}
      """
    And endpoint request "alpha infinity" is posted on node "node-1" host "store-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"alpha-infinity","ratio":"inf"}
      """
    And endpoint request "beta negative infinity" is posted on node "node-1" host "store-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"beta-negative-infinity","ratio":"-inf"}
      """
    Then endpoint request "alpha nan" answers HTTP 200 with "completed" cause "none"
    And endpoint request "beta finite" answers HTTP 200 with "completed" cause "none"
    And endpoint request "alpha infinity" answers HTTP 200 with "completed" cause "none"
    And endpoint request "beta negative infinity" answers HTTP 200 with "completed" cause "none"
    And the Postgres table "floats_{{test_id}}" eventually holds exactly these rows of "tenant, id, ratio"
      """
      alpha | alpha-nan | NaN
      alpha | alpha-infinity | Infinity
      beta | beta-finite | 1.5
      beta | beta-negative-infinity | -Infinity
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # MySQL holds no NaN or infinite double, and ClickHouse's JSONEachRow line writes none, so such a
  # value refuses its row instead of reaching the store as something else.
  Scenario Outline: A <store> emitter refuses a row holding a non-finite float, naming its field
    Given <store> is running
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And <store> table "floats_{{test_id}}" exists with columns "<columns>"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, id STRING, ratio STRING );
      CREATE SCHEMA refusal ( tenant STRING, id STRING, error_class STRING, error_operation STRING, error_message STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, id string, ratio string );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY refusals SCHEMA refusal PARAMETRIZED BY by_tenant;
      CREATE VHOST edge store-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      <client>;
      CREATE <entity> EMITTER to_store FROM readings TO store_client TABLE 'floats_{{test_id}}'
        <mode>
        VALUES { "tenant" = input.tenant, "id" = input.id, "ratio" = input.ratio AS F64 }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON VALIDATION ERROR SEND TO refusals
          SET tenant = input.tenant, id = input.id, error_class = error.class,
            error_operation = error.operation, error_message = error.message
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION refusals_subscription TO refusals;
      START;
      """
    When endpoint request "alpha nan" is posted on node "node-1" host "store-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"alpha-nan","ratio":"NaN"}
      """
    And endpoint request "beta finite" is posted on node "node-1" host "store-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"beta-finite","ratio":"1.5"}
      """
    And endpoint request "beta infinity" is posted on node "node-1" host "store-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"beta-infinity","ratio":"-inf"}
      """
    And endpoint request "alpha finite" is posted on node "node-1" host "store-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"alpha-finite","ratio":"-2.25"}
      """
    Then endpoint request "alpha nan" answers HTTP 200 with "completed" cause "none"
    And endpoint request "beta finite" answers HTTP 200 with "completed" cause "none"
    And endpoint request "beta infinity" answers HTTP 200 with "completed" cause "none"
    And endpoint request "alpha finite" answers HTTP 200 with "completed" cause "none"
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "id":"alpha-nan" | "error_class":"validation" | "error_operation":"values" | "error_message":"<label> VALUES key 'ratio' holds a NaN or infinite float, which the store does not hold"
      key={"tenant":"beta"} | "id":"beta-infinity" | "error_class":"validation" | "error_operation":"values" | "error_message":"<label> VALUES key 'ratio' holds a NaN or infinite float, which the store does not hold"
      """
    And the <store> table "floats_{{test_id}}" eventually holds exactly these rows of "tenant, id, ratio"
      """
      alpha | alpha-finite | -2.25
      beta | beta-finite | 1.5
      """

    Examples:
      | cluster_size | store      | entity           | label      | columns                                 | client                                                                                                                                            | mode                                                                |
      | 1            | MySQL      | MYSQL TABLE      | MYSQL      | tenant text, id text, ratio double      | CREATE MYSQL CLIENT store_client POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' }                                                       | MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s                          |
      | 3            | MySQL      | MYSQL TABLE      | MYSQL      | tenant text, id text, ratio double      | CREATE MYSQL CLIENT store_client POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' }                                                       | MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s                          |
      | 1            | ClickHouse | CLICKHOUSE TABLE | CLICKHOUSE | tenant String, id String, ratio Float64 | CREATE CLICKHOUSE CLIENT store_client CONFIG { 'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000' } | MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND |
      | 3            | ClickHouse | CLICKHOUSE TABLE | CLICKHOUSE | tenant String, id String, ratio Float64 | CREATE CLICKHOUSE CLIENT store_client CONFIG { 'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000' } | MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND |

  # A BSON Date holds whole milliseconds, so an instant with finer digits refuses its row instead of
  # being rounded down; an instant on a whole millisecond is stored exactly.
  Scenario Outline: A MongoDB emitter refuses a row holding an instant finer than a millisecond
    Given MongoDB is running
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And MongoDB collection "instants_{{test_id}}" exists
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, id STRING, at STRING );
      CREATE SCHEMA refusal ( tenant STRING, id STRING, error_class STRING, error_message STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, id string, at string );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY refusals SCHEMA refusal PARAMETRIZED BY by_tenant;
      CREATE VHOST edge store-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE MONGODB CLIENT mongodb_client POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' };
      CREATE MONGODB COLLECTION EMITTER to_mongodb FROM readings TO mongodb_client COLLECTION 'instants_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "tenant" = input.tenant, "id" = input.id, "at" = input.at AS DATETIME }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON VALIDATION ERROR SEND TO refusals
          SET tenant = input.tenant, id = input.id, error_class = error.class, error_message = error.message
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION refusals_subscription TO refusals;
      START;
      """
    When endpoint request "alpha fine" is posted on node "node-1" host "store-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"alpha-fine","at":"2024-01-01T00:00:00.123456789Z"}
      """
    And endpoint request "beta whole" is posted on node "node-1" host "store-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"beta-whole","at":"2024-01-01T00:00:00.123Z"}
      """
    And endpoint request "beta fine" is posted on node "node-1" host "store-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"beta-fine","at":"1969-12-31T23:59:59.999999Z"}
      """
    And endpoint request "alpha whole" is posted on node "node-1" host "store-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"alpha-whole","at":"1969-12-31T23:59:59.999Z"}
      """
    Then endpoint request "alpha fine" answers HTTP 200 with "completed" cause "none"
    And endpoint request "beta whole" answers HTTP 200 with "completed" cause "none"
    And endpoint request "beta fine" answers HTTP 200 with "completed" cause "none"
    And endpoint request "alpha whole" answers HTTP 200 with "completed" cause "none"
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "id":"alpha-fine" | "error_class":"validation" | "error_message":"MONGODB VALUES key 'at' holds a DATETIME finer than whole milliseconds, which the store does not hold"
      key={"tenant":"beta"} | "id":"beta-fine" | "error_class":"validation" | "error_message":"MONGODB VALUES key 'at' holds a DATETIME finer than whole milliseconds, which the store does not hold"
      """
    And the MongoDB collection eventually holds exactly these extended JSON documents
      """
      {"tenant":"alpha","id":"alpha-whole","at":{"$date":{"$numberLong":"-1"}}}
      {"tenant":"beta","id":"beta-whole","at":{"$date":"2024-01-01T00:00:00.123Z"}}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Iceberg has no unsigned 64-bit type, so the statement is refused when it is created, before any
  # emitter opens.
  Scenario: An Iceberg emitter refuses a U64 mapping when its statement is created
    Given Iceberg dependencies are running
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA counted (id STRING, count U64, counts VEC<U64>);
      CREATE RELAY counts SCHEMA counted UNPARAMETRIZED;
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
      """
    When these Plexus commands fail with "VALUES key 'count' is a U64, which ICEBERG TABLE declares rejected: Iceberg has no unsigned 64-bit type"
      """
      CREATE ICEBERG TABLE EMITTER counted_out FROM counts TO s3_main TABLE 'counted_{{test_id}}' NAMESPACE '{{domain}}'
      LOCATION 's3://nervix-iceberg/tables/counted_{{test_id}}'
      CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
      VALUES { 'id' = input.id, 'count' = input.count } FLUSH EACH 100ms MAX BATCH SIZE 1MiB
      ON GENERAL ERROR LOG;
      """
    And these Plexus commands fail with "VALUES key 'counts' is a list of U64, which ICEBERG TABLE declares rejected: Iceberg has no unsigned 64-bit type"
      """
      CREATE ICEBERG TABLE EMITTER counted_out FROM counts TO s3_main TABLE 'counted_{{test_id}}' NAMESPACE '{{domain}}'
      LOCATION 's3://nervix-iceberg/tables/counted_{{test_id}}'
      CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
      VALUES { 'id' = input.id, 'counts' = input.counts } FLUSH EACH 100ms MAX BATCH SIZE 1MiB
      ON GENERAL ERROR LOG;
      """
