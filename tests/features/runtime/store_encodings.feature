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
        FLUSH IMMEDIATE;
      CREATE POSTGRES CLIENT postgres_client POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };
      CREATE POSTGRES TABLE EMITTER to_pg FROM readings TO postgres_client TABLE 'floats_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "tenant" = input.tenant, "id" = input.id, "ratio" = PARSE::< F64 >(input.ratio) }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE;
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

  # MySQL holds no NaN or infinite double, so those values refuse their rows.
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
        FLUSH IMMEDIATE;
      <client>;
      CREATE <entity> EMITTER to_store FROM readings TO store_client TABLE 'floats_{{test_id}}'
        <mode>
        VALUES { "tenant" = input.tenant, "id" = input.id, "ratio" = PARSE::< F64 >(input.ratio) }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON VALIDATION ERROR SEND TO refusals
          SET tenant = input.tenant, id = input.id, error_class = error.class,
            error_operation = error.operation, error_message = error.message;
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
      | cluster_size | store | entity      | label | columns                            | client                                                                                      | mode                                       |
      | 1            | MySQL | MYSQL TABLE | MYSQL | tenant text, id text, ratio double | CREATE MYSQL CLIENT store_client POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' } | MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s |
      | 3            | MySQL | MYSQL TABLE | MYSQL | tenant text, id text, ratio double | CREATE MYSQL CLIENT store_client POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' } | MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s |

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
        FLUSH IMMEDIATE;
      CREATE MONGODB CLIENT mongodb_client POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' };
      CREATE MONGODB COLLECTION EMITTER to_mongodb FROM readings TO mongodb_client COLLECTION 'instants_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "tenant" = input.tenant, "id" = input.id, "at" = PARSE::< DATETIME >(input.at) }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON VALIDATION ERROR SEND TO refusals
          SET tenant = input.tenant, id = input.id, error_class = error.class, error_message = error.message;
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
      VALUES { 'id' = input.id, 'count' = input.count } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    And these Plexus commands fail with "VALUES key 'counts' is a list of U64, which ICEBERG TABLE declares rejected: Iceberg has no unsigned 64-bit type"
      """
      CREATE ICEBERG TABLE EMITTER counted_out FROM counts TO s3_main TABLE 'counted_{{test_id}}' NAMESPACE '{{domain}}'
      LOCATION 's3://nervix-iceberg/tables/counted_{{test_id}}'
      CATALOG iceberg_catalog COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
      VALUES { 'id' = input.id, 'counts' = input.counts } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """

  @decimal_store @client_ingestor
  Scenario Outline: ClickHouse stores decimals in the column's width and refuses rows that cannot fit
    Given ClickHouse is running
    And a <cluster_size> node nervix cluster is started
    And ClickHouse table "decimal_values_{{test_id}}" exists with columns "id String, small Decimal(9,2), fee Nullable(Decimal(18,2)), medium Decimal(38,4), wide Decimal(76,4), amounts Array(Decimal(76,4))"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (
        id STRING, small DECIMAL< 20, 4 >, fee DECIMAL< 18, 2 > OPTIONAL,
        medium DECIMAL< 38, 4 >, wide DECIMAL< 76, 4 >
      );
      CREATE SCHEMA refusal (id STRING, error_message STRING);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY refusals SCHEMA refusal UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR readings_in
        FROM SCHEMA reading MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLICKHOUSE CLIENT db CONFIG {
        'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000'
      };
      CREATE CLICKHOUSE TABLE EMITTER readings_out FROM readings TO db TABLE 'decimal_values_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        VALUES {
          'id' = input.id, 'small' = input.small, 'fee' = input.fee, 'medium' = input.medium,
          'wide' = input.wide, 'amounts' = vec(input.wide)
        }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON VALIDATION ERROR SEND TO refusals SET id = input.id, error_message = error.message;
      CREATE SUBSCRIPTION refusals_subscription TO refusals;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "readings" on ingestor "readings_in" expecting fields "id STRING, small DECIMAL< 20, 4 >, fee DECIMAL< 18, 2 > OPTIONAL, medium DECIMAL< 38, 4 >, wide DECIMAL< 76, 4 >"
    And producer "readings" submits batch "decimals" with rows
      | id        | small         | fee  | medium                                   | wide                                                                           |
      | positive  | 19.9100       | 7.25 | 9999999999999999999999999999999999.5678  | 999999999999999999999999999999999999999999999999999999999999999999999999.1234  |
      | precision | 19.9101       |      | 1.2345                                   | 1.2345                                                                         |
      | range     | 10000000.0000 |      | 1.2345                                   | 1.2345                                                                         |
      | negative  | -19.9100      |      | -9999999999999999999999999999999999.5678 | -999999999999999999999999999999999999999999999999999999999999999999999999.1234 |
    Then batch "decimals" completes
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"precision" | VALUES column 'small' | cannot be stored exactly
      "id":"range" | VALUES column 'small' | is outside the range
      """
    And the ClickHouse table "decimal_values_{{test_id}}" eventually holds exactly these rows of "id, small, fee, medium, wide, amounts"
      """
      positive | 19.91 | 7.25 | 9999999999999999999999999999999999.5678 | 999999999999999999999999999999999999999999999999999999999999999999999999.1234 | [999999999999999999999999999999999999999999999999999999999999999999999999.1234]
      negative | -19.91 | NULL | -9999999999999999999999999999999999.5678 | -999999999999999999999999999999999999999999999999999999999999999999999999.1234 | [-999999999999999999999999999999999999999999999999999999999999999999999999.1234]
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @decimal_store @client_ingestor
  Scenario Outline: MongoDB writes native Decimal128 documents and refuses types with more than 34 digits
    Given MongoDB is running
    And a <cluster_size> node nervix cluster is started
    And MongoDB collection "decimal_values_{{test_id}}" exists
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (
        id STRING, amount DECIMAL< 34, 2 >, fee DECIMAL< 18, 2 > OPTIONAL,
        unrepresentable DECIMAL< 35, 2 >
      );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR readings_in
        FROM SCHEMA reading MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG {
        'addr' = '{{mongodb_addr}}', 'database' = 'nervix'
      };
      CREATE MONGODB COLLECTION EMITTER readings_out FROM readings TO db COLLECTION 'decimal_values_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { 'id' = input.id, 'amount' = input.amount, 'fee' = input.fee, 'amounts' = vec(input.amount) }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "readings" on ingestor "readings_in" expecting fields "id STRING, amount DECIMAL< 34, 2 >, fee DECIMAL< 18, 2 > OPTIONAL, unrepresentable DECIMAL< 35, 2 >"
    And producer "readings" submits batch "decimals" with rows
      | id       | amount                               | fee   | unrepresentable |
      | positive | 99999999999999999999999999999999.89  | 19.90 | 0               |
      | negative | -99999999999999999999999999999999.89 |       | 0               |
    Then batch "decimals" completes
    And the MongoDB collection eventually holds exactly these extended JSON documents
      """
      {"id":"positive","amount":{"$numberDecimal":"99999999999999999999999999999999.89"},"fee":{"$numberDecimal":"19.90"},"amounts":[{"$numberDecimal":"99999999999999999999999999999999.89"}]}
      {"id":"negative","amount":{"$numberDecimal":"-99999999999999999999999999999999.89"},"fee":null,"amounts":[{"$numberDecimal":"-99999999999999999999999999999999.89"}]}
      """
    When these Plexus commands fail with "elements, but MONGODB COLLECTION holds at most 34 decimal digits"
      """
      CREATE MONGODB COLLECTION EMITTER invalid FROM readings TO db COLLECTION 'decimal_values_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { 'amounts' = vec(input.unrepresentable) }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """
    Then the last command error contains
      """
      VALUES key 'amounts'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @decimal_store @client_ingestor
  Scenario Outline: Iceberg stores decimals in the table's exact type and refuses another scale
    Given Iceberg dependencies are running
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "decimal_values_{{test_id}}" exists at "s3://nervix-iceberg/tables/decimal_values_{{test_id}}" with columns
      """
      id STRING REQUIRED
      amount <amount_type> REQUIRED
      fee <fee_type>
      amounts <list_type> REQUIRED
      """
    And Iceberg table "incompatible_decimals_{{test_id}}" exists at "s3://nervix-iceberg/tables/incompatible_decimals_{{test_id}}" with columns
      """
      amount <incompatible_type> REQUIRED
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (
        id STRING, amount DECIMAL< 38, 2 >, fee DECIMAL< 18, 2 > OPTIONAL,
        unrepresentable DECIMAL< 39, 2 > OPTIONAL
      );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR readings_in
        FROM SCHEMA reading MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE S3 CLIENT s3_main CONFIG {
        'endpoint' = '{{rustfs_addr}}', 'region' = 'us-east-1', 'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin', 'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG {
        'uri' = '{{iceberg_rest_addr}}', 'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER readings_out FROM readings TO s3_main
        TABLE 'decimal_values_{{test_id}}' NAMESPACE '{{domain}}'
        LOCATION 's3://nervix-iceberg/tables/decimal_values_{{test_id}}' CATALOG iceberg_catalog
        COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { 'id' = input.id, 'amount' = input.amount, 'fee' = input.fee, 'amounts' = vec(input.amount) }
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE ICEBERG TABLE EMITTER incompatible_scale FROM readings DETACHED TO s3_main
        TABLE 'incompatible_decimals_{{test_id}}' NAMESPACE '{{domain}}'
        LOCATION 's3://nervix-iceberg/tables/incompatible_decimals_{{test_id}}' CATALOG iceberg_catalog
        COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { 'amount' = input.amount } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "readings" on ingestor "readings_in" expecting fields "id STRING, amount DECIMAL< 38, 2 >, fee DECIMAL< 18, 2 > OPTIONAL, unrepresentable DECIMAL< 39, 2 > OPTIONAL"
    And producer "readings" submits batch "decimals" with rows
      | id       | amount                                   | fee   | unrepresentable |
      | positive | 999999999999999999999999999999999999.87  | 19.90 |                 |
      | negative | -999999999999999999999999999999999999.87 |       |                 |
    Then batch "decimals" completes
    And within "30s" the Iceberg table "decimal_values_{{test_id}}" holds exactly these rows
      """
      {"id":"positive","amount":"999999999999999999999999999999999999.87","fee":"19.90","amounts":["999999999999999999999999999999999999.87"]}
      {"id":"negative","amount":"-999999999999999999999999999999999999.87","fee":null,"amounts":["-999999999999999999999999999999999999.87"]}
      """
    And within "30s" DESCRIBE EMITTER "incompatible_scale" on the leader node contains
      """
      mapped column 'amount' has Iceberg type decimal(38, 2), but the table requires decimal(38, 3)
      """
    When these Plexus commands fail with "but ICEBERG TABLE holds at most 38 decimal digits"
      """
      CREATE ICEBERG TABLE EMITTER invalid FROM readings TO s3_main
        TABLE 'decimal_values_{{test_id}}' NAMESPACE '{{domain}}'
        LOCATION 's3://nervix-iceberg/tables/decimal_values_{{test_id}}' CATALOG iceberg_catalog
        COMMIT EACH 100ms MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { 'amount' = input.unrepresentable } FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    Then the last command error contains
      """
      VALUES key 'amount'
      """

    Examples:
      | cluster_size | amount_type   | fee_type      | list_type           | incompatible_type |
      | 1            | DECIMAL<38,2> | DECIMAL<18,2> | LIST<DECIMAL<38,2>> | DECIMAL<38,3>     |
      | 3            | DECIMAL<38,2> | DECIMAL<18,2> | LIST<DECIMAL<38,2>> | DECIMAL<38,3>     |
