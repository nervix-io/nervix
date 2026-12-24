Feature: Exact decimal writes to SQL tables

  @decimal_store @client_ingestor
  Scenario Outline: PostgreSQL writes exact numeric values and arrays, and refuses rows beyond the column's digits
    Given Postgres is running
    And a <cluster_size> node nervix cluster is started
    And Postgres table "decimal_orders_{{test_id}}" exists with columns "price_key numeric(9,2) primary key, id text, amount numeric(8,2), exact numeric, amounts numeric(76,2)[], fee numeric(8,2)"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (
        id STRING, price_key DECIMAL< 9, 2 >, amount DECIMAL< 14, 4 >,
        exact DECIMAL< 76, 4 >, fee DECIMAL< 8, 2 > OPTIONAL
      );
      CREATE SCHEMA refusal (id STRING, detail STRING);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY refusals SCHEMA refusal UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR readings_in
        FROM SCHEMA reading MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE POSTGRES CLIENT db POOL SIZE MIN 0 MAX 2 CONFIG { 'addr' = '{{postgres_addr}}' };
      CREATE POSTGRES TABLE EMITTER readings_out FROM readings TO db TABLE 'decimal_orders_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { 'price_key' = input.price_key, 'id' = input.id, 'amount' = input.amount,
                 'exact' = input.exact, 'amounts' = vec(input.exact), 'fee' = input.fee }
        ON CONFLICT ('price_key') DO UPDATE BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON VALIDATION ERROR SEND TO refusals SET id = input.id, detail = error.message;
      CREATE SUBSCRIPTION refusals_subscription TO refusals;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "orders" on ingestor "readings_in" expecting fields "id STRING, price_key DECIMAL< 9, 2 >, amount DECIMAL< 14, 4 >, exact DECIMAL< 76, 4 >, fee DECIMAL< 8, 2 > OPTIONAL"
    And producer "orders" submits batch "mixed" with rows
      | id        | price_key | amount       | exact                                     | fee  |
      | positive  | 1.01      | 19.9000      | 12345678901234567890123456789012345.1200  | 7.25 |
      | precision | 2.01      | 2.3490       | 1.2345                                    |      |
      | range     | 3.01      | 1000000.0000 | 1.2345                                    |      |
      | negative  | 4.01      | -19.9000     | -12345678901234567890123456789012345.1200 |      |
      | list      | 5.01      | 1.2300       | 1.2345                                    |      |
    Then batch "mixed" completes
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"precision" | VALUES column 'amount'
      "id":"range" | VALUES column 'amount'
      "id":"list" | VALUES column 'amounts'
      """
    And the Postgres table "decimal_orders_{{test_id}}" eventually holds exactly these rows of "price_key, id, amount, exact, amounts, fee"
      """
      1.01 | positive | 19.90 | 12345678901234567890123456789012345.1200 | {12345678901234567890123456789012345.12} | 7.25
      4.01 | negative | -19.90 | -12345678901234567890123456789012345.1200 | {-12345678901234567890123456789012345.12} | NULL
      """
    When Postgres changes column "amount" of the table to type "numeric(8,1)"
    And producer "orders" submits batch "after alter" with rows
      | id          | price_key | amount | exact  | fee |
      | now_refused | 2.01      | 2.3500 | 2.0000 |     |
      | updated     | 1.01      | 2.3000 | 2.0000 |     |
    Then batch "after alter" completes
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"now_refused" | VALUES column 'amount'
      """
    And the Postgres table "decimal_orders_{{test_id}}" eventually holds exactly these rows of "price_key, id, amount, exact, amounts, fee"
      """
      1.01 | updated | 2.3 | 2.0000 | {2.00} | NULL
      4.01 | negative | -19.9 | -12345678901234567890123456789012345.1200 | {-12345678901234567890123456789012345.12} | NULL
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @decimal_store @client_ingestor
  Scenario Outline: <database> writes exact decimal values and JSON text, and refuses rows beyond the column's digits
    Given <database> is running
    And a <cluster_size> node nervix cluster is started
    And <database> table "decimal_orders_{{test_id}}" exists with columns "price_key decimal(9,2) primary key, id text, amount decimal(8,2), exact decimal(65,4), amounts <list_type>, fee decimal(8,2)"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (
        id STRING, price_key DECIMAL< 9, 2 >, amount DECIMAL< 14, 4 >,
        exact DECIMAL< 76, 4 >, fee DECIMAL< 8, 2 > OPTIONAL
      );
      CREATE SCHEMA refusal (id STRING, detail STRING);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY refusals SCHEMA refusal UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR readings_in
        FROM SCHEMA reading MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MYSQL CLIENT db POOL SIZE MIN 0 MAX 2 CONFIG { 'addr' = '{{<endpoint>}}' };
      CREATE MYSQL TABLE EMITTER readings_out FROM readings TO db TABLE 'decimal_orders_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { 'price_key' = input.price_key, 'id' = input.id, 'amount' = input.amount,
                 'exact' = input.exact, 'amounts' = vec(input.exact), 'fee' = input.fee }
        ON CONFLICT DO UPDATE BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON VALIDATION ERROR SEND TO refusals SET id = input.id, detail = error.message;
      CREATE SUBSCRIPTION refusals_subscription TO refusals;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "orders" on ingestor "readings_in" expecting fields "id STRING, price_key DECIMAL< 9, 2 >, amount DECIMAL< 14, 4 >, exact DECIMAL< 76, 4 >, fee DECIMAL< 8, 2 > OPTIONAL"
    And producer "orders" submits batch "mixed" with rows
      | id        | price_key | amount       | exact                                     | fee  |
      | positive  | 1.01      | 19.9000      | 12345678901234567890123456789012345.1234  | 7.25 |
      | precision | 2.01      | 2.3490       | 1.2345                                    |      |
      | range     | 3.01      | 1000000.0000 | 1.2345                                    |      |
      | negative  | 4.01      | -19.9000     | -12345678901234567890123456789012345.1234 |      |
    Then batch "mixed" completes
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"precision" | VALUES column 'amount'
      "id":"range" | VALUES column 'amount'
      """
    And the <database> table "decimal_orders_{{test_id}}" eventually holds exactly these rows of "price_key, id, amount, exact, amounts, fee"
      """
      1.01 | positive | 19.90 | 12345678901234567890123456789012345.1234 | [12345678901234567890123456789012345.1234] | 7.25
      4.01 | negative | -19.90 | -12345678901234567890123456789012345.1234 | [-12345678901234567890123456789012345.1234] | NULL
      """
    When the <database> store table "decimal_orders_{{test_id}}" changes column "amount" to "decimal(8,1)"
    And producer "orders" submits batch "after alter" with rows
      | id          | price_key | amount | exact  | fee |
      | now_refused | 2.01      | 2.3500 | 2.0000 |     |
      | updated     | 1.01      | 2.3000 | 2.0000 |     |
    Then batch "after alter" completes
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"now_refused" | VALUES column 'amount'
      """
    And the <database> table "decimal_orders_{{test_id}}" eventually holds exactly these rows of "price_key, id, amount, exact, amounts, fee"
      """
      1.01 | updated | 2.3 | 2.0000 | [2.0000] | NULL
      4.01 | negative | -19.9 | -12345678901234567890123456789012345.1234 | [-12345678901234567890123456789012345.1234] | NULL
      """

    Examples:
      | database | cluster_size | endpoint     | list_type |
      | MySQL    | 1            | mysql_addr   | longtext  |
      | MySQL    | 3            | mysql_addr   | longtext  |
      | MariaDB  | 1            | mariadb_addr | json      |
      | MariaDB  | 3            | mariadb_addr | json      |

  Scenario Outline: Native MySQL JSON is refused as a destination for a decimal list
    Given MySQL is running
    And a <cluster_size> node nervix cluster is started
    And MySQL table "native_json_{{test_id}}" exists with columns "amounts json"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (amount DECIMAL< 76, 4 >);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE MYSQL CLIENT db POOL SIZE MIN 0 MAX 2 CONFIG { 'addr' = '{{mysql_addr}}' };
      CREATE MYSQL TABLE EMITTER readings_out FROM readings TO db TABLE 'native_json_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { 'amounts' = vec(input.amount) }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "readings_out" on the leader node contains
      """
      VALUES column 'amounts' must store decimal lists as JSON text
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
