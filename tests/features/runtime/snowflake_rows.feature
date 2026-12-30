@snowflake_rows
Feature: What a Snowflake insert carries and what the table keeps of it
  A Snowflake table emitter writes each value exactly as the graph holds it. A row whose value the
  table cannot keep is refused alone, before anything is sent where that can be known, and the rows
  beside it are stored. Rows travel together up to the emitter's BATCH limits.

  Background:
    Given Snowflake is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And placeholder "names" holds "database = '{{snowflake_database}}', schema = '{{snowflake_schema}}', warehouse = 'COMPUTE_WH', role = 'READINGS_WRITER'"
    And placeholder "files" holds "token_file = '{{ writer_identity }}/pat', tls_ca_file = '{{ writer_identity }}/ca.pem'"
    And placeholder "client" holds these lines
      """
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      """

  # The local service keeps microseconds, and the front beside it shows the element types.
  Scenario Outline: Snowflake keeps every value exactly as the graph holds it on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "Extremes" exists with columns
      | name     | type                       |
      | Row      | NUMBER(3,0) NOT NULL       |
      | Flag     | BOOLEAN                    |
      | Signed   | NUMBER(19,0)               |
      | Unsigned | NUMBER(20,0)               |
      | Amount   | NUMBER(38,10)              |
      | Ratio    | FLOAT                      |
      | Text     | VARCHAR(64)                |
      | Bytes    | BINARY                     |
      | Moment   | TIMESTAMP_LTZ(9)           |
      | Labels   | ARRAY(VARCHAR(16777216))   |
      | Grid     | ARRAY(ARRAY(NUMBER(19,0))) |
    And node "node-1" has the Snowflake sign-in in resource directory "writer_identity_path"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE writer_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity_path}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA extreme (
        row U8, flag BOOL OPTIONAL, signed I64 OPTIONAL, unsigned U64 OPTIONAL,
        amount DECIMAL< 38, 10 > OPTIONAL, ratio STRING OPTIONAL, text STRING OPTIONAL,
        bytes BYTES OPTIONAL, moment DATETIME OPTIONAL, labels VEC< STRING > OPTIONAL,
        grid VEC< VEC< I64 > > OPTIONAL
      );
      CREATE WIRE JSON SCHEMA extreme_wire MODE STRICT (
        row integer, flag boolean OPTIONAL, signed integer OPTIONAL, unsigned integer OPTIONAL,
        amount number OPTIONAL, ratio string OPTIONAL, text string OPTIONAL,
        bytes string OPTIONAL, moment string OPTIONAL, labels array OPTIONAL, grid array OPTIONAL
      );
      CREATE WIRE JSON CODEC extreme_codec FROM WIRE SCHEMA extreme_wire TO SCHEMA extreme
        ENCODE bytes AS BASE64, moment AS RFC3339;
      CREATE RELAY extremes SCHEMA extreme UNPARAMETRIZED;
      CREATE VHOST edge snowflake-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/extremes';
      CREATE HTTP ENDPOINT INGESTOR extreme_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING extreme_codec
        TO extremes INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      {{client}}
      CREATE SNOWFLAKE TABLE EMITTER archive_extremes FROM extremes
        TO readings_writer TABLE 'Extremes'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES {
            'Row' = input.row, 'Flag' = input.flag, 'Signed' = input.signed,
            'Unsigned' = input.unsigned, 'Amount' = input.amount,
            'Ratio' = PARSE::< F64 >(input.ratio), 'Text' = input.text, 'Bytes' = input.bytes,
            'Moment' = input.moment, 'Labels' = input.labels, 'Grid' = input.grid
          }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    # The first insert carries nothing but missing values, and they keep the types of their columns.
    And endpoint request "absent" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/extremes"
      """
      {"row":1}
      """
    Then endpoint request "absent" answers HTTP 200 with "completed" cause "none"
    When endpoint request "one end" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/extremes"
      """
      {"row":2,"flag":true,"signed":-9223372036854775808,"unsigned":18446744073709551615,"amount":1234567890123456789012345678.0123456789,"ratio":"1.7976931348623157e308","text":"it's \"quoted\" \\ 🎉","bytes":"AP8Q","moment":"2026-12-06T00:00:00.123456Z","labels":["a \"b\"","","null"],"grid":[[1,-2],[]]}
      """
    And endpoint request "other end" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/extremes"
      """
      {"row":3,"flag":false,"signed":9223372036854775807,"unsigned":0,"amount":-9999999999999999999999999999.9999999999,"ratio":"-5e-324","text":"","bytes":"","moment":"1969-12-31T23:59:59.999999Z","labels":[],"grid":[]}
      """
    And endpoint request "minus zero" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/extremes"
      """
      {"row":4,"ratio":"-0.0"}
      """
    And endpoint request "no number" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/extremes"
      """
      {"row":5,"ratio":"NaN"}
      """
    And endpoint request "infinite" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/extremes"
      """
      {"row":6,"ratio":"-inf"}
      """
    Then endpoint request "one end" answers HTTP 200 with "completed" cause "none"
    And endpoint request "other end" answers HTTP 200 with "completed" cause "none"
    And endpoint request "minus zero" answers HTTP 200 with "completed" cause "none"
    And endpoint request "no number" answers HTTP 200 with "completed" cause "none"
    And endpoint request "infinite" answers HTTP 200 with "completed" cause "none"
    And the Snowflake table "Extremes" eventually holds exactly these rows of "Row, Flag, Signed, Unsigned, Amount, Ratio, Text, Bytes, Moment, Labels, Grid"
      """
      1 | NULL | NULL | NULL | NULL | NULL | NULL | NULL | NULL | NULL | NULL
      2 | true | -9223372036854775808 | 18446744073709551615 | 1234567890123456789012345678.0123456789 | 1.7976931348623157e+308 | it's "quoted" \ 🎉 | 00FF10 | 1796515200.123456000 | ["a \"b\"","","null"] | [[1,-2],[]]
      3 | false | 9223372036854775807 | 0 | -9999999999999999999999999999.9999999999 | -5e-324 |  |  | -0.000001000 | [] | []
      4 | NULL | NULL | NULL | NULL | -0.0 | NULL | NULL | NULL | NULL | NULL
      5 | NULL | NULL | NULL | NULL | NaN | NULL | NULL | NULL | NULL | NULL
      6 | NULL | NULL | NULL | NULL | -inf | NULL | NULL | NULL | NULL | NULL
      """
    And Snowflake received every insert once

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A row Snowflake cannot keep is refused alone, also when the refusal gets lost, on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type                  |
      | Device | NUMBER(19,0) NOT NULL |
      | Value  | NUMBER(4,2)           |
      | Note   | VARCHAR(8)            |
      | Log    | VARCHAR(16777216)     |
    And node "node-1" has the Snowflake sign-in in resource directory "writer_identity_path"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE writer_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity_path}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (
        device I64, value DECIMAL< 6, 2 > OPTIONAL, note STRING, log_lines I64
      );
      CREATE SCHEMA refused_reading (
        device I64, error_code STRING, external_code STRING OPTIONAL, detail STRING
      );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY refused_readings SCHEMA refused_reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      {{client}}
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES {
            'Device' = input.device, 'Value' = input.value, 'Note' = input.note,
            'Log' = repeat('ok;', input.log_lines)
          }
        BATCH MAX MESSAGES 1000 MAX SIZE 16KiB FLUSH IMMEDIATE
        ON ANY ERROR SEND TO refused_readings
          SET device = input.device, error_code = error.class,
              external_code = error.external_code, detail = error.message;
      CREATE SUBSCRIPTION refused_readings_subscription TO refused_readings;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 > OPTIONAL, note STRING, log_lines I64"
    And producer "measurements" submits batch "does not fit" with rows
      | device | value  | note         | log_lines |
      | 1      | 20.25  | fine         | 1         |
      | 2      | 123.45 | fine         | 1         |
      | 3      | 1.5    | far too long | 1         |
      | 4      | 1.5    | fine         | 10000     |
      | 5      | 18.5   | fine         | 1         |
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "device":2, | "error_code":"validation" | SNOWFLAKE TABLE VALUES column 'Value'
      "device":3, | "error_code":"validation" | SNOWFLAKE TABLE VALUES column 'Note': the column takes at most 8 characters
      "device":4, | "error_code":"limit" | above MAX SIZE
      """
    # The error arm took the refused rows, so the producer hears that every row was dealt with.
    And batch "does not fit" completes
    # Snowflake itself refuses the missing value now, and the answer that says so never arrives. A
    # real account notices the changed definition first.
    When the operator alters Snowflake table "Measurements"
      """
      ALTER COLUMN "Value" SET NOT NULL
      """
    And the connection ends before the answer to the next Snowflake insert arrives
    And producer "measurements" submits batch "needs a value" with rows
      | device | value | note | log_lines |
      | 6      | 19.75 | fine | 1         |
      | 7      |       | fine | 1         |
      | 8      | 21.5  | fine | 1         |
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "device":7, | "error_code":"refused" | "external_code":"100072 (22000)"
      """
    And batch "needs a value" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value, Note, Log"
      """
      1 | 20.25 | fine | ok;
      5 | 18.50 | fine | ok;
      6 | 19.75 | fine | ok;
      8 | 21.50 | fine | ok;
      """
    And Snowflake received the unanswered insert again, unchanged and under its request ID

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Snowflake inserts carry as many rows as both BATCH limits allow on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
    And node "node-1" has the Snowflake sign-in in resource directory "writer_identity_path"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE writer_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity_path}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( device I64, value DECIMAL< 6, 2 > );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      {{client}}
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 3 MAX SIZE 1MiB
        FLUSH EACH 10s MAX BATCH SIZE 1MiB;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    # The flush takes the rows of four batches, and their inserts are cut by the number of rows alone.
    And producer "measurements" submits batch "two" with rows
      | device | value |
      | 11     | 20.25 |
      | 12     | 20.25 |
    And producer "measurements" submits batch "one" with rows
      | device | value |
      | 13     | 20.25 |
    And producer "measurements" submits batch "three" with rows
      | device | value |
      | 14     | 20.25 |
      | 15     | 20.25 |
      | 16     | 20.25 |
    And producer "measurements" submits batch "another" with rows
      | device | value |
      | 17     | 20.25 |
    Then batch "two" completes
    And batch "one" completes
    And batch "three" completes
    And batch "another" completes
    And the Snowflake inserts appended "3, 3, 1" rows
    And the size of the first Snowflake insert is saved as placeholder "three_rows" and one byte less as placeholder "not_three_rows"
    # One row for each insert stores the same rows as three do.
    When these Plexus commands are executed on the leader node
      """
      ALTER SNOWFLAKE TABLE EMITTER archive_readings SET FLUSH IMMEDIATE;
      ALTER SNOWFLAKE TABLE EMITTER archive_readings SET BATCH MAX MESSAGES 1 MAX SIZE 1MiB;
      """
    And producer "measurements" submits batch "one by one" with rows
      | device | value |
      | 21     | 20.25 |
      | 22     | 20.25 |
      | 23     | 20.25 |
    Then batch "one by one" completes
    And the Snowflake inserts appended "3, 3, 1, 1, 1, 1" rows
    # Three rows of the same lengths fill a limit of exactly their size, and one byte less parts them.
    When these Plexus commands are executed on the leader node
      """
      ALTER SNOWFLAKE TABLE EMITTER archive_readings SET BATCH MAX MESSAGES 1000 MAX SIZE {{three_rows}}B;
      """
    And producer "measurements" submits batch "exactly" with rows
      | device | value |
      | 31     | 20.25 |
      | 32     | 20.25 |
      | 33     | 20.25 |
    Then batch "exactly" completes
    When these Plexus commands are executed on the leader node
      """
      ALTER SNOWFLAKE TABLE EMITTER archive_readings SET BATCH MAX MESSAGES 1000 MAX SIZE {{not_three_rows}}B;
      """
    And producer "measurements" submits batch "a byte short" with rows
      | device | value |
      | 41     | 20.25 |
      | 42     | 20.25 |
      | 43     | 20.25 |
    Then batch "a byte short" completes
    And the Snowflake inserts appended "3, 3, 1, 1, 1, 1, 3, 2, 1" rows
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      11 | 20.25
      12 | 20.25
      13 | 20.25
      14 | 20.25
      15 | 20.25
      16 | 20.25
      17 | 20.25
      21 | 20.25
      22 | 20.25
      23 | 20.25
      31 | 20.25
      32 | 20.25
      33 | 20.25
      41 | 20.25
      42 | 20.25
      43 | 20.25
      """
    And Snowflake received every insert once

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
