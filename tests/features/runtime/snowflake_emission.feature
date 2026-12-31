Feature: Snowflake emission
  A Snowflake table emitter appends one row to an existing table for each message, through the
  Snowflake SQL API. The producer of a reading hears that it is stored only once Snowflake confirmed
  its row. When the answer to an insert is lost, Nervix asks about that same insert again, so no
  reading is appended twice.

  The local Snowflake service takes any credential and shows no element types for a list column. The
  scenarios reach it through a front that accepts one access token and shows the declared types.

  @snowflake_emission
  Scenario Outline: Two device readings append two Snowflake rows
    Given Snowflake is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type                  |
      | Site   | VARCHAR(16) NOT NULL  |
      | Device | NUMBER(19,0) NOT NULL |
      | Value  | NUMBER(6,2)           |
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has the Snowflake sign-in in resource directory "writer_identity_path"
    When these Plexus commands are executed
      """
      CREATE RESOURCE writer_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity_path}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA reading ( site STRING, device_id I64, temperature DECIMAL< 5, 2 > );
      CREATE SCHEMA site_branch ( site STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        site string, device_id integer, temperature number
      );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE PARAMETRIZER by_site SCHEMA site_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_site;
      CREATE VHOST edge snowflake-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_site SET site = message.site
        FLUSH IMMEDIATE;
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}',
          database = '{{snowflake_database}}', schema = '{{snowflake_schema}}',
          warehouse = 'COMPUTE_WH', role = 'READINGS_WRITER',
          token_file = '{{ writer_identity }}/pat', tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings
        FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          VALUES {
            'Site' = input.site, 'Device' = input.device_id, 'Value' = input.temperature
          }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      START;
      """
    And endpoint request "north 20" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/readings"
      """
      {"site":"north","device_id":7,"temperature":20.25}
      """
    And endpoint request "south 18" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/readings"
      """
      {"site":"south","device_id":8,"temperature":18.5}
      """
    And endpoint request "north 21" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/readings"
      """
      {"site":"north","device_id":7,"temperature":21}
      """
    And endpoint request "south 19" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/readings"
      """
      {"site":"south","device_id":8,"temperature":-19.75}
      """
    Then endpoint request "north 20" answers HTTP 200 with "completed" cause "none"
    And endpoint request "south 18" answers HTTP 200 with "completed" cause "none"
    And endpoint request "north 21" answers HTTP 200 with "completed" cause "none"
    And endpoint request "south 19" answers HTTP 200 with "completed" cause "none"
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Site, Device, Value"
      """
      north | 7 | 20.25
      north | 7 | 21.00
      south | 8 | 18.50
      south | 8 | -19.75
      """
    And Snowflake received every insert once
    And every Snowflake request signed in with the mounted access token

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @snowflake_emission
  Scenario Outline: A lost insert reply keeps its request ID
    Given Snowflake is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type                  |
      | Site   | VARCHAR(16) NOT NULL  |
      | Device | NUMBER(19,0) NOT NULL |
      | Value  | NUMBER(6,2)           |
    And the connection ends before the answer to the next Snowflake insert arrives
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has the Snowflake sign-in in resource directory "writer_identity_path"
    When these Plexus commands are executed
      """
      CREATE RESOURCE writer_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity_path}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA reading ( site STRING, device_id I64, temperature DECIMAL< 5, 2 > );
      CREATE SCHEMA site_branch ( site STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        site string, device_id integer, temperature number
      );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE PARAMETRIZER by_site SCHEMA site_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_site;
      CREATE VHOST edge snowflake-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_site SET site = message.site
        FLUSH IMMEDIATE;
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}',
          database = '{{snowflake_database}}', schema = '{{snowflake_schema}}',
          warehouse = 'COMPUTE_WH', role = 'READINGS_WRITER',
          token_file = '{{ writer_identity }}/pat', tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings
        FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          VALUES {
            'Site' = input.site, 'Device' = input.device_id, 'Value' = input.temperature
          }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      START;
      """
    And endpoint request "north 20" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/readings"
      """
      {"site":"north","device_id":7,"temperature":20}
      """
    And endpoint request "south 18" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/readings"
      """
      {"site":"south","device_id":8,"temperature":18}
      """
    And endpoint request "north 21" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/readings"
      """
      {"site":"north","device_id":7,"temperature":21}
      """
    And endpoint request "south 19" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/readings"
      """
      {"site":"south","device_id":8,"temperature":19}
      """
    Then endpoint request "north 20" answers HTTP 200 with "completed" cause "none"
    And endpoint request "south 18" answers HTTP 200 with "completed" cause "none"
    And endpoint request "north 21" answers HTTP 200 with "completed" cause "none"
    And endpoint request "south 19" answers HTTP 200 with "completed" cause "none"
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Site, Device, Value"
      """
      north | 7 | 20.00
      north | 7 | 21.00
      south | 8 | 18.00
      south | 8 | 19.00
      """
    And Snowflake received the unanswered insert again, unchanged and under its request ID
    When endpoint request "equal to north 20" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/readings"
      """
      {"site":"north","device_id":7,"temperature":20}
      """
    Then endpoint request "equal to north 20" answers HTTP 200 with "completed" cause "none"
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Site, Device, Value"
      """
      north | 7 | 20.00
      north | 7 | 20.00
      north | 7 | 21.00
      south | 8 | 18.00
      south | 8 | 19.00
      """
    And Snowflake received the unanswered insert again, unchanged and under its request ID

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @snowflake_emission
  Scenario Outline: Each Snowflake row keeps its whole vector and fixed axes
    Given Snowflake is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Snowflake table "Vibrations" exists with columns
      | name    | type                  |
      | Site    | VARCHAR(16) NOT NULL  |
      | Device  | NUMBER(19,0) NOT NULL |
      | Axes    | ARRAY(FLOAT) NOT NULL |
      | Samples | ARRAY(NUMBER(19,0))   |
    And the connection ends before the answer to the next Snowflake insert arrives
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has the Snowflake sign-in in resource directory "writer_identity_path"
    When these Plexus commands are executed
      """
      CREATE RESOURCE writer_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity_path}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA vibration (
        site STRING, device_id I64, axes ARRAY< F64, 3 >, samples VEC< I64 > OPTIONAL
      );
      CREATE SCHEMA site_branch ( site STRING );
      CREATE WIRE JSON SCHEMA vibration_wire MODE STRICT (
        site string, device_id integer, axes array, samples array OPTIONAL
      );
      CREATE WIRE JSON CODEC vibration_codec
        FROM WIRE SCHEMA vibration_wire TO SCHEMA vibration;
      CREATE PARAMETRIZER by_site SCHEMA site_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY vibrations SCHEMA vibration PARAMETRIZED BY by_site;
      CREATE VHOST edge snowflake-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/vibrations';
      CREATE HTTP ENDPOINT INGESTOR vibration_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING vibration_codec
        TO vibrations INHERIT ALL PARAMETRIZED BY by_site SET site = message.site
        FLUSH IMMEDIATE;
      CREATE SNOWFLAKE CLIENT vibrations_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}',
          database = '{{snowflake_database}}', schema = '{{snowflake_schema}}',
          warehouse = 'COMPUTE_WH', role = 'READINGS_WRITER',
          token_file = '{{ writer_identity }}/pat', tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_vibrations
        FROM vibrations
        TO vibrations_writer TABLE 'Vibrations'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          VALUES {
            'Site' = input.site, 'Device' = input.device_id,
            'Axes' = input.axes, 'Samples' = input.samples
          }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      START;
      """
    And endpoint request "north many" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/vibrations"
      """
      {"site":"north","device_id":7,"axes":[0.25,-0.5,9.75],"samples":[3,1,2,9223372036854775807]}
      """
    And endpoint request "south none" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/vibrations"
      """
      {"site":"south","device_id":7,"axes":[1.5,2.5,3.5],"samples":[]}
      """
    And endpoint request "north same device" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/vibrations"
      """
      {"site":"north","device_id":7,"axes":[0.25,-0.5,9.75],"samples":[-4]}
      """
    And endpoint request "south absent" is posted on node "node-1" host "snowflake-{{test_id}}.example.com" path "/vibrations"
      """
      {"site":"south","device_id":8,"axes":[-1.5,-2.5,-3.5]}
      """
    Then endpoint request "north many" answers HTTP 200 with "completed" cause "none"
    And endpoint request "south none" answers HTTP 200 with "completed" cause "none"
    And endpoint request "north same device" answers HTTP 200 with "completed" cause "none"
    And endpoint request "south absent" answers HTTP 200 with "completed" cause "none"
    And the Snowflake table "Vibrations" eventually holds exactly these rows of "Site, Device, Axes, Samples"
      """
      north | 7 | [0.25,-0.5,9.75] | [3,1,2,9223372036854775807]
      north | 7 | [0.25,-0.5,9.75] | [-4]
      south | 7 | [1.5,2.5,3.5] | []
      south | 8 | [-1.5,-2.5,-3.5] | NULL
      """
    And Snowflake received the unanswered insert again, unchanged and under its request ID

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
