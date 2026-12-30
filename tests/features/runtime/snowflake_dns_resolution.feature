@snowflake_dns_resolution
Feature: Snowflake name resolution
  A Snowflake emitter's client resolves the host of its `endpoint` through the node's resolver for
  each new connection, and verifies the server's certificate against that host. These scenarios point
  every node at a DNS fixture the scenario controls.

  Background:
    Given Snowflake is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And cluster peers are addressed by "DNS names"
    And placeholder "names" holds "database = '{{snowflake_database}}', schema = '{{snowflake_schema}}', warehouse = 'COMPUTE_WH', role = 'READINGS_WRITER'"
    And placeholder "pipeline" holds these lines
      """
      CREATE SCHEMA reading ( device I64, value DECIMAL< 6, 2 > );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """

  Scenario Outline: Rows reach Snowflake under a host name from the node's DNS on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the Snowflake endpoint is published under fixture DNS name "snowflake.nervix.test"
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
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_dns_endpoint}}', {{names}},
          token_file = '{{ writer_identity }}/pat', tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 10000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      {{pipeline}}
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "readings" with rows
      | device | value |
      | 7      | 20.25 |
      | 8      | 21.50 |
    Then batch "readings" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      7 | 20.25
      8 | 21.50
      """
    And the DNS fixture eventually receives a question for "snowflake.nervix.test"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A server with a certificate <fault> gets no request on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the Snowflake endpoint is published under fixture DNS name "<host>"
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
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_dns_endpoint}}', {{names}},
          <files>,
          connect_timeout_ms = 10000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      {{pipeline}}
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "held" with rows
      | device | value |
      | 7      | 20.25 |
    Then within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      invalid peer certificate: <reason>
      """
    And the DNS fixture eventually receives a question for "<host>"
    And batch "held" remains pending for "200ms"
    And Snowflake received 0 statements

    Examples:
      | cluster_size | fault                   | host                    | files                                                                                  | reason                                                   |
      | 1            | that names another host | snowflake.unlisted.test | token_file = '{{ writer_identity }}/pat', tls_ca_file = '{{ writer_identity }}/ca.pem' | certificate not valid for name "snowflake.unlisted.test" |
      | 3            | that names another host | snowflake.unlisted.test | token_file = '{{ writer_identity }}/pat', tls_ca_file = '{{ writer_identity }}/ca.pem' | certificate not valid for name "snowflake.unlisted.test" |
      | 1            | from an unknown issuer  | snowflake.nervix.test   | token_file = '{{ writer_identity }}/pat'                                               | UnknownIssuer                                            |
      | 3            | from an unknown issuer  | snowflake.nervix.test   | token_file = '{{ writer_identity }}/pat'                                               | UnknownIssuer                                            |

  Scenario Outline: Snowflake rows wait out <answer> for the host name and are stored once on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the Snowflake endpoint is published under fixture DNS name "snowflake.nervix.test"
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
    When the DNS fixture answers "snowflake.nervix.test" with "<answer>"
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity_path}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_dns_endpoint}}', {{names}},
          token_file = '{{ writer_identity }}/pat', tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 10000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      {{pipeline}}
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "held" with rows
      | device | value |
      | 7      | 20.25 |
    Then within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      <lookup_failure>
      """
    And batch "held" remains pending for "200ms"
    And Snowflake received 0 statements
    When the DNS fixture answers "snowflake.nervix.test" with addresses "127.0.0.1"
    Then batch "held" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      7 | 20.25
      """
    And Snowflake received 1 insert

    Examples:
      | cluster_size | answer         | lookup_failure                                                    |
      | 1            | name not found | resolving 'snowflake.nervix.test' failed: the name does not exist |
      | 3            | name not found | resolving 'snowflake.nervix.test' failed: the name does not exist |
      | 1            | silence        | resolving 'snowflake.nervix.test' failed                          |
      | 3            | silence        | resolving 'snowflake.nervix.test' failed                          |
