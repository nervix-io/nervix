@snowflake_outcomes
Feature: Rows that Snowflake does not simply confirm
  A Snowflake table emitter keeps the rows it was given until Snowflake confirms them or refuses
  them. While the table, the access token or the connection stands in the way, the emitter goes on
  trying, and DESCRIBE EMITTER names the cause. Once the cause is gone, the same rows are stored
  once.

  Background:
    Given Snowflake is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And placeholder "names" holds "database = '{{snowflake_database}}', schema = '{{snowflake_schema}}', warehouse = 'COMPUTE_WH', role = 'READINGS_WRITER'"
    And placeholder "files" holds "token_file = '{{ writer_identity }}/pat', tls_ca_file = '{{ writer_identity }}/ca.pem'"
    And placeholder "intake" holds these lines
      """
      CREATE SCHEMA reading ( device I64, value DECIMAL< 6, 2 > );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """

  Scenario Outline: An unusable Snowflake table is named with its fault until its operator repairs it on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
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
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES {
            'Device' = input.device, 'Value' = input.value, 'Tags' = split('roof,north', ',')
          }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "held" with rows
      | device | value |
      | 7      | 20.25 |
    Then within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      misconfigured: table 'Measurements' does not exist
      """
    When the operator creates Snowflake table "Measurements" with columns
      | name   | type                     |
      | Device | NUMBER(19,0)             |
      | Val    | NUMBER(6,2)              |
      | Tags   | ARRAY(VARCHAR(16777216)) |
    Then within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      misconfigured: table 'Measurements' cannot be used as configured: it has no column 'Value'
      """
    When the operator replaces Snowflake table "Measurements" with one that has columns
      | name   | type                     |
      | Device | NUMBER(19,0)             |
      | Value  | VARCHAR(10)              |
      | Tags   | ARRAY(VARCHAR(16777216)) |
    Then within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      misconfigured: table 'Measurements' cannot be used as configured: its column 'Value' is VARCHAR(10), which does not take the type mapped to it
      """
    # A list column that does not say what its elements are could change them on the way in.
    When the operator replaces Snowflake table "Measurements" with one that has columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
      | Tags   | ARRAY        |
    Then within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      misconfigured: table 'Measurements' cannot be used as configured: the type of its column 'Tags' is not supported
      """
    When the operator replaces Snowflake table "Measurements" with one that has columns
      | name     | type                     |
      | Device   | NUMBER(19,0)             |
      | Value    | NUMBER(6,2)              |
      | Tags     | ARRAY(VARCHAR(16777216)) |
      | Operator | VARCHAR(10) NOT NULL     |
    Then within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      misconfigured: table 'Measurements' cannot be used as configured: its column 'Operator' needs a value, and VALUES gives it none
      """
    And batch "held" remains pending for "200ms"
    And Snowflake received 0 inserts
    When the operator replaces Snowflake table "Measurements" with one that has columns
      | name     | type                     |
      | Device   | NUMBER(19,0)             |
      | Value    | NUMBER(6,2)              |
      | Tags     | ARRAY(VARCHAR(16777216)) |
      | Operator | VARCHAR(10)              |
    Then batch "held" completes
    And within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      misconfigured: -
      """
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value, Tags, Operator"
      """
      7 | 20.25 | ["roof","north"] | NULL
      """
    And Snowflake received 1 insert

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The SQL API needs AUTOCOMMIT to be TRUE. Without it, Snowflake could answer that an insert stored
  # its rows and take them back afterwards, so the emitter writes nothing.
  Scenario Outline: A Snowflake user whose statements do not commit themselves gets no rows on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
    And AUTOCOMMIT is FALSE for the Snowflake user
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
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "held" with rows
      | device | value |
      | 7      | 20.25 |
    Then within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      misconfigured: table 'Measurements' cannot be used as configured: AUTOCOMMIT is FALSE for the client's user, and the SQL API needs it to be TRUE
      """
    And batch "held" remains pending for "200ms"
    And Snowflake received 0 inserts
    When the administrator sets AUTOCOMMIT to TRUE for the Snowflake user
    Then batch "held" completes
    And within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      misconfigured: -
      """
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      7 | 20.25
      """
    And Snowflake received 1 insert

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The emitter remembers the definition it checked and does not read it before every insert. So each
  # insert carries that definition, and stores nothing when the table has another one by then.
  Scenario Outline: A Snowflake table changed after its check never gets a rounded value on <cluster_size> nodes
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
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "as checked" with rows
      | device | value |
      | 7      | 20.25 |
    Then batch "as checked" completes
    When the operator alters Snowflake table "Measurements"
      """
      RENAME COLUMN "Value" TO "Reading"
      """
    And producer "measurements" submits batch "renamed column" with rows
      | device | value |
      | 7      | 21.5  |
    Then within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      misconfigured: table 'Measurements' cannot be used as configured: it has no column 'Value'
      """
    And batch "renamed column" remains pending for "200ms"
    When the operator alters Snowflake table "Measurements"
      """
      RENAME COLUMN "Reading" TO "Value"
      """
    Then batch "renamed column" completes
    # The column now holds two digits before the decimal point, and the emitter still knows it as one
    # that holds four. Only the value that no longer fits is refused.
    When the operator alters Snowflake table "Measurements"
      """
      ALTER COLUMN "Value" SET DATA TYPE NUMBER(4,2)
      """
    And producer "measurements" submits batch "narrower column" with rows
      | device | value  |
      | 7      | 22.75  |
      | 8      | 123.45 |
    Then batch "narrower column" reports only row 2 rejected
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      7 | 20.25
      7 | 21.50
      7 | 22.75
      """
    And the Snowflake inserts appended "1, -, 1, 0, 1" rows
    And Snowflake received every insert once

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A Snowflake account that completes no secure connection is reported within connect_timeout_ms on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And a silent endpoint "silent_account" is listening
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
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = 'https://{{silent_account}}', {{names}}, {{files}},
          connect_timeout_ms = 1000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    # The emitter checks its table before it writes, so the silent account stalls that check.
    Then the silent endpoint "silent_account" eventually accepts a connection
    And within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      within connect_timeout_ms 1s
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A Snowflake insert without an answer ends at timeout_ms and is asked about again on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
    And Snowflake leaves inserts without an answer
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
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 3000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 3000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "unanswered" with rows
      | device | value |
      | 7      | 20.25 |
    Then within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      within timeout_ms 3s
      """
    And batch "unanswered" remains pending for "200ms"
    # A reading that arrives now waits behind the insert whose outcome nobody knows yet.
    When producer "measurements" submits batch "behind it" with rows
      | device | value |
      | 8      | 18.5  |
    And Snowflake answers inserts again
    Then batch "unanswered" completes
    And batch "behind it" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      7 | 20.25
      8 | 18.50
      """
    And Snowflake received the unanswered insert again, unchanged and under its request ID

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Snowflake names a statement as soon as it has it. So the emitter can end an insert that takes
  # longer than timeout_ms, and it learns from Snowflake that the insert stored nothing.
  Scenario Outline: A Snowflake insert that outlasts timeout_ms is cancelled and its rows are written anew on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
    And the next Snowflake insert keeps running until it is cancelled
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
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 2000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "slow" with rows
      | device | value |
      | 7      | 20.25 |
    Then within "30s" Snowflake is asked to cancel 1 statement
    And batch "slow" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      7 | 20.25
      """
    And Snowflake received 2 inserts
    And Snowflake received every insert once

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Snowflake refuses the repeated request because the role lost the warehouse. That says nothing
  # about the first request, which had stored the row.
  Scenario Outline: A refused question about an unanswered Snowflake insert does not count as its answer on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
    And the connection ends before the answer to the next Snowflake insert arrives
    And Snowflake refuses the next insert with HTTP status 422, code "390201" and a wait of 0 seconds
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
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "unanswered" with rows
      | device | value |
      | 7      | 20.25 |
    Then batch "unanswered" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      7 | 20.25
      """
    And Snowflake received 3 inserts
    And Snowflake received the unanswered insert again, unchanged and under its request ID

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A Snowflake emitter gives up its rows once GIVE UP AFTER passes on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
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
      {{intake}}
      CREATE SCHEMA failed_reading ( device I64, error_code STRING, operation STRING );
      CREATE RELAY failed_readings SCHEMA failed_reading UNPARAMETRIZED;
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = 'https://127.0.0.1:1', {{names}}, {{files}},
          connect_timeout_ms = 1000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 500ms GIVE UP AFTER 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_readings
          SET device = input.device, error_code = error.class, operation = error.operation;
      CREATE SUBSCRIPTION failed_readings_subscription TO failed_readings;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "stranded" with rows
      | device | value |
      | 7      | 20.25 |
      | 8      | 18.5  |
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "device":7, | "error_code":"unavailable" | "operation":"publish"
      "device":8, | "error_code":"unavailable" | "operation":"publish"
      """
    # The error arm took both rows, so the producer hears that they were dealt with.
    And batch "stranded" completes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A busy Snowflake delays rows and stores each of them once on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
    And Snowflake refuses the next insert with HTTP status 429, code "390505" and a wait of 2 seconds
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
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 10s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "throttled" with rows
      | device | value |
      | 7      | 20.25 |
    Then batch "throttled" completes
    # Snowflake said that it did not take the first insert, so the second one is new work.
    And Snowflake received 2 inserts
    And the second Snowflake insert arrived at least "2s" after the first
    When the next Snowflake insert keeps running until it is finished
    And producer "measurements" submits batch "slow" with rows
      | device | value |
      | 8      | 18.5  |
    Then within "30s" Snowflake is running 1 insert
    And batch "slow" remains pending for "1s"
    When Snowflake finishes the running insert
    Then batch "slow" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      7 | 20.25
      8 | 18.50
      """
    And Snowflake received 3 inserts
    And Snowflake received every insert once

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A replaced access token comes from a new resource version, and no row is lost on <cluster_size> nodes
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
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    # A version whose file holds no token is refused, and the client goes on with the one it has.
    And node "node-1" has a Snowflake sign-in with the access token "" in resource directory "empty_identity_path"
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{empty_identity_path}}";
      """
    And these Plexus commands fail with "client config key 'token_file' names a file that does not hold one access token"
      """
      REBIND RESOURCE writer_identity TO VERSION 2 FOR CLIENT readings_writer;
      """
    And producer "measurements" submits batch "first token" with rows
      | device | value |
      | 7      | 20.25 |
    Then batch "first token" completes
    # The client is bound to its next token while an insert still runs under the first one.
    When Snowflake accepts the access token "replacement-access-token" as well
    And node "node-1" has a Snowflake sign-in with the access token "replacement-access-token" in resource directory "next_identity_path"
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{next_identity_path}}";
      """
    And the next Snowflake insert keeps running until it is finished
    And producer "measurements" submits batch "during the change" with rows
      | device | value |
      | 7      | 21.5  |
    Then within "30s" Snowflake is running 1 insert
    Given client "operator" is connected to the leader node
    When client "operator" begins executing these Plexus commands in the background
      """
      REBIND RESOURCE writer_identity TO VERSION 3 FOR CLIENT readings_writer;
      """
    Then the background Plexus execution is still running after "500ms"
    When Snowflake finishes the running insert
    Then within "30s" the background Plexus execution succeeds after the release
    And the last command output contains
      """
      quiesce level: DYNAMIC
      """
    And the last command output contains
      """
      - kind=client name=readings_writer from=1 to=3
      """
    And batch "during the change" completes
    When Snowflake revokes the first access token
    And producer "measurements" submits batch "next token" with rows
      | device | value |
      | 8      | 18.5  |
    Then batch "next token" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      7 | 20.25
      7 | 21.50
      8 | 18.50
      """
    And Snowflake received 3 inserts
    And Snowflake received every insert once

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # An emitter writes what it holds before anything about it changes. One whose token is revoked
  # cannot, so its domain is stopped first. The producer hears that its rows were not stored.
  Scenario Outline: A revoked access token is reported and replaced while the domain is stopped on <cluster_size> nodes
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
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "first token" with rows
      | device | value |
      | 7      | 20.25 |
    Then batch "first token" completes
    When Snowflake revokes the first access token
    And producer "measurements" submits batch "revoked token" with rows
      | device | value |
      | 8      | 18.5  |
    Then within "30s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      misconfigured: access to table 'Measurements' was refused
      """
    And batch "revoked token" remains pending for "200ms"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then batch "revoked token" reports only row 1 rejected
    When Snowflake accepts the access token "replacement-access-token" as well
    And node "node-1" has a Snowflake sign-in with the access token "replacement-access-token" in resource directory "next_identity_path"
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{next_identity_path}}";
      """
    And these Plexus commands are executed on the leader node
      """
      REBIND RESOURCE writer_identity TO VERSION 2 FOR CLIENT readings_writer;
      START;
      """
    And within "30s" client "app" opens producer "after the change" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "after the change" submits batch "next token" with rows
      | device | value |
      | 8      | 18.5  |
    Then batch "next token" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      7 | 20.25
      8 | 18.50
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
