@snowflake_key_pair
Feature: Snowflake key-pair authentication and rotation
  A Snowflake client can sign in with a mounted PKCS#8 RSA private key and sign short-lived RS256
  JWTs on demand for every SQL API call. Rotating the mounted signing key with REBIND RESOURCE
  keeps any pending write intact without changing its request identity or losing or duplicating
  rows.

  Background:
    Given Snowflake is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And entity gate deadline is configured as "45s"
    And placeholder "names" holds "database = '{{snowflake_database}}', schema = '{{snowflake_schema}}', warehouse = 'COMPUTE_WH', role = 'READINGS_WRITER'"
    And placeholder "intake" holds these lines
      """
      CREATE SCHEMA reading ( device I64, value DECIMAL< 6, 2 > );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    And placeholder "emitter" holds these lines
      """
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      """

  Scenario Outline: Replacing a Snowflake signing key keeps a pending write intact on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
    And node "node-1" has a Snowflake key-pair sign-in "first" for "EXAMPLE-TEST.DEVICE_WRITER" in resource directory "first_key_path"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE writer_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{first_key_path}}";
      """
    And these Plexus commands are executed on the leader node
      """
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}},
          account = 'example-test', user = 'device_writer',
          private_key_file = '{{ writer_identity }}/writer.p8',
          tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      {{emitter}}
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "initial" with rows
      | device | value |
      | 101    | 20.25 |
      | 202    | 18.50 |
    Then batch "initial" completes
    # Register the next public key in Snowflake while both keys are accepted, upload version 2,
    # and rebind while an insert with interleaved devices is still waiting for its answer.
    When node "node-1" has a Snowflake key-pair sign-in "second" for "EXAMPLE-TEST.DEVICE_WRITER" in resource directory "second_key_path"
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{second_key_path}}";
      """
    And the next Snowflake insert keeps running until it is finished
    And producer "measurements" submits batch "during key rotation" with rows
      | device | value |
      | 101    | 21.50 |
      | 202    | 19.75 |
    Then within "30s" Snowflake is running 1 insert
    Given client "operator" is connected to the leader node
    When client "operator" begins executing these Plexus commands in the background
      """
      REBIND RESOURCE writer_identity TO VERSION 2 FOR CLIENT readings_writer;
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
      - kind=client name=readings_writer from=1 to=2
      """
    And batch "during key rotation" completes
    # Retire the previous key in Snowflake; subsequent writes authenticate with the second key.
    When Snowflake revokes key-pair sign-in "first" for "EXAMPLE-TEST.DEVICE_WRITER"
    And producer "measurements" submits batch "after key retirement" with rows
      | device | value |
      | 101    | 22.00 |
      | 202    | 20.00 |
    Then batch "after key retirement" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      101 | 20.25
      101 | 21.50
      101 | 22.00
      202 | 18.50
      202 | 19.75
      202 | 20.00
      """
    And Snowflake received 3 inserts
    And Snowflake received every insert once
    And every Snowflake request signed in with a verified KEYPAIR_JWT for "EXAMPLE-TEST.DEVICE_WRITER" using key-pairs "first" and "second"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A key-pair Snowflake client retries lost answers, cancels overdue statements, and recovers after refusal and outage on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
    And node "node-1" has a Snowflake key-pair sign-in "first" for "EXAMPLE-TEST.DEVICE_WRITER" in resource directory "first_key_path"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE writer_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{first_key_path}}";
      """
    And these Plexus commands are executed on the leader node
      """
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}},
          account = 'example.test', user = 'device_writer',
          private_key_file = '{{ writer_identity }}/writer.p8',
          tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 1500 };
      {{emitter}}
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    # 1. Lost answer: the emitter repeats the insert unchanged under the same request ID with a
    #    fresh signed KEYPAIR_JWT.
    And the connection ends before the answer to the next Snowflake insert arrives
    And producer "measurements" submits batch "lost answer" with rows
      | device | value |
      | 11     | 10.50 |
    Then batch "lost answer" completes
    And Snowflake received the unanswered insert again, unchanged and under its request ID
    # 2. Overdue statement cancellation: submit, status, and cancel all carry verified KEYPAIR_JWTs,
    #    and the retry stores the row once.
    When the next Snowflake insert keeps running until it is cancelled
    And producer "measurements" submits batch "cancelled then retried" with rows
      | device | value |
      | 22     | 20.50 |
    Then within "30s" Snowflake is asked to cancel 1 statement
    And batch "cancelled then retried" completes
    # 3. Grant refusal (403 / 390186) and transient outage (503) preserve work and recover.
    When Snowflake refuses the next insert with HTTP status 403, code "390186" and a wait of 0 seconds
    And producer "measurements" submits batch "after grant refusal" with rows
      | device | value |
      | 33     | 30.50 |
    Then batch "after grant refusal" completes
    When Snowflake refuses the next insert with HTTP status 503, code "390505" and a wait of 1 second
    And producer "measurements" submits batch "after outage" with rows
      | device | value |
      | 44     | 40.50 |
    Then batch "after outage" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      11 | 10.50
      22 | 20.50
      33 | 30.50
      44 | 40.50
      """
    And every Snowflake request signed in with a verified KEYPAIR_JWT for "EXAMPLE-TEST.DEVICE_WRITER" using key-pair "first"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A key-pair Snowflake client keeps label updates non-disruptive, redacts credentials, and survives restart and backup restore on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
    And node "node-1" has a Snowflake key-pair sign-in "first" for "EXAMPLE-TEST.DEVICE_WRITER" in resource directory "first_key_path"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE writer_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{first_key_path}}";
      """
    And these Plexus commands are executed on the leader node
      """
      {{intake}}
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}},
          account = 'example.test', user = 'device_writer',
          private_key_file = '{{ writer_identity }}/writer.p8',
          tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 30000 };
      {{emitter}}
      START;
      SHOW CREATE CLIENT readings_writer;
      """
    Then the last command output contains
      """
      private_key_file = '********'
      """
    And the last command output does not contain
      """
      /writer.p8
      """
    And the last command output does not contain
      """
      BEGIN PRIVATE KEY
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE CLIENT readings_writer;
      """
    Then the last command output contains
      """
      private_key_file: ********
      """
    And the last command output does not contain
      """
      /writer.p8
      """
    # Label-only stability while an insert is running.
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And the next Snowflake insert keeps running until it is finished
    And producer "measurements" submits batch "label stability" with rows
      | device | value |
      | 1      | 20.25 |
    Then within "30s" Snowflake is running 1 insert
    When these Plexus commands are executed on the leader node
      """
      SET LABELS ON EMITTER archive_readings { 'owner' = 'Platform' };
      SET LABELS ON CLIENT readings_writer { 'owner' = 'Platform' };
      """
    Then batch "label stability" remains pending for "200ms"
    And Snowflake received 4 statements
    When Snowflake finishes the running insert
    Then batch "label stability" completes
    # Restart continuity.
    When the cluster is restarted
    Given client "app after restart" is connected to the leader node
    When within "60s" client "app after restart" opens producer "after restart" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "after restart" submits batch "second" with rows
      | device | value |
      | 2      | 21.50 |
    Then batch "second" completes
    # CLI backup and restore preserve the mounted key-pair resource version and redaction.
    And the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "keypair.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI restores "domain {{domain}} --as {{domain}}_copy" from "keypair.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}_copy" with 1 resource versions and 5 models
    Given the active domain is "{{domain}}_copy"
    When these Plexus commands are executed on the leader node
      """
      START;
      SHOW CREATE CLIENT readings_writer;
      """
    Then the last command output contains
      """
      private_key_file = '********'
      """
    And the last command output does not contain
      """
      /writer.p8
      """
    Given client "app on copy" is connected to the leader node
    When within "30s" client "app on copy" opens producer "copy" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "copy" submits batch "from copy" with rows
      | device | value |
      | 3      | 22.75 |
    Then batch "from copy" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      1 | 20.25
      2 | 21.50
      3 | 22.75
      """
    And every Snowflake request signed in with a verified KEYPAIR_JWT for "EXAMPLE-TEST.DEVICE_WRITER" using key-pair "first"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
