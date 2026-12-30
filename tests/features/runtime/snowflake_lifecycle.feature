@snowflake_lifecycle
Feature: Changes around a running Snowflake insert
  Whatever an operator changes while Snowflake still runs an insert, the emitter first learns what
  became of it. No planned change, stop, move or restart loses a row or stores it twice.

  Background:
    Given Snowflake is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And entity gate deadline is configured as "45s"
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
    And placeholder "client" holds these lines
      """
      CREATE SNOWFLAKE CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 60000 };
      """
    And placeholder "emitter" holds these lines
      """
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'Device' = input.device, 'Value' = input.value }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      """

  Scenario Outline: New labels leave a running Snowflake insert alone, and a new table waits for it on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "Measurements" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
    And Snowflake table "Later Measurements" exists with columns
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
      {{client}}
      {{emitter}}
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And the next Snowflake insert keeps running until it is finished
    And producer "measurements" submits batch "running" with rows
      | device | value |
      | 1      | 20.25 |
    Then within "30s" Snowflake is running 1 insert
    # The question whether a statement commits itself, two lookups of the table and the insert.
    # Labels change nothing about how an entity runs, so they add no statement and no connection.
    When these Plexus commands are executed on the leader node
      """
      SET LABELS ON EMITTER archive_readings { 'owner' = 'Platform' };
      SET LABELS ON CLIENT readings_writer { 'owner' = 'Platform' };
      """
    Then batch "running" remains pending for "200ms"
    And Snowflake received 4 statements
    Given client "operator" is connected to the leader node
    And the next entity drain waiting for an emitter in domain "{{domain}}" is observed
    When client "operator" begins executing these Plexus commands in the background
      """
      ALTER SNOWFLAKE TABLE EMITTER archive_readings SET TABLE 'Later Measurements';
      """
    Then the entity drain waiting for an emitter in domain "{{domain}}" is observed
    When Snowflake finishes the running insert
    Then within "15s" the background Plexus execution succeeds after the release
    And the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    And batch "running" completes
    When producer "measurements" submits batch "after the change" with rows
      | device | value |
      | 2      | 21.5  |
    Then batch "after the change" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      1 | 20.25
      """
    And the Snowflake table "Later Measurements" eventually holds exactly these rows of "Device, Value"
      """
      2 | 21.50
      """
    And Snowflake received 2 inserts
    And Snowflake received every insert once

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A STOP waits for a running Snowflake insert, and a START sends nothing again on <cluster_size> nodes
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
      {{client}}
      {{emitter}}
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And the next Snowflake insert keeps running until it is finished
    And producer "measurements" submits batch "running" with rows
      | device | value |
      | 1      | 20.25 |
    Then within "30s" Snowflake is running 1 insert
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then the background Plexus execution is still running after "3s"
    When Snowflake finishes the running insert
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      stopped domain '{{domain}}'
      """
    And the last command output does not contain
      """
      cut
      """
    And batch "running" completes
    And producer "measurements" eventually ends because "domain stopped"
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And within "30s" client "app" opens producer "after the start" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "after the start" submits batch "later" with rows
      | device | value |
      | 2      | 21.5  |
    Then batch "later" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      1 | 20.25
      2 | 21.50
      """
    And Snowflake received 2 inserts
    And Snowflake received every insert once

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A Snowflake emitter moves to another node once its running insert has finished
    Given a 3 node nervix cluster is started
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
      CORDON NODE node-2;
      CORDON NODE node-3;
      {{intake}}
      {{client}}
      {{emitter}}
      START;
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And the next Snowflake insert keeps running until it is finished
    And producer "measurements" submits batch "running" with rows
      | device | value |
      | 1      | 20.25 |
    Then within "30s" Snowflake is running 1 insert
    Given client "operator" is connected to the leader node
    And the next entity drain waiting for an emitter in domain "{{domain}}" is observed
    When client "operator" begins executing these Plexus commands in the background
      """
      RELOCATE EMITTER archive_readings ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the entity drain waiting for an emitter in domain "{{domain}}" is observed
    When Snowflake finishes the running insert
    Then within "15s" the background Plexus execution succeeds after the release
    And the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    And batch "running" completes
    When producer "measurements" submits batch "after the move" with rows
      | device | value |
      | 2      | 21.5  |
    Then batch "after the move" completes
    And within "10s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      messages_total received relay=readings physical_node=node-2 total=1
      """
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      1 | 20.25
      2 | 21.50
      """
    And Snowflake received 2 inserts
    And Snowflake received every insert once

  Scenario Outline: A Snowflake emitter goes on after a restart and in a restored copy of its domain on <cluster_size> nodes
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
      {{client}}
      {{emitter}}
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "first" with rows
      | device | value |
      | 1      | 20.25 |
    Then batch "first" completes
    When the cluster is restarted
    Given client "app after the restart" is connected to the leader node
    When within "60s" client "app after the restart" opens producer "after the restart" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "after the restart" submits batch "second" with rows
      | device | value |
      | 2      | 21.5  |
    Then batch "second" completes
    # The archive carries the mounted version with its token, so the copy signs in on its own.
    And the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "readings.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI restores "domain {{domain}} --as {{domain}}_copy" from "readings.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}_copy" with 1 resource versions and 5 models
    Given the active domain is "{{domain}}_copy"
    When these Plexus commands are executed on the leader node
      """
      START;
      SHOW CREATE CLIENT readings_writer;
      """
    Then the last command output contains
      """
      token_file = '********'
      """
    When within "60s" client "app after the restart" opens producer "in the copy" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "in the copy" submits batch "third" with rows
      | device | value |
      | 3      | 22.75 |
    Then batch "third" completes
    And the Snowflake table "Measurements" eventually holds exactly these rows of "Device, Value"
      """
      1 | 20.25
      2 | 21.50
      3 | 22.75
      """
    And Snowflake received 3 inserts
    And Snowflake received every insert once
    And every Snowflake request signed in with the mounted access token

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Emitters of one Snowflake client take its request places in turn, and another client has its own on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And Snowflake table "First" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
    And Snowflake table "Second" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
    And Snowflake table "Other" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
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
      CREATE RELAY other_readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR other_measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO other_readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SNOWFLAKE CLIENT shared_writer MAX REQUESTS 1
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 60000 };
      CREATE SNOWFLAKE CLIENT other_writer MAX REQUESTS 1
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{snowflake_endpoint}}', {{names}}, {{files}},
          connect_timeout_ms = 5000, status_interval_ms = 250
        }
        EMITTER { timeout_ms = 60000 };
      CREATE SNOWFLAKE TABLE EMITTER first FROM readings TO shared_writer TABLE 'First'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'Device' = input.device }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      CREATE SNOWFLAKE TABLE EMITTER second FROM readings TO shared_writer TABLE 'Second'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'Device' = input.device }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      CREATE SNOWFLAKE TABLE EMITTER other FROM other_readings TO other_writer TABLE 'Other'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'Device' = input.device }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;
      CREATE PLACEMENT first_local FROM readings TO first REQUIRE COLOCATION;
      CREATE PLACEMENT second_local FROM readings TO second REQUIRE COLOCATION;
      CREATE PLACEMENT one_node DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      START;
      """
    # Every emitter has checked its table before a row arrives, so no lookup waits for a place.
    Then within "20s" DESCRIBE EMITTER "first" on the leader node contains
      """
      status: OK
      """
    And within "20s" DESCRIBE EMITTER "second" on the leader node contains
      """
      status: OK
      """
    And within "20s" DESCRIBE EMITTER "other" on the leader node contains
      """
      status: OK
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And within "30s" client "app" opens producer "others" on ingestor "other_measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And the next Snowflake insert keeps running until it is finished
    And producer "measurements" submits batch "for both" with rows
      | device | value |
      | 1      | 20.25 |
    Then within "30s" Snowflake is running 1 insert
    And within "20s" DESCRIBE EMITTER "first" or "second" on the leader node contains
      """
      waiting for a request place from client 'shared_writer'
      """
    When these Plexus commands are executed on node "node-1"
      """
      DESCRIBE CLIENT shared_writer;
      """
    Then the last command output contains
      """
      max requests: 1
      requests in use on this node: 1
      """
    And the last command output contains
      """
      requests waiting on this node: 1
      """
    And Snowflake received 1 insert
    # The other client's place is free.
    When producer "others" submits batch "for the other" with rows
      | device | value |
      | 7      | 20.25 |
    Then batch "for the other" completes
    And the Snowflake table "Other" eventually holds exactly these rows of "Device"
      """
      7
      """
    # The emitter that has the place gets a further row, and the one that waits still comes first.
    When producer "measurements" submits batch "for both again" with rows
      | device | value |
      | 2      | 20.25 |
    Then batch "for both" remains pending for "200ms"
    When Snowflake finishes the running insert
    Then batch "for both" completes
    And batch "for both again" completes
    And the inserts into the Snowflake tables "First, Second" took turns
    # With a second place the inserts of both emitters run side by side.
    When these Plexus commands are executed on the leader node
      """
      ALTER SNOWFLAKE CLIENT shared_writer SET MAX REQUESTS 2;
      """
    And the next Snowflake insert keeps running until it is finished
    And the next Snowflake insert keeps running until it is finished
    And producer "measurements" submits batch "side by side" with rows
      | device | value |
      | 3      | 20.25 |
    Then within "30s" Snowflake is running 2 inserts
    When Snowflake finishes the running inserts
    Then batch "side by side" completes
    And the Snowflake table "First" eventually holds exactly these rows of "Device"
      """
      1
      2
      3
      """
    And the Snowflake table "Second" eventually holds exactly these rows of "Device"
      """
      1
      2
      3
      """
    And Snowflake received every insert once

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
