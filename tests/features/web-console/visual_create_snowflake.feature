Feature: Web Console creation of a Snowflake table writer

  @visual_snowflake
  Scenario: The console creates a Snowflake client and a table emitter, and the emitter stores a row
    Given Snowflake is running
    And a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Snowflake table "Visual.Measurements" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
    And node "node-1" has the Snowflake sign-in in resource directory "writer_identity_path"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE writer_identity;
      CREATE SCHEMA reading ( device I64, value DECIMAL< 6, 2 > );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity_path}}";
      """
    When the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='client']" is clicked
    And selector ".create-name" is filled with "visual_writer"
    And selector ".create-client-type [data-client-type='snowflake-client']" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "Maximum requests must be a positive whole number"
    When selector ".create-client-max-requests" is filled with "4"
    And selector ".create-client-resource .create-choice-search" is filled with "writer_identity"
    Then selector ".create-client-resource [data-value='writer_identity']" exists
    When selector ".create-client-resource [data-value='writer_identity']" is clicked
    Then selector ".create-client-version [data-value='1']" exists
    When selector ".create-client-version [data-value='1']" is clicked
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(1) .create-client-config-key" is filled with "endpoint"
    And selector ".create-client-config-entry:nth-of-type(1) .create-client-config-value" is filled with "{{snowflake_endpoint}}"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(2) .create-client-config-key" is filled with "database"
    And selector ".create-client-config-entry:nth-of-type(2) .create-client-config-value" is filled with "{{snowflake_database}}"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(3) .create-client-config-key" is filled with "schema"
    And selector ".create-client-config-entry:nth-of-type(3) .create-client-config-value" is filled with "{{snowflake_schema}}"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(4) .create-client-config-key" is filled with "warehouse"
    And selector ".create-client-config-entry:nth-of-type(4) .create-client-config-value" is filled with "COMPUTE_WH"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(5) .create-client-config-key" is filled with "role"
    And selector ".create-client-config-entry:nth-of-type(5) .create-client-config-value" is filled with "READINGS_WRITER"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(6) .create-client-config-key" is filled with "token_file"
    And selector ".create-client-config-entry:nth-of-type(6) .create-client-config-value" is filled with "{{ writer_identity }}/pat"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(7) .create-client-config-key" is filled with "tls_ca_file"
    And selector ".create-client-config-entry:nth-of-type(7) .create-client-config-value" is filled with "{{ writer_identity }}/ca.pem"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(8) .create-client-config-key" is filled with "connect_timeout_ms"
    And selector ".create-client-config-entry:nth-of-type(8) .create-client-config-value" is filled with "5000"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(9) .create-client-config-key" is filled with "status_interval_ms"
    And selector ".create-client-config-entry:nth-of-type(9) .create-client-config-value" is filled with "250"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(10) .create-client-config-key" is filled with "timeout_ms"
    And selector ".create-client-config-entry:nth-of-type(10) .create-client-config-value" is filled with "30000"
    Then selector ".create-preview" contains "CREATE SNOWFLAKE CLIENT visual_writer MAX REQUESTS 4"
    And selector ".create-preview" contains "token_file = '********'"
    And selector ".create-preview" does not contain "/pat"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='emitter']" is clicked
    And selector ".create-name" is filled with "visual_output"
    And selector ".create-emitter-entity [data-entity='snowflake-table']" is clicked
    And selector ".create-emitter-reference .create-choice-search" is filled with "visual_writer"
    Then selector ".create-emitter-reference [data-value='visual_writer']" exists
    When selector ".create-emitter-reference [data-value='visual_writer']" is clicked
    And selector ".create-emitter-input .create-choice-search" is filled with "readings"
    Then selector ".create-emitter-input [data-value='readings']" exists
    When selector ".create-emitter-input [data-value='readings']" is clicked
    And selector ".create-emitter-locator" is filled with "Visual.Measurements"
    And selector ".create-emitter-publishing [data-mode='ACK']" is clicked
    And selector ".create-emitter-retry-backoff" is filled with "100ms"
    And selector ".create-emitter-retry-max" is filled with "1s"
    And selector ".create-emitter-values .create-emitter-add-value" is clicked
    And selector ".create-emitter-values [data-row='0'] .create-emitter-value-name" is filled with "Device"
    And selector ".create-emitter-values [data-row='0'] .create-emitter-value-expression" is filled with "input.device"
    And selector ".create-emitter-values .create-emitter-add-value" is clicked
    And selector ".create-emitter-values [data-row='1'] .create-emitter-value-name" is filled with "Value"
    And selector ".create-emitter-values [data-row='1'] .create-emitter-value-expression" is filled with "input.value"
    And selector ".create-emitter-batch-messages" is filled with "4"
    And selector ".create-emitter-batch-size" is filled with "512KiB"
    And selector ".create-emitter-flush [data-flush='immediate']" is clicked
    Then selector ".create-preview" contains "TO visual_writer TABLE 'Visual.Measurements'"
    And selector ".create-preview" contains "VALUES { 'Device' = input.device, 'Value' = input.value }"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "ALTER SNOWFLAKE TABLE EMITTER visual_output SET BATCH MAX MESSAGES 5 MAX SIZE 512KiB;"
    And selector ".prompt-row input" is pressed with "Enter"
    And selector ".prompt-row input" is filled with "SHOW CREATE EMITTER visual_output;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "BATCH MAX MESSAGES 5 MAX SIZE 512KiB"
    When selector ".prompt-row input" is filled with "START;"
    And selector ".prompt-row input" is pressed with "Enter"
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "from the console" with rows
      | device | value |
      | 7      | 20.25 |
    Then batch "from the console" completes
    And the Snowflake table "Visual.Measurements" eventually holds exactly these rows of "Device, Value"
      """
      7 | 20.25
      """

  @visual_snowflake
  Scenario: The console creates a key-pair Snowflake client with redacted private_key_file and stores a row
    Given Snowflake is running
    And a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Snowflake table "Visual.KeyPairMeasurements" exists with columns
      | name   | type         |
      | Device | NUMBER(19,0) |
      | Value  | NUMBER(6,2)  |
    And node "node-1" has a Snowflake key-pair sign-in "first" for "EXAMPLE-TEST.DEVICE_WRITER" in resource directory "writer_identity_path"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE writer_identity;
      CREATE SCHEMA reading ( device I64, value DECIMAL< 6, 2 > );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity_path}}";
      """
    When the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='client']" is clicked
    And selector ".create-name" is filled with "visual_keypair_writer"
    And selector ".create-client-type [data-client-type='snowflake-client']" is clicked
    And selector ".create-client-max-requests" is filled with "4"
    And selector ".create-client-resource .create-choice-search" is filled with "writer_identity"
    Then selector ".create-client-resource [data-value='writer_identity']" exists
    When selector ".create-client-resource [data-value='writer_identity']" is clicked
    Then selector ".create-client-version [data-value='1']" exists
    When selector ".create-client-version [data-value='1']" is clicked
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(1) .create-client-config-key" is filled with "endpoint"
    And selector ".create-client-config-entry:nth-of-type(1) .create-client-config-value" is filled with "{{snowflake_endpoint}}"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(2) .create-client-config-key" is filled with "database"
    And selector ".create-client-config-entry:nth-of-type(2) .create-client-config-value" is filled with "{{snowflake_database}}"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(3) .create-client-config-key" is filled with "schema"
    And selector ".create-client-config-entry:nth-of-type(3) .create-client-config-value" is filled with "{{snowflake_schema}}"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(4) .create-client-config-key" is filled with "warehouse"
    And selector ".create-client-config-entry:nth-of-type(4) .create-client-config-value" is filled with "COMPUTE_WH"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(5) .create-client-config-key" is filled with "role"
    And selector ".create-client-config-entry:nth-of-type(5) .create-client-config-value" is filled with "READINGS_WRITER"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(6) .create-client-config-key" is filled with "account"
    And selector ".create-client-config-entry:nth-of-type(6) .create-client-config-value" is filled with "EXAMPLE-TEST"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(7) .create-client-config-key" is filled with "user"
    And selector ".create-client-config-entry:nth-of-type(7) .create-client-config-value" is filled with "DEVICE_WRITER"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(8) .create-client-config-key" is filled with "private_key_file"
    And selector ".create-client-config-entry:nth-of-type(8) .create-client-config-value" is filled with "{{ writer_identity }}/writer.p8"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(9) .create-client-config-key" is filled with "tls_ca_file"
    And selector ".create-client-config-entry:nth-of-type(9) .create-client-config-value" is filled with "{{ writer_identity }}/ca.pem"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(10) .create-client-config-key" is filled with "connect_timeout_ms"
    And selector ".create-client-config-entry:nth-of-type(10) .create-client-config-value" is filled with "5000"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(11) .create-client-config-key" is filled with "status_interval_ms"
    And selector ".create-client-config-entry:nth-of-type(11) .create-client-config-value" is filled with "250"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(12) .create-client-config-key" is filled with "timeout_ms"
    And selector ".create-client-config-entry:nth-of-type(12) .create-client-config-value" is filled with "30000"
    Then selector ".create-preview" contains "CREATE SNOWFLAKE CLIENT visual_keypair_writer MAX REQUESTS 4"
    And selector ".create-preview" contains "private_key_file = '********'"
    And selector ".create-preview" does not contain "/writer.p8"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "CREATE SNOWFLAKE TABLE EMITTER visual_keypair_output FROM readings TO visual_keypair_writer TABLE 'Visual.KeyPairMeasurements' MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'Device' = input.device, 'Value' = input.value } BATCH MAX MESSAGES 4 MAX SIZE 512KiB FLUSH IMMEDIATE;"
    And selector ".prompt-row input" is pressed with "Enter"
    And selector ".prompt-row input" is filled with "START;"
    And selector ".prompt-row input" is pressed with "Enter"
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "device I64, value DECIMAL< 6, 2 >"
    And producer "measurements" submits batch "from keypair console" with rows
      | device | value |
      | 9      | 19.75 |
    Then batch "from keypair console" completes
    And the Snowflake table "Visual.KeyPairMeasurements" eventually holds exactly these rows of "Device, Value"
      """
      9 | 19.75
      """
    And every Snowflake request signed in with a verified KEYPAIR_JWT for "EXAMPLE-TEST.DEVICE_WRITER" using key-pair "first"
