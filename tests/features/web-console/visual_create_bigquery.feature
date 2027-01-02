Feature: Web Console creation of a BigQuery table writer

  # A client that names a service account keeps no file, so the form asks for no mounted resource. It
  # asks for one as soon as the author writes a setting that is a file. Nothing here is started, so
  # nobody signs in at Google.
  @visual_bigquery
  Scenario Outline: The console creates a BigQuery client that names a service account on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( device_id STRING, temperature F64 );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      """
    When the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='client']" is clicked
    And selector ".create-name" is filled with "visual_writer"
    And selector ".create-client-type [data-client-type='bigquery-client']" is clicked
    Then selector ".create-client-resource" does not exist
    And selector "#client-config-keys option[value='workload_service_account']" exists
    When selector ".create-client-max-requests" is filled with "4"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(1) .create-client-config-key" is filled with "token_file"
    Then selector ".create-client-resource" exists
    When selector ".create-client-mount-enabled" is clicked
    Then selector ".create-client-resource" does not exist
    When selector ".create-client-config-entry:nth-of-type(1) .create-client-config-key" is filled with "workload_service_account"
    And selector ".create-client-config-entry:nth-of-type(1) .create-client-config-value" is filled with "writer@example.com"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(2) .create-client-config-key" is filled with "endpoint"
    And selector ".create-client-config-entry:nth-of-type(2) .create-client-config-value" is filled with "https://bigquery.googleapis.com"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(3) .create-client-config-key" is filled with "project"
    And selector ".create-client-config-entry:nth-of-type(3) .create-client-config-value" is filled with "nervix-test"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(4) .create-client-config-key" is filled with "dataset"
    And selector ".create-client-config-entry:nth-of-type(4) .create-client-config-value" is filled with "lab"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(5) .create-client-config-key" is filled with "connect_timeout_ms"
    And selector ".create-client-config-entry:nth-of-type(5) .create-client-config-value" is filled with "5000"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(6) .create-client-config-key" is filled with "write_endpoint"
    And selector ".create-client-config-entry:nth-of-type(6) .create-client-config-value" is filled with "https://bigquerystorage.googleapis.com"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(7) .create-client-config-key" is filled with "timeout_ms"
    And selector ".create-client-config-entry:nth-of-type(7) .create-client-config-value" is filled with "30000"
    # The server refuses what is no service account, and the form keeps what was written.
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Failed"
    And selector ".create-error" contains "expected the e-mail address of one Google service account"
    When selector ".create-client-config-entry:nth-of-type(1) .create-client-config-value" is filled with "writer@nervix-test.iam.gserviceaccount.com"
    Then selector ".create-preview" contains "CREATE BIGQUERY CLIENT visual_writer MAX REQUESTS 4"
    And selector ".create-preview" contains "workload_service_account = 'writer@nervix-test.iam.gserviceaccount.com'"
    And selector ".create-preview" does not contain "MOUNT"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "CREATE BIGQUERY TABLE EMITTER visual_output FROM readings TO visual_writer TABLE 'Readings' MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s VALUES { 'device_id' = input.device_id, 'temperature' = input.temperature } BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE;"
    And selector ".prompt-row input" is pressed with "Enter"
    And selector ".prompt-row input" is filled with "SHOW CREATE CLIENT visual_writer;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "workload_service_account = 'writer@nervix-test.iam.gserviceaccount.com'"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
