Feature: Web Console creation of Elasticsearch writers

  Background:
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE es_identity;
      CREATE SCHEMA reading (id STRING, observed_at DATETIME, reading I64);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      """

  @visual_elasticsearch
  Scenario Outline: The console creates a secured Elasticsearch client and keeps the document ID separate from the fields
    Given an Elasticsearch index and its scoped writer resource are ready
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_identity}}";
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='client']" is clicked
    And selector ".create-name" is filled with "visual_writer"
    And selector ".create-client-type [data-client-type='elasticsearch-client']" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "Maximum requests must be a positive whole number"
    When selector ".create-client-max-requests" is filled with "4"
    And selector ".create-client-resource .create-choice-search" is filled with "es_identity"
    Then selector ".create-client-resource [data-value='es_identity']" exists
    When selector ".create-client-resource [data-value='es_identity']" is clicked
    Then selector ".create-client-version [data-value='1']" exists
    When selector ".create-client-version [data-value='1']" is clicked
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(1) .create-client-config-key" is filled with "endpoint"
    And selector ".create-client-config-entry:nth-of-type(1) .create-client-config-value" is filled with "{{es_origin}}"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(2) .create-client-config-key" is filled with "<credential_key>"
    Then selector ".create-client-config-entry:nth-of-type(2) .create-client-config-value[type='password']" exists
    When selector ".create-client-config-entry:nth-of-type(2) .create-client-config-value" is filled with "{{ es_identity }}/encoded-api-key"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(3) .create-client-config-key" is filled with "connect_timeout_ms"
    And selector ".create-client-config-entry:nth-of-type(3) .create-client-config-value" is filled with "5000"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(4) .create-client-config-key" is filled with "tls_ca_file"
    And selector ".create-client-config-entry:nth-of-type(4) .create-client-config-value" is filled with "{{ es_identity }}/ca.pem"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(5) .create-client-config-key" is filled with "timeout_ms"
    And selector ".create-client-config-entry:nth-of-type(5) .create-client-config-value" is filled with "15000"
    Then selector ".create-preview" contains "CREATE ELASTICSEARCH CLIENT visual_writer MAX REQUESTS 4"
    And selector ".create-preview" contains "<credential_key> = '********'"
    And selector ".create-preview" does not contain "encoded-api-key"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='emitter']" is clicked
    And selector ".create-name" is filled with "visual_output"
    And selector ".create-emitter-entity [data-entity='elasticsearch-index']" is clicked
    And selector ".create-emitter-reference .create-choice-search" is filled with "visual_writer"
    Then selector ".create-emitter-reference [data-value='visual_writer']" exists
    When selector ".create-emitter-reference [data-value='visual_writer']" is clicked
    And selector ".create-emitter-input .create-choice-search" is filled with "readings"
    Then selector ".create-emitter-input [data-value='readings']" exists
    When selector ".create-emitter-input [data-value='readings']" is clicked
    And selector ".create-emitter-locator" is filled with "{{es_index}}"
    And selector ".create-emitter-document-id" is filled with "input.id"
    And selector ".create-emitter-publishing [data-mode='ACK']" is clicked
    And selector ".create-emitter-lost-in-flight [data-lost-in-flight='fail']" is clicked
    And selector ".create-emitter-retry-backoff" is filled with "100ms"
    And selector ".create-emitter-retry-max" is filled with "1s"
    And selector ".create-emitter-values .create-emitter-add-value" is clicked
    And selector ".create-emitter-values .create-emitter-value-name" is filled with "reading"
    And selector ".create-emitter-values .create-emitter-value-expression" is filled with "input.reading"
    And selector ".create-emitter-batch-messages" is filled with "4"
    And selector ".create-emitter-batch-size" is filled with "512KiB"
    And selector ".create-emitter-flush [data-flush='immediate']" is clicked
    Then selector ".create-preview" contains "INDEX '{{es_index}}' PROVISIONED DOCUMENT ID input.id"
    And selector ".create-preview" contains "VALUES { 'reading' = input.reading }"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE EMITTER visual_output;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "INDEX '{{es_index}}' PROVISIONED DOCUMENT ID input.id"

    Examples:
      | credential_key    |
      | api_key_file      |
      | bearer_token_file |

  @visual_elasticsearch
  Scenario: The console keeps an Elasticsearch username visible and hides its password file setting
    Given an Elasticsearch index and its scoped writer resource are ready
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_identity}}";
      """
    And the web console is opened on the leader node
    And selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='client']" is clicked
    And selector ".create-name" is filled with "visual_writer"
    And selector ".create-client-type [data-client-type='elasticsearch-client']" is clicked
    And selector ".create-client-max-requests" is filled with "4"
    And selector ".create-client-resource .create-choice-search" is filled with "es_identity"
    Then selector ".create-client-resource [data-value='es_identity']" exists
    When selector ".create-client-resource [data-value='es_identity']" is clicked
    Then selector ".create-client-version [data-value='1']" exists
    When selector ".create-client-version [data-value='1']" is clicked
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(1) .create-client-config-key" is filled with "endpoint"
    And selector ".create-client-config-entry:nth-of-type(1) .create-client-config-value" is filled with "{{es_origin}}"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(2) .create-client-config-key" is filled with "username"
    Then selector ".create-client-config-entry:nth-of-type(2) .create-client-config-value[type='text']" exists
    When selector ".create-client-config-entry:nth-of-type(2) .create-client-config-value" is filled with "readings_writer"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(3) .create-client-config-key" is filled with "password_file"
    Then selector ".create-client-config-entry:nth-of-type(3) .create-client-config-value[type='password']" exists
    When selector ".create-client-config-entry:nth-of-type(3) .create-client-config-value" is filled with "{{ es_identity }}/encoded-api-key"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(4) .create-client-config-key" is filled with "connect_timeout_ms"
    And selector ".create-client-config-entry:nth-of-type(4) .create-client-config-value" is filled with "5000"
    And selector ".create-client-config-add" is clicked
    And selector ".create-client-config-entry:nth-of-type(5) .create-client-config-key" is filled with "timeout_ms"
    And selector ".create-client-config-entry:nth-of-type(5) .create-client-config-value" is filled with "15000"
    Then selector ".create-preview" contains "username = 'readings_writer'"
    And selector ".create-preview" contains "password_file = '********'"
    And selector ".create-preview" does not contain "encoded-api-key"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"

  @visual_elasticsearch_stream
  Scenario: The console creates an Elasticsearch data stream emitter with an event timestamp
    Given an Elasticsearch data stream and its scoped writer resource are ready
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_identity}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 4 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 api_key_file = '{{ es_identity }}/encoded-api-key', tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 15000 };
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='emitter']" is clicked
    And selector ".create-name" is filled with "stream_output"
    And selector ".create-emitter-entity [data-entity='elasticsearch-data-stream']" is clicked
    Then selector ".create-emitter-timestamp-help" contains "@timestamp"
    When selector ".create-emitter-reference .create-choice-search" is filled with "writer"
    Then selector ".create-emitter-reference [data-value='writer']" exists
    When selector ".create-emitter-reference [data-value='writer']" is clicked
    And selector ".create-emitter-input .create-choice-search" is filled with "readings"
    Then selector ".create-emitter-input [data-value='readings']" exists
    When selector ".create-emitter-input [data-value='readings']" is clicked
    And selector ".create-emitter-locator" is filled with "{{es_stream}}"
    And selector ".create-emitter-document-id" is filled with "input.id"
    And selector ".create-emitter-publishing [data-mode='ACK']" is clicked
    And selector ".create-emitter-lost-in-flight [data-lost-in-flight='fail']" is clicked
    And selector ".create-emitter-retry-backoff" is filled with "100ms"
    And selector ".create-emitter-retry-max" is filled with "1s"
    And selector ".create-emitter-values .create-emitter-add-value" is clicked
    And selector ".create-emitter-values .create-emitter-value-name" is filled with "@timestamp"
    And selector ".create-emitter-values .create-emitter-value-expression" is filled with "input.observed_at"
    And selector ".create-emitter-batch-messages" is filled with "4"
    And selector ".create-emitter-batch-size" is filled with "512KiB"
    And selector ".create-emitter-flush [data-flush='immediate']" is clicked
    Then selector ".create-preview" contains "DATA STREAM '{{es_stream}}' PROVISIONED DOCUMENT ID input.id"
    And selector ".create-preview" contains "VALUES { '@timestamp' = input.observed_at }"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE EMITTER stream_output;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "DATA STREAM '{{es_stream}}' PROVISIONED DOCUMENT ID input.id"
