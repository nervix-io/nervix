Feature: Elasticsearch index emission
  An emitter appends documents to an existing index and keeps each document's result with its
  input. A successful answer to a batch can contain a refused item or be missing an item.

  Background:
    Given an Elasticsearch index and its scoped writer resource are ready
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"

  Scenario Outline: Elasticsearch validates the declared credential choice before activation
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE es_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_identity}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE ELASTICSEARCH CLIENT password_writer MAX REQUESTS 1 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000, username = 'readings_writer',
                 password_file = '{{ es_identity }}/encoded-api-key', tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 15000 };
      CREATE ELASTICSEARCH CLIENT token_writer MAX REQUESTS 1 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 bearer_token_file = '{{ es_identity }}/encoded-api-key', tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 15000 };
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT password_writer;
      """
    Then the last command output contains
      """
      password_file = '********'
      """
    And the last command output does not contain
      """
      encoded-api-key
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT token_writer;
      """
    Then the last command output contains
      """
      bearer_token_file = '********'
      """
    And the last command output does not contain
      """
      encoded-api-key
      """
    When these Plexus commands fail with "mutually exclusive"
      """
      CREATE ELASTICSEARCH CLIENT mixed_writer MAX REQUESTS 1 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 api_key_file = '{{ es_identity }}/encoded-api-key',
                 bearer_token_file = '{{ es_identity }}/encoded-api-key' }
        EMITTER { timeout_ms = 15000 };
      """
    And these Plexus commands fail with "invalid client config key 'username'"
      """
      CREATE ELASTICSEARCH CLIENT ambiguous_writer MAX REQUESTS 1 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000, username = 'wrong:user',
                 password_file = '{{ es_identity }}/encoded-api-key' }
        EMITTER { timeout_ms = 15000 };
      """
    And these Plexus commands fail with "client config key 'username' requires 'password_file'"
      """
      CREATE ELASTICSEARCH CLIENT incomplete_writer MAX REQUESTS 1 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000, username = 'readings_writer' }
        EMITTER { timeout_ms = 15000 };
      """
    And these Plexus commands fail with "missing required client config choice"
      """
      CREATE ELASTICSEARCH CLIENT missing_credential MAX REQUESTS 1 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000 }
        EMITTER { timeout_ms = 15000 };
      """
    And these Plexus commands fail with "mutually exclusive"
      """
      ALTER ELASTICSEARCH CLIENT password_writer
        SET CONFIG { bearer_token_file = '{{ es_identity }}/encoded-api-key' };
      """
    And these Plexus commands fail with "client config key 'endpoint'"
      """
      ALTER ELASTICSEARCH CLIENT password_writer
        SET CONFIG { endpoint = 'http://127.0.0.1:9200' };
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER ELASTICSEARCH CLIENT password_writer SET CONFIG { username = 'another_writer' };
      SHOW CREATE CLIENT password_writer;
      """
    Then the last command output contains
      """
      username = 'another_writer'
      """
    And the last command output contains
      """
      password_file = '********'
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE CLIENT password_writer;
      """
    Then the last command output contains
      """
      password_file: ********
      """
    And the last command output does not contain
      """
      encoded-api-key
      """
    When these Plexus commands are executed on the leader node
      """
      DROP CLIENT token_writer;
      """
    And these Plexus commands fail with "client 'token_writer' not found"
      """
      DESCRIBE CLIENT token_writer;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An Elasticsearch writer changes its mounted credentials during a bulk request
    Given an Elasticsearch writer has mounted <sign_in> credentials
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE es_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_original_credential}}";
      UPLOAD RESOURCE es_identity VERSION "{{es_invalid_credential}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (id STRING, device STRING, reading I64);
      CREATE SCHEMA device_key (device STRING);
      CREATE PARAMETRIZER by_device SCHEMA device_key TTL 5m MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_device;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 90s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_device SET device = message.device
        FLUSH IMMEDIATE;
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 4 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 {{es_writer_settings}}, tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 60000 };
      CREATE ELASTICSEARCH INDEX EMITTER stored FROM readings ATTACHED
        TO writer INDEX '{{es_index}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { 'device' = input.device, 'reading' = input.reading }
        BATCH MAX MESSAGES 8 MAX SIZE 512KiB FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    Given client "app" is connected to the leader node
    And client "operator" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, device STRING, reading I64"
    And these Plexus commands fail with "invalid client config key"
      """
      REBIND RESOURCE es_identity TO VERSION 2 FOR CLIENT writer;
      """
    And the next Elasticsearch bulk reply waits after forwarding
    And producer "measurements" submits batch "before rotation" with rows
      | id    | device | reading |
      | first | alpha  | 10      |
    Then within "30s" the held Elasticsearch bulk exchange is waiting
    When a new Elasticsearch writer credential is prepared
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_new_credential}}";
      """
    When client "operator" begins executing these Plexus commands in the background
      """
      REBIND RESOURCE es_identity TO VERSION 3 FOR CLIENT writer;
      """
    Then the background Plexus execution is still running after "500ms"
    When the held Elasticsearch bulk exchange is released
    Then within "30s" the background Plexus execution succeeds after the release
    And the last command output contains
      """
      quiesce level: DYNAMIC
      """
    And batch "before rotation" completes
    When the previous Elasticsearch token is revoked if used
    And producer "measurements" submits batch "after rotation" with rows
      | id     | device | reading |
      | second | beta   | 20      |
      | third  | alpha  | 30      |
    Then batch "after rotation" completes
    And Elasticsearch received exactly these create attempts by document ID using <scheme>
      """
      {"first":1,"second":1,"third":1}
      """
    And the Elasticsearch index contains exactly these documents
      """
      [{"device":"alpha","reading":10},{"device":"beta","reading":20},{"device":"alpha","reading":30}]
      """

    Examples:
      | cluster_size | sign_in  | scheme |
      | 1            | password | Basic  |
      | 3            | password | Basic  |
      | 1            | bearer   | Bearer |
      | 3            | bearer   | Bearer |

  Scenario Outline: A denied Elasticsearch client resumes after a valid replacement
    Given the Elasticsearch client starts with read-only bearer credentials
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE es_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_original_credential}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (id STRING, device STRING, reading I64);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 90s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 4 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 {{es_writer_settings}}, tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 15000 };
      CREATE ELASTICSEARCH INDEX EMITTER stored FROM readings ATTACHED
        TO writer INDEX '{{es_index}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { 'device' = input.device, 'reading' = input.reading }
        BATCH MAX MESSAGES 8 MAX SIZE 512KiB FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, device STRING, reading I64"
    And producer "measurements" submits batch "waiting for permission" with rows
      | id     | device | reading |
      | denied | alpha  | 10      |
    Then within "30s" DESCRIBE EMITTER "stored" on the leader node contains
      """
      misconfigured: the emitter's destination cannot accept the write as it is configured
      """
    And the Elasticsearch index contains exactly these documents
      """
      []
      """
    When a new Elasticsearch writer credential is prepared
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_new_credential}}";
      """
    And these Plexus commands are executed on the leader node
      """
      REBIND RESOURCE es_identity TO VERSION 2 FOR CLIENT writer;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    And batch "waiting for permission" completes
    And within "30s" DESCRIBE EMITTER "stored" on the leader node contains
      """
      status: OK
      """
    When the previous Elasticsearch token is revoked if used
    And producer "measurements" submits batch "with permission" with rows
      | id      | device | reading |
      | allowed | beta   | 20      |
    Then batch "with permission" completes
    And the Elasticsearch index contains exactly these documents
      """
      [{"device":"alpha","reading":10},{"device":"beta","reading":20}]
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An Elasticsearch bulk response settles each document independently
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE es_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_identity}}";
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (id STRING, device STRING, reading I64);
      CREATE SCHEMA device_key (device STRING);
      CREATE PARAMETRIZER by_device SCHEMA device_key TTL 5m MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_device;
      CREATE SCHEMA refused_reading (id STRING, external_code STRING OPTIONAL);
      CREATE RELAY refused_readings SCHEMA refused_reading PARAMETRIZED BY by_device;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_device SET device = message.device
        FLUSH IMMEDIATE;
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 4 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 api_key_file = '{{ es_identity }}/encoded-api-key', tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 15000 };
      CREATE ELASTICSEARCH INDEX EMITTER stored FROM readings ATTACHED
        TO writer INDEX '{{es_index}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { 'device' = input.device, 'reading' = input.reading }
        BATCH MAX MESSAGES 8 MAX SIZE 512KiB FLUSH EACH 250ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION refused_reading_subscription TO refused_readings;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, device STRING, reading I64"
    And producer "measurements" submits batch "readings" with rows
      | id    | device | reading |
      | one   | alpha  | 10      |
      | two   | beta   | 20      |
      | one   | alpha  | 99      |
      | three | beta   | 30      |
    Then batch "readings" reports only row 3 rejected
    And within "30s" DESCRIBE EMITTER "stored" on the leader node contains
      """
      event="elasticsearch_create_with_shard_shortfall"} total=3
      """
    And Elasticsearch received exactly these create attempts by document ID
      """
      {"one":2,"two":1,"three":1}
      """
    And the Elasticsearch index contains exactly these documents
      """
      [{"device":"alpha","reading":10},{"device":"beta","reading":20},{"device":"beta","reading":30}]
      """

    When these Plexus commands are executed on the leader node
      """
      ALTER ELASTICSEARCH INDEX EMITTER stored
        SET ON ANY ERROR SEND TO refused_readings SET id = input.id, external_code = error.external_code;
      """
    And producer "measurements" submits batch "routed refusal" with rows
      | id  | device | reading |
      | one | alpha  | 99      |
    Then batch "routed refusal" completes
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      "id":"one" | "external_code":"version_conflict_engine_exception"
      """

    When valid and invalid Elasticsearch writer replacements are prepared
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_invalid_replacement}}";
      UPLOAD RESOURCE es_identity VERSION "{{es_valid_replacement}}";
      """
    And these Plexus commands fail with "invalid client config key 'api_key_file'"
      """
      REBIND RESOURCE es_identity TO VERSION 2 FOR CLIENT writer;
      """
    And producer "measurements" submits batch "original binding" with rows
      | id   | device | reading |
      | four | alpha  | 40      |
    Then batch "original binding" completes
    When these Plexus commands are executed on the leader node
      """
      REBIND RESOURCE es_identity TO VERSION 3 FOR CLIENT writer;
      """
    Then the last command output contains
      """
      - kind=client name=writer from=1 to=3
      """
    When the original Elasticsearch writer key is revoked
    And producer "measurements" submits batch "replacement binding" with rows
      | id   | device | reading |
      | five | beta   | 50      |
    Then batch "replacement binding" completes
    And Elasticsearch received exactly these create attempts by document ID
      """
      {"one":3,"two":1,"three":1,"four":1,"five":1}
      """
    And the Elasticsearch index contains exactly these documents
      """
      [{"device":"alpha","reading":10},{"device":"beta","reading":20},{"device":"beta","reading":30},{"device":"alpha","reading":40},{"device":"beta","reading":50}]
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Only unanswered Elasticsearch creates follow the lost in flight action
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE es_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_identity}}";
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (id STRING, device STRING, reading I64);
      CREATE SCHEMA device_key (device STRING);
      CREATE PARAMETRIZER by_device SCHEMA device_key TTL 5m MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_device;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_device SET device = message.device
        FLUSH IMMEDIATE;
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 4 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 api_key_file = '{{ es_identity }}/encoded-api-key', tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 15000 };
      CREATE ELASTICSEARCH INDEX EMITTER stored FROM readings ATTACHED
        TO writer INDEX '{{es_index}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT <action>
        VALUES { 'device' = input.device, 'reading' = input.reading }
        BATCH MAX MESSAGES 8 MAX SIZE 512KiB FLUSH EACH 250ms MAX BATCH SIZE 1MiB;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, device STRING, reading I64"
    And Elasticsearch's next bulk answer keeps only its first item
    And producer "measurements" submits batch "unfinished answer" with rows
      | id  | device | reading |
      | one | alpha  | 10      |
      | two | alpha  | 20      |
    Then batch "unfinished answer" <outcome>
    When producer "measurements" submits batch "other device" with rows
      | id    | device | reading |
      | three | beta   | 30      |
    Then batch "other device" completes
    And within "30s" DESCRIBE EMITTER "stored" on the leader node contains
      """
      action=<reported_action> messages=1
      """
    And Elasticsearch received exactly these create attempts by document ID
      """
      {"one":1,"two":<second_attempts>,"three":1}
      """
    And the Elasticsearch index contains exactly these documents
      """
      [{"device":"alpha","reading":10},{"device":"alpha","reading":20},{"device":"beta","reading":30}]
      """

    Examples:
      | cluster_size | action           | reported_action  | outcome                     | second_attempts |
      | 1            | FAIL             | fail             | reports only row 2 rejected | 1               |
      | 3            | FAIL             | fail             | reports only row 2 rejected | 1               |
      | 1            | ASSUME DELIVERED | assume_delivered | completes                   | 1               |
      | 3            | ASSUME DELIVERED | assume_delivered | completes                   | 1               |
      | 1            | RESEND           | resend           | reports only row 2 rejected | 2               |
      | 3            | RESEND           | resend           | reports only row 2 rejected | 2               |

  Scenario Outline: Elasticsearch verification reports a stalled TLS connection
    Given a <cluster_size> node nervix cluster is started
    And a silent endpoint "es_stalled_peer" is listening
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE es_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_identity}}";
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (device STRING, reading I64);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 1 MOUNT es_identity VERSION 1
        CONFIG { endpoint = 'https://{{es_stalled_peer}}', connect_timeout_ms = 1000,
                 api_key_file = '{{ es_identity }}/encoded-api-key', tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 15000 };
      CREATE ELASTICSEARCH INDEX EMITTER stored FROM readings
        TO writer INDEX '{{es_index}}' PROVISIONED
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { 'device' = input.device, 'reading' = input.reading }
        BATCH MAX MESSAGES 2 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Then the silent endpoint "es_stalled_peer" eventually accepts a connection
    And within "20s" DESCRIBE EMITTER "stored" on the leader node contains
      """
      within connect_timeout_ms 1s
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Elasticsearch applies the operation deadline and gives up a refused document
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE es_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_identity}}";
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (id STRING, device STRING, reading I64);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 1 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 1000,
                 api_key_file = '{{ es_identity }}/encoded-api-key', tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 2000 };
      CREATE ELASTICSEARCH INDEX EMITTER stored FROM readings ATTACHED
        TO writer INDEX '{{es_index}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s GIVE UP AFTER 0s ON LOST IN FLIGHT FAIL
        VALUES { 'device' = input.device, 'reading' = input.reading }
        BATCH MAX MESSAGES 2 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, device STRING, reading I64"
    And Elasticsearch refuses its next bulk request before processing any documents
    And producer "measurements" submits batch "busy" with rows
      | id   | device | reading |
      | busy | alpha  | 10      |
    Then batch "busy" reports only row 1 rejected
    When Elasticsearch accepts its next bulk request and stalls its reply
    And producer "measurements" submits batch "stalled" with rows
      | id      | device | reading |
      | stalled | beta   | 20      |
    Then batch "stalled" reports only row 1 rejected
    And within "30s" DESCRIBE EMITTER "stored" on the leader node contains
      """
      action=fail messages=1
      """
    And Elasticsearch received exactly these create attempts by document ID
      """
      {"busy":1,"stalled":1}
      """
    And the Elasticsearch index contains exactly these documents
      """
      [{"device":"beta","reading":20}]
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Replacing a refused Elasticsearch credential delivers a pending write without stopping the graph
    Given a <cluster_size> node nervix cluster is started
    And an Elasticsearch read-only resource is prepared
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE es_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_readonly_identity}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (id STRING, device STRING, reading I64);
      CREATE SCHEMA device_key (device STRING);
      CREATE PARAMETRIZER by_device SCHEMA device_key TTL 5m MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_device;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_device SET device = message.device
        FLUSH IMMEDIATE;
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 4 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 api_key_file = '{{ es_identity }}/encoded-api-key', tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 15000 };
      CREATE ELASTICSEARCH INDEX EMITTER stored FROM readings ATTACHED
        TO writer INDEX '{{es_index}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { 'device' = input.device, 'reading' = input.reading }
        BATCH MAX MESSAGES 8 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, device STRING, reading I64"
    And producer "measurements" submits batch "refused_pending" with rows
      | id  | device | reading |
      | one | alpha  | 10      |
      | two | beta   | 20      |
    Then within "30s" DESCRIBE EMITTER "stored" on the leader node contains
      """
      misconfigured:
      """
    And batch "refused_pending" remains pending for "300ms"
    And the Elasticsearch index contains exactly these documents
      """
      []
      """
    When valid and invalid Elasticsearch writer replacements are prepared
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_invalid_replacement}}";
      UPLOAD RESOURCE es_identity VERSION "{{es_valid_replacement}}";
      """
    And these Plexus commands fail with "invalid client config key 'api_key_file'"
      """
      REBIND RESOURCE es_identity TO VERSION 2 FOR CLIENT writer;
      """
    Then batch "refused_pending" remains pending for "200ms"
    When these Plexus commands are executed on the leader node
      """
      REBIND RESOURCE es_identity TO VERSION 3 FOR CLIENT writer;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    And the last command output contains
      """
      - kind=client name=writer from=1 to=3
      """
    And batch "refused_pending" completes
    And within "30s" DESCRIBE EMITTER "stored" on the leader node contains
      """
      status: OK
      """
    And the Elasticsearch index contains exactly these documents
      """
      [{"device":"alpha","reading":10},{"device":"beta","reading":20}]
      """
    When producer "measurements" submits batch "after_repair" with rows
      | id    | device | reading |
      | three | alpha  | 30      |
    Then batch "after_repair" completes
    And the Elasticsearch index contains exactly these documents
      """
      [{"device":"alpha","reading":10},{"device":"beta","reading":20},{"device":"alpha","reading":30}]
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Live Elasticsearch credential rebind preserves in-flight replies and ambiguous delivery handling
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE es_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_identity}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (id STRING, device STRING, reading I64);
      CREATE SCHEMA device_key (device STRING);
      CREATE PARAMETRIZER by_device SCHEMA device_key TTL 5m MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_device;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_device SET device = message.device
        FLUSH IMMEDIATE;
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 4 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 api_key_file = '{{ es_identity }}/encoded-api-key', tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 15000 };
      CREATE ELASTICSEARCH INDEX EMITTER stored FROM readings ATTACHED
        TO writer INDEX '{{es_index}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { 'device' = input.device, 'reading' = input.reading }
        BATCH MAX MESSAGES 8 MAX SIZE 512KiB FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, device STRING, reading I64"
    And producer "measurements" submits batch "confirmed_before" with rows
      | id  | device | reading |
      | one | alpha  | 10      |
    Then batch "confirmed_before" completes
    When valid and invalid Elasticsearch writer replacements are prepared
    And another valid Elasticsearch writer replacement is prepared
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_valid_replacement}}";
      UPLOAD RESOURCE es_identity VERSION "{{es_second_valid_replacement}}";
      """
    And the next Elasticsearch bulk reply waits after forwarding
    And producer "measurements" submits batch "held_reply" with rows
      | id  | device | reading |
      | two | beta   | 20      |
    Then within "30s" the held Elasticsearch bulk exchange is waiting
    Given client "operator" is connected to the leader node
    When client "operator" begins executing these Plexus commands in the background
      """
      REBIND RESOURCE es_identity TO VERSION 2 FOR CLIENT writer;
      """
    Then the background Plexus execution is still running after "500ms"
    When the held Elasticsearch bulk exchange is released
    Then within "30s" the background Plexus execution succeeds after the release
    And the last command output contains
      """
      quiesce level: DYNAMIC
      """
    And the last command output contains
      """
      - kind=client name=writer from=1 to=2
      """
    And batch "held_reply" completes
    When the original Elasticsearch writer key is revoked
    And producer "measurements" submits batch "after_held_rebind" with rows
      | id    | device | reading |
      | three | alpha  | 30      |
    Then batch "after_held_rebind" completes
    When the next Elasticsearch bulk reply will be lost after Elasticsearch accepts the write
    And producer "measurements" submits batch "ambiguous_in_flight" with rows
      | id   | device | reading |
      | four | beta   | 40      |
    Then within "30s" the held Elasticsearch bulk exchange is waiting
    When client "operator" begins executing these Plexus commands in the background
      """
      REBIND RESOURCE es_identity TO VERSION 3 FOR CLIENT writer;
      """
    Then the background Plexus execution is still running after "500ms"
    When the held Elasticsearch bulk exchange is released
    Then within "30s" the background Plexus execution succeeds after the release
    And batch "ambiguous_in_flight" reports only row 1 rejected
    When producer "measurements" submits batch "after_ambiguous_rebind" with rows
      | id   | device | reading |
      | five | alpha  | 50      |
    Then batch "after_ambiguous_rebind" completes
    And Elasticsearch received exactly these create attempts by document ID
      """
      {"one":1,"two":1,"three":1,"four":1,"five":1}
      """
    And the Elasticsearch index contains exactly these documents
      """
      [{"device":"alpha","reading":10},{"device":"beta","reading":20},{"device":"alpha","reading":30},{"device":"beta","reading":40},{"device":"alpha","reading":50}]
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
