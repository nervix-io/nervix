Feature: Elasticsearch data stream emission
  A data stream gives the writer one name while Elasticsearch assigns each document to the
  current backing index. Nervix keeps an independent answer for each document.

  Background:
    Given an Elasticsearch data stream and its scoped writer resource are ready
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"

  Scenario Outline: A data stream stores each reading once while its writer changes credentials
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
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (id STRING, device STRING, reading I64, at STRING);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 90s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 4 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 {{es_writer_settings}}, tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 60000 };
      CREATE ELASTICSEARCH DATA STREAM EMITTER stored FROM readings ATTACHED
        TO writer DATA STREAM '{{es_stream}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { '@timestamp' = PARSE::< DATETIME >(input.at), 'device' = input.device, 'reading' = input.reading }
        BATCH MAX MESSAGES 8 MAX SIZE 512KiB FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    Given client "app" is connected to the leader node
    And client "operator" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, device STRING, reading I64, at STRING"
    And the next Elasticsearch bulk reply waits after forwarding
    And producer "measurements" submits batch "before rotation" with rows
      | id    | device | reading | at                             |
      | first | alpha  | 10      | 2026-12-27T18:00:00.000000001Z |
    Then within "30s" the held Elasticsearch bulk exchange is waiting
    When a new Elasticsearch writer credential is prepared
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_new_credential}}";
      """
    And client "operator" begins executing these Plexus commands in the background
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
    And batch "before rotation" completes
    When the previous Elasticsearch token is revoked if used
    And producer "measurements" submits batch "after rotation" with rows
      | id     | device | reading | at                             |
      | second | beta   | 20      | 2026-12-27T18:00:01.000000002Z |
    Then batch "after rotation" completes
    And Elasticsearch received exactly these create attempts by document ID using <scheme>
      """
      {"first":1,"second":1}
      """
    And the Elasticsearch data stream contains exactly these documents
      """
      [{"@timestamp":"2026-12-27T18:00:00.000000001Z","device":"alpha","reading":10},{"@timestamp":"2026-12-27T18:00:01.000000002Z","device":"beta","reading":20}]
      """

    Examples:
      | cluster_size | sign_in  | scheme |
      | 1            | password | Basic  |
      | 3            | password | Basic  |
      | 1            | bearer   | Bearer |
      | 3            | bearer   | Bearer |

  # Spaces in Plexus type arguments keep Cucumber from treating them as example names.
  Scenario Outline: Elasticsearch data stream follows rollover while a batch is in progress
    Given the Elasticsearch stream write index has an unassigned replica
    And a <cluster_size> node nervix cluster is started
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
      CREATE SCHEMA reading (id STRING, device STRING, reading I64, at STRING);
      CREATE SCHEMA device_key (device STRING);
      CREATE PARAMETRIZER by_device SCHEMA device_key TTL 5m MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_device;
      CREATE SCHEMA refused_reading (id STRING, external_code STRING OPTIONAL);
      CREATE RELAY refused_readings SCHEMA refused_reading PARAMETRIZED BY by_device;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 2m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_device SET device = message.device
        FLUSH IMMEDIATE;
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 4 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 api_key_file = '{{ es_identity }}/encoded-api-key', tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 90000 };
      CREATE ELASTICSEARCH DATA STREAM EMITTER stored FROM readings ATTACHED
        TO writer DATA STREAM '{{es_stream}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { '@timestamp' = PARSE::< DATETIME >(input.at), 'device' = input.device, 'reading' = input.reading }
        BATCH MAX MESSAGES 8 MAX SIZE 512KiB FLUSH EACH 250ms MAX BATCH SIZE 1MiB;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, device STRING, reading I64, at STRING"
    And producer "measurements" submits batch "first backing index" with rows
      | id  | device | reading | at                             |
      | one | alpha  | 10      | 2026-12-27T18:00:00.000000001Z |
    Then batch "first backing index" completes
    And within "30s" DESCRIBE EMITTER "stored" on the leader node contains
      """
      event="elasticsearch_create_with_shard_shortfall"} total=1
      """
    And the last command output contains
      """
      ELASTICSEARCH DATA STREAM bulk_request: included in the graph node's measured bytes, 524288 bytes per request, 8 messages per request
      """
    And the last command output contains
      """
      ELASTICSEARCH DATA STREAM stream_metadata: included in the graph node's measured bytes, 4194304 bytes per response
      """
    When these Plexus commands fail with "VALUES requires key '@timestamp'"
      """
      ALTER ELASTICSEARCH DATA STREAM EMITTER stored
        SET TO writer DATA STREAM '{{es_stream}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { 'reading' = input.reading };
      """
    And these Plexus commands fail with "requires an expression that cannot produce null"
      """
      ALTER ELASTICSEARCH DATA STREAM EMITTER stored
        SET TO writer DATA STREAM '{{es_stream}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { '@timestamp' = TRY_PARSE::< DATETIME >(input.at) };
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER ELASTICSEARCH DATA STREAM EMITTER stored
        SET ON ANY ERROR SEND TO refused_readings SET id = input.id, external_code = error.external_code;
      CREATE SUBSCRIPTION refused_reading_subscription TO refused_readings;
      """
    And producer "measurements" submits batch "duplicate in the first backing index" with rows
      | id  | device | reading | at                             |
      | one | alpha  | 99      | 2026-12-27T18:00:00.000000099Z |
    Then batch "duplicate in the first backing index" completes
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      "id":"one" | "external_code":"version_conflict_engine_exception"
      """
    When the next Elasticsearch bulk request waits before forwarding
    And producer "measurements" submits batch "rollover before forwarding" with rows
      | id  | device | reading | at                             |
      | one | beta   | 20      | 2026-12-27T18:00:01.000000002Z |
    And the Elasticsearch data stream rolls over while that bulk is waiting
    Then batch "rollover before forwarding" completes
    When the next Elasticsearch bulk reply waits after forwarding
    And producer "measurements" submits batch "rollover after forwarding" with rows
      | id    | device | reading | at                             |
      | three | alpha  | 30      | 2026-12-27T18:00:02.000000003Z |
    And the Elasticsearch data stream rolls over while that bulk is waiting
    Then batch "rollover after forwarding" completes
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
    And these Plexus commands are executed on the leader node
      """
      REBIND RESOURCE es_identity TO VERSION 3 FOR CLIENT writer;
      """
    And the original Elasticsearch writer key is revoked
    And producer "measurements" submits batch "replacement writer" with rows
      | id   | device | reading | at                             |
      | four | beta   | 40      | 2026-12-27T18:00:03.000000004Z |
    Then batch "replacement writer" completes
    And Elasticsearch received exactly these create attempts by document ID
      """
      {"one":3,"three":1,"four":1}
      """
    And the Elasticsearch data stream contains exactly these documents
      """
      [{"@timestamp":"2026-12-27T18:00:00.000000001Z","device":"alpha","reading":10},{"@timestamp":"2026-12-27T18:00:01.000000002Z","device":"beta","reading":20},{"@timestamp":"2026-12-27T18:00:02.000000003Z","device":"alpha","reading":30},{"@timestamp":"2026-12-27T18:00:03.000000004Z","device":"beta","reading":40}]
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Only an invalid timestamp fails its own reading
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
      CREATE SCHEMA reading (id STRING, device STRING, reading I64, at STRING);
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
      CREATE ELASTICSEARCH DATA STREAM EMITTER stored FROM readings ATTACHED
        TO writer DATA STREAM '{{es_stream}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { '@timestamp' = PARSE::< DATETIME >(input.at), 'device' = input.device, 'reading' = input.reading }
        BATCH MAX MESSAGES 8 MAX SIZE 512KiB FLUSH EACH 250ms MAX BATCH SIZE 1MiB;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, device STRING, reading I64, at STRING"
    And producer "measurements" submits batch "timestamp results" with rows
      | id    | device | reading | at                             |
      | one   | alpha  | 10      | 2026-12-27T18:00:00.000000001Z |
      | bad   | alpha  | 99      | 1969-12-31T23:59:59.000000001Z |
      | three | beta   | 30      | 2026-12-27T18:00:02.000000003Z |
    Then batch "timestamp results" reports only row 2 rejected
    And Elasticsearch received exactly these create attempts by document ID
      """
      {"one":1,"three":1}
      """
    And the Elasticsearch data stream contains exactly these documents
      """
      [{"@timestamp":"2026-12-27T18:00:00.000000001Z","device":"alpha","reading":10},{"@timestamp":"2026-12-27T18:00:02.000000003Z","device":"beta","reading":30}]
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Only the unanswered create follows the lost in flight action across rollover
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
      CREATE SCHEMA reading (id STRING, device STRING, reading I64, at STRING);
      CREATE SCHEMA device_key (device STRING);
      CREATE PARAMETRIZER by_device SCHEMA device_key TTL 5m MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_device;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 2m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_device SET device = message.device
        FLUSH IMMEDIATE;
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 4 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 api_key_file = '{{ es_identity }}/encoded-api-key', tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 90000 };
      CREATE ELASTICSEARCH DATA STREAM EMITTER stored FROM readings ATTACHED
        TO writer DATA STREAM '{{es_stream}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT <action>
        VALUES { '@timestamp' = PARSE::< DATETIME >(input.at), 'device' = input.device, 'reading' = input.reading }
        BATCH MAX MESSAGES 8 MAX SIZE 512KiB FLUSH EACH 250ms MAX BATCH SIZE 1MiB;
      START;
      """
    Given client "app" is connected to the leader node
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, device STRING, reading I64, at STRING"
    And producer "measurements" submits batch "confirmed" with rows
      | id        | device | reading | at                             |
      | confirmed | alpha  | 10      | 2026-12-27T18:00:00.000000001Z |
    Then batch "confirmed" completes
    When the next Elasticsearch bulk reply will be lost after Elasticsearch accepts the write
    And producer "measurements" submits batch "unanswered" with rows
      | id         | device | reading | at                             |
      | unanswered | alpha  | 20      | 2026-12-27T18:00:01.000000002Z |
    And the Elasticsearch data stream rolls over while that bulk is waiting
    Then batch "unanswered" <outcome>
    When producer "measurements" submits batch "following" with rows
      | id        | device | reading | at                             |
      | following | beta   | 30      | 2026-12-27T18:00:02.000000003Z |
    Then batch "following" completes
    And within "30s" DESCRIBE EMITTER "stored" on the leader node contains
      """
      action=<reported_action> messages=1
      """
    And Elasticsearch received exactly these create attempts by document ID
      """
      {"confirmed":1,"unanswered":<attempts>,"following":1}
      """
    And the Elasticsearch data stream contains exactly these documents
      """
      [{"@timestamp":"2026-12-27T18:00:00.000000001Z","device":"alpha","reading":10},{"@timestamp":"2026-12-27T18:00:01.000000002Z","device":"alpha","reading":20}<replayed>,{"@timestamp":"2026-12-27T18:00:02.000000003Z","device":"beta","reading":30}]
      """

    Examples:
      | cluster_size | action           | reported_action  | outcome                     | attempts | replayed                                                                       |
      | 1            | FAIL             | fail             | reports only row 1 rejected | 1        |                                                                                |
      | 3            | FAIL             | fail             | reports only row 1 rejected | 1        |                                                                                |
      | 1            | ASSUME DELIVERED | assume_delivered | completes                   | 1        |                                                                                |
      | 3            | ASSUME DELIVERED | assume_delivered | completes                   | 1        |                                                                                |
      | 1            | RESEND           | resend           | completes                   | 2        | ,{"@timestamp":"2026-12-27T18:00:01.000000002Z","device":"alpha","reading":20} |
      | 3            | RESEND           | resend           | completes                   | 2        | ,{"@timestamp":"2026-12-27T18:00:01.000000002Z","device":"alpha","reading":20} |

  Scenario Outline: Elasticsearch stream verification reports a stalled TLS connection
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
      CREATE ELASTICSEARCH DATA STREAM EMITTER stored FROM readings
        TO writer DATA STREAM '{{es_stream}}' PROVISIONED
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { '@timestamp' = PARSE::< DATETIME >('2026-12-27T18:00:00.123456789Z'), 'device' = input.device, 'reading' = input.reading }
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

  Scenario Outline: Elasticsearch stream applies the operation deadline and gives up a refused document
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
      CREATE ELASTICSEARCH DATA STREAM EMITTER stored FROM readings ATTACHED
        TO writer DATA STREAM '{{es_stream}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s GIVE UP AFTER 0s ON LOST IN FLIGHT FAIL
        VALUES { '@timestamp' = PARSE::< DATETIME >('2026-12-27T18:00:00.123456789Z'), 'device' = input.device, 'reading' = input.reading }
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
    And the Elasticsearch data stream contains exactly these documents
      """
      [{"@timestamp":"2026-12-27T18:00:00.123456789Z","device":"beta","reading":20}]
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A data stream emitter keeps its timestamp, label and destination through backup and restore
    Given a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE es_identity;
      CREATE SCHEMA reading (id STRING, observed_at DATETIME SENSITIVE, reading I64);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE es_identity VERSION "{{es_identity}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE ELASTICSEARCH CLIENT writer MAX REQUESTS 1 MOUNT es_identity VERSION 1
        CONFIG { endpoint = '{{es_origin}}', connect_timeout_ms = 5000,
                 api_key_file = '{{ es_identity }}/encoded-api-key', tls_ca_file = '{{ es_identity }}/ca.pem' }
        EMITTER { timeout_ms = 15000 };
      """
    And these Plexus commands fail with "use leak_sensitive(...) explicitly"
      """
      CREATE ELASTICSEARCH DATA STREAM EMITTER stored FROM readings
        TO writer DATA STREAM '{{es_stream}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { '@timestamp' = input.observed_at, 'reading' = input.reading }
        BATCH MAX MESSAGES 2 MAX SIZE 512KiB FLUSH IMMEDIATE;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE ELASTICSEARCH DATA STREAM EMITTER stored FROM readings
        TO writer DATA STREAM '{{es_stream}}' PROVISIONED DOCUMENT ID input.id
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
        VALUES { '@timestamp' = leak_sensitive(input.observed_at), 'reading' = input.reading }
        BATCH MAX MESSAGES 2 MAX SIZE 512KiB FLUSH IMMEDIATE;
      ALTER ELASTICSEARCH DATA STREAM EMITTER stored DROP DOCUMENT ID;
      SET LABELS ON EMITTER stored { 'purpose' = 'event-history' };
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "stream.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the SHOW CREATE output of every model backup archive "stream.nvxb" holds for domain "{{domain}}" is saved as "original" from node "{{leader}}"
    And the CLI restores "domain {{domain}} --as {{domain}}_copy" from "stream.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}_copy" with 1 resource versions and 4 models
    And the SHOW CREATE output of every model saved as "original" is the same in domain "{{domain}}_copy" on node "{{leader}}"
