Feature: BigQuery emission

  Scenario Outline: Two readings for a device append two BigQuery rows
    Given BigQuery is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has BigQuery writer identity resource directory "writer_identity"
    And BigQuery table "Readings_{{test_id}}" exists with schema
      """
      [
        {"name": "device_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "temperature", "type": "FLOAT64", "mode": "REQUIRED"}
      ]
      """
    When these Plexus commands are executed
      """
      CREATE RESOURCE writer_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA device_key (device_id STRING);
      CREATE PARAMETRIZER by_device SCHEMA device_key TTL 5m MAX BRANCHES 16 EVICT LRU;
      CREATE SCHEMA reading (device_id STRING, temperature F64);
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_device;
      CREATE CLIENT PRODUCER INGESTOR reading_source
        FROM SCHEMA reading MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO readings INHERIT ALL
        PARAMETRIZED BY by_device
        SET device_id = message.device_id
        FLUSH IMMEDIATE;
      CREATE BIGQUERY CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{bigquery_rest_addr}}',
          project = '{{bigquery_project}}',
          dataset = '{{bigquery_dataset}}',
          token_file = '{{ writer_identity }}/access-token',
          tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000
        }
        EMITTER {
          write_endpoint = '{{bigquery_write_addr}}',
          timeout_ms = 10000
        };
      CREATE BIGQUERY TABLE EMITTER archive_readings
        FROM readings
        ATTACHED
        TO readings_writer TABLE 'Readings_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 5s
          VALUES {
            'device_id' = input.device_id,
            'temperature' = input.temperature
          }
        BATCH MAX MESSAGES 1000 MAX SIZE <batch_size>
        FLUSH IMMEDIATE;
      START;
      """
    Then within "20s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      status: OK
      """
    Given client "publisher" is connected to the leader node
    When client "publisher" opens producer "readings" on ingestor "reading_source" expecting fields "device_id STRING, temperature F64"
    And producer "readings" submits batch "b1" with rows
      | device_id | temperature |
      | therm-1   | 20.0        |
      | therm-2   | 18.5        |
    Then batch "b1" completes
    When producer "readings" submits batch "b2" with rows
      | device_id | temperature |
      | therm-1   | 21.0        |
    Then batch "b2" completes
    And the BigQuery table "Readings_{{test_id}}" eventually holds exactly these rows of "device_id, temperature"
      """
      therm-1 | 20
      therm-1 | 21
      therm-2 | 18.5
      """
    And within "30s" DESCRIBE DOMAIN on node "node-1" contains
      """
      BIGQUERY TABLE append_request: 0B, <request_bytes> bytes per request, 2 requests per stream
      """
    And the last command output contains
      """
      BIGQUERY TABLE grpc_response: not measured, 4194304 bytes per response
      """
    And the last command output contains
      """
      BIGQUERY TABLE response_window: not measured, 262144 bytes per stream, 524288 bytes per connection
      """

    Examples:
      | cluster_size | batch_size | request_bytes |
      | 1            | 512KiB     | 524288        |
      | 3            | 32MiB      | 19999999      |

  Scenario Outline: A lost BigQuery append reply can repeat only the unresolved batch
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a controlled BigQuery peer for table "LostReply_{{test_id}}" on dataset "lab" drops the reply of the second append after acceptance and node "node-1" has resource directory "writer_identity"
    When these Plexus commands are executed
      """
      CREATE RESOURCE writer_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA device_key (device_id STRING);
      CREATE PARAMETRIZER by_device SCHEMA device_key TTL 5m MAX BRANCHES 16 EVICT LRU;
      CREATE SCHEMA reading (device_id STRING, temperature F64);
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_device;
      CREATE CLIENT PRODUCER INGESTOR reading_source
        FROM SCHEMA reading MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO readings INHERIT ALL
        PARAMETRIZED BY by_device
        SET device_id = message.device_id
        FLUSH IMMEDIATE;
      CREATE BIGQUERY CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{bigquery_rest_addr}}',
          project = '{{bigquery_project}}',
          dataset = '{{bigquery_dataset}}',
          token_file = '{{ writer_identity }}/access-token',
          tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000
        }
        EMITTER {
          write_endpoint = '{{bigquery_write_addr}}',
          timeout_ms = 10000
        };
      CREATE BIGQUERY TABLE EMITTER archive_readings
        FROM readings
        ATTACHED
        TO readings_writer TABLE 'LostReply_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES {
            'device_id' = input.device_id,
            'temperature' = input.temperature
          }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH IMMEDIATE;
      START;
      """
    Then within "20s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      status: OK
      """
    Given client "publisher" is connected to the leader node
    When client "publisher" opens producer "readings" on ingestor "reading_source" expecting fields "device_id STRING, temperature F64"
    And producer "readings" submits batch "b1" with rows
      | device_id | temperature |
      | therm-1   | 20.0        |
    Then batch "b1" completes
    When producer "readings" submits batch "b2" with rows
      | device_id | temperature |
      | therm-1   | 21.0        |
    Then batch "b2" completes
    And the controlled BigQuery peer eventually received exactly 3 appends where append 2 and append 3 carry the same unresolved batch and append 1 was never repeated
    And cluster observability metric "nervix_emitter_records_unanswered_total" with labels eventually totals 1
      """
      emitter="archive_readings"
      connector="BIGQUERY"
      entity="TABLE"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: BigQuery writes exact types and nested lists while refusing invalid values and oversize batches
    Given BigQuery is running
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has BigQuery writer identity resource directory "writer_identity"
    And BigQuery table "Typed_{{test_id}}" exists with schema
      """
      [
        {"name": "row_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "flag", "type": "BOOL", "mode": "REQUIRED"},
        {"name": "signed_v", "type": "INT64", "mode": "REQUIRED"},
        {"name": "unsigned_v", "type": "NUMERIC", "mode": "REQUIRED"},
        {"name": "ratio", "type": "FLOAT64", "mode": "REQUIRED"},
        {"name": "short_text", "type": "STRING", "mode": "REQUIRED", "maxLength": "4"},
        {"name": "amount", "type": "NUMERIC", "mode": "REQUIRED", "precision": "12", "scale": "2"},
        {"name": "secret_tag", "type": "STRING", "mode": "REQUIRED"},
        {"name": "req_list", "type": "INT64", "mode": "REPEATED"},
        {"name": "opt_list", "type": "RECORD", "mode": "NULLABLE", "fields": [
          {"name": "items", "type": "INT64", "mode": "REPEATED"}
        ]},
        {"name": "matrix", "type": "RECORD", "mode": "REPEATED", "fields": [
          {"name": "items", "type": "INT64", "mode": "REPEATED"}
        ]},
        {"name": "unmapped_note", "type": "STRING", "mode": "NULLABLE"}
      ]
      """
    When these Plexus commands are executed
      """
      CREATE RESOURCE writer_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA typed_row (
        row_id STRING,
        keep BOOL,
        flag BOOL,
        signed_v I64,
        unsigned_v U64,
        ratio F64,
        short_text STRING,
        amount DECIMAL< 12, 2 >,
        secret_tag STRING SENSITIVE,
        req_list VEC<I64>,
        opt_list VEC<I64> OPTIONAL,
        matrix VEC<ARRAY<I64, 2>>
      );
      CREATE SCHEMA rejected_row (
        row_id STRING,
        error_class STRING,
        cause STRING
      );
      CREATE RELAY typed_in SCHEMA typed_row UNPARAMETRIZED;
      CREATE RELAY rejected_out SCHEMA rejected_row UNPARAMETRIZED;
      CREATE WIRE JSON SCHEMA typed_wire MODE STRICT (
        row_id string,
        keep boolean,
        flag boolean,
        signed_v integer,
        unsigned_v integer,
        ratio number,
        short_text string,
        amount number,
        secret_tag string,
        req_list array,
        opt_list array OPTIONAL,
        matrix array
      );
      CREATE WIRE JSON CODEC typed_codec FROM WIRE SCHEMA typed_wire TO SCHEMA typed_row;
      CREATE VHOST edge bq-typed-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT typed_endpoint ON edge PATH '/rows';
      CREATE HTTP ENDPOINT INGESTOR typed_ingestor
        FROM typed_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING typed_codec
        TO typed_in INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE BIGQUERY CLIENT typed_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{bigquery_rest_addr}}',
          project = '{{bigquery_project}}',
          dataset = '{{bigquery_dataset}}',
          token_file = '{{ writer_identity }}/access-token',
          tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000
        }
        EMITTER {
          write_endpoint = '{{bigquery_write_addr}}',
          timeout_ms = 10000
        };
      CREATE BIGQUERY TABLE EMITTER typed_emitter
        FROM typed_in
        TO typed_writer TABLE 'Typed_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 5s
          VALUES {
            'row_id' = input.row_id,
            'flag' = input.flag,
            'signed_v' = input.signed_v,
            'unsigned_v' = input.unsigned_v,
            'ratio' = input.ratio,
            'short_text' = input.short_text,
            'amount' = input.amount,
            'secret_tag' = leak_sensitive(input.secret_tag),
            'req_list' = input.req_list,
            'opt_list' = input.opt_list,
            'matrix' = input.matrix
          }
        WHERE input.keep
        BATCH MAX MESSAGES 2 MAX SIZE 1KiB
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_out
          SET row_id = input.row_id,
              error_class = error.class,
              cause = error.message;
      CREATE SUBSCRIPTION rejected_sub TO rejected_out;
      START;
      """
    Then within "20s" DESCRIBE EMITTER "typed_emitter" on the leader node contains
      """
      status: OK
      """
    # Valid rows: row 1 (opt_list = null), row 2 (opt_list = []), row 3 (opt_list = [7, 8])
    When http payload is posted to host "bq-typed-{{test_id}}.example.com" path "/rows"
      """
      {"row_id":"r1","keep":true,"flag":true,"signed_v":-42,"unsigned_v":18446744073709551615,"ratio":1.25,"short_text":"abcd","amount":123.45,"secret_tag":"s1","req_list":[1,2],"opt_list":null,"matrix":[[10,20],[30,40]]}
      """
    And http payload is posted to host "bq-typed-{{test_id}}.example.com" path "/rows"
      """
      {"row_id":"r2","keep":true,"flag":false,"signed_v":0,"unsigned_v":0,"ratio":0.0,"short_text":"éééé","amount":-0.01,"secret_tag":"s2","req_list":[],"opt_list":[],"matrix":[]}
      """
    And http payload is posted to host "bq-typed-{{test_id}}.example.com" path "/rows"
      """
      {"row_id":"r3","keep":true,"flag":true,"signed_v":99,"unsigned_v":7,"ratio":3.5,"short_text":"ok","amount":0.00,"secret_tag":"s3","req_list":[9],"opt_list":[7,8],"matrix":[[1,2]]}
      """
    # Filtered row (keep = false) must not reach BigQuery or rejected_out
    And http payload is posted to host "bq-typed-{{test_id}}.example.com" path "/rows"
      """
      {"row_id":"r_skip","keep":false,"flag":false,"signed_v":1,"unsigned_v":1,"ratio":1.0,"short_text":"skip","amount":1.00,"secret_tag":"s4","req_list":[],"opt_list":null,"matrix":[]}
      """
    # Invalid row: short_text exceeds maxLength 4 characters (5 chars)
    And http payload is posted to host "bq-typed-{{test_id}}.example.com" path "/rows"
      """
      {"row_id":"r_bad_len","keep":true,"flag":true,"signed_v":1,"unsigned_v":1,"ratio":1.0,"short_text":"12345","amount":1.00,"secret_tag":"s5","req_list":[],"opt_list":null,"matrix":[]}
      """
    # Oversize single row: exceeds BATCH MAX SIZE 1KiB before send
    And http payload is posted to host "bq-typed-{{test_id}}.example.com" path "/rows"
      """
      {"row_id":"r_oversize_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","keep":true,"flag":true,"signed_v":1,"unsigned_v":1,"ratio":1.0,"short_text":"ok","amount":1.00,"secret_tag":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","req_list":[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30],"opt_list":null,"matrix":[]}
      """
    # BigQuery REST JSON encodes a NULL STRUCT as `null` and a present STRUCT whose REPEATED
    # `items` array is empty as `{null}`, cleanly distinguishing absent (`r1`), empty (`r2`),
    # and populated (`r3`) optional lists.
    Then the BigQuery table "Typed_{{test_id}}" eventually holds exactly these rows of "row_id, flag, signed_v, unsigned_v, ratio, short_text, amount, secret_tag, req_list, opt_list, matrix, unmapped_note"
      """
      r1 | true | -42 | 18446744073709551615 | 1.25 | abcd | 123.45 | s1 | [1,2] | null | [{[10,20]},{[30,40]}] | null
      r2 | false | 0 | 0 | 0 | éééé | -0.01 | s2 | [] | {null} | [] | null
      r3 | true | 99 | 7 | 3.5 | ok | 0 | s3 | [9] | {[7,8]} | [{[1,2]}] | null
      """
    And within "20s" the relay subscription receives payloads containing all fragments
      """
      "row_id":"r_bad_len" | "error_class":"validation" | maxLength
      "row_id":"r_oversize_ | "error_class":"limit" | above MAX SIZE 1KiB
      """

  Scenario Outline: BigQuery row_errors reject only identified rows with error.external_code and reoffer unaffected rows in order
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a controlled BigQuery peer for table "RowErrors_{{test_id}}" on dataset "lab" rejects row 1 of the first append with FIELDS_ERROR and node "node-1" has resource directory "writer_identity"
    When these Plexus commands are executed
      """
      CREATE RESOURCE writer_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA reading (device_id STRING, temperature F64);
      CREATE SCHEMA failed_reading (
        device_id STRING,
        error_code STRING,
        external_code STRING OPTIONAL
      );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY failed_readings SCHEMA failed_reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR reading_source
        FROM SCHEMA reading MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE BIGQUERY CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{bigquery_rest_addr}}',
          project = '{{bigquery_project}}',
          dataset = '{{bigquery_dataset}}',
          token_file = '{{ writer_identity }}/access-token',
          tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000
        }
        EMITTER {
          write_endpoint = '{{bigquery_write_addr}}',
          timeout_ms = 10000
        };
      CREATE BIGQUERY TABLE EMITTER archive_readings
        FROM readings
        ATTACHED
        TO readings_writer TABLE 'RowErrors_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES {
            'device_id' = input.device_id,
            'temperature' = input.temperature
          }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_readings
          SET device_id = input.device_id,
              error_code = error.class,
              external_code = error.external_code;
      CREATE SUBSCRIPTION failed_readings_sub TO failed_readings;
      START;
      """
    Then within "20s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      status: OK
      """
    Given client "publisher" is connected to the leader node
    When client "publisher" opens producer "readings" on ingestor "reading_source" expecting fields "device_id STRING, temperature F64"
    And producer "readings" submits batch "b1" with rows
      | device_id | temperature |
      | keep-0    | 10.0        |
      | bad-1     | 20.0        |
      | keep-2    | 30.0        |
    Then batch "b1" completes
    And the controlled BigQuery peer eventually received 2 appends where append 2 repeats rows 0 and 2 of append 1 in order
    And within "20s" the relay subscription receives payloads containing all fragments
      """
      "device_id":"bad-1" | "error_code":"refused" | "external_code":"FIELDS_ERROR"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A BigQuery emitter gives up unresolved rows after GIVE UP AFTER when the peer stays unavailable
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a controlled BigQuery peer for table "GiveUp_{{test_id}}" on dataset "lab" answers every append with UNAVAILABLE and node "node-1" has resource directory "writer_identity"
    When these Plexus commands are executed
      """
      CREATE RESOURCE writer_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA reading (device_id STRING, temperature F64);
      CREATE SCHEMA failed_reading (
        device_id STRING,
        error_code STRING,
        operation STRING,
        external_code STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (device_id string, temperature number);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY failed_readings SCHEMA failed_reading UNPARAMETRIZED;
      CREATE VHOST edge bq-giveup-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT readings_endpoint ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR readings_ingestor
        FROM readings_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE BIGQUERY CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{bigquery_rest_addr}}',
          project = '{{bigquery_project}}',
          dataset = '{{bigquery_dataset}}',
          token_file = '{{ writer_identity }}/access-token',
          tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000
        }
        EMITTER {
          write_endpoint = '{{bigquery_write_addr}}',
          timeout_ms = 5000
        };
      CREATE BIGQUERY TABLE EMITTER archive_readings
        FROM readings
        TO readings_writer TABLE 'GiveUp_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 500ms GIVE UP AFTER 2s
          VALUES {
            'device_id' = input.device_id,
            'temperature' = input.temperature
          }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_readings
          SET device_id = input.device_id,
              error_code = error.class,
              operation = error.operation,
              external_code = error.external_code;
      CREATE SUBSCRIPTION failed_readings_sub TO failed_readings;
      START;
      """
    Then within "20s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      status: OK
      """
    When http payload is posted to host "bq-giveup-{{test_id}}.example.com" path "/readings"
      """
      {"device_id":"therm-giveup","temperature":42.5}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "device_id":"therm-giveup" | "error_code":"unavailable" | "operation":"publish" | "external_code":"UNAVAILABLE"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A BigQuery emitter whose peer never completes TLS connect is reported within connect_timeout_ms
    Given a <cluster_size> node nervix cluster is started
    And a silent endpoint "bigquery_peer" is listening
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has BigQuery dummy resource directory "writer_identity"
    When these Plexus commands are executed
      """
      CREATE RESOURCE writer_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA reading (device_id STRING, temperature F64);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE BIGQUERY CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = 'https://{{bigquery_peer}}',
          project = '{{bigquery_project}}',
          dataset = 'lab',
          token_file = '{{ writer_identity }}/access-token',
          tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 1000
        }
        EMITTER {
          write_endpoint = 'https://{{bigquery_peer}}',
          timeout_ms = 10000
        };
      CREATE BIGQUERY TABLE EMITTER archive_readings
        FROM readings
        TO readings_writer TABLE 'StalledConnect_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 5s
          VALUES {
            'device_id' = input.device_id,
            'temperature' = input.temperature
          }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH IMMEDIATE;
      START;
      """
    Then the silent endpoint "bigquery_peer" eventually accepts a connection
    And within "20s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      within connect_timeout_ms 1s
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A BigQuery emitter whose peer stops answering an append is reported within timeout_ms
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a controlled BigQuery peer for table "StalledAppend_{{test_id}}" on dataset "lab" stalls every append forever and node "node-1" has resource directory "writer_identity"
    When these Plexus commands are executed
      """
      CREATE RESOURCE writer_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA reading (device_id STRING, temperature F64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (device_id string, temperature number);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE VHOST edge bq-stalled-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT readings_endpoint ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR readings_ingestor
        FROM readings_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE BIGQUERY CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{bigquery_rest_addr}}',
          project = '{{bigquery_project}}',
          dataset = '{{bigquery_dataset}}',
          token_file = '{{ writer_identity }}/access-token',
          tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000
        }
        EMITTER {
          write_endpoint = '{{bigquery_write_addr}}',
          timeout_ms = 1000
        };
      CREATE BIGQUERY TABLE EMITTER archive_readings
        FROM readings
        TO readings_writer TABLE 'StalledAppend_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 5s
          VALUES {
            'device_id' = input.device_id,
            'temperature' = input.temperature
          }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH IMMEDIATE;
      START;
      """
    Then within "20s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      status: OK
      """
    When http payload is posted to host "bq-stalled-{{test_id}}.example.com" path "/readings"
      """
      {"device_id":"therm-stalled","temperature":11.5}
      """
    Then within "20s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      within timeout_ms 1s
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: BigQuery lifecycle, ALTER, REBIND RESOURCE token rotation, labels, and inspection
    Given a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a controlled BigQuery peer for tables "TableA_{{test_id}},TableB_{{test_id}}" on dataset "lab" accepting token "ya29.secret-v1" and node "node-1" has resource directory "writer_v1"
    When these Plexus commands are executed
      """
      CREATE RESOURCE writer_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_v1}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA reading (device_id STRING, temperature F64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (device_id string, temperature number);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE VHOST edge bq-life-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT readings_endpoint ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR readings_ingestor
        FROM readings_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE BIGQUERY CLIENT readings_writer MAX REQUESTS 4
        MOUNT writer_identity VERSION 1
        CONFIG {
          endpoint = '{{bigquery_rest_addr}}',
          project = '{{bigquery_project}}',
          dataset = '{{bigquery_dataset}}',
          token_file = '{{ writer_identity }}/access-token',
          tls_ca_file = '{{ writer_identity }}/ca.pem',
          connect_timeout_ms = 5000
        }
        EMITTER {
          write_endpoint = '{{bigquery_write_addr}}',
          timeout_ms = 10000
        };
      CREATE BIGQUERY TABLE EMITTER archive_readings
        FROM readings
        TO readings_writer TABLE 'TableA_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES {
            'device_id' = input.device_id,
            'temperature' = input.temperature
          }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH IMMEDIATE;
      START;
      """
    Then within "20s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      status: OK
      """
    # Inspection & SHOW CREATE show mounted path and never leak token contents
    When these Plexus commands are executed
      """
      SHOW CREATE CLIENT readings_writer;
      """
    Then the last command output contains
      """
      CREATE BIGQUERY CLIENT readings_writer
      """
    And the last command output contains
      """
      token_file = '********'
      """
    And the last command output does not contain
      """
      ya29.secret-v1
      """
    When these Plexus commands are executed
      """
      SHOW CREATE EMITTER archive_readings;
      """
    Then the last command output contains
      """
      CREATE BIGQUERY TABLE EMITTER archive_readings
      """
    And the last command output does not contain
      """
      ya29.secret-v1
      """
    # Initial delivery to TableA with v1 token
    When http payload is posted to host "bq-life-{{test_id}}.example.com" path "/readings"
      """
      {"device_id":"d1","temperature":10.0}
      """
    Then the controlled BigQuery peer eventually receives an append for table "TableA_{{test_id}}" authenticated with token "ya29.secret-v1"
    # Label-only updates and ALTER MAX REQUESTS + ALTER TABLE
    When these Plexus commands are executed
      """
      SET LABELS ON CLIENT readings_writer { 'team' = 'platform' };
      SET LABELS ON EMITTER archive_readings { 'team' = 'platform' };
      ALTER BIGQUERY CLIENT readings_writer SET MAX REQUESTS 8;
      ALTER BIGQUERY TABLE EMITTER archive_readings SET TABLE 'TableB_{{test_id}}';
      """
    Then within "20s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      status: OK
      """
    When http payload is posted to host "bq-life-{{test_id}}.example.com" path "/readings"
      """
      {"device_id":"d2","temperature":20.0}
      """
    Then the controlled BigQuery peer eventually receives an append for table "TableB_{{test_id}}" authenticated with token "ya29.secret-v1"
    # Planned token rotation via UPLOAD RESOURCE + REBIND RESOURCE
    Given node "node-1" has BigQuery resource directory "writer_v2" with token "ya29.secret-v2" for the controlled peer
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_v2}}";
      """
    And the controlled BigQuery peer switches its required token to "ya29.secret-v2"
    And these Plexus commands are executed
      """
      REBIND RESOURCE writer_identity TO VERSION 2;
      """
    Then within "20s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      status: OK
      """
    When http payload is posted to host "bq-life-{{test_id}}.example.com" path "/readings"
      """
      {"device_id":"d3","temperature":30.0}
      """
    Then the controlled BigQuery peer eventually receives an append for table "TableB_{{test_id}}" authenticated with token "ya29.secret-v2"
    # Expiry recovery: peer switches to v3 first, emitter reports misconfigured 401/UNAUTHENTICATED,
    # then operator uploads v3 and stops, rebinds the resource to v3, and restarts so delivery resumes.
    When the controlled BigQuery peer switches its required token to "ya29.secret-v3"
    And http payload is posted to host "bq-life-{{test_id}}.example.com" path "/readings"
      """
      {"device_id":"d4","temperature":40.0}
      """
    Then within "20s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      misconfigured:
      """
    Given node "node-1" has BigQuery resource directory "writer_v3" with token "ya29.secret-v3" for the controlled peer
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_v3}}";
      """
    And these Plexus commands are executed
      """
      STOP;
      REBIND RESOURCE writer_identity TO VERSION 3;
      START;
      """
    Then within "20s" DESCRIBE EMITTER "archive_readings" on the leader node contains
      """
      status: OK
      """
    And the last command output contains
      """
      misconfigured: -
      """
    When http payload is posted to host "bq-life-{{test_id}}.example.com" path "/readings"
      """
      {"device_id":"d5","temperature":50.0}
      """
    Then the controlled BigQuery peer eventually receives an append for table "TableB_{{test_id}}" authenticated with token "ya29.secret-v3"
    # Invalid declarations refused before commit
    When these Plexus commands fail with "invalid client config key 'endpoint'"
      """
      CREATE BIGQUERY CLIENT bad_http MAX REQUESTS 2
        MOUNT writer_identity VERSION 3
        CONFIG {
          endpoint = 'http://127.0.0.1:9000',
          project = '{{bigquery_project}}',
          dataset = '{{bigquery_dataset}}',
          token_file = '{{ writer_identity }}/access-token',
          connect_timeout_ms = 5000
        }
        EMITTER {
          write_endpoint = '{{bigquery_write_addr}}',
          timeout_ms = 10000
        };
      """
    When these Plexus commands fail with "token_file"
      """
      CREATE BIGQUERY CLIENT bad_path MAX REQUESTS 2
        MOUNT writer_identity VERSION 3
        CONFIG {
          endpoint = '{{bigquery_rest_addr}}',
          project = '{{bigquery_project}}',
          dataset = '{{bigquery_dataset}}',
          token_file = '/etc/passwd',
          connect_timeout_ms = 5000
        }
        EMITTER {
          write_endpoint = '{{bigquery_write_addr}}',
          timeout_ms = 10000
        };
      """
