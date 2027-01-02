Feature: Schemaful codecs carry exact fixed-point decimal readings
  A schemaful codec (WIRE JSON, WIRE CBOR or WIRE AVRO) reads a scaled wire integer into a
  DECIMAL<p, s> field and writes it back to a compatible integer wire field under
  ENCODE <field> AS FIXED POINT <n>, using checked exact arithmetic with no rounding or silent
  overflow. Schemaful codecs also support kinded ALTER WIRE JSON|CBOR|AVRO CODEC statements.

  @fixed_point_codecs
  Scenario Outline: A scaled integer passes through a decimal relay without losing a digit
    Given HTTP receiver "fixed_point_json" is running
    And HTTP receiver "fixed_point_json" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (
        id STRING,
        voltage <dec_narrow>,
        delta <dec_narrow>,
        zero_val <dec_narrow>,
        reduced <dec_narrow>,
        wide <dec_wide>,
        opt <dec_narrow> OPTIONAL,
        samples <dec_list>
      );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        id string,
        voltage integer,
        delta integer,
        zero_val integer,
        reduced integer,
        wide integer,
        opt integer OPTIONAL,
        samples array
      );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading
        ENCODE voltage AS FIXED POINT 1,
          delta AS FIXED POINT 1,
          zero_val AS FIXED POINT 2,
          reduced AS FIXED POINT 3,
          wide AS FIXED POINT 1,
          opt AS FIXED POINT 1,
          samples AS FIXED POINT 1;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE VHOST edge fixed-point-json-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT fixed_point_json CONFIG {
        endpoint = '{{http_receiver.fixed_point_json}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER reading_sink FROM readings
        TO fixed_point_json METHOD 'POST' PATH '/readings'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING reading_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION readings_subscription TO readings;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE CODEC reading_codec;
      """
    Then the last command output contains
      """
      ENCODE voltage AS FIXED POINT 1, delta AS FIXED POINT 1, zero_val AS FIXED POINT 2, reduced AS FIXED POINT 3, wide AS FIXED POINT 1, opt AS FIXED POINT 1, samples AS FIXED POINT 1
      """
    When http payload is posted to host "fixed-point-json-{{test_id}}.example.com" path "/readings"
      """
      {"id":"m1","voltage":2307,"delta":-45,"zero_val":0,"reduced":23070,"wide":-9876543210123,"samples":[2307,0,-12]}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"delta":-4.50,"id":"m1","reduced":23.07,"samples":[230.70,0.00,-1.20],"voltage":230.70,"wide":-987654321012.30,"zero_val":0.00}
      """
    And HTTP receiver "fixed_point_json" eventually receives at least 1 requests
    And HTTP receiver "fixed_point_json" request 1 carries this "JSON" payload
      """
      {"id":"m1","voltage":2307,"delta":-45,"zero_val":0,"reduced":23070,"wide":-9876543210123,"samples":[2307,0,-12]}
      """

    Examples:
      | cluster_size | dec_narrow    | dec_wide       | dec_list           |
      | 1            | DECIMAL<6, 2> | DECIMAL<40, 2> | VEC<DECIMAL<6, 2>> |
      | 3            | DECIMAL<6, 2> | DECIMAL<40, 2> | VEC<DECIMAL<6, 2>> |

  @fixed_point_codecs
  Scenario Outline: CBOR codecs carry fixed-point readings across both widths and lists on <cluster_size> nodes
    Given HTTP receiver "fixed_point_cbor" is running
    And HTTP receiver "fixed_point_cbor" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (
        id STRING,
        voltage <dec_narrow>,
        delta <dec_narrow>,
        zero_val <dec_narrow>,
        reduced <dec_narrow>,
        wide <dec_wide>,
        opt <dec_narrow> OPTIONAL,
        samples <dec_list>
      );
      CREATE WIRE CBOR SCHEMA reading_wire MODE STRICT (
        id text,
        voltage integer,
        delta integer,
        zero_val integer,
        reduced integer,
        wide integer,
        opt integer OPTIONAL,
        samples array
      );
      CREATE WIRE CBOR CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading
        ENCODE voltage AS FIXED POINT 1,
          delta AS FIXED POINT 1,
          zero_val AS FIXED POINT 2,
          reduced AS FIXED POINT 3,
          wide AS FIXED POINT 1,
          opt AS FIXED POINT 1,
          samples AS FIXED POINT 1;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE VHOST edge fixed-point-cbor-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT fixed_point_cbor CONFIG {
        endpoint = '{{http_receiver.fixed_point_cbor}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER reading_sink FROM readings
        TO fixed_point_cbor METHOD 'POST' PATH '/readings'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING reading_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION readings_subscription TO readings;
      START;
      """
    And http payload encoded as "CBOR" is posted to host "fixed-point-cbor-{{test_id}}.example.com" path "/readings"
      """
      {"id":"m1","voltage":2307,"delta":-45,"zero_val":0,"reduced":23070,"wide":-9876543210123,"samples":[2307,0,-12]}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"delta":-4.50,"id":"m1","reduced":23.07,"samples":[230.70,0.00,-1.20],"voltage":230.70,"wide":-987654321012.30,"zero_val":0.00}
      """
    And HTTP receiver "fixed_point_cbor" eventually receives at least 1 requests
    And HTTP receiver "fixed_point_cbor" request 1 carries this CBOR item
      """
      {"id":"m1","voltage":2307,"delta":-45,"zero_val":0,"reduced":23070,"wide":-9876543210123,"samples":[2307,0,-12]}
      """

    Examples:
      | cluster_size | dec_narrow    | dec_wide       | dec_list           |
      | 1            | DECIMAL<6, 2> | DECIMAL<40, 2> | VEC<DECIMAL<6, 2>> |
      | 3            | DECIMAL<6, 2> | DECIMAL<40, 2> | VEC<DECIMAL<6, 2>> |

  @fixed_point_codecs
  Scenario Outline: AVRO codecs carry fixed-point readings across both widths and lists on <cluster_size> nodes
    Given HTTP receiver "fixed_point_avro" is running
    And HTTP receiver "fixed_point_avro" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (
        id STRING,
        voltage <dec_narrow>,
        delta <dec_narrow>,
        zero_val <dec_narrow>,
        reduced <dec_narrow>,
        wide <dec_wide>,
        opt <dec_narrow> OPTIONAL,
        samples <dec_list>
      );
      CREATE WIRE AVRO SCHEMA reading_wire MODE STRICT (
        id string,
        voltage int,
        delta int,
        zero_val int,
        reduced long,
        wide long,
        opt int OPTIONAL,
        samples <list_wire>
      );
      CREATE WIRE AVRO CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading
        ENCODE voltage AS FIXED POINT 1,
          delta AS FIXED POINT 1,
          zero_val AS FIXED POINT 2,
          reduced AS FIXED POINT 3,
          wide AS FIXED POINT 1,
          opt AS FIXED POINT 1,
          samples AS FIXED POINT 1;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE VHOST edge fixed-point-avro-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT fixed_point_avro CONFIG {
        endpoint = '{{http_receiver.fixed_point_avro}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER reading_sink FROM readings
        TO fixed_point_avro METHOD 'POST' PATH '/readings'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING reading_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION readings_subscription TO readings;
      START;
      """
    And http payload encoded as "AVRO" is posted to host "fixed-point-avro-{{test_id}}.example.com" path "/readings"
      """
      {"id":"m1","voltage":2307,"delta":-45,"zero_val":0,"reduced":23070,"wide":-9876543210123,"opt":null,"samples":[2307,0,-12]}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"delta":-4.50,"id":"m1","reduced":23.07,"samples":[230.70,0.00,-1.20],"voltage":230.70,"wide":-987654321012.30,"zero_val":0.00}
      """
    And HTTP receiver "fixed_point_avro" eventually receives at least 1 requests
    And HTTP receiver "fixed_point_avro" request 1 carries this "AVRO" payload
      """
      {"id":"m1","voltage":2307,"delta":-45,"zero_val":0,"reduced":23070,"wide":-9876543210123,"opt":null,"samples":[2307,0,-12]}
      """

    Examples:
      | cluster_size | dec_narrow    | dec_wide       | dec_list           | list_wire  |
      | 1            | DECIMAL<6, 2> | DECIMAL<40, 2> | VEC<DECIMAL<6, 2>> | array<int> |
      | 3            | DECIMAL<6, 2> | DECIMAL<40, 2> | VEC<DECIMAL<6, 2>> | array<int> |

  @fixed_point_codecs
  Scenario Outline: Out-of-range and lossy fixed-point rows fail cleanly without leaking sensitive values on <cluster_size> nodes
    Given HTTP receiver "fp_errors" is running
    And HTTP receiver "fp_errors" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA req (id STRING);
      CREATE SCHEMA meter (
        id STRING,
        secret_reading <dec_wide> SENSITIVE
      );
      CREATE SCHEMA err_row (
        id STRING,
        error_class STRING,
        error_message STRING
      );
      CREATE WIRE JSON SCHEMA req_wire MODE STRICT (id string);
      CREATE WIRE JSON CODEC req_codec FROM WIRE SCHEMA req_wire TO SCHEMA req;
      CREATE WIRE AVRO SCHEMA out_wire MODE STRICT (id string, secret_reading int);
      CREATE WIRE AVRO CODEC out_codec FROM WIRE SCHEMA out_wire TO SCHEMA meter
        ENCODE secret_reading AS FIXED POINT 1;
      CREATE RELAY reqs SCHEMA req UNPARAMETRIZED;
      CREATE RELAY meters SCHEMA meter UNPARAMETRIZED;
      CREATE RELAY errs SCHEMA err_row UNPARAMETRIZED;
      CREATE VHOST edge fp-errors-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/req';
      CREATE HTTP ENDPOINT INGESTOR req_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING req_codec
        TO reqs INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION make_meter FROM reqs UNPARAMETRIZED
        TO meters
          SET id = input.id,
              secret_reading = IF input.id = 'ok' THEN PARSE::<dec_wide_arg>('230.70')
                ELSE IF input.id = 'lossy' THEN PARSE::<dec_wide_arg>('230.75')
                ELSE PARSE::<dec_wide_arg>('999999999999.90')
                END END
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT fp_errors CONFIG {
        endpoint = '{{http_receiver.fp_errors}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER meter_sink FROM meters
        TO fp_errors METHOD 'POST' PATH '/meters'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING out_codec
        INHERIT id, secret_reading LEAK SENSITIVE
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO errs
          SET id = input.id,
              error_class = error.class,
              error_message = error.message;
      CREATE SUBSCRIPTION errs_sub TO errs;
      START;
      """
    And http payload is posted to host "fp-errors-{{test_id}}.example.com" path "/req"
      """
      {"id":"ok"}
      """
    And http payload is posted to host "fp-errors-{{test_id}}.example.com" path "/req"
      """
      {"id":"lossy"}
      """
    And http payload is posted to host "fp-errors-{{test_id}}.example.com" path "/req"
      """
      {"id":"overflow"}
      """
    Then HTTP receiver "fp_errors" eventually receives at least 1 requests
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"lossy" | "error_class":"codec" | secret_reading
      "id":"overflow" | "error_class":"codec" | secret_reading
      """
    And the relay subscription does not receive a payload containing fragments within "1s"
      """
      230.75
      """
    And the relay subscription does not receive a payload containing fragments within "1s"
      """
      999999999999
      """

    Examples:
      | cluster_size | dec_wide       | dec_wide_arg     |
      | 1            | DECIMAL<40, 2> | <DECIMAL<40, 2>> |
      | 3            | DECIMAL<40, 2> | <DECIMAL<40, 2>> |

  @fixed_point_codecs
  Scenario Outline: ALTER WIRE CODEC updates fixed-point rules and schema bindings in place on <cluster_size> nodes
    Given HTTP receiver "alter_fp" is running
    And HTTP receiver "alter_fp" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA meter (id STRING, voltage <dec_type>);
      CREATE SCHEMA meter_v2 (id STRING, voltage <dec_type>, tag STRING);
      CREATE WIRE JSON SCHEMA meter_wire MODE STRICT (id string, voltage integer);
      CREATE WIRE JSON SCHEMA meter_wire_v2 MODE STRICT (id string, voltage integer, tag string);
      CREATE WIRE JSON CODEC meter_codec FROM WIRE SCHEMA meter_wire TO SCHEMA meter
        ENCODE voltage AS FIXED POINT 1;
      CREATE RELAY meters SCHEMA meter UNPARAMETRIZED;
      CREATE VHOST edge alter-fp-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/meters';
      CREATE HTTP ENDPOINT INGESTOR meter_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING meter_codec
        TO meters INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT alter_fp CONFIG {
        endpoint = '{{http_receiver.alter_fp}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER meter_sink FROM meters
        TO alter_fp METHOD 'POST' PATH '/meters'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING meter_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION meters_sub TO meters;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER WIRE JSON CODEC meter_codec SET ENCODE voltage AS FIXED POINT 2;
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE CODEC meter_codec;
      """
    Then the last command output contains
      """
      ENCODE voltage AS FIXED POINT 2
      """
    When http payload is posted to host "alter-fp-{{test_id}}.example.com" path "/meters"
      """
      {"id":"m2","voltage":2307}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"id":"m2","voltage":23.07}
      """
    And HTTP receiver "alter_fp" eventually receives at least 1 requests
    And HTTP receiver "alter_fp" request 1 carries this "JSON" payload
      """
      {"id":"m2","voltage":2307}
      """
    When these Plexus commands fail with "stored codec"
      """
      ALTER WIRE CBOR CODEC meter_codec SET ENCODE voltage AS FIXED POINT 1;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE WIRE JSON CODEC standalone_codec FROM WIRE SCHEMA meter_wire TO SCHEMA meter
        ENCODE voltage AS FIXED POINT 1;
      ALTER WIRE JSON CODEC standalone_codec
        SET WIRE SCHEMA meter_wire_v2,
        SET SCHEMA meter_v2,
        SET ENCODE voltage AS FIXED POINT 2;
      SHOW CREATE CODEC standalone_codec;
      """
    Then the last command output contains
      """
      FROM WIRE SCHEMA meter_wire_v2
      """
    And the last command output contains
      """
      TO SCHEMA meter_v2
      """
    And the last command output contains
      """
      ENCODE voltage AS FIXED POINT 2
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      ALTER WIRE JSON SCHEMA meter_wire_v2 ALTER FIELD voltage SET TYPE number;
      ALTER WIRE JSON CODEC standalone_codec DROP ENCODE voltage;
      COMMIT;
      SHOW CREATE CODEC standalone_codec;
      """
    Then the last command output contains
      """
      TO SCHEMA meter_v2
      """

    Examples:
      | cluster_size | dec_type      |
      | 1            | DECIMAL<6, 2> |
      | 3            | DECIMAL<6, 2> |
