Feature: Tolerant conversions
  Scenario Outline: TRY_PARSE yields a typed null where PARSE fails the message
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA raw_reading (
        id STRING,
        amount STRING OPTIONAL,
        level I64,
        observed STRING
      );
      CREATE SCHEMA tolerant_reading (
        id STRING,
        amount I64 OPTIONAL,
        amount_or_default I64,
        amount_state STRING,
        level U8 OPTIONAL,
        level_converted BOOL,
        observed_at DATETIME OPTIONAL,
        observed_converted BOOL
      );
      CREATE SCHEMA strict_reading (
        id STRING,
        route STRING,
        strict_amount I64 OPTIONAL
      );
      CREATE SCHEMA reading_error (
        input_id STRING,
        error_message STRING
      );
      CREATE JAQ JSON CODEC raw_reading_batch_codec
        TO SCHEMA raw_reading
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY raw_readings SCHEMA raw_reading UNPARAMETRIZED;
      CREATE RELAY tolerant_readings SCHEMA tolerant_reading UNPARAMETRIZED;
      CREATE RELAY strict_readings SCHEMA strict_reading UNPARAMETRIZED;
      CREATE RELAY reading_errors SCHEMA reading_error UNPARAMETRIZED;
      CREATE VHOST edge tolerant-conversions-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING raw_reading_batch_codec
        TO raw_readings
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION convert_readings
        FROM raw_readings
        UNPARAMETRIZED
        TO tolerant_readings
          SET id = input.id,
              amount = TRY_PARSE(input.amount),
              amount_or_default = coalesce(TRY_PARSE::< I64 >(input.amount), -1),
              amount_state = CASE
                WHEN is_null(input.amount) THEN 'missing'
                WHEN is_null(TRY_PARSE::< I64 >(input.amount)) THEN 'malformed'
                ELSE 'converted'
              END,
              level = TRY_CAST(input.level),
              level_converted = NOT is_null(TRY_CAST::< U8 >(input.level)),
              observed_at = TRY_PARSE(input.observed),
              observed_converted = NOT is_null(TRY_PARSE::< DATETIME >(input.observed))
          FLUSH IMMEDIATE
        TO strict_readings
          SET id = input.id,
              route = 'strict',
              strict_amount = PARSE(input.amount)
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO reading_errors
          SET input_id = input.id,
              error_message = error.message;
      CREATE SUBSCRIPTION tolerant_readings_subscription TO tolerant_readings;
      CREATE SUBSCRIPTION strict_readings_subscription TO strict_readings;
      CREATE SUBSCRIPTION reading_errors_subscription TO reading_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "tolerant-conversions-{{test_id}}.example.com" path "/readings"
      """
      [{"id":"converted","amount":"42","level":255,"observed":"2024-02-29T12:00:00Z"},{"id":"missing","level":256,"observed":"2262-04-12T00:00:00Z"},{"id":"malformed","amount":"4x2","level":-1,"observed":"yesterday"},{"id":"out-of-range","amount":"9223372036854775808","level":0,"observed":"1677-09-21T00:12:43.145224192Z"}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "id":"converted" | "amount":42 | "amount_or_default":42 | "amount_state":"converted" | "level":255 | "level_converted":true | "observed_at":"2024-02-29T12:00:00+00:00" | "observed_converted":true
      "id":"missing" | "amount_or_default":-1 | "amount_state":"missing" | "level_converted":false | "observed_converted":false
      "id":"malformed" | "amount_or_default":-1 | "amount_state":"malformed" | "level_converted":false | "observed_converted":false
      "id":"out-of-range" | "amount_or_default":-1 | "amount_state":"malformed" | "level":0 | "level_converted":true | "observed_at":"1677-09-21T00:12:43.145224192+00:00" | "observed_converted":true
      "id":"converted" | "route":"strict" | "strict_amount":42
      "id":"missing" | "route":"strict"
      "input_id":"malformed" | cast_failed: PARSE text '4x2' is not an integer
      "input_id":"out-of-range" | cast_failed: PARSE number 9223372036854775808 does not fit I64
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: TRY_CAST suppresses only the failure of the conversion it performs
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE UDF add_one
        WITH ROTO_0_13
        ARGS (value I64)
        RETURNS I64
        CODE $roto$
          fn add_one(value: I64Column) -> I64Column {
              value.add_s(1)
          }
        $roto$;
      CREATE SCHEMA conversion_input (
        id STRING,
        raw STRING,
        divisor I64,
        value I64
      );
      CREATE SCHEMA conversion_output (
        id STRING,
        quotient STRING OPTIONAL,
        reparsed STRING OPTIONAL,
        narrowed U8 OPTIONAL,
        incremented STRING OPTIONAL
      );
      CREATE SCHEMA conversion_error (
        input_id STRING,
        error_message STRING
      );
      CREATE JAQ JSON CODEC conversion_input_batch_codec
        TO SCHEMA conversion_input
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY conversion_inputs SCHEMA conversion_input UNPARAMETRIZED;
      CREATE RELAY conversion_outputs SCHEMA conversion_output UNPARAMETRIZED;
      CREATE RELAY conversion_errors SCHEMA conversion_error UNPARAMETRIZED;
      CREATE VHOST edge owned-conversion-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT conversion_ingress ON edge PATH '/conversions';
      CREATE HTTP ENDPOINT INGESTOR conversion_ingestor
        FROM conversion_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING conversion_input_batch_codec
        TO conversion_inputs
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION convert
        FROM conversion_inputs
        UNPARAMETRIZED
        TO conversion_outputs
          SET id = input.id,
              quotient = TRY_CAST(100 / input.divisor),
              reparsed = TRY_CAST(PARSE::< I64 >(input.raw)),
              narrowed = CAST(TRY_PARSE::< I64 >(input.raw)),
              incremented = TRY_CAST(udf::add_one(input.value))
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO conversion_errors
          SET input_id = input.id,
              error_message = error.message;
      CREATE SUBSCRIPTION conversion_outputs_subscription TO conversion_outputs;
      CREATE SUBSCRIPTION conversion_errors_subscription TO conversion_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "owned-conversion-{{test_id}}.example.com" path "/conversions"
      """
      [{"id":"clean","raw":"7","divisor":4,"value":1},{"id":"zero-divisor","raw":"7","divisor":0,"value":1},{"id":"unparsable","raw":"x","divisor":4,"value":1},{"id":"too-wide","raw":"300","divisor":4,"value":1},{"id":"udf-overflow","raw":"7","divisor":4,"value":9223372036854775807}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "id":"clean" | "quotient":"25" | "reparsed":"7" | "narrowed":7 | "incremented":"2"
      "input_id":"zero-divisor" | division_by_zero: integer division by zero
      "input_id":"unparsable" | cast_failed: PARSE text 'x' is not an integer
      "input_id":"too-wide" | cast_failed: CAST number 300 does not fit U8
      "input_id":"udf-overflow" | overflow: UDF 'add_one'
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: A conditional arm converts only the messages that select it
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA routed_value (
        id STRING,
        kind STRING,
        raw STRING
      );
      CREATE SCHEMA routed_number (
        id STRING,
        number I64 OPTIONAL,
        converted BOOL
      );
      CREATE SCHEMA routed_error (
        input_id STRING,
        error_message STRING
      );
      CREATE JAQ JSON CODEC routed_value_batch_codec
        TO SCHEMA routed_value
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY routed_values SCHEMA routed_value UNPARAMETRIZED;
      CREATE RELAY routed_numbers SCHEMA routed_number UNPARAMETRIZED;
      CREATE RELAY routed_errors SCHEMA routed_error UNPARAMETRIZED;
      CREATE VHOST edge conversion-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT routed_ingress ON edge PATH '/routed-values';
      CREATE HTTP ENDPOINT INGESTOR routed_value_ingestor
        FROM routed_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING routed_value_batch_codec
        TO routed_values
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION route_values
        FROM routed_values
        UNPARAMETRIZED
        TO routed_numbers
          SET id = input.id,
              number = CASE
                WHEN input.kind = 'tolerant' THEN TRY_PARSE(input.raw)
                WHEN input.kind = 'strict' THEN PARSE(input.raw)
                ELSE -1
              END,
              converted = NOT is_null(output.number)
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO routed_errors
          SET input_id = input.id,
              error_message = error.message;
      CREATE SUBSCRIPTION routed_numbers_subscription TO routed_numbers;
      CREATE SUBSCRIPTION routed_errors_subscription TO routed_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "conversion-arms-{{test_id}}.example.com" path "/routed-values"
      """
      [{"id":"tolerant-valid","kind":"tolerant","raw":"12"},{"id":"tolerant-invalid","kind":"tolerant","raw":"x"},{"id":"strict-valid","kind":"strict","raw":"13"},{"id":"strict-invalid","kind":"strict","raw":"y"},{"id":"unselected","kind":"other","raw":"z"}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "id":"tolerant-valid" | "number":12 | "converted":true
      "id":"tolerant-invalid" | "converted":false
      "id":"strict-valid" | "number":13 | "converted":true
      "input_id":"strict-invalid" | cast_failed: PARSE text 'y' is not an integer
      "id":"unselected" | "number":-1 | "converted":true
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: A tolerant conversion keeps the type contract of the field it initializes
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands fail with "<error>"
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA raw_amount (
        id STRING,
        raw STRING SENSITIVE
      );
      CREATE SCHEMA parsed_amount (
        id STRING,
        amount <amount_type>
      );
      CREATE RELAY raw_amounts SCHEMA raw_amount UNPARAMETRIZED;
      CREATE RELAY parsed_amounts SCHEMA parsed_amount UNPARAMETRIZED;
      CREATE JUNCTION parse_amounts
        FROM raw_amounts
        UNPARAMETRIZED
        TO parsed_amounts
          SET id = input.id,
              amount = TRY_PARSE::< I64 >(input.raw)
          FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size | amount_type     | error                                                           |
      | 1            | I64             | SET field 'amount' may be null but the output field is required |
      | 3            | I64             | SET field 'amount' may be null but the output field is required |
      | 1            | I64 OPTIONAL    | would store sensitive data in a non-sensitive output field      |
      | 3            | I64 OPTIONAL    | would store sensitive data in a non-sensitive output field      |
      | 1            | STRING OPTIONAL | has expression type Int64, expected declared output type Utf8   |
      | 3            | STRING OPTIONAL | has expression type Int64, expected declared output type Utf8   |

  Scenario Outline: A tolerant conversion prepares an inferencer input tensor
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA raw_measurement (
        id STRING,
        raw STRING
      );
      CREATE SCHEMA inferred_measurement (
        result F32
      );
      CREATE JAQ JSON CODEC raw_measurement_batch_codec
        TO SCHEMA raw_measurement
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY raw_measurements SCHEMA raw_measurement UNPARAMETRIZED;
      CREATE RELAY inferred_measurements SCHEMA inferred_measurement UNPARAMETRIZED;
      CREATE VHOST edge infer-tolerant-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/measurements';
      CREATE HTTP ENDPOINT INGESTOR raw_measurement_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING raw_measurement_batch_codec
        TO raw_measurements
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE INFERENCER convert_measurements FROM raw_measurements
        USING RESOURCE inference VERSION 1
        FILE 'models/scalar_identity.onnx' WORKING MEMORY RELEASED
        INPUTS {
          "value" <tensor_type>[] = coalesce(TRY_PARSE::< F32 >(input.raw), CAST::< F32 >(-1.0))
        }
        OUTPUT SCHEMA { "result" <tensor_type>[] }
        UNPARAMETRIZED
        TO inferred_measurements
          SET result = result
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION inferred_measurements_subscription TO inferred_measurements;
      START;
      """
    And http payload is posted to node "node-1" with host "infer-tolerant-{{test_id}}.example.com" path "/measurements"
      """
      [{"id":"decimal","raw":"3.5"},{"id":"malformed","raw":"3,5"},{"id":"exponent","raw":"2e1"}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      {"result":3.5}
      {"result":-1.0}
      {"result":20.0}
      """

    Examples:
      | cluster_size | replica_count | tensor_type       |
      | 1            | 0             | DENSE TENSOR<F32> |
      | 3            | 0             | DENSE TENSOR<F32> |

  Scenario Outline: A materialized-state default takes its fields' types and converts only deterministic values
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (
        id STRING,
        amount I64 OPTIONAL,
        level U8 OPTIONAL,
        ratio F32 OPTIONAL,
        unread I64 OPTIONAL
      );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY latest_readings SCHEMA reading UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY enriched_readings SCHEMA reading UNPARAMETRIZED;
      CREATE JUNCTION constant_default
        FROM readings
        UNPARAMETRIZED
        USING MATERIALIZED STATE latest_readings DEFAULT {
          id = 'none',
          amount = TRY_PARSE('42'),
          level = 5,
          ratio = -0.5,
          unread = TRY_PARSE('not a number')
        }
        TO enriched_readings
          SET id = input.id,
              amount = relay_state.latest_readings.amount,
              level = relay_state.latest_readings.level,
              ratio = relay_state.latest_readings.ratio,
              unread = coalesce(relay_state.latest_readings.unread, -1)
          FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "materialized-state DEFAULT for 'latest_readings' must use deterministic side-effect-free expressions"
      """
      CREATE JUNCTION generated_default
        FROM readings
        UNPARAMETRIZED
        USING MATERIALIZED STATE latest_readings DEFAULT {
          id = 'none',
          amount = TRY_PARSE(uuid_v4())
        }
        TO enriched_readings
          SET id = input.id,
              amount = relay_state.latest_readings.amount
          FLUSH IMMEDIATE;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE JAQ JSON CODEC reading_codec TO SCHEMA reading
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE VHOST edge conversion-default-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION enriched_subscription TO enriched_readings;
      START;
      """
    And http payload is posted to node "node-1" with host "conversion-default-{{test_id}}.example.com" path "/readings"
      """
      [{"id":"no-state"}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"no-state" | "amount":42 | "level":5 | "ratio":-0.5 | "unread":-1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A conversion with no viable type pair is refused when the junction is created
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA raw_value (
        text STRING, number I64, flag BOOL, observed DATETIME, elapsed DURATION, octets BYTES
      );
      CREATE SCHEMA result_value (value <result_type> OPTIONAL);
      CREATE RELAY raw_values SCHEMA raw_value UNPARAMETRIZED;
      CREATE RELAY result_values SCHEMA result_value UNPARAMETRIZED;
      """
    When these Plexus commands fail with "<error>"
      """
      CREATE JUNCTION convert_value FROM raw_values UNPARAMETRIZED
        TO result_values SET value = <function>(<operand>) FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size | function  | operand        | result_type | error                                |
      | 1            | CAST      | input.text     | I64         | use PARSE                            |
      | 3            | TRY_CAST  | input.text     | I64         | use PARSE                            |
      | 1            | PARSE     | input.number   | I64         | use CAST                             |
      | 3            | TRY_PARSE | input.number   | I64         | use CAST                             |
      | 1            | PARSE     | input.text     | STRING      | PARSE cannot return STRING           |
      | 3            | TRY_PARSE | input.text     | STRING      | PARSE cannot return STRING           |
      | 1            | CAST      | input.flag     | DATETIME    | BOOL and DATETIME                    |
      | 3            | TRY_CAST  | input.observed | BOOL        | BOOL and DATETIME                    |
      | 1            | CAST      | input.elapsed  | I64         | a DURATION converts to no other type |
      | 3            | TRY_CAST  | input.number   | DURATION    | a DURATION converts to no other type |
      | 1            | PARSE     | input.text     | DURATION    | a DURATION converts to no other type |
      | 3            | TRY_PARSE | input.text     | DURATION    | a DURATION converts to no other type |
      | 1            | CAST      | input.octets   | STRING      | BYTES conversions require            |
      | 3            | TRY_CAST  | input.number   | BYTES       | BYTES conversions require            |
      | 1            | PARSE     | input.text     | BYTES       | BYTES conversions require            |
      | 3            | TRY_PARSE | input.text     | BYTES       | BYTES conversions require            |

  Scenario Outline: Only a whole assigned value can use the declared field to choose a conversion type
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA raw_value (text STRING, number I64);
      CREATE SCHEMA result_value (value I64 OPTIONAL);
      CREATE RELAY raw_values SCHEMA raw_value UNPARAMETRIZED;
      CREATE RELAY result_values SCHEMA result_value UNPARAMETRIZED;
      """
    When these Plexus commands fail with "Write PARSE::"
      """
      CREATE JUNCTION untyped_filter FROM raw_values FILTER WHERE PARSE(input.text) > 0 UNPARAMETRIZED
        TO result_values SET value = input.number FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "Write TRY_PARSE::"
      """
      CREATE JUNCTION untyped_constant FROM raw_values FILTER WHERE input.number IN (TRY_PARSE('1')) UNPARAMETRIZED
        TO result_values SET value = input.number FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "Write CAST::"
      """
      CREATE JUNCTION untyped_operand FROM raw_values UNPARAMETRIZED
        TO result_values SET value = CAST(input.number) + 1 FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "Write TRY_CAST::"
      """
      CREATE JUNCTION untyped_argument FROM raw_values UNPARAMETRIZED
        TO result_values SET value = coalesce(TRY_CAST(input.number), 1) FLUSH IMMEDIATE;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4
        CONFIG { 'addr' = 'postgresql://nervix@localhost/nervix?sslmode=disable' };
      """
    And these Plexus commands fail with "Write PARSE::"
      """
      CREATE POSTGRES TABLE EMITTER untyped_values FROM raw_values TO db TABLE 'readings'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "value" = PARSE(input.text) }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE JUNCTION typed_filter FROM raw_values
        FILTER WHERE PARSE::< I64 >(input.text) IN (CAST::< I64 >(1), PARSE::< I64 >('2'))
        UNPARAMETRIZED TO result_values
        SET value = IF input.number > 0 THEN PARSE(input.text) ELSE CAST(input.number) END
        FLUSH IMMEDIATE;
      SHOW CREATE JUNCTION typed_filter;
      """
    Then the last command output contains
      """
      PARSE::<i64_argument>(input.text) IN (CAST::<i64_argument>(1), PARSE::<i64_argument>('2'))
      """
    And the last command output contains
      """
      THEN PARSE(input.text) ELSE CAST(input.number) END
      """

    Examples:
      | cluster_size | i64_argument |
      | 1            | <I64>        |
      | 3            | <I64>        |

  Scenario Outline: Altering a field checks the conversion against its new type
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA raw_value (text STRING);
      CREATE SCHEMA result_value (value I64);
      CREATE RELAY raw_values SCHEMA raw_value UNPARAMETRIZED;
      CREATE RELAY result_values SCHEMA result_value UNPARAMETRIZED;
      CREATE JUNCTION convert_value FROM raw_values UNPARAMETRIZED
        TO result_values SET value = PARSE(input.text) FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER SCHEMA result_value ALTER FIELD value SET TYPE BOOL;
      """
    And these Plexus commands fail with "PARSE cannot return STRING"
      """
      ALTER SCHEMA result_value ALTER FIELD value SET TYPE STRING;
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE SCHEMA result_value;
      """
    Then the last command output contains
      """
      value BOOL
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
