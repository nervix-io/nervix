Feature: Strict conversions
  Scenario Outline: CAST converts a value to an integer type only when it is a whole number the type holds
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA integer_source (
        id STRING,
        wide I64,
        real F64,
        flag BOOL,
        stamp DATETIME
      );
      CREATE SCHEMA integer_result (
        id STRING,
        from_wide U8,
        from_real I32,
        from_flag U8,
        from_stamp U8,
        wide_text STRING,
        flag_text STRING,
        stamp_text STRING
      );
      CREATE SCHEMA tolerant_integer_result (
        id STRING,
        tried_wide U8 OPTIONAL,
        tried_real I32 OPTIONAL,
        tried_stamp U8 OPTIONAL,
        wide_converted BOOL,
        real_converted BOOL,
        stamp_converted BOOL
      );
      CREATE SCHEMA conversion_error (
        input_id STRING,
        error_message STRING
      );
      CREATE JAQ JSON CODEC integer_source_batch_codec
        TO SCHEMA integer_source
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY integer_sources SCHEMA integer_source UNPARAMETRIZED;
      CREATE RELAY integer_results SCHEMA integer_result UNPARAMETRIZED;
      CREATE RELAY tolerant_integer_results SCHEMA tolerant_integer_result UNPARAMETRIZED;
      CREATE RELAY conversion_errors SCHEMA conversion_error UNPARAMETRIZED;
      CREATE VHOST edge integer-casts-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT integer_ingress ON edge PATH '/integers';
      CREATE HTTP ENDPOINT INGESTOR integer_ingestor
        FROM integer_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING integer_source_batch_codec
        TO integer_sources
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION cast_integers
        FROM integer_sources
        UNPARAMETRIZED
        TO integer_results
          SET id = input.id,
              from_wide = CAST(input.wide),
              from_real = CAST(input.real),
              from_flag = CAST(input.flag),
              from_stamp = CAST(input.stamp),
              wide_text = CAST(input.wide),
              flag_text = CAST(input.flag),
              stamp_text = CAST(input.stamp)
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO conversion_errors
          SET input_id = input.id,
              error_message = error.message
        TO tolerant_integer_results
          SET id = input.id,
              tried_wide = TRY_CAST(input.wide),
              tried_real = TRY_CAST(input.real),
              tried_stamp = TRY_CAST(input.stamp),
              wide_converted = NOT is_null(output.tried_wide),
              real_converted = NOT is_null(output.tried_real),
              stamp_converted = NOT is_null(output.tried_stamp)
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION integer_results_subscription TO integer_results;
      CREATE SUBSCRIPTION tolerant_integer_results_subscription TO tolerant_integer_results;
      CREATE SUBSCRIPTION conversion_errors_subscription TO conversion_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "integer-casts-{{test_id}}.example.com" path "/integers"
      """
      [{"id":"whole","wide":255,"real":-3.0,"flag":true,"stamp":"1970-01-01T00:00:00.000000255Z"},{"id":"wide-out-of-range","wide":256,"real":0.0,"flag":false,"stamp":"1970-01-01T00:00:00Z"},{"id":"fraction","wide":0,"real":2.5,"flag":false,"stamp":"1970-01-01T00:00:00Z"},{"id":"real-out-of-range","wide":0,"real":2147483648.0,"flag":false,"stamp":"1970-01-01T00:00:00Z"},{"id":"stamp-out-of-range","wide":0,"real":0.0,"flag":false,"stamp":"1970-01-01T00:00:00.000000256Z"}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"whole" | "from_wide":255 | "from_real":-3 | "from_flag":1 | "from_stamp":255 | "wide_text":"255" | "flag_text":"true" | "stamp_text":"1970-01-01T00:00:00.000000255+00:00"
      "id":"whole" | "tried_wide":255 | "tried_real":-3 | "tried_stamp":255 | "wide_converted":true | "real_converted":true | "stamp_converted":true
      "input_id":"wide-out-of-range" | cast_failed: CAST number 256 does not fit U8 at
      "id":"wide-out-of-range" | "tried_real":0 | "tried_stamp":0 | "wide_converted":false | "real_converted":true | "stamp_converted":true
      "input_id":"fraction" | cast_failed: CAST number 2.5 is not a whole number for I32 at
      "id":"fraction" | "tried_wide":0 | "tried_stamp":0 | "wide_converted":true | "real_converted":false | "stamp_converted":true
      "input_id":"real-out-of-range" | cast_failed: CAST number 2147483648.0 does not fit I32 at
      "id":"real-out-of-range" | "tried_wide":0 | "tried_stamp":0 | "wide_converted":true | "real_converted":false | "stamp_converted":true
      "input_id":"stamp-out-of-range" | cast_failed: CAST instant 1970-01-01T00:00:00.000000256+00:00 does not fit U8 at
      "id":"stamp-out-of-range" | "tried_wide":0 | "tried_real":0 | "wide_converted":true | "real_converted":true | "stamp_converted":false
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: CAST converts a value to a float type as the closest value and fails only outside its range
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA float_source (
        id STRING,
        wide I64,
        unsigned U64,
        real F64,
        flag BOOL,
        stamp DATETIME,
        special STRING
      );
      CREATE SCHEMA float_result (
        id STRING,
        wide_text STRING,
        unsigned_text STRING,
        narrowed_text STRING,
        flag_text STRING,
        stamp_text STRING,
        special_text STRING
      );
      CREATE SCHEMA tolerant_float_result (
        id STRING,
        tried_text STRING OPTIONAL,
        converted BOOL
      );
      CREATE SCHEMA conversion_error (
        input_id STRING,
        error_message STRING
      );
      CREATE JAQ JSON CODEC float_source_batch_codec
        TO SCHEMA float_source
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY float_sources SCHEMA float_source UNPARAMETRIZED;
      CREATE RELAY float_results SCHEMA float_result UNPARAMETRIZED;
      CREATE RELAY tolerant_float_results SCHEMA tolerant_float_result UNPARAMETRIZED;
      CREATE RELAY conversion_errors SCHEMA conversion_error UNPARAMETRIZED;
      CREATE VHOST edge float-casts-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT float_ingress ON edge PATH '/floats';
      CREATE HTTP ENDPOINT INGESTOR float_ingestor
        FROM float_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING float_source_batch_codec
        TO float_sources
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION cast_floats
        FROM float_sources
        UNPARAMETRIZED
        TO float_results
          SET id = input.id,
              wide_text = CAST(CAST::< F32 >(input.wide)),
              unsigned_text = CAST(CAST::< F32 >(input.unsigned)),
              narrowed_text = CAST(CAST::< F32 >(input.real)),
              flag_text = CAST(CAST::< F64 >(input.flag)),
              stamp_text = CAST(CAST::< F64 >(input.stamp)),
              special_text = CAST(CAST::< F32 >(PARSE::< F64 >(input.special)))
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO conversion_errors
          SET input_id = input.id,
              error_message = error.message
        TO tolerant_float_results
          SET id = input.id,
              tried_text = CAST(TRY_CAST::< F32 >(input.real)),
              converted = NOT is_null(output.tried_text)
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION float_results_subscription TO float_results;
      CREATE SUBSCRIPTION tolerant_float_results_subscription TO tolerant_float_results;
      CREATE SUBSCRIPTION conversion_errors_subscription TO conversion_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "float-casts-{{test_id}}.example.com" path "/floats"
      """
      [{"id":"closest","wide":16777217,"unsigned":18446744073709551615,"real":19.99,"flag":true,"stamp":"1970-01-01T00:00:00.000000001Z","special":"-Infinity"},{"id":"not-a-number","wide":0,"unsigned":0,"real":0.0,"flag":false,"stamp":"1970-01-01T00:00:00Z","special":"NaN"},{"id":"too-large","wide":0,"unsigned":0,"real":1e300,"flag":false,"stamp":"1970-01-01T00:00:00Z","special":"0"},{"id":"too-small","wide":0,"unsigned":0,"real":1e-300,"flag":false,"stamp":"1970-01-01T00:00:00Z","special":"0"}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"closest" | "wide_text":"16777216" | "unsigned_text":"18446744000000000000" | "narrowed_text":"19.99" | "flag_text":"1" | "stamp_text":"1" | "special_text":"-inf"
      "id":"closest" | "tried_text":"19.99" | "converted":true
      "id":"not-a-number" | "wide_text":"0" | "unsigned_text":"0" | "narrowed_text":"0" | "flag_text":"0" | "stamp_text":"0" | "special_text":"NaN"
      "id":"not-a-number" | "tried_text":"0" | "converted":true
      "input_id":"too-large" | cast_failed: CAST number 1e300 does not fit F32 at
      "id":"too-large" | "converted":false
      "input_id":"too-small" | cast_failed: CAST number 1e-300 does not fit F32 at
      "id":"too-small" | "converted":false
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: CAST converts only 0 and 1 to BOOL
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA boolean_source (
        id STRING,
        wide I64,
        real F64,
        special STRING
      );
      CREATE SCHEMA boolean_result (
        id STRING,
        from_wide BOOL,
        from_real BOOL,
        from_special BOOL
      );
      CREATE SCHEMA tolerant_boolean_result (
        id STRING,
        tried_wide BOOL OPTIONAL,
        tried_real BOOL OPTIONAL,
        wide_converted BOOL,
        real_converted BOOL
      );
      CREATE SCHEMA conversion_error (
        input_id STRING,
        error_message STRING
      );
      CREATE JAQ JSON CODEC boolean_source_batch_codec
        TO SCHEMA boolean_source
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY boolean_sources SCHEMA boolean_source UNPARAMETRIZED;
      CREATE RELAY boolean_results SCHEMA boolean_result UNPARAMETRIZED;
      CREATE RELAY tolerant_boolean_results SCHEMA tolerant_boolean_result UNPARAMETRIZED;
      CREATE RELAY conversion_errors SCHEMA conversion_error UNPARAMETRIZED;
      CREATE VHOST edge boolean-casts-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT boolean_ingress ON edge PATH '/booleans';
      CREATE HTTP ENDPOINT INGESTOR boolean_ingestor
        FROM boolean_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING boolean_source_batch_codec
        TO boolean_sources
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION cast_booleans
        FROM boolean_sources
        UNPARAMETRIZED
        TO boolean_results
          SET id = input.id,
              from_wide = CAST(input.wide),
              from_real = CAST(input.real),
              from_special = CAST(PARSE::< F64 >(input.special))
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO conversion_errors
          SET input_id = input.id,
              error_message = error.message
        TO tolerant_boolean_results
          SET id = input.id,
              tried_wide = TRY_CAST(input.wide),
              tried_real = TRY_CAST(input.real),
              wide_converted = NOT is_null(output.tried_wide),
              real_converted = NOT is_null(output.tried_real)
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION boolean_results_subscription TO boolean_results;
      CREATE SUBSCRIPTION tolerant_boolean_results_subscription TO tolerant_boolean_results;
      CREATE SUBSCRIPTION conversion_errors_subscription TO conversion_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "boolean-casts-{{test_id}}.example.com" path "/booleans"
      """
      [{"id":"zero","wide":0,"real":-0.0,"special":"0"},{"id":"one","wide":1,"real":1.0,"special":"1"},{"id":"five","wide":5,"real":0.0,"special":"0"},{"id":"half","wide":0,"real":0.5,"special":"0"},{"id":"not-a-number","wide":0,"real":0.0,"special":"NaN"}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"zero" | "from_wide":false | "from_real":false | "from_special":false
      "id":"zero" | "tried_wide":false | "tried_real":false | "wide_converted":true | "real_converted":true
      "id":"one" | "from_wide":true | "from_real":true | "from_special":true
      "id":"one" | "tried_wide":true | "tried_real":true | "wide_converted":true | "real_converted":true
      "input_id":"five" | cast_failed: CAST number 5 does not fit BOOL at
      "id":"five" | "tried_real":false | "wide_converted":false | "real_converted":true
      "input_id":"half" | cast_failed: CAST number 0.5 does not fit BOOL at
      "id":"half" | "tried_wide":false | "wide_converted":true | "real_converted":false
      "input_id":"not-a-number" | cast_failed: CAST number NaN does not fit BOOL at
      "id":"not-a-number" | "tried_wide":false | "tried_real":false | "wide_converted":true | "real_converted":true
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: CAST converts a whole number of nanoseconds to DATETIME
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA instant_source (
        id STRING,
        wide I64,
        unsigned U64,
        real F64
      );
      CREATE SCHEMA instant_result (
        id STRING,
        from_wide DATETIME,
        from_unsigned DATETIME,
        from_real DATETIME
      );
      CREATE SCHEMA tolerant_instant_result (
        id STRING,
        tried_unsigned DATETIME OPTIONAL,
        tried_real DATETIME OPTIONAL,
        unsigned_converted BOOL,
        real_converted BOOL
      );
      CREATE SCHEMA conversion_error (
        input_id STRING,
        error_message STRING
      );
      CREATE JAQ JSON CODEC instant_source_batch_codec
        TO SCHEMA instant_source
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY instant_sources SCHEMA instant_source UNPARAMETRIZED;
      CREATE RELAY instant_results SCHEMA instant_result UNPARAMETRIZED;
      CREATE RELAY tolerant_instant_results SCHEMA tolerant_instant_result UNPARAMETRIZED;
      CREATE RELAY conversion_errors SCHEMA conversion_error UNPARAMETRIZED;
      CREATE VHOST edge instant-casts-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT instant_ingress ON edge PATH '/instants';
      CREATE HTTP ENDPOINT INGESTOR instant_ingestor
        FROM instant_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING instant_source_batch_codec
        TO instant_sources
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION cast_instants
        FROM instant_sources
        UNPARAMETRIZED
        TO instant_results
          SET id = input.id,
              from_wide = CAST(input.wide),
              from_unsigned = CAST(input.unsigned),
              from_real = CAST(input.real)
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO conversion_errors
          SET input_id = input.id,
              error_message = error.message
        TO tolerant_instant_results
          SET id = input.id,
              tried_unsigned = TRY_CAST(input.unsigned),
              tried_real = TRY_CAST(input.real),
              unsigned_converted = NOT is_null(output.tried_unsigned),
              real_converted = NOT is_null(output.tried_real)
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION instant_results_subscription TO instant_results;
      CREATE SUBSCRIPTION tolerant_instant_results_subscription TO tolerant_instant_results;
      CREATE SUBSCRIPTION conversion_errors_subscription TO conversion_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "instant-casts-{{test_id}}.example.com" path "/instants"
      """
      [{"id":"whole","wide":1500,"unsigned":2,"real":-1.0},{"id":"fraction","wide":0,"unsigned":0,"real":1.5},{"id":"unsigned-out-of-range","wide":0,"unsigned":18446744073709551615,"real":0.0},{"id":"real-out-of-range","wide":0,"unsigned":0,"real":1e19}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"whole" | "from_wide":"1970-01-01T00:00:00.000001500+00:00" | "from_unsigned":"1970-01-01T00:00:00.000000002+00:00" | "from_real":"1969-12-31T23:59:59.999999999+00:00"
      "id":"whole" | "tried_unsigned":"1970-01-01T00:00:00.000000002+00:00" | "tried_real":"1969-12-31T23:59:59.999999999+00:00" | "unsigned_converted":true | "real_converted":true
      "input_id":"fraction" | cast_failed: CAST number 1.5 is not a whole number for DATETIME at
      "id":"fraction" | "tried_unsigned":"1970-01-01T00:00:00+00:00" | "unsigned_converted":true | "real_converted":false
      "input_id":"unsigned-out-of-range" | cast_failed: CAST number 18446744073709551615 does not fit DATETIME at
      "id":"unsigned-out-of-range" | "tried_real":"1970-01-01T00:00:00+00:00" | "unsigned_converted":false | "real_converted":true
      "input_id":"real-out-of-range" | cast_failed: CAST number 1e19 does not fit DATETIME at
      "id":"real-out-of-range" | "tried_unsigned":"1970-01-01T00:00:00+00:00" | "unsigned_converted":true | "real_converted":false
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: PARSE reads an integer or a float only from text written by its rules
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA number_text (
        id STRING,
        target STRING,
        text STRING
      );
      CREATE SCHEMA parsed_number (
        id STRING,
        as_u8 U8 OPTIONAL,
        as_i64 I64 OPTIONAL,
        as_f64 STRING OPTIONAL,
        as_f32 STRING OPTIONAL
      );
      CREATE SCHEMA tolerant_number (
        id STRING,
        tried_u8 U8 OPTIONAL,
        tried_i64 I64 OPTIONAL,
        tried_f64 STRING OPTIONAL,
        tried_f32 STRING OPTIONAL,
        converted BOOL
      );
      CREATE SCHEMA conversion_error (
        input_id STRING,
        error_message STRING
      );
      CREATE JAQ JSON CODEC number_text_batch_codec
        TO SCHEMA number_text
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY number_texts SCHEMA number_text UNPARAMETRIZED;
      CREATE RELAY parsed_numbers SCHEMA parsed_number UNPARAMETRIZED;
      CREATE RELAY tolerant_numbers SCHEMA tolerant_number UNPARAMETRIZED;
      CREATE RELAY conversion_errors SCHEMA conversion_error UNPARAMETRIZED;
      CREATE VHOST edge number-parsing-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT number_ingress ON edge PATH '/number-texts';
      CREATE HTTP ENDPOINT INGESTOR number_ingestor
        FROM number_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING number_text_batch_codec
        TO number_texts
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION parse_numbers
        FROM number_texts
        UNPARAMETRIZED
        TO parsed_numbers
          SET id = input.id,
              as_u8 = CASE WHEN input.target = 'U8' THEN PARSE(input.text) END,
              as_i64 = CASE WHEN input.target = 'I64' THEN PARSE(input.text) END,
              as_f64 = CASE WHEN input.target = 'F64' THEN CAST(PARSE::< F64 >(input.text)) END,
              as_f32 = CASE WHEN input.target = 'F32' THEN CAST(PARSE::< F32 >(input.text)) END
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO conversion_errors
          SET input_id = input.id,
              error_message = error.message
        TO tolerant_numbers
          SET id = input.id,
              tried_u8 = CASE WHEN input.target = 'U8' THEN TRY_PARSE(input.text) END,
              tried_i64 = CASE WHEN input.target = 'I64' THEN TRY_PARSE(input.text) END,
              tried_f64 = CASE WHEN input.target = 'F64' THEN CAST(TRY_PARSE::< F64 >(input.text)) END,
              tried_f32 = CASE WHEN input.target = 'F32' THEN CAST(TRY_PARSE::< F32 >(input.text)) END,
              converted = NOT (is_null(output.tried_u8) AND is_null(output.tried_i64) AND is_null(output.tried_f64) AND is_null(output.tried_f32))
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION parsed_numbers_subscription TO parsed_numbers;
      CREATE SUBSCRIPTION tolerant_numbers_subscription TO tolerant_numbers;
      CREATE SUBSCRIPTION conversion_errors_subscription TO conversion_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "number-parsing-{{test_id}}.example.com" path "/number-texts"
      """
      [{"id":"u8-plus","target":"U8","text":"+7"},{"id":"u8-negative-zero","target":"U8","text":"-0"},{"id":"u8-leading-zeros","target":"U8","text":"007"},{"id":"u8-space","target":"U8","text":" 7"},{"id":"u8-fraction","target":"U8","text":"2.0"},{"id":"u8-exponent","target":"U8","text":"1e3"},{"id":"u8-separator","target":"U8","text":"1_000"},{"id":"u8-too-large","target":"U8","text":"256"},{"id":"u8-negative","target":"U8","text":"-5"},{"id":"i64-least","target":"I64","text":"-9223372036854775808"},{"id":"i64-too-large","target":"I64","text":"9223372036854775808"},{"id":"i64-malformed","target":"I64","text":"4x2"},{"id":"f64-exponent","target":"F64","text":"1.5e3"},{"id":"f64-leading-point","target":"F64","text":".5"},{"id":"f64-infinity","target":"F64","text":"-Infinity"},{"id":"f64-not-a-number","target":"F64","text":"nan"},{"id":"f64-zero","target":"F64","text":"0.000e-400"},{"id":"f64-comma","target":"F64","text":"1,5"},{"id":"f64-hexadecimal","target":"F64","text":"0x10"},{"id":"f64-trailing-space","target":"F64","text":"1.5 "},{"id":"f64-too-large","target":"F64","text":"1e400"},{"id":"f64-too-small","target":"F64","text":"1e-400"},{"id":"f32-closest","target":"F32","text":"16777217"},{"id":"f32-too-large","target":"F32","text":"3.5e38"}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"u8-plus" | "as_u8":7
      "id":"u8-plus" | "tried_u8":7 | "converted":true
      "id":"u8-negative-zero" | "as_u8":0
      "id":"u8-negative-zero" | "tried_u8":0 | "converted":true
      "id":"u8-leading-zeros" | "as_u8":7
      "id":"u8-leading-zeros" | "tried_u8":7 | "converted":true
      "input_id":"u8-space" | cast_failed: PARSE text ' 7' is not an integer at
      "id":"u8-space" | "converted":false
      "input_id":"u8-fraction" | cast_failed: PARSE text '2.0' is not an integer at
      "id":"u8-fraction" | "converted":false
      "input_id":"u8-exponent" | cast_failed: PARSE text '1e3' is not an integer at
      "id":"u8-exponent" | "converted":false
      "input_id":"u8-separator" | cast_failed: PARSE text '1_000' is not an integer at
      "id":"u8-separator" | "converted":false
      "input_id":"u8-too-large" | cast_failed: PARSE number 256 does not fit U8 at
      "id":"u8-too-large" | "converted":false
      "input_id":"u8-negative" | cast_failed: PARSE number -5 does not fit U8 at
      "id":"u8-negative" | "converted":false
      "id":"i64-least" | "as_i64":-9223372036854775808
      "id":"i64-least" | "tried_i64":-9223372036854775808 | "converted":true
      "input_id":"i64-too-large" | cast_failed: PARSE number 9223372036854775808 does not fit I64 at
      "id":"i64-too-large" | "converted":false
      "input_id":"i64-malformed" | cast_failed: PARSE text '4x2' is not an integer at
      "id":"i64-malformed" | "converted":false
      "id":"f64-exponent" | "as_f64":"1500"
      "id":"f64-exponent" | "tried_f64":"1500" | "converted":true
      "id":"f64-leading-point" | "as_f64":"0.5"
      "id":"f64-leading-point" | "tried_f64":"0.5" | "converted":true
      "id":"f64-infinity" | "as_f64":"-inf"
      "id":"f64-infinity" | "tried_f64":"-inf" | "converted":true
      "id":"f64-not-a-number" | "as_f64":"NaN"
      "id":"f64-not-a-number" | "tried_f64":"NaN" | "converted":true
      "id":"f64-zero" | "as_f64":"0"
      "id":"f64-zero" | "tried_f64":"0" | "converted":true
      "input_id":"f64-comma" | cast_failed: PARSE text '1,5' is not a number at
      "id":"f64-comma" | "converted":false
      "input_id":"f64-hexadecimal" | cast_failed: PARSE text '0x10' is not a number at
      "id":"f64-hexadecimal" | "converted":false
      "input_id":"f64-trailing-space" | cast_failed: PARSE text '1.5 ' is not a number at
      "id":"f64-trailing-space" | "converted":false
      "input_id":"f64-too-large" | cast_failed: PARSE number 1e400 does not fit F64 at
      "id":"f64-too-large" | "converted":false
      "input_id":"f64-too-small" | cast_failed: PARSE number 1e-400 does not fit F64 at
      "id":"f64-too-small" | "converted":false
      "id":"f32-closest" | "as_f32":"16777216"
      "id":"f32-closest" | "tried_f32":"16777216" | "converted":true
      "input_id":"f32-too-large" | cast_failed: PARSE number 3.5e38 does not fit F32 at
      "id":"f32-too-large" | "converted":false
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: PARSE reads BOOL and DATETIME only from text written by their rules
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA truth_text (
        id STRING,
        target STRING,
        text STRING
      );
      CREATE SCHEMA parsed_truth (
        id STRING,
        as_bool BOOL OPTIONAL,
        as_datetime DATETIME OPTIONAL
      );
      CREATE SCHEMA tolerant_truth (
        id STRING,
        tried_bool BOOL OPTIONAL,
        tried_datetime DATETIME OPTIONAL,
        converted BOOL
      );
      CREATE SCHEMA conversion_error (
        input_id STRING,
        error_message STRING
      );
      CREATE JAQ JSON CODEC truth_text_batch_codec
        TO SCHEMA truth_text
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY truth_texts SCHEMA truth_text UNPARAMETRIZED;
      CREATE RELAY parsed_truths SCHEMA parsed_truth UNPARAMETRIZED;
      CREATE RELAY tolerant_truths SCHEMA tolerant_truth UNPARAMETRIZED;
      CREATE RELAY conversion_errors SCHEMA conversion_error UNPARAMETRIZED;
      CREATE VHOST edge truth-parsing-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT truth_ingress ON edge PATH '/truth-texts';
      CREATE HTTP ENDPOINT INGESTOR truth_ingestor
        FROM truth_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING truth_text_batch_codec
        TO truth_texts
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION parse_truths
        FROM truth_texts
        UNPARAMETRIZED
        TO parsed_truths
          SET id = input.id,
              as_bool = CASE WHEN input.target = 'BOOL' THEN PARSE(input.text) END,
              as_datetime = CASE WHEN input.target = 'DATETIME' THEN PARSE(input.text) END
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO conversion_errors
          SET input_id = input.id,
              error_message = error.message
        TO tolerant_truths
          SET id = input.id,
              tried_bool = CASE WHEN input.target = 'BOOL' THEN TRY_PARSE(input.text) END,
              tried_datetime = CASE WHEN input.target = 'DATETIME' THEN TRY_PARSE(input.text) END,
              converted = NOT (is_null(output.tried_bool) AND is_null(output.tried_datetime))
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION parsed_truths_subscription TO parsed_truths;
      CREATE SUBSCRIPTION tolerant_truths_subscription TO tolerant_truths;
      CREATE SUBSCRIPTION conversion_errors_subscription TO conversion_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "truth-parsing-{{test_id}}.example.com" path "/truth-texts"
      """
      [{"id":"bool-upper","target":"BOOL","text":"TRUE"},{"id":"bool-mixed","target":"BOOL","text":"fAlSe"},{"id":"bool-letter","target":"BOOL","text":"t"},{"id":"bool-yes","target":"BOOL","text":"yes"},{"id":"bool-digit","target":"BOOL","text":"1"},{"id":"bool-space","target":"BOOL","text":" true"},{"id":"datetime-letter","target":"DATETIME","text":"2024-02-29T12:00:00Z"},{"id":"datetime-space","target":"DATETIME","text":"2024-02-29 13:00:00+01:00"},{"id":"datetime-malformed","target":"DATETIME","text":"yesterday"},{"id":"datetime-leading-space","target":"DATETIME","text":" 2024-02-29T12:00:00Z"},{"id":"datetime-out-of-range","target":"DATETIME","text":"2262-04-12T00:00:00Z"}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"bool-upper" | "as_bool":true
      "id":"bool-upper" | "tried_bool":true | "converted":true
      "id":"bool-mixed" | "as_bool":false
      "id":"bool-mixed" | "tried_bool":false | "converted":true
      "input_id":"bool-letter" | cast_failed: PARSE text 't' is not true or false at
      "id":"bool-letter" | "converted":false
      "input_id":"bool-yes" | cast_failed: PARSE text 'yes' is not true or false at
      "id":"bool-yes" | "converted":false
      "input_id":"bool-digit" | cast_failed: PARSE text '1' is not true or false at
      "id":"bool-digit" | "converted":false
      "input_id":"bool-space" | cast_failed: PARSE text ' true' is not true or false at
      "id":"bool-space" | "converted":false
      "id":"datetime-letter" | "as_datetime":"2024-02-29T12:00:00+00:00"
      "id":"datetime-letter" | "tried_datetime":"2024-02-29T12:00:00+00:00" | "converted":true
      "id":"datetime-space" | "as_datetime":"2024-02-29T12:00:00+00:00"
      "id":"datetime-space" | "tried_datetime":"2024-02-29T12:00:00+00:00" | "converted":true
      "input_id":"datetime-malformed" | cast_failed: PARSE text 'yesterday' is not an RFC 3339 date and time at
      "id":"datetime-malformed" | "converted":false
      "input_id":"datetime-leading-space" | cast_failed: PARSE text ' 2024-02-29T12:00:00Z' is not an RFC 3339 date and time at
      "id":"datetime-leading-space" | "converted":false
      "input_id":"datetime-out-of-range" | cast_failed: PARSE instant 2262-04-12T00:00:00Z does not fit DATETIME at
      "id":"datetime-out-of-range" | "converted":false
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: A conversion error shows the value only when the operand is not sensitive
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA guarded_source (
        id STRING,
        public_text STRING,
        secret_text STRING SENSITIVE,
        public_count I64,
        secret_count I64 SENSITIVE
      );
      CREATE SCHEMA public_value (
        id STRING,
        number I64,
        small U8
      );
      CREATE SCHEMA secret_value (
        id STRING,
        number I64 SENSITIVE,
        small U8 SENSITIVE
      );
      CREATE SCHEMA leaked_value (
        id STRING,
        number I64,
        small U8
      );
      CREATE SCHEMA public_peak ( highest I64 );
      CREATE SCHEMA secret_peak ( highest I64 SENSITIVE );
      CREATE SCHEMA conversion_error (
        input_id STRING,
        route STRING,
        error_message STRING
      );
      CREATE JAQ JSON CODEC guarded_source_batch_codec
        TO SCHEMA guarded_source
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY guarded_sources SCHEMA guarded_source UNPARAMETRIZED;
      CREATE RELAY public_values SCHEMA public_value UNPARAMETRIZED;
      CREATE RELAY secret_values SCHEMA secret_value UNPARAMETRIZED;
      CREATE RELAY leaked_values SCHEMA leaked_value UNPARAMETRIZED;
      CREATE RELAY public_peaks SCHEMA public_peak UNPARAMETRIZED;
      CREATE RELAY secret_peaks SCHEMA secret_peak UNPARAMETRIZED;
      CREATE RELAY conversion_errors SCHEMA conversion_error UNPARAMETRIZED;
      CREATE VHOST edge guarded-conversions-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT guarded_ingress ON edge PATH '/guarded';
      CREATE HTTP ENDPOINT INGESTOR guarded_ingestor
        FROM guarded_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING guarded_source_batch_codec
        TO guarded_sources
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION convert_guarded
        FROM guarded_sources
        UNPARAMETRIZED
        TO public_values
          SET id = input.id,
              number = PARSE(input.public_text),
              small = CAST(input.public_count)
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO conversion_errors
          SET input_id = input.id,
              route = 'public',
              error_message = error.message
        TO secret_values
          SET id = input.id,
              number = PARSE(input.secret_text),
              small = CAST(input.secret_count)
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO conversion_errors
          SET input_id = input.id,
              route = 'secret',
              error_message = error.message
        TO leaked_values
          SET id = input.id,
              number = PARSE(leak_sensitive(input.secret_text)),
              small = CAST(leak_sensitive(input.secret_count))
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO conversion_errors
          SET input_id = input.id,
              route = 'leaked',
              error_message = error.message;
      CREATE WINDOW PROCESSOR public_window
        FROM guarded_sources
        WIDTH 1 MESSAGES STEP 1 MESSAGES
        UNPARAMETRIZED
        ON EVALUATION ERROR SEND TO conversion_errors
          SET input_id = input.id,
              route = 'public window',
              error_message = error.message
        TO public_peaks
          SET highest = MAX(PARSE::< I64 >(input.public_text));
      CREATE WINDOW PROCESSOR secret_window
        FROM guarded_sources
        WIDTH 1 MESSAGES STEP 1 MESSAGES
        UNPARAMETRIZED
        ON EVALUATION ERROR SEND TO conversion_errors
          SET input_id = input.id,
              route = 'secret window',
              error_message = error.message
        TO secret_peaks
          SET highest = MAX(PARSE::< I64 >(input.secret_text));
      CREATE SUBSCRIPTION conversion_errors_subscription TO conversion_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "guarded-conversions-{{test_id}}.example.com" path "/guarded"
      """
      [{"id":"malformed","public_text":"public-4x2","secret_text":"secret-4x2","public_count":1,"secret_count":1},{"id":"too-large","public_text":"1","secret_text":"1","public_count":256,"secret_count":257}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "input_id":"malformed" | "route":"public" | cast_failed: PARSE text 'public-4x2' is not an integer at
      "input_id":"malformed" | "route":"secret" | cast_failed: PARSE text is not an integer at
      "input_id":"malformed" | "route":"leaked" | cast_failed: PARSE text 'secret-4x2' is not an integer at
      "input_id":"malformed" | "route":"public window" | cast_failed: PARSE text 'public-4x2' is not an integer
      "input_id":"malformed" | "route":"secret window" | cast_failed: PARSE text is not an integer
      "input_id":"too-large" | "route":"public" | cast_failed: CAST number 256 does not fit U8 at
      "input_id":"too-large" | "route":"secret" | cast_failed: CAST number does not fit U8 at
      "input_id":"too-large" | "route":"leaked" | cast_failed: CAST number 257 does not fit U8 at
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  # A Scenario Outline reads <name> as an Examples column, so the list types come from the
  # Examples table.
  Scenario Outline: A list converts only when every element converts by the same rules
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA list_source (
        id STRING,
        counts <i64_vec>,
        bits <i64_vec>,
        texts <text_vec>,
        stamps <i64_pair>
      );
      CREATE SCHEMA list_result (
        id STRING,
        small <u8_vec>,
        flags <bool_vec>,
        numbers <i64_vec>,
        instants <datetime_pair>
      );
      CREATE SCHEMA tolerant_list_result (
        id STRING,
        tried_small <u8_vec> OPTIONAL,
        tried_flags <bool_vec> OPTIONAL,
        tried_numbers <i64_vec> OPTIONAL,
        small_converted BOOL,
        flags_converted BOOL,
        numbers_converted BOOL
      );
      CREATE SCHEMA conversion_error (
        input_id STRING,
        error_message STRING
      );
      CREATE JAQ JSON CODEC list_source_batch_codec
        TO SCHEMA list_source
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY list_sources SCHEMA list_source UNPARAMETRIZED;
      CREATE RELAY list_results SCHEMA list_result UNPARAMETRIZED;
      CREATE RELAY tolerant_list_results SCHEMA tolerant_list_result UNPARAMETRIZED;
      CREATE RELAY conversion_errors SCHEMA conversion_error UNPARAMETRIZED;
      CREATE VHOST edge strict-lists-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT list_ingress ON edge PATH '/strict-lists';
      CREATE HTTP ENDPOINT INGESTOR list_ingestor
        FROM list_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING list_source_batch_codec
        TO list_sources
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION convert_strict_lists
        FROM list_sources
        UNPARAMETRIZED
        TO list_results
          SET id = input.id,
              small = CAST(input.counts),
              flags = CAST(input.bits),
              numbers = PARSE(input.texts),
              instants = CAST(input.stamps)
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO conversion_errors
          SET input_id = input.id,
              error_message = error.message
        TO tolerant_list_results
          SET id = input.id,
              tried_small = TRY_CAST(input.counts),
              tried_flags = TRY_CAST(input.bits),
              tried_numbers = TRY_PARSE(input.texts),
              small_converted = NOT is_null(output.tried_small),
              flags_converted = NOT is_null(output.tried_flags),
              numbers_converted = NOT is_null(output.tried_numbers)
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION list_results_subscription TO list_results;
      CREATE SUBSCRIPTION tolerant_list_results_subscription TO tolerant_list_results;
      CREATE SUBSCRIPTION conversion_errors_subscription TO conversion_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "strict-lists-{{test_id}}.example.com" path "/strict-lists"
      """
      [{"id":"converts","counts":[0,255],"bits":[0,1],"texts":["-0","+12"],"stamps":[0,1500]},{"id":"element-too-large","counts":[1,256],"bits":[1],"texts":["1"],"stamps":[0,0]},{"id":"element-not-a-flag","counts":[1],"bits":[0,2],"texts":["1"],"stamps":[0,0]},{"id":"element-unreadable","counts":[1],"bits":[1],"texts":["1","2.0"],"stamps":[0,0]}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"converts" | "small":[0,255] | "flags":[false,true] | "numbers":[0,12] | "instants":["1970-01-01T00:00:00+00:00","1970-01-01T00:00:00.000001500+00:00"]
      "id":"converts" | "tried_small":[0,255] | "tried_flags":[false,true] | "tried_numbers":[0,12] | "small_converted":true | "flags_converted":true | "numbers_converted":true
      "input_id":"element-too-large" | cast_failed: CAST list element: number 256 does not fit U8 at
      "id":"element-too-large" | "tried_flags":[true] | "tried_numbers":[1] | "small_converted":false | "flags_converted":true | "numbers_converted":true
      "input_id":"element-not-a-flag" | cast_failed: CAST list element: number 2 does not fit BOOL at
      "id":"element-not-a-flag" | "tried_small":[1] | "tried_numbers":[1] | "small_converted":true | "flags_converted":false | "numbers_converted":true
      "input_id":"element-unreadable" | cast_failed: PARSE list element: text '2.0' is not an integer at
      "id":"element-unreadable" | "tried_small":[1] | "tried_flags":[true] | "small_converted":true | "flags_converted":true | "numbers_converted":false
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count | i64_vec  | text_vec    | u8_vec  | bool_vec  | i64_pair      | datetime_pair      |
      | 1            | 0             | VEC<I64> | VEC<STRING> | VEC<U8> | VEC<BOOL> | ARRAY<I64, 2> | ARRAY<DATETIME, 2> |
      | 3            | 0             | VEC<I64> | VEC<STRING> | VEC<U8> | VEC<BOOL> | ARRAY<I64, 2> | ARRAY<DATETIME, 2> |

  Scenario Outline: A constant IN set element that can never convert is refused when the statement is applied
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA sample (
        id STRING,
        amount I32
      );
      CREATE SCHEMA verdict (
        id STRING,
        flag BOOL
      );
      CREATE RELAY samples SCHEMA sample UNPARAMETRIZED;
      CREATE RELAY verdicts SCHEMA verdict UNPARAMETRIZED;
      """
    And these Plexus commands fail with "IN set element 2 cannot be evaluated: CAST number 2.5 is not a whole number for I32"
      """
      CREATE JUNCTION fractional_member
        FROM samples
        UNPARAMETRIZED
        TO verdicts
          SET id = input.id,
              flag = input.amount IN (CAST::< I32 >(2.0), CAST::< I32 >(2.5))
          FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "IN set element 1 cannot be evaluated: PARSE text '1e3' is not an integer"
      """
      CREATE JUNCTION unreadable_member
        FROM samples
        UNPARAMETRIZED
        TO verdicts
          SET id = input.id,
              flag = input.amount IN (PARSE::< I32 >('1e3'))
          FLUSH IMMEDIATE;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE JUNCTION tolerant_member
        FROM samples
        UNPARAMETRIZED
        TO verdicts
          SET id = input.id,
              flag = input.amount IN (CAST::< I32 >(2.0), TRY_CAST::< I32 >(2.5))
          FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
