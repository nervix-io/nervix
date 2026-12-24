Feature: Decimal conversions

  Scenario Outline: A route parses exact decimal amounts and rounds incoming floats to the field's scale
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA price_input (id STRING, price_text STRING, amount F64);
      CREATE SCHEMA price_result (
        id STRING,
        price DECIMAL< 10, 2 >,
        wide DECIMAL< 40, 4 >,
        rounded DECIMAL< 10, 2 >,
        in_band BOOL,
        selected DECIMAL< 10, 2 >,
        default_price DECIMAL< 40, 4 >
      );
      CREATE JAQ JSON CODEC price_batch TO SCHEMA price_input
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY prices SCHEMA price_input UNPARAMETRIZED;
      CREATE RELAY converted SCHEMA price_result UNPARAMETRIZED;
      CREATE SCHEMA reference_price (amount DECIMAL< 40, 4 >);
      CREATE RELAY reference_prices SCHEMA reference_price UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge decimal-conversions-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/prices';
      CREATE HTTP ENDPOINT INGESTOR read_prices
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING price_batch
        TO prices INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION convert_prices FROM prices
        FILTER WHERE PARSE::< DECIMAL< 10, 2 > >(input.price_text) > PARSE::< DECIMAL< 10, 2 > >('19.98')
        UNPARAMETRIZED
        USING MATERIALIZED STATE reference_prices DEFAULT { amount = PARSE('1234567890123456.7800') }
        TO converted
          SET id = input.id,
              price = PARSE(input.price_text),
              wide = CAST(PARSE::< DECIMAL< 10, 2 > >(input.price_text)),
              rounded = CAST(input.amount),
              in_band = output.price IN (PARSE::< DECIMAL< 10, 2 > >('19.99'), PARSE::< DECIMAL< 40, 3 > >('21.500')),
              selected = CASE WHEN output.in_band THEN PARSE('2.50') ELSE output.price END,
              default_price = relay_state.reference_prices.amount
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION converted_prices TO converted;
      START;
      """
    When http payload is posted to node "node-1" with host "decimal-conversions-{{test_id}}.example.com" path "/prices"
      """
      [{"id":"a","price_text":"19.990","amount":2.345},{"id":"b","price_text":"+21.5","amount":-2.345},{"id":"c","price_text":"20","amount":1.005},{"id":"d","price_text":"20","amount":2.349},{"id":"excluded","price_text":"19.98","amount":2.349}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"a" | "price":"19.99" | "wide":"19.9900" | "rounded":"2.35" | "in_band":true | "selected":"2.50" | "default_price":"1234567890123456.7800"
      "id":"b" | "price":"21.50" | "wide":"21.5000" | "rounded":"-2.35" | "in_band":true | "selected":"2.50"
      "id":"c" | "price":"20.00" | "wide":"20.0000" | "rounded":"1.01" | "in_band":false | "selected":"20.00"
      "id":"d" | "rounded":"2.35"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A strict decimal conversion reports the row and a tolerant one yields a typed null
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA conversion_input (id STRING, raw STRING, secret STRING SENSITIVE);
      CREATE SCHEMA exact_result (id STRING, amount DECIMAL< 10, 2 >, strict BOOL);
      CREATE SCHEMA secret_result (amount DECIMAL< 10, 2 > SENSITIVE);
      CREATE SCHEMA optional_result (
        id STRING,
        amount DECIMAL< 10, 2 > OPTIONAL,
        whole I64 OPTIONAL,
        exact_narrow DECIMAL< 10, 1 > OPTIONAL,
        has_amount BOOL,
        has_whole BOOL,
        fits_narrow BOOL,
        invalid_constant_is_null BOOL
      );
      CREATE SCHEMA conversion_error (id STRING, detail STRING);
      CREATE RELAY source_rows SCHEMA conversion_input UNPARAMETRIZED;
      CREATE RELAY exact_rows SCHEMA exact_result UNPARAMETRIZED;
      CREATE RELAY secret_rows SCHEMA secret_result UNPARAMETRIZED;
      CREATE RELAY optional_rows SCHEMA optional_result UNPARAMETRIZED;
      CREATE RELAY cast_results SCHEMA conversion_error UNPARAMETRIZED;
      CREATE RELAY conversion_errors SCHEMA conversion_error UNPARAMETRIZED;
      CREATE JAQ JSON CODEC conversion_batch TO SCHEMA conversion_input
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE VHOST edge decimal-failures-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/amounts';
      CREATE HTTP ENDPOINT INGESTOR read_amounts
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING conversion_batch
        TO source_rows INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION strict_amounts FROM source_rows FILTER WHERE input.id != 'private' UNPARAMETRIZED
        TO exact_rows SET id = input.id, amount = PARSE(input.raw), strict = TRUE FLUSH IMMEDIATE
        ON ANY ERROR SEND TO conversion_errors SET id = input.id, detail = error.message;
      CREATE JUNCTION strict_secret FROM source_rows FILTER WHERE input.id = 'private' UNPARAMETRIZED
        TO secret_rows SET amount = PARSE(input.secret) FLUSH IMMEDIATE
        ON ANY ERROR SEND TO conversion_errors SET id = input.id, detail = error.message;
      CREATE JUNCTION strict_whole FROM source_rows FILTER WHERE input.id = 'fraction' UNPARAMETRIZED
        TO cast_results SET id = input.id, detail = CAST(CAST::< I64 >(PARSE::< DECIMAL< 10, 2 > >(input.raw)))
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO conversion_errors SET id = input.id, detail = error.message;
      CREATE JUNCTION strict_rescale FROM source_rows FILTER WHERE input.id = 'fraction' UNPARAMETRIZED
        TO cast_results SET id = input.id, detail = CAST(CAST::< DECIMAL< 10, 1 > >(PARSE::< DECIMAL< 10, 2 > >(input.raw)))
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO conversion_errors SET id = input.id, detail = error.message;
      CREATE JUNCTION optional_amounts FROM source_rows UNPARAMETRIZED
        TO optional_rows
          SET id = input.id,
              amount = TRY_PARSE(input.raw),
              whole = TRY_CAST(output.amount),
              exact_narrow = TRY_CAST(output.amount),
              has_amount = NOT is_null(output.amount),
              has_whole = NOT is_null(output.whole),
              fits_narrow = NOT is_null(output.exact_narrow),
              invalid_constant_is_null = is_null(TRY_PARSE::< DECIMAL< 10, 2 > >('1e2'))
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION exact_amounts TO exact_rows;
      CREATE SUBSCRIPTION optional_amounts TO optional_rows;
      CREATE SUBSCRIPTION conversion_failures TO conversion_errors;
      START;
      """
    When http payload is posted to node "node-1" with host "decimal-failures-{{test_id}}.example.com" path "/amounts"
      """
      [{"id":"whole","raw":"19","secret":"0"},{"id":"fraction","raw":"-0.05","secret":"0"},{"id":"excess","raw":"19.999","secret":"0"},{"id":"range","raw":"123456789.00","secret":"0"},{"id":"exponent","raw":"1e2","secret":"0"},{"id":"leading-point","raw":".5","secret":"0"},{"id":"trailing-point","raw":"5.","secret":"0"},{"id":"comma","raw":"1,5","secret":"0"},{"id":"space","raw":" 19.99","secret":"0"},{"id":"nan","raw":"NaN","secret":"0"},{"id":"empty","raw":"","secret":"0"},{"id":"private","raw":"0.00","secret":"secret_price_491"}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"whole" | "amount":"19.00" | "strict":true
      "id":"whole" | "amount":"19.00" | "whole":19 | "exact_narrow":"19.0" | "has_amount":true | "has_whole":true | "fits_narrow":true | "invalid_constant_is_null":true
      "id":"fraction" | "amount":"-0.05" | "strict":true
      "id":"fraction" | "amount":"-0.05" | "has_amount":true | "has_whole":false | "fits_narrow":false
      "id":"fraction" | CAST number -0.05 is not a whole number for I64
      "id":"fraction" | CAST number -0.05 would lose a fractional digit for <tenths_type>
      "id":"excess" | "has_amount":false | "has_whole":false | "fits_narrow":false
      "id":"excess" | PARSE number 19.999 would lose a fractional digit for <cents_type>
      "id":"range" | "has_amount":false
      "id":"range" | PARSE number 123456789.00 does not fit <cents_type>
      "id":"exponent" | "has_amount":false
      "id":"exponent" | is not a decimal number
      "id":"leading-point" | "has_amount":false
      "id":"leading-point" | is not a decimal number
      "id":"trailing-point" | "has_amount":false
      "id":"trailing-point" | is not a decimal number
      "id":"comma" | "has_amount":false
      "id":"comma" | is not a decimal number
      "id":"space" | "has_amount":false
      "id":"space" | is not a decimal number
      "id":"nan" | "has_amount":false
      "id":"nan" | is not a decimal number
      "id":"empty" | "has_amount":false
      "id":"empty" | is not a decimal number
      "id":"private" | parse_failed: PARSE text is not a decimal number at
      "id":"private" | "has_amount":true
      """

    Examples:
      | cluster_size | cents_type     | tenths_type    |
      | 1            | DECIMAL<10, 2> | DECIMAL<10, 1> |
      | 3            | DECIMAL<10, 2> | DECIMAL<10, 1> |

  Scenario Outline: Decimal casts preserve whole numbers and lists and take the closest float in range
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA numeric_input (id STRING, raw STRING, whole U64, float_text STRING, values VEC< STRING >);
      CREATE SCHEMA numeric_result (
        id STRING,
        exact DECIMAL< 76, 4 >,
        decimal_text STRING,
        from_integer DECIMAL< 40, 0 >,
        back_to_integer U64,
        from_f64 DECIMAL< 20, 2 > OPTIONAL,
        from_f32 DECIMAL< 20, 2 > OPTIONAL,
        f64_text STRING,
        f32_text STRING OPTIONAL,
        small U8 OPTIONAL,
        decimals VEC< DECIMAL< 40, 3 > > OPTIONAL,
        prices VEC< DECIMAL< 10, 2 > > OPTIONAL,
        has_f64_cast BOOL,
        has_f32_cast BOOL,
        has_small BOOL,
        has_prices BOOL
      );
      CREATE RELAY numbers SCHEMA numeric_input UNPARAMETRIZED;
      CREATE RELAY converted SCHEMA numeric_result UNPARAMETRIZED;
      CREATE JAQ JSON CODEC numeric_batch TO SCHEMA numeric_input
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE VHOST edge decimal-pairs-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/numbers';
      CREATE HTTP ENDPOINT INGESTOR read_numbers
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING numeric_batch
        TO numbers INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION convert_numbers FROM numbers UNPARAMETRIZED
        TO converted
          SET id = input.id,
              exact = PARSE(input.raw),
              decimal_text = CAST(output.exact),
              from_integer = CAST(input.whole),
              back_to_integer = CAST(output.from_integer),
              from_f64 = TRY_CAST(PARSE::< F64 >(input.float_text)),
              from_f32 = TRY_CAST(PARSE::< F32 >(input.float_text)),
              f64_text = CAST(CAST::< F64 >(output.exact)),
              f32_text = CAST(TRY_CAST::< F32 >(output.exact)),
              small = TRY_CAST(output.exact),
              decimals = TRY_PARSE(input.values),
              prices = TRY_CAST(output.decimals),
              has_f64_cast = NOT is_null(output.from_f64),
              has_f32_cast = NOT is_null(output.f32_text),
              has_small = NOT is_null(output.small),
              has_prices = NOT is_null(output.prices)
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION results TO converted;
      START;
      """
    When http payload is posted to node "node-1" with host "decimal-pairs-{{test_id}}.example.com" path "/numbers"
      """
      [{"id":"fraction","raw":"19.990","whole":42,"float_text":"2.345","values":["19.900","-0.050"]},{"id":"whole","raw":"255","whole":18446744073709551615,"float_text":"16777216","values":["19.999"]},{"id":"overflow","raw":"9999999999999999999999999999999999999999","whole":1,"float_text":"Infinity","values":["1e2"]},{"id":"special","raw":"256","whole":0,"float_text":"NaN","values":[]}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"fraction" | "decimal_text":"19.9900" | "from_integer":"42" | "back_to_integer":42 | "from_f64":"2.35" | "from_f32":"2.35" | "f64_text":"19.99" | "f32_text":"19.99" | "has_small":false | "decimals":["19.900","-0.050"] | "prices":["19.90","-0.05"]
      "id":"whole" | "decimal_text":"255.0000" | "from_integer":"18446744073709551615" | "back_to_integer":18446744073709551615 | "from_f64":"16777216.00" | "from_f32":"16777216.00" | "small":255 | "decimals":["19.999"] | "has_prices":false
      "id":"overflow" | "has_f64_cast":false | "has_f32_cast":false | "has_small":false | "has_prices":false
      "id":"special" | "has_f64_cast":false | "has_f32_cast":true | "has_small":false | "prices":[]
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An invalid decimal constant or unsupported conversion is refused at creation
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA inputs (price DECIMAL< 10, 2 >, flag BOOL, stamp DATETIME, time DURATION, data BYTES);
      CREATE SCHEMA outputs (price DECIMAL< 10, 2 >, flag BOOL, stamp DATETIME, time DURATION, data BYTES);
      CREATE RELAY prices SCHEMA inputs UNPARAMETRIZED;
      CREATE RELAY results SCHEMA outputs UNPARAMETRIZED;
      """
    When each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                               | diagnostic                |
      | CREATE JUNCTION bad FROM prices UNPARAMETRIZED TO results INHERIT ALL SET price = PARSE('1e2') FLUSH IMMEDIATE;         | is not a decimal number   |
      | CREATE JUNCTION bad FROM prices FILTER WHERE input.price > 19.99 UNPARAMETRIZED TO results INHERIT ALL FLUSH IMMEDIATE; | <price_parse>             |
      | CREATE JUNCTION bad FROM prices UNPARAMETRIZED TO results INHERIT ALL SET price = CAST(input.flag) FLUSH IMMEDIATE;     | DECIMAL cannot convert    |
      | CREATE JUNCTION bad FROM prices UNPARAMETRIZED TO results INHERIT ALL SET flag = CAST(input.price) FLUSH IMMEDIATE;     | DECIMAL cannot convert    |
      | CREATE JUNCTION bad FROM prices UNPARAMETRIZED TO results INHERIT ALL SET price = CAST(input.stamp) FLUSH IMMEDIATE;    | DECIMAL cannot convert    |
      | CREATE JUNCTION bad FROM prices UNPARAMETRIZED TO results INHERIT ALL SET stamp = CAST(input.price) FLUSH IMMEDIATE;    | DECIMAL cannot convert    |
      | CREATE JUNCTION bad FROM prices UNPARAMETRIZED TO results INHERIT ALL SET price = CAST(input.time) FLUSH IMMEDIATE;     | a DURATION converts to no |
      | CREATE JUNCTION bad FROM prices UNPARAMETRIZED TO results INHERIT ALL SET time = CAST(input.price) FLUSH IMMEDIATE;     | a DURATION converts to no |
      | CREATE JUNCTION bad FROM prices UNPARAMETRIZED TO results INHERIT ALL SET price = CAST(input.data) FLUSH IMMEDIATE;     | BYTES conversions require |
      | CREATE JUNCTION bad FROM prices UNPARAMETRIZED TO results INHERIT ALL SET data = CAST(input.price) FLUSH IMMEDIATE;     | BYTES conversions require |

    Examples:
      | cluster_size | price_parse             |
      | 1            | PARSE::<DECIMAL<10, 2>> |
      | 3            | PARSE::<DECIMAL<10, 2>> |
