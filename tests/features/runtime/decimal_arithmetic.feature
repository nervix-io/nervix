Feature: Decimal arithmetic and rounding

  Scenario Outline: A route computes exact totals from decimals of different sizes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_line (
        id STRING,
        price DECIMAL< 10, 2 >,
        tax_rate DECIMAL< 5, 4 >,
        notional DECIMAL< 40, 4 >,
        share DECIMAL< 3, 2 >,
        quantity I64,
        discount DECIMAL< 10, 2 > OPTIONAL
      );
      CREATE SCHEMA line_total (
        id STRING,
        tax DECIMAL< 10, 2 >,
        product DECIMAL< 16, 6 >,
        gross DECIMAL< 13, 4 >,
        reversed DECIMAL< 10, 2 >,
        line DECIMAL< 30, 2 >,
        marked_up DECIMAL< 13, 3 >,
        per_share DECIMAL< 16, 6 >,
        left_over DECIMAL< 3, 2 >,
        discounted DECIMAL< 11, 2 > OPTIONAL
      );
      CREATE SCHEMA wide_total (
        id STRING,
        wide_sum DECIMAL< 41, 4 >,
        wide_difference DECIMAL< 41, 4 >,
        wide_product DECIMAL< 51, 6 >,
        wide_per_share DECIMAL< 46, 8 >,
        part_of_notional DECIMAL< 18, 6 >,
        wide_left_over DECIMAL< 12, 4 >
      );
      CREATE JAQ JSON CODEC order_line_batch TO SCHEMA order_line
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY order_lines SCHEMA order_line UNPARAMETRIZED;
      CREATE RELAY line_totals SCHEMA line_total UNPARAMETRIZED;
      CREATE RELAY wide_totals SCHEMA wide_total UNPARAMETRIZED;
      CREATE VHOST edge decimal-arithmetic-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/lines';
      CREATE HTTP ENDPOINT INGESTOR read_lines
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_line_batch
        TO order_lines INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION total_lines FROM order_lines UNPARAMETRIZED
        TO line_totals
          SET id = input.id,
              tax = CAST(round(input.price * input.tax_rate, 2)),
              product = input.price * input.tax_rate,
              gross = input.price + input.tax_rate,
              reversed = -input.price,
              line = input.price * CAST::< DECIMAL< 19, 0 > >(input.quantity),
              marked_up = input.price * PARSE::< DECIMAL< 2, 1 > >('1.5'),
              per_share = CASE
                WHEN input.share = PARSE::< DECIMAL< 3, 2 > >('0.00') THEN PARSE('0')
                ELSE input.price / input.share
              END,
              left_over = CASE
                WHEN input.share = PARSE::< DECIMAL< 3, 2 > >('0.00') THEN PARSE('0')
                ELSE input.price % input.share
              END,
              discounted = input.price - input.discount
          FLUSH IMMEDIATE;
      CREATE JUNCTION total_wide_lines FROM order_lines FILTER WHERE input.id != 'free' UNPARAMETRIZED
        TO wide_totals
          SET id = input.id,
              wide_sum = input.notional + input.price,
              wide_difference = input.price - input.notional,
              wide_product = input.notional * input.price,
              wide_per_share = input.notional / input.share,
              part_of_notional = input.price / input.notional,
              wide_left_over = input.notional % input.price
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION line_totals_subscription TO line_totals;
      CREATE SUBSCRIPTION wide_totals_subscription TO wide_totals;
      START;
      """
    When http payload is posted to node "node-1" with host "decimal-arithmetic-{{test_id}}.example.com" path "/lines"
      """
      [{"id":"taxed","price":19.99,"tax_rate":0.0825,"notional":1234567890123456789012345678901.2345,"share":3.00,"quantity":3,"discount":0.99},{"id":"refund","price":-7.50,"tax_rate":0.1000,"notional":-0.0001,"share":2.00,"quantity":-2},{"id":"thirds","price":2.00,"tax_rate":0.2500,"notional":0.5000,"share":3.00,"quantity":9223372036854775807,"discount":2.00},{"id":"free","price":0.00,"tax_rate":0.0825,"notional":1.0000,"share":0.00,"quantity":1,"discount":0.01}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"taxed" | "tax":1.65 | "product":1.649175 | "gross":20.0725 | "reversed":-19.99 | "line":59.97 | "marked_up":29.985 | "per_share":6.663333 | "left_over":1.99 | "discounted":19.00
      "id":"refund" | "tax":-0.75 | "product":-0.750000 | "gross":-7.4000 | "reversed":7.50 | "line":15.00 | "marked_up":-11.250 | "per_share":-3.750000 | "left_over":-1.50
      "id":"thirds" | "tax":0.50 | "product":0.500000 | "gross":2.2500 | "reversed":-2.00 | "line":18446744073709551614.00 | "marked_up":3.000 | "per_share":0.666666 | "left_over":2.00 | "discounted":0.00
      "id":"free" | "tax":0.00 | "product":0.000000 | "gross":0.0825 | "reversed":0.00 | "line":0.00 | "marked_up":0.000 | "per_share":0.000000 | "left_over":0.00 | "discounted":-0.01
      "id":"taxed" | "wide_sum":1234567890123456789012345678921.2245 | "wide_difference":-1234567890123456789012345678881.2445 | "wide_product":24679012123567901212356790121235.677655 | "wide_per_share":411522630041152263004115226300.41150000 | "part_of_notional":0.000000 | "wide_left_over":10.7445
      "id":"refund" | "wide_sum":-7.5001 | "wide_difference":-7.4999 | "wide_product":0.000750 | "wide_per_share":-0.00005000 | "part_of_notional":75000.000000 | "wide_left_over":-0.0001
      "id":"thirds" | "wide_sum":2.5000 | "wide_difference":1.5000 | "wide_product":1.000000 | "wide_per_share":0.16666666 | "part_of_notional":4.000000 | "wide_left_over":0.5000
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A decimal result beyond its digits and a zero divisor fail only their own messages
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA operand (
        id STRING,
        left DECIMAL< 38, 0 >,
        right DECIMAL< 38, 0 >,
        base DECIMAL< 38, 0 >,
        rate DECIMAL< 5, 4 >,
        divisor DECIMAL< 5, 2 >,
        pack DECIMAL< 5, 2 >,
        price DECIMAL< 5, 2 >,
        wide_left DECIMAL< 76, 10 >,
        wide_right DECIMAL< 76, 10 >
      );
      CREATE SCHEMA computed (
        id STRING,
        sum DECIMAL< 38, 0 >,
        difference DECIMAL< 38, 0 >,
        product DECIMAL< 38, 0 >,
        scaled_up DECIMAL< 38, 4 >,
        quotient DECIMAL< 11, 6 >,
        remainder DECIMAL< 5, 2 >,
        raised DECIMAL< 5, 2 >,
        wide_sum DECIMAL< 76, 10 >,
        wide_product DECIMAL< 76, 20 >
      );
      CREATE SCHEMA decimal_error (input_id STRING, error_message STRING);
      CREATE JAQ JSON CODEC operand_batch TO SCHEMA operand
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY operands SCHEMA operand UNPARAMETRIZED;
      CREATE RELAY computed_results SCHEMA computed UNPARAMETRIZED;
      CREATE RELAY decimal_errors SCHEMA decimal_error UNPARAMETRIZED;
      CREATE VHOST edge decimal-limits-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/operands';
      CREATE HTTP ENDPOINT INGESTOR read_operands
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING operand_batch
        TO operands INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION compute FROM operands UNPARAMETRIZED
        TO computed_results
          SET id = input.id,
              sum = input.left + input.right,
              difference = input.left - input.right,
              product = input.left * input.right,
              scaled_up = input.base / input.rate,
              quotient = input.price / input.divisor,
              remainder = input.price % input.pack,
              raised = ceil(input.price),
              wide_sum = input.wide_left + input.wide_right,
              wide_product = input.wide_left * input.wide_right
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO decimal_errors
          SET input_id = input.id, error_message = error.message;
      CREATE SUBSCRIPTION computed_results_subscription TO computed_results;
      CREATE SUBSCRIPTION decimal_errors_subscription TO decimal_errors;
      START;
      """
    When http payload is posted to node "node-1" with host "decimal-limits-{{test_id}}.example.com" path "/operands"
      """
      [{"id":"ordinary","left":12,"right":5,"base":12,"rate":0.5000,"divisor":3.00,"pack":0.30,"price":1.00,"wide_left":1.5,"wide_right":-2.25},{"id":"sum","left":99999999999999999999999999999999999999,"right":1,"base":1,"rate":1.0000,"divisor":1.00,"pack":1.00,"price":1.00,"wide_left":0,"wide_right":0},{"id":"difference","left":-99999999999999999999999999999999999999,"right":1,"base":1,"rate":1.0000,"divisor":1.00,"pack":1.00,"price":1.00,"wide_left":0,"wide_right":0},{"id":"product","left":10000000000000000000,"right":10000000000000000000,"base":1,"rate":1.0000,"divisor":1.00,"pack":1.00,"price":1.00,"wide_left":0,"wide_right":0},{"id":"quotient","left":1,"right":1,"base":1000000000000000000000000000000,"rate":0.0001,"divisor":1.00,"pack":1.00,"price":1.00,"wide_left":0,"wide_right":0},{"id":"zero-divisor","left":1,"right":1,"base":1,"rate":1.0000,"divisor":0.00,"pack":1.00,"price":1.00,"wide_left":0,"wide_right":0},{"id":"zero-pack","left":1,"right":1,"base":1,"rate":1.0000,"divisor":1.00,"pack":0.00,"price":1.00,"wide_left":0,"wide_right":0},{"id":"ceil","left":1,"right":1,"base":1,"rate":1.0000,"divisor":1.00,"pack":1.00,"price":999.99,"wide_left":0,"wide_right":0},{"id":"wide-sum","left":1,"right":1,"base":1,"rate":1.0000,"divisor":1.00,"pack":1.00,"price":1.00,"wide_left":999999999999999999999999999999999999999999999999999999999999999999.9999999999,"wide_right":0.0000000001},{"id":"wide-product","left":1,"right":1,"base":1,"rate":1.0000,"divisor":1.00,"pack":1.00,"price":1.00,"wide_left":10000000000000000000000000000.0000000000,"wide_right":-10000000000000000000000000000.0000000000},{"id":"at-the-limit","left":99999999999999999999999999999999999998,"right":1,"base":9999999999999999999999999999999999,"rate":-1.0000,"divisor":-0.01,"pack":0.01,"price":-999.99,"wide_left":999999999999999999999999999999999999999999999999999999999999999999.9999999998,"wide_right":0.0000000001}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"ordinary" | "sum":17 | "difference":7 | "product":60 | "scaled_up":24.0000 | "quotient":0.333333 | "remainder":0.10 | "raised":1.00 | "wide_sum":-0.7500000000 | "wide_product":-3.37500000000000000000
      "input_id":"sum" | overflow: decimal addition overflowed
      "input_id":"difference" | overflow: decimal subtraction overflowed
      "input_id":"product" | overflow: decimal multiplication overflowed
      "input_id":"quotient" | overflow: decimal division overflowed
      "input_id":"zero-divisor" | division_by_zero: decimal division by zero
      "input_id":"zero-pack" | division_by_zero: decimal remainder by zero
      "input_id":"ceil" | overflow: decimal ceil overflowed
      "input_id":"wide-sum" | overflow: decimal addition overflowed
      "input_id":"wide-product" | overflow: decimal multiplication overflowed
      "id":"at-the-limit" | "sum":99999999999999999999999999999999999999 | "difference":99999999999999999999999999999999999997 | "product":99999999999999999999999999999999999998 | "scaled_up":-9999999999999999999999999999999999.0000 | "quotient":99999.000000 | "remainder":0.00 | "raised":-999.00 | "wide_sum":999999999999999999999999999999999999999999999999999999999999999999.9999999999 | "wide_product":99999999999999999999999999999999999999999999999999999999.99999999999999999998
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Every rounding function moves a decimal half of either sign by its own rule
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA half (
        id STRING,
        amount DECIMAL< 10, 3 >,
        wide DECIMAL< 40, 3 >,
        digits I16
      );
      CREATE SCHEMA rounded (
        id STRING,
        magnitude DECIMAL< 10, 3 >,
        direction DECIMAL< 10, 3 >,
        floored DECIMAL< 10, 3 >,
        raised DECIMAL< 10, 3 >,
        truncated DECIMAL< 10, 3 >,
        nearest DECIMAL< 10, 3 >,
        nearest_even DECIMAL< 10, 3 >,
        chosen DECIMAL< 10, 3 >,
        chosen_even DECIMAL< 10, 3 >,
        wide_chosen DECIMAL< 40, 3 >,
        wide_chosen_even DECIMAL< 40, 3 >
      );
      CREATE JAQ JSON CODEC half_batch TO SCHEMA half
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY halves SCHEMA half UNPARAMETRIZED;
      CREATE RELAY rounded_values SCHEMA rounded UNPARAMETRIZED;
      CREATE VHOST edge decimal-halves-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/halves';
      CREATE HTTP ENDPOINT INGESTOR read_halves
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING half_batch
        TO halves INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION round_halves FROM halves UNPARAMETRIZED
        TO rounded_values
          SET id = input.id,
              magnitude = abs(input.amount),
              direction = sign(input.amount),
              floored = floor(input.amount),
              raised = ceil(input.amount),
              truncated = trunc(input.amount),
              nearest = round(input.amount),
              nearest_even = round_half_even(input.amount),
              chosen = round(input.amount, input.digits),
              chosen_even = round_half_even(input.amount, input.digits),
              wide_chosen = round(input.wide, input.digits),
              wide_chosen_even = round_half_even(input.wide, input.digits)
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION rounded_values_subscription TO rounded_values;
      START;
      """
    When http payload is posted to node "node-1" with host "decimal-halves-{{test_id}}.example.com" path "/halves"
      """
      [{"id":"cents-down","amount":2.345,"wide":1234567890123456789012345678901.345,"digits":2},{"id":"cents-up","amount":2.335,"wide":1234567890123456789012345678901.335,"digits":2},{"id":"negative-cents","amount":-2.345,"wide":-1234567890123456789012345678901.345,"digits":2},{"id":"whole-half","amount":2.500,"wide":2.500,"digits":0},{"id":"negative-half","amount":-2.500,"wide":-2.500,"digits":0},{"id":"odd-half","amount":-3.500,"wide":-3.500,"digits":0},{"id":"hundreds","amount":1250.000,"wide":1250.000,"digits":-2},{"id":"finer","amount":0.001,"wide":0.001,"digits":9},{"id":"coarser","amount":-9999998.999,"wide":9999999999999999999999999999999999999.999,"digits":-300},{"id":"zero","amount":0.000,"wide":0.000,"digits":1}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"cents-down" | "magnitude":2.345 | "direction":1.000 | "floored":2.000 | "raised":3.000 | "truncated":2.000 | "nearest":2.000 | "nearest_even":2.000 | "chosen":2.350 | "chosen_even":2.340 | "wide_chosen":1234567890123456789012345678901.350 | "wide_chosen_even":1234567890123456789012345678901.340
      "id":"cents-up" | "magnitude":2.335 | "chosen":2.340 | "chosen_even":2.340 | "wide_chosen":1234567890123456789012345678901.340 | "wide_chosen_even":1234567890123456789012345678901.340
      "id":"negative-cents" | "magnitude":2.345 | "direction":-1.000 | "floored":-3.000 | "raised":-2.000 | "truncated":-2.000 | "nearest":-2.000 | "nearest_even":-2.000 | "chosen":-2.350 | "chosen_even":-2.340 | "wide_chosen":-1234567890123456789012345678901.350 | "wide_chosen_even":-1234567890123456789012345678901.340
      "id":"whole-half" | "floored":2.000 | "raised":3.000 | "truncated":2.000 | "nearest":3.000 | "nearest_even":2.000 | "chosen":3.000 | "chosen_even":2.000 | "wide_chosen":3.000 | "wide_chosen_even":2.000
      "id":"negative-half" | "floored":-3.000 | "raised":-2.000 | "truncated":-2.000 | "nearest":-3.000 | "nearest_even":-2.000 | "chosen":-3.000 | "chosen_even":-2.000 | "wide_chosen":-3.000 | "wide_chosen_even":-2.000
      "id":"odd-half" | "nearest":-4.000 | "nearest_even":-4.000 | "chosen":-4.000 | "chosen_even":-4.000 | "wide_chosen":-4.000 | "wide_chosen_even":-4.000
      "id":"hundreds" | "nearest":1250.000 | "nearest_even":1250.000 | "chosen":1300.000 | "chosen_even":1200.000 | "wide_chosen":1300.000 | "wide_chosen_even":1200.000
      "id":"finer" | "nearest":0.000 | "nearest_even":0.000 | "chosen":0.001 | "chosen_even":0.001 | "wide_chosen":0.001 | "wide_chosen_even":0.001
      "id":"coarser" | "floored":-9999999.000 | "raised":-9999998.000 | "truncated":-9999998.000 | "nearest":-9999999.000 | "nearest_even":-9999999.000 | "chosen":0.000 | "chosen_even":0.000 | "wide_chosen":0.000 | "wide_chosen_even":0.000
      "id":"zero" | "magnitude":0.000 | "direction":0.000 | "floored":0.000 | "raised":0.000 | "truncated":0.000 | "chosen":0.000 | "chosen_even":0.000
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: round_half_even rounds integers and floats to the neighbour whose last digit is even
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA sample (id STRING, whole I32, amount F64, digits I16, root DECIMAL< 10, 2 >);
      CREATE SCHEMA rounded (
        id STRING,
        unchanged I32,
        tens I32,
        nearest F64,
        places F64,
        narrow_hundreds F32,
        constant F64,
        square_root F64,
        squared F64,
        binary_log F64
      );
      CREATE SCHEMA rounding_error (input_id STRING, error_message STRING);
      CREATE JAQ JSON CODEC sample_batch TO SCHEMA sample
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY samples SCHEMA sample UNPARAMETRIZED;
      CREATE RELAY rounded_samples SCHEMA rounded UNPARAMETRIZED;
      CREATE RELAY rounding_errors SCHEMA rounding_error UNPARAMETRIZED;
      CREATE VHOST edge half-even-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/samples';
      CREATE HTTP ENDPOINT INGESTOR read_samples
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING sample_batch
        TO samples INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION round_samples FROM samples UNPARAMETRIZED
        TO rounded_samples
          SET id = input.id,
              unchanged = round_half_even(input.whole),
              tens = ROUND_HALF_EVEN(input.whole, -1),
              nearest = round_half_even(input.amount),
              places = round_half_even(input.amount, input.digits),
              narrow_hundreds = round_half_even(CAST::< F32 >(1250.0), -2),
              constant = round_half_even(2.5),
              square_root = sqrt(input.root),
              squared = pow(input.root, 2),
              binary_log = log2(abs(input.root))
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO rounding_errors
          SET input_id = input.id, error_message = error.message;
      CREATE SUBSCRIPTION rounded_samples_subscription TO rounded_samples;
      CREATE SUBSCRIPTION rounding_errors_subscription TO rounding_errors;
      START;
      """
    When http payload is posted to node "node-1" with host "half-even-{{test_id}}.example.com" path "/samples"
      """
      [{"id":"down","whole":25,"amount":2.5,"digits":0,"root":4.00},{"id":"up","whole":35,"amount":3.5,"digits":0,"root":0.25},{"id":"negative","whole":-25,"amount":-0.125,"digits":2,"root":1.00},{"id":"places","whole":-35,"amount":0.375,"digits":2,"root":16.00},{"id":"stored-above-half","whole":26,"amount":2.345,"digits":2,"root":2.25},{"id":"hundreds","whole":0,"amount":1250.0,"digits":-2,"root":64.00},{"id":"integer-overflow","whole":2147483647,"amount":0.0,"digits":0,"root":1.00},{"id":"float-overflow","whole":1,"amount":1.7976931348623157e308,"digits":-308,"root":1.00},{"id":"no-root","whole":1,"amount":1.0,"digits":0,"root":-1.00}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"down" | "unchanged":25 | "tens":20 | "nearest":2.0 | "places":2.0 | "narrow_hundreds":1200.0 | "constant":2.0 | "square_root":2.0 | "squared":16.0 | "binary_log":2.0
      "id":"up" | "unchanged":35 | "tens":40 | "nearest":4.0 | "places":4.0 | "square_root":0.5 | "squared":0.0625 | "binary_log":-2.0
      "id":"negative" | "unchanged":-25 | "tens":-20 | "nearest":-0.0 | "places":-0.12 | "square_root":1.0 | "squared":1.0 | "binary_log":0.0
      "id":"places" | "unchanged":-35 | "tens":-40 | "nearest":0.0 | "places":0.38 | "square_root":4.0 | "squared":256.0 | "binary_log":4.0
      "id":"stored-above-half" | "unchanged":26 | "tens":30 | "nearest":2.0 | "places":2.35 | "square_root":1.5 | "squared":5.0625
      "id":"hundreds" | "tens":0 | "nearest":1250.0 | "places":1200.0 | "square_root":8.0 | "squared":4096.0 | "binary_log":6.0
      "input_id":"integer-overflow" | overflow: integer rounding overflowed
      "input_id":"float-overflow" | invalid_argument: round_half_even produced a non-finite result
      "input_id":"no-root" | invalid_argument: sqrt produced a non-finite result
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A decimal expression without a result type of its own is refused when it is created
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA priced (
        id STRING, price DECIMAL< 10, 2 >, fine DECIMAL< 38, 20 >, wide DECIMAL< 40, 38 >, quantity I64, amount F64
      );
      CREATE SCHEMA totalled (
        id STRING, total DECIMAL< 10, 2 > OPTIONAL, product DECIMAL< 38, 38 > OPTIONAL, flag BOOL OPTIONAL, digits STRING OPTIONAL
      );
      CREATE RELAY priced_events SCHEMA priced UNPARAMETRIZED;
      CREATE RELAY totals SCHEMA totalled UNPARAMETRIZED;
      """
    When each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                                                                 | diagnostic                                                                                                                       |
      | CREATE JUNCTION scale FROM priced_events UNPARAMETRIZED TO totals SET id = input.id, total = input.price * input.quantity FLUSH IMMEDIATE;                | binary operator Mul requires matching operand types, found Decimal128(10, 2) and Int64: a DECIMAL combines only with a DECIMAL   |
      | CREATE JUNCTION add FROM priced_events UNPARAMETRIZED TO totals SET id = input.id, total = input.amount + input.price FLUSH IMMEDIATE;                    | binary operator Add requires matching operand types, found Float64 and Decimal128(10, 2): a DECIMAL combines only with a DECIMAL |
      | CREATE JUNCTION double FROM priced_events UNPARAMETRIZED TO totals SET id = input.id, total = input.price * 2 FLUSH IMMEDIATE;                            | <cast_hint>                                                                                                                      |
      | CREATE JUNCTION tax FROM priced_events UNPARAMETRIZED TO totals SET id = input.id, total = 0.0825 * input.price FLUSH IMMEDIATE;                          | <cast_hint>                                                                                                                      |
      | CREATE JUNCTION square FROM priced_events UNPARAMETRIZED TO totals SET id = input.id, product = input.fine * input.fine FLUSH IMMEDIATE;                  | operator Mul is not valid for Decimal128(38, 20) and Decimal128(38, 20): the product has 40 digits after the point               |
      | CREATE JUNCTION cube FROM priced_events UNPARAMETRIZED TO totals SET id = input.id, product = CAST(input.wide * input.wide * input.wide) FLUSH IMMEDIATE; | operator Mul is not valid for Decimal256(76, 76) and Decimal256(40, 38): the product has 114 digits after the point              |
      | CREATE JUNCTION sum FROM priced_events UNPARAMETRIZED TO totals SET id = input.id, total = input.price + input.price FLUSH IMMEDIATE;                     | Decimal128(11, 2)                                                                                                                |
      | CREATE JUNCTION mask FROM priced_events UNPARAMETRIZED TO totals SET id = input.id, total = bitwise_and(input.price, input.price) FLUSH IMMEDIATE;        | function 'bitwise_and' requires                                                                                                  |
      | CREATE JUNCTION hex FROM priced_events UNPARAMETRIZED TO totals SET id = input.id, digits = to_hex(input.price) FLUSH IMMEDIATE;                          | function 'to_hex' requires                                                                                                       |
      | CREATE JUNCTION test FROM priced_events UNPARAMETRIZED TO totals SET id = input.id, flag = is_nan(input.price) FLUSH IMMEDIATE;                           | function 'is_nan' requires floating-point input, found                                                                           |
      | CREATE JUNCTION places FROM priced_events UNPARAMETRIZED TO totals SET id = input.id, total = round_half_even(input.price, input.price) FLUSH IMMEDIATE;  | function 'round_half_even' requires                                                                                              |
      | CREATE JUNCTION text FROM priced_events UNPARAMETRIZED TO totals SET id = input.id, total = round_half_even(input.id) FLUSH IMMEDIATE;                    | function 'round_half_even' requires numeric input, found                                                                         |

    Examples:
      | cluster_size | cast_hint             |
      | 1            | CAST::<DECIMAL<p, s>> |
      | 3            | CAST::<DECIMAL<p, s>> |
