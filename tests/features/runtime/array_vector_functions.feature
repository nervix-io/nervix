Feature: Typed array and vector expressions
  Scenario Outline: An ordinary route constructs a typed array from input columns
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA numbers (id STRING, first I64, second I64);
      CREATE SCHEMA result (id STRING, items <items_type>, vec_items <vec_type>, empty_items <vec_type>, item_count I64);
      CREATE JAQ JSON CODEC numbers_codec TO SCHEMA numbers WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY numbers SCHEMA numbers UNPARAMETRIZED;
      CREATE RELAY results SCHEMA result UNPARAMETRIZED;
      CREATE VHOST edge arrays-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT numbers_ingress ON edge PATH '/numbers';
      CREATE HTTP ENDPOINT INGESTOR numbers_ingestor
        FROM numbers_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING numbers_codec
        TO numbers
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION make_arrays
        FROM numbers
        UNPARAMETRIZED
        TO results
          SET id = input.id,
              items = [input.first, input.second],
              vec_items = vec(input.first, input.second),
              empty_items = vec(),
              item_count = count([input.first, input.second])
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION results_subscription TO results;
      START;
      """
    And http payload is posted to node "node-1" with host "arrays-{{test_id}}.example.com" path "/numbers"
      """
      [{"id":"a","first":2,"second":3}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "id":"a" | "items":[2,3] | "vec_items":[2,3] | "empty_items":[] | "item_count":2
      """

    Examples:
      | cluster_size | replica_count | items_type    | vec_type |
      | 1            | 0             | ARRAY<I64, 2> | VEC<I64> |
      | 3            | 0             | ARRAY<I64, 2> | VEC<I64> |

  Scenario Outline: Vector kernels transform ragged and empty child columns
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA source (
        id STRING,
        items <items_type> OPTIONAL,
        other <items_type> OPTIONAL,
        needle I64,
        from_index I64 OPTIONAL,
        take_count I64 OPTIONAL
      );
      CREATE SCHEMA result (
        id STRING,
        has_needle BOOL OPTIONAL,
        overlaps BOOL OPTIONAL,
        sliced <items_type> OPTIONAL,
        third_only <items_type> OPTIONAL,
        head_item <items_type> OPTIONAL,
        whole <items_type> OPTIONAL,
        past_end <items_type> OPTIONAL,
        nothing <items_type> OPTIONAL,
        per_row <items_type> OPTIONAL,
        nested_items <nested_type> OPTIONAL,
        null_items BOOL,
        null_range BOOL,
        joined <items_type> OPTIONAL,
        smallest I64 OPTIONAL,
        largest I64 OPTIONAL,
        average F64 OPTIONAL,
        product I64 OPTIONAL,
        separation F64 OPTIONAL
      );
      CREATE SCHEMA vector_error (input_id STRING, error_message STRING);
      CREATE JAQ JSON CODEC source_codec TO SCHEMA source WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY sources SCHEMA source UNPARAMETRIZED;
      CREATE RELAY results SCHEMA result UNPARAMETRIZED;
      CREATE RELAY vector_errors SCHEMA vector_error UNPARAMETRIZED;
      CREATE VHOST edge vectors-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT source_ingress ON edge PATH '/vectors';
      CREATE HTTP ENDPOINT INGESTOR ingestor_node
        FROM source_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING source_codec
        TO sources
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION vector_functions
        FROM sources
        UNPARAMETRIZED
        TO results
          SET id = input.id,
              has_needle = contains(input.items, input.needle),
              overlaps = overlap(input.items, input.other),
              sliced = list_range(input.items, 1, 2),
              third_only = list_range(input.items, 2, 1),
              head_item = List_Range(input.items, 0, 1),
              whole = LIST_RANGE(input.items, -9223372036854775807, 9223372036854775807),
              past_end = list_range(input.items, 9223372036854775807, 1),
              nothing = list_range(input.items, 1, 0),
              per_row = list_range(input.items, input.from_index, input.take_count),
              nested_items = list_range([input.items, input.other], 1, 1),
              null_items = is_null(list_range(input.items, 1, 2)),
              null_range = is_null(list_range(input.items, input.from_index, input.take_count)),
              joined = concat(input.items, input.other),
              smallest = min(input.items),
              largest = max(input.items),
              average = mean(input.items),
              product = dot(input.items, input.other),
              separation = distance(input.items, input.other)
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO vector_errors
          SET input_id = input.id,
              error_message = error.message;
      CREATE SUBSCRIPTION results_subscription TO results;
      CREATE SUBSCRIPTION vector_errors_subscription TO vector_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "vectors-{{test_id}}.example.com" path "/vectors"
      """
      [{"id":"ragged","items":[2,3],"other":[3,4],"needle":3,"from_index":-3,"take_count":1},{"id":"empty","items":[],"other":[],"needle":3,"from_index":0,"take_count":5},{"id":"null","items":null,"other":[1],"needle":1},{"id":"mismatch","items":[1,2],"other":[3],"needle":1},{"id":"four","items":[10,20,30,40],"other":[1,2,3,4],"needle":30,"from_index":1,"take_count":-2},{"id":"null-bound","items":[5,6,7],"other":[7,6,5],"needle":6,"take_count":2}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"ragged" | "has_needle":true | "overlaps":true | "sliced":[3] | "third_only":[] | "head_item":[2] | "whole":[2,3] | "past_end":[] | "nothing":[] | "per_row":[2] | "nested_items":[[3,4]] | "null_items":false | "null_range":false | "joined":[2,3,3,4] | "smallest":2 | "largest":3 | "average":2.5 | "product":18 | "separation":1.414
      "id":"empty" | "has_needle":false | "overlaps":false | "sliced":[] | "third_only":[] | "head_item":[] | "whole":[] | "past_end":[] | "nothing":[] | "per_row":[] | "nested_items":[[]] | "null_items":false | "null_range":false | "joined":[] | "product":0 | "separation":0
      "id":"null" | "null_items":true | "null_range":true
      "id":"four" | "sliced":[20,30] | "third_only":[30] | "head_item":[10] | "whole":[10,20,30,40] | "past_end":[] | "nothing":[] | "per_row":[] | "nested_items":[[1,2,3,4]] | "null_items":false | "null_range":false
      "id":"null-bound" | "sliced":[6,7] | "third_only":[7] | "head_item":[5] | "whole":[5,6,7] | "past_end":[] | "nothing":[] | "nested_items":[[7,6,5]] | "null_items":false | "null_range":true
      "input_id":"mismatch" | invalid_argument: vector lengths differ: left has 2, right has 1
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE JUNCTION vector_functions;
      """
    Then the last command output contains
      """
      sliced = list_range(input.items, 1, 2),
      """
    And the last command output contains
      """
      head_item = list_range(input.items, 0, 1),
      """
    And the last command output contains
      """
      whole = list_range(input.items, -9223372036854775807, 9223372036854775807),
      """
    And the last command output contains
      """
      per_row = list_range(input.items, input.from_index, input.take_count),
      """
    And the current leader node is saved as placeholder "leader"
    And the CLI completion of the word ending each input on node "{{leader}}" offers exactly
      | input                                                                              | offers     |
      | CREATE JUNCTION ranges FROM sources UNPARAMETRIZED TO results SET sliced = list_ra | list_range |
      | CREATE JUNCTION ranges FROM sources UNPARAMETRIZED TO results SET sliced = LIST_RA | list_range |

    Examples:
      | cluster_size | replica_count | items_type | nested_type   |
      | 1            | 0             | VEC<I64>   | VEC<VEC<I64>> |
      | 3            | 0             | VEC<I64>   | VEC<VEC<I64>> |

  Scenario Outline: Fixed arrays retain their width through construction and concatenation
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA source (id STRING, first I64, second I64, secret I64 SENSITIVE);
      CREATE SCHEMA result (
        id STRING,
        pair <array_two>,
        doubled <array_four>,
        tail <vector_type> OPTIONAL,
        third <vector_type> OPTIONAL,
        inner <pair_vector> OPTIONAL,
        has_second BOOL OPTIONAL,
        least I64 OPTIONAL,
        greatest I64 OPTIONAL,
        average F64 OPTIONAL,
        product I64 OPTIONAL,
        distance_value F64 OPTIONAL,
        protected <array_two> SENSITIVE
      );
      CREATE SCHEMA unsafe_result (id STRING, exposed <array_two>);
      CREATE SCHEMA range_result (id STRING, items <vector_type>);
      CREATE JAQ JSON CODEC source_codec TO SCHEMA source WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY sources SCHEMA source UNPARAMETRIZED;
      CREATE RELAY results SCHEMA result UNPARAMETRIZED;
      CREATE RELAY unsafe_results SCHEMA unsafe_result UNPARAMETRIZED;
      CREATE RELAY range_results SCHEMA range_result UNPARAMETRIZED;
      CREATE VHOST edge fixed-arrays-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT source_ingress ON edge PATH '/fixed-arrays';
      CREATE HTTP ENDPOINT INGESTOR ingestor_node
        FROM source_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING source_codec
        TO sources
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    And these Plexus commands fail with "SET field 'exposed' would store sensitive data in a non-sensitive output field"
      """
      CREATE JUNCTION unsafe_arrays FROM sources UNPARAMETRIZED
        TO unsafe_results
          SET id = input.id, exposed = [input.secret, input.first]
          FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "requires exact matching element types"
      """
      CREATE JUNCTION mixed_arrays FROM sources UNPARAMETRIZED
        TO unsafe_results
          SET id = input.id, exposed = [input.first, CAST::< I32 >(input.second)]
          FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "SET field 'items' would store sensitive data in a non-sensitive output field"
      """
      CREATE JUNCTION exposed_range FROM sources UNPARAMETRIZED
        TO range_results
          SET id = input.id, items = list_range([input.secret, input.first], 0, 1)
          FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "function 'list_range' requires integer input"
      """
      CREATE JUNCTION fractional_range FROM sources UNPARAMETRIZED
        TO range_results
          SET id = input.id, items = list_range([input.first, input.second], 0.5, 1)
          FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "function 'list_range' requires ARRAY or VEC input"
      """
      CREATE JUNCTION scalar_range FROM sources UNPARAMETRIZED
        TO range_results
          SET id = input.id, items = list_range(input.first, 0, 1)
          FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "unknown function 'list_range' with arity 2"
      """
      CREATE JUNCTION short_range FROM sources UNPARAMETRIZED
        TO range_results
          SET id = input.id, items = list_range([input.first, input.second], 1)
          FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE JUNCTION fixed_arrays FROM sources UNPARAMETRIZED
        TO results
          SET id = input.id,
              pair = [input.first, input.second],
              doubled = concat([input.first, input.second], [input.second, input.first]),
              tail = list_range([input.first, input.second], 1, 2),
              third = list_range([input.first, input.second, input.first + input.second, input.second * 10], 2, 1),
              inner = list_range([[input.first, input.second], [input.second, input.first]], 1, 1),
              has_second = contains([input.first, input.second], input.second),
              least = min([input.first, input.second]),
              greatest = max([input.first, input.second]),
              average = mean([input.first, input.second]),
              product = dot([input.first, input.second], [input.second, input.first]),
              distance_value = distance([input.first, input.second], [input.second, input.first]),
              protected = [input.secret, input.first]
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION results_subscription TO results;
      START;
      """
    And http payload is posted to node "node-1" with host "fixed-arrays-{{test_id}}.example.com" path "/fixed-arrays"
      """
      [{"id":"fixed","first":2,"second":3,"secret":11}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "id":"fixed" | "pair":[2,3] | "doubled":[2,3,3,2] | "tail":[3] | "third":[5] | "inner":[[3,2]] | "has_second":true | "least":2 | "greatest":3 | "average":2.5 | "product":12 | "distance_value":1.414
      """

    Examples:
      | cluster_size | replica_count | array_two     | array_four    | vector_type | pair_vector        |
      | 1            | 0             | ARRAY<I64, 2> | ARRAY<I64, 4> | VEC<I64>    | VEC<ARRAY<I64, 2>> |
      | 3            | 0             | ARRAY<I64, 2> | ARRAY<I64, 4> | VEC<I64>    | VEC<ARRAY<I64, 2>> |
