Feature: Equality of optional values
  Scenario Outline: Equality and inequality give required Boolean results and select the same rows in every filter
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA comparison_input (
        id STRING,
        first_value I64 OPTIONAL,
        second_value I64 OPTIONAL
      );
      CREATE SCHEMA comparison_result (id STRING, equal BOOL, different BOOL);
      CREATE SCHEMA comparison_observation (id STRING, observed STRING);
      CREATE SCHEMA comparison_candidate (
        id STRING,
        first_value I64 OPTIONAL,
        second_value I64 OPTIONAL,
        observed STRING
      );
      CREATE JAQ JSON CODEC comparison_codec
        TO SCHEMA comparison_input
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY comparison_inputs SCHEMA comparison_input UNPARAMETRIZED;
      CREATE RELAY comparison_results SCHEMA comparison_result UNPARAMETRIZED;
      CREATE RELAY equal_rows SCHEMA comparison_observation UNPARAMETRIZED;
      CREATE RELAY different_rows SCHEMA comparison_observation UNPARAMETRIZED;
      CREATE RELAY equality_candidates SCHEMA comparison_candidate UNPARAMETRIZED;
      CREATE RELAY inequality_candidates SCHEMA comparison_candidate UNPARAMETRIZED;
      CREATE VHOST edge null-equality-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/comparisons';
      CREATE HTTP ENDPOINT INGESTOR ingest_comparisons
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING comparison_codec
        TO comparison_inputs
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE JUNCTION compare_values
        FROM comparison_inputs
        UNPARAMETRIZED
        TO comparison_results
          SET id = input.id,
              equal = input.first_value = input.second_value,
              different = input.first_value != input.second_value
          FLUSH IMMEDIATE
        TO equal_rows
          SET id = input.id, observed = 'where_equal'
          WHERE input.first_value = input.second_value
          FLUSH IMMEDIATE
        TO different_rows
          SET id = input.id, observed = 'where_different'
          WHERE input.first_value != input.second_value
          FLUSH IMMEDIATE
        TO equality_candidates
          INHERIT ALL
          SET observed = 'subscription_equal'
          FLUSH IMMEDIATE
        TO inequality_candidates
          INHERIT ALL
          SET observed = 'subscription_different'
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION projected_comparisons TO comparison_results;
      CREATE SUBSCRIPTION equal_filter TO equal_rows;
      CREATE SUBSCRIPTION different_filter TO different_rows;
      CREATE SUBSCRIPTION equal_subscription TO equality_candidates
        WHERE input.first_value = input.second_value;
      CREATE SUBSCRIPTION different_subscription TO inequality_candidates
        WHERE input.first_value != input.second_value;
      START;
      """
    And http payload is posted to node "node-1" with host "null-equality-{{test_id}}.example.com" path "/comparisons"
      """
      [
        {"id":"both_null"},
        {"id":"first_null","second_value":42},
        {"id":"second_null","first_value":42},
        {"id":"both_equal","first_value":42,"second_value":42},
        {"id":"both_different","first_value":42,"second_value":7}
      ]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"both_null" | "equal":true | "different":false
      "id":"first_null" | "equal":false | "different":true
      "id":"second_null" | "equal":false | "different":true
      "id":"both_equal" | "equal":true | "different":false
      "id":"both_different" | "equal":false | "different":true
      "id":"both_null" | "observed":"where_equal"
      "id":"first_null" | "observed":"where_different"
      "id":"second_null" | "observed":"where_different"
      "id":"both_equal" | "observed":"where_equal"
      "id":"both_different" | "observed":"where_different"
      "id":"both_null" | "observed":"subscription_equal"
      "id":"first_null" | "observed":"subscription_different"
      "id":"second_null" | "observed":"subscription_different"
      "id":"both_equal" | "observed":"subscription_equal"
      "id":"both_different" | "observed":"subscription_different"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
