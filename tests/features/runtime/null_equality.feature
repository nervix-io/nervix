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

  Scenario Outline: Bare field names and missing delivery codes round-trip through Plexus equality
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA delivery_input (
        id STRING,
        code STRING OPTIONAL,
        expected STRING OPTIONAL
      );
      CREATE SCHEMA delivery_result (
        id STRING,
        is BOOL,
        distinct BOOL,
        from STRING OPTIONAL
      );
      CREATE SCHEMA delivery_observation (id STRING, observed STRING);
      CREATE SCHEMA delivery_candidate (
        id STRING,
        code STRING OPTIONAL,
        expected STRING OPTIONAL,
        observed STRING
      );
      CREATE JAQ JSON CODEC delivery_codec
        TO SCHEMA delivery_input
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY delivery_inputs SCHEMA delivery_input UNPARAMETRIZED;
      CREATE RELAY delivery_results SCHEMA delivery_result UNPARAMETRIZED;
      CREATE RELAY missing_code_rows SCHEMA delivery_observation UNPARAMETRIZED;
      CREATE RELAY matching_code_rows SCHEMA delivery_observation UNPARAMETRIZED;
      CREATE RELAY differing_code_rows SCHEMA delivery_observation UNPARAMETRIZED;
      CREATE RELAY missing_code_candidates SCHEMA delivery_candidate UNPARAMETRIZED;
      CREATE RELAY matching_code_candidates SCHEMA delivery_candidate UNPARAMETRIZED;
      CREATE RELAY differing_code_candidates SCHEMA delivery_candidate UNPARAMETRIZED;
      CREATE VHOST edge delivery-equality-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT delivery_ingress ON edge PATH '/deliveries';
      CREATE HTTP ENDPOINT INGESTOR ingest_deliveries
        FROM delivery_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING delivery_codec
        TO delivery_inputs
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE JUNCTION check_delivery_codes
        FROM delivery_inputs
        UNPARAMETRIZED
        TO delivery_results
          SET id = input.id,
              is = input.code = NULL,
              distinct = input.code != input.expected,
              from = input.code
          FLUSH IMMEDIATE
        TO missing_code_rows
          SET id = input.id, observed = 'where_missing'
          WHERE input.code = NULL
          FLUSH IMMEDIATE
        TO matching_code_rows
          SET id = input.id, observed = 'where_equal'
          WHERE input.code = input.expected
          FLUSH IMMEDIATE
        TO differing_code_rows
          SET id = input.id, observed = 'where_different'
          WHERE input.code != input.expected
          FLUSH IMMEDIATE
        TO missing_code_candidates
          INHERIT ALL
          SET observed = 'subscription_missing'
          FLUSH IMMEDIATE
        TO matching_code_candidates
          INHERIT ALL
          SET observed = 'subscription_equal'
          FLUSH IMMEDIATE
        TO differing_code_candidates
          INHERIT ALL
          SET observed = 'subscription_different'
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION projected_deliveries TO delivery_results;
      CREATE SUBSCRIPTION where_missing TO missing_code_rows;
      CREATE SUBSCRIPTION where_equal TO matching_code_rows;
      CREATE SUBSCRIPTION where_different TO differing_code_rows;
      CREATE SUBSCRIPTION sub_missing TO missing_code_candidates
        WHERE input.code = NULL;
      CREATE SUBSCRIPTION sub_equal TO matching_code_candidates
        WHERE input.code = input.expected;
      CREATE SUBSCRIPTION sub_different TO differing_code_candidates
        WHERE input.code != input.expected;
      START;
      """
    And http payload is posted to node "node-1" with host "delivery-equality-{{test_id}}.example.com" path "/deliveries"
      """
      [
        {"id":"both_missing"},
        {"id":"code_missing","expected":"A1"},
        {"id":"expected_missing","code":"A1"},
        {"id":"empty_vs_missing","code":""},
        {"id":"both_empty","code":"","expected":""},
        {"id":"both_equal","code":"A1","expected":"A1"},
        {"id":"both_different","code":"A1","expected":"B2"}
      ]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"both_missing" | "is":true | "distinct":false
      "id":"code_missing" | "is":true | "distinct":true
      "id":"expected_missing" | "is":false | "distinct":true | "from":"A1"
      "id":"empty_vs_missing" | "is":false | "distinct":true | "from":""
      "id":"both_empty" | "is":false | "distinct":false | "from":""
      "id":"both_equal" | "is":false | "distinct":false | "from":"A1"
      "id":"both_different" | "is":false | "distinct":true | "from":"A1"
      "id":"both_missing" | "observed":"where_missing"
      "id":"code_missing" | "observed":"where_missing"
      "id":"both_missing" | "observed":"where_equal"
      "id":"both_empty" | "observed":"where_equal"
      "id":"both_equal" | "observed":"where_equal"
      "id":"code_missing" | "observed":"where_different"
      "id":"expected_missing" | "observed":"where_different"
      "id":"empty_vs_missing" | "observed":"where_different"
      "id":"both_different" | "observed":"where_different"
      "id":"both_missing" | "observed":"subscription_missing"
      "id":"code_missing" | "observed":"subscription_missing"
      "id":"both_missing" | "observed":"subscription_equal"
      "id":"both_empty" | "observed":"subscription_equal"
      "id":"both_equal" | "observed":"subscription_equal"
      "id":"code_missing" | "observed":"subscription_different"
      "id":"expected_missing" | "observed":"subscription_different"
      "id":"empty_vs_missing" | "observed":"subscription_different"
      "id":"both_different" | "observed":"subscription_different"
      """
    And the relay subscription does not receive a payload containing fragments within "1s"
      """
      "id":"both_missing" | "from"
      "id":"code_missing" | "from"
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE JUNCTION check_delivery_codes;
      """
    Then the last command output contains
      """
      is = input.code = NULL
      """
    And the last command output contains
      """
      distinct = input.code != input.expected
      """
    And the last command output contains
      """
      from = input.code
      """
    And the last command output contains
      """
      WHERE input.code = NULL
      """
    And the last command output contains
      """
      WHERE input.code = input.expected
      """
    And the last command output contains
      """
      WHERE input.code != input.expected
      """
    And the last command output does not contain
      """
      `is`
      """
    And the last command output does not contain
      """
      `distinct`
      """
    And the last command output does not contain
      """
      `from`
      """
    When these Plexus commands are executed on the leader node
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
    And the cluster is restarted
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION after_restart_projected TO delivery_results;
      CREATE SUBSCRIPTION after_restart_sub_missing TO missing_code_candidates
        WHERE input.code = NULL;
      CREATE SUBSCRIPTION after_restart_sub_equal TO matching_code_candidates
        WHERE input.code = input.expected;
      CREATE SUBSCRIPTION after_restart_sub_different TO differing_code_candidates
        WHERE input.code != input.expected;
      """
    And http payload is posted to node "node-1" with host "delivery-equality-{{test_id}}.example.com" path "/deliveries"
      """
      [
        {"id":"restart_both_missing"},
        {"id":"restart_empty_vs_missing","code":""},
        {"id":"restart_both_equal","code":"Z9","expected":"Z9"}
      ]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"restart_both_missing" | "is":true | "distinct":false
      "id":"restart_empty_vs_missing" | "is":false | "distinct":true | "from":""
      "id":"restart_both_equal" | "is":false | "distinct":false | "from":"Z9"
      "id":"restart_both_missing" | "observed":"subscription_missing"
      "id":"restart_both_missing" | "observed":"subscription_equal"
      "id":"restart_empty_vs_missing" | "observed":"subscription_different"
      "id":"restart_both_equal" | "observed":"subscription_equal"
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "delivery-equality.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    When the CLI restores "domain {{domain}} --resume" from "delivery-equality.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}" with 0 resource versions and 17 models
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE JUNCTION check_delivery_codes;
      """
    Then the last command output contains
      """
      is = input.code = NULL
      """
    And the last command output contains
      """
      distinct = input.code != input.expected
      """
    And the last command output contains
      """
      from = input.code
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION after_restore_projected TO delivery_results;
      CREATE SUBSCRIPTION after_restore_sub_missing TO missing_code_candidates
        WHERE input.code = NULL;
      CREATE SUBSCRIPTION after_restore_sub_equal TO matching_code_candidates
        WHERE input.code = input.expected;
      CREATE SUBSCRIPTION after_restore_sub_different TO differing_code_candidates
        WHERE input.code != input.expected;
      """
    And http payload is posted to node "restored-1" with host "delivery-equality-{{test_id}}.example.com" path "/deliveries"
      """
      [
        {"id":"restore_code_missing","expected":"K7"},
        {"id":"restore_both_empty","code":"","expected":""}
      ]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"restore_code_missing" | "is":true | "distinct":true
      "id":"restore_both_empty" | "is":false | "distinct":false | "from":""
      "id":"restore_code_missing" | "observed":"subscription_missing"
      "id":"restore_code_missing" | "observed":"subscription_different"
      "id":"restore_both_empty" | "observed":"subscription_equal"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
