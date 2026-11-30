Feature: Window statistics
  Scenario Outline: Constant finite readings keep zero variance when their run sum overflows
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA overflow_reading (tenant STRING, value F64 OPTIONAL, companion F64 OPTIONAL);
      CREATE SCHEMA overflow_summary (tenant STRING, mean F64 OPTIONAL, variance F64 OPTIONAL, covariance F64 OPTIONAL, companion_mean F64 OPTIONAL);
      CREATE JAQ JSON CODEC overflow_codec TO SCHEMA overflow_reading WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA overflow_branch_schema (tenant STRING);
      CREATE PARAMETRIZER overflow_branch SCHEMA overflow_branch_schema TTL 5m;
      CREATE RELAY overflow_readings SCHEMA overflow_reading PARAMETRIZED BY overflow_branch;
      CREATE RELAY overflow_summaries SCHEMA overflow_summary PARAMETRIZED BY overflow_branch;
      CREATE VHOST edge overflow-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR overflow_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING overflow_codec
        TO overflow_readings INHERIT ALL PARAMETRIZED BY overflow_branch SET tenant = message.tenant
        FLUSH EACH 1s MAX BATCH SIZE 1MiB ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR overflow_window FROM overflow_readings WIDTH 17 MESSAGES STEP 17 MESSAGES
        PARAMETRIZED BY overflow_branch TO overflow_summaries
        SET tenant = FIRST(input.tenant), mean = AVG(input.value), variance = VAR_POP(input.value),
            covariance = COVAR_POP(input.value, input.companion), companion_mean = AVG(input.companion)
        ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION overflow_subscription TO overflow_summaries;
      START;
      """
    When http payload is posted to node "node-1" with host "overflow-{{test_id}}.example.com" path "/readings"
      """
      [{"tenant":"acme","value":1e308,"companion":0},
       {"tenant":"beta","value":2,"companion":15},
       {"tenant":"acme","value":1e308,"companion":1},
       {"tenant":"beta","value":2,"companion":14},
       {"tenant":"acme","value":1e308,"companion":2},
       {"tenant":"beta","value":2,"companion":13},
       {"tenant":"acme","value":1e308,"companion":3},
       {"tenant":"beta","value":2,"companion":12},
       {"tenant":"acme","value":1e308,"companion":4},
       {"tenant":"beta","value":2,"companion":11},
       {"tenant":"acme","value":1e308,"companion":5},
       {"tenant":"beta","value":2,"companion":10},
       {"tenant":"acme","value":1e308,"companion":6},
       {"tenant":"beta","value":2,"companion":9},
       {"tenant":"acme","value":1e308,"companion":7},
       {"tenant":"beta","value":2,"companion":8},
       {"tenant":"acme","value":1e308,"companion":8},
       {"tenant":"beta","value":2,"companion":7},
       {"tenant":"acme","value":1e308,"companion":9},
       {"tenant":"beta","value":2,"companion":6},
       {"tenant":"acme","value":1e308,"companion":10},
       {"tenant":"beta","value":2,"companion":5},
       {"tenant":"acme","value":1e308,"companion":11},
       {"tenant":"beta","value":2,"companion":4},
       {"tenant":"acme","value":1e308,"companion":12},
       {"tenant":"beta","value":2,"companion":3},
       {"tenant":"acme","value":1e308,"companion":13},
       {"tenant":"beta","value":2,"companion":2},
       {"tenant":"acme","value":1e308,"companion":14},
       {"tenant":"beta","value":2,"companion":1},
       {"tenant":"acme","value":1e308,"companion":15},
       {"tenant":"beta","value":2,"companion":0},
       {"tenant":"acme"},
       {"tenant":"beta"}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "mean":1e+308 | "variance":0.0 | "covariance":0.0 | "companion_mean":7.5
      key={"tenant":"beta"} | "mean":2.0 | "variance":0.0 | "covariance":0.0 | "companion_mean":7.5
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Typed run admission preserves exact aggregates and centered variance across branches
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA run_reading (tenant STRING, amount I64 OPTIONAL, reading F64 OPTIONAL, healthy BOOL OPTIONAL, unsafe_text STRING OPTIONAL);
      CREATE SCHEMA run_summary (tenant STRING, total I64 OPTIONAL, samples I64, healthy_samples I64, lowest I64 OPTIONAL, highest I64 OPTIONAL, mean_reading F64 OPTIONAL, variance F64 OPTIONAL, median_bucket F64 OPTIONAL, nan_probe F64 OPTIONAL);
      CREATE JAQ JSON CODEC run_codec TO SCHEMA run_reading WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA run_branch_schema (tenant STRING);
      CREATE PARAMETRIZER run_branch SCHEMA run_branch_schema TTL 5m;
      CREATE RELAY run_readings SCHEMA run_reading PARAMETRIZED BY run_branch;
      CREATE RELAY run_summaries SCHEMA run_summary PARAMETRIZED BY run_branch;
      CREATE VHOST edge run-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/runs';
      CREATE HTTP ENDPOINT INGESTOR run_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING run_codec
        TO run_readings INHERIT ALL PARAMETRIZED BY run_branch
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR run_window FROM run_readings WIDTH 4 MESSAGES STEP 4 MESSAGES
        PARAMETRIZED BY run_branch TO run_summaries
        SET tenant = FIRST(input.tenant), total = SUM(input.amount),
            samples = COUNT(input.amount), healthy_samples = COUNT_IF(input.healthy),
            lowest = MIN(input.amount), highest = MAX(input.amount),
            mean_reading = AVG(input.reading), variance = VAR_POP(input.reading),
            median_bucket = PERCENTILE_LINEAR_HISTOGRAM(input.amount, 50, 4, 0, 4, '2s'),
            nan_probe = SUM(input.unsafe_text AS F64)
        ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION run_subscription TO run_summaries;
      START;
      """
    When http payload is posted to node "node-1" with host "run-{{test_id}}.example.com" path "/runs"
      """
      [{"tenant":"acme","amount":1,"reading":10000000000000000,"healthy":true},
       {"tenant":"beta","amount":10,"reading":2,"healthy":true},
       {"tenant":"acme","amount":2,"reading":10000000000000002,"healthy":false},
       {"tenant":"beta"},
       {"tenant":"acme","amount":3,"reading":10000000000000004},
       {"tenant":"beta","amount":20,"reading":4,"healthy":false},
       {"tenant":"acme","unsafe_text":"nan"},
       {"tenant":"acme"},
       {"tenant":"beta","amount":30,"reading":6,"healthy":true}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "total":6 | "samples":4 | "healthy_samples":1 | "lowest":1 | "highest":3 | "mean_reading":1.0000000000000002e+16 | "variance":2.6666666666666665 | "median_bucket":2.5
      key={"tenant":"beta"} | "total":60 | "samples":4 | "healthy_samples":2 | "lowest":10 | "highest":30 | "mean_reading":4.0 | "variance":2.6666666666666665 | "median_bucket":3.5
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @slots_2
  Scenario Outline: Sliding windows compute exact statistics per branch and retract stepped rows
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (
        tenant STRING,
        sensor STRING,
        value I64,
        load F64,
        healthy BOOL
      );
      CREATE SCHEMA reading_statistics (
        tenant STRING,
        healthy_samples I64,
        all_healthy BOOL,
        any_healthy BOOL,
        mean_value F64,
        value_var_samp F64 OPTIONAL,
        value_var_pop F64,
        value_stddev_samp F64 OPTIONAL,
        value_stddev_pop F64,
        load_covar_samp F64 OPTIONAL,
        load_covar_pop F64,
        load_corr F64 OPTIONAL,
        defined_corr F64,
        lowest_sensor STRING,
        highest_sensor STRING
      );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        tenant string,
        sensor string,
        value integer,
        load number,
        healthy boolean
      );
      CREATE WIRE JSON CODEC reading_codec
        FROM WIRE SCHEMA reading_wire
        TO SCHEMA reading;
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_reading_tenant SCHEMA tenant_branch TTL 5m;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_reading_tenant;
      CREATE RELAY reading_statistics SCHEMA reading_statistics PARAMETRIZED BY by_reading_tenant;
      CREATE VHOST edge statistics-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings
        INHERIT ALL
        PARAMETRIZED BY by_reading_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR sliding_statistics FROM readings
        WIDTH 3 MESSAGES
        STEP 1 MESSAGES
        PARAMETRIZED BY by_reading_tenant
        TO reading_statistics
          SET tenant = FIRST(input.tenant),
              healthy_samples = COUNT_IF(input.healthy),
              all_healthy = BOOL_AND(input.healthy),
              any_healthy = BOOL_OR(input.healthy),
              mean_value = AVG(input.value),
              value_var_samp = VAR_SAMP(input.value),
              value_var_pop = VAR_POP(input.value),
              value_stddev_samp = STDDEV_SAMP(input.value),
              value_stddev_pop = STDDEV_POP(input.value),
              load_covar_samp = COVAR_SAMP(input.value, input.load),
              load_covar_pop = COVAR_POP(input.value, input.load),
              load_corr = CORR(input.value, input.load),
              defined_corr = COALESCE(CORR(input.value, input.load), -2.0),
              lowest_sensor = ARG_MIN(input.sensor, input.value),
              highest_sensor = ARG_MAX(input.sensor, input.value)
          ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION reading_statistics_subscription TO reading_statistics;
      START;
      """
    When http payload is posted to node "node-1" with host "statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","sensor":"north","value":2,"load":10.0,"healthy":true}
      """
    And http payload is posted to node "node-1" with host "statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","sensor":"solo","value":100,"load":1.0,"healthy":false}
      """
    And http payload is posted to node "node-1" with host "statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","sensor":"south","value":8,"load":40.0,"healthy":true}
      """
    And http payload is posted to node "node-1" with host "statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","sensor":"pair","value":100,"load":2.0,"healthy":false}
      """
    And http payload is posted to node "node-1" with host "statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","sensor":"east","value":5,"load":25.0,"healthy":false}
      """
    And http payload is posted to node "node-1" with host "statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","sensor":"trio","value":100,"load":3.0,"healthy":false}
      """
    And http payload is posted to node "node-1" with host "statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","sensor":"west","value":8,"load":40.0,"healthy":true}
      """
    And http payload is posted to node "node-1" with host "statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","sensor":"center","value":5,"load":25.0,"healthy":true}
      """
    And http payload is posted to node "node-1" with host "statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","sensor":"top","value":2,"load":10.0,"healthy":true}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "healthy_samples":2 | "all_healthy":false | "any_healthy":true | "mean_value":5.0 | "value_var_samp":9.0 | "value_var_pop":6.0 | "value_stddev_samp":3.0 | "value_stddev_pop":2.449489742783178 | "load_covar_samp":45.0 | "load_covar_pop":30.0 | "load_corr":1.0 | "defined_corr":1.0 | "lowest_sensor":"north" | "highest_sensor":"south"
      key={"tenant":"acme"} | "healthy_samples":2 | "all_healthy":false | "mean_value":7.0 | "value_var_samp":3.0 | "value_var_pop":2.0 | "value_stddev_samp":1.7320508075688772 | "value_stddev_pop":1.4142135623730951 | "load_covar_samp":15.0 | "load_covar_pop":10.0 | "load_corr":1.0 | "lowest_sensor":"east" | "highest_sensor":"south"
      key={"tenant":"acme"} | "healthy_samples":2 | "all_healthy":false | "mean_value":6.0 | "value_var_samp":3.0 | "value_var_pop":2.0 | "load_covar_pop":10.0 | "lowest_sensor":"east" | "highest_sensor":"west"
      key={"tenant":"acme"} | "healthy_samples":3 | "all_healthy":true | "any_healthy":true | "mean_value":5.0 | "value_var_samp":9.0 | "value_var_pop":6.0 | "load_covar_pop":30.0 | "lowest_sensor":"top" | "highest_sensor":"west"
      key={"tenant":"beta"} | "healthy_samples":0 | "all_healthy":false | "any_healthy":false | "mean_value":100.0 | "value_var_samp":0.0 | "value_var_pop":0.0 | "value_stddev_samp":0.0 | "value_stddev_pop":0.0 | "load_covar_samp":0.0 | "load_covar_pop":0.0 | "defined_corr":-2.0 | "lowest_sensor":"solo" | "highest_sensor":"solo"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Tumbling windows skip null arguments and emit typed nulls
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA sparse_reading (
        tenant STRING,
        value I64 OPTIONAL,
        healthy BOOL OPTIONAL,
        label STRING OPTIONAL
      );
      CREATE SCHEMA sparse_summary (
        tenant STRING,
        samples I64,
        total I64 OPTIONAL,
        mean_value F64 OPTIONAL,
        lowest I64 OPTIONAL,
        first_value I64 OPTIONAL,
        value_var_samp F64 OPTIONAL,
        healthy_samples I64,
        all_healthy BOOL OPTIONAL,
        lowest_label STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA sparse_reading_wire MODE STRICT (
        tenant string,
        value integer OPTIONAL,
        healthy boolean OPTIONAL,
        label string OPTIONAL
      );
      CREATE WIRE JSON CODEC sparse_reading_codec
        FROM WIRE SCHEMA sparse_reading_wire
        TO SCHEMA sparse_reading;
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_sparse_tenant SCHEMA tenant_branch TTL 5m;
      CREATE RELAY sparse_readings SCHEMA sparse_reading PARAMETRIZED BY by_sparse_tenant;
      CREATE RELAY sparse_summaries SCHEMA sparse_summary PARAMETRIZED BY by_sparse_tenant;
      CREATE VHOST edge sparse-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/sparse';
      CREATE HTTP ENDPOINT INGESTOR sparse_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING sparse_reading_codec
        TO sparse_readings
        INHERIT ALL
        PARAMETRIZED BY by_sparse_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR sparse_window FROM sparse_readings
        WIDTH 3 MESSAGES
        STEP 3 MESSAGES
        PARAMETRIZED BY by_sparse_tenant
        TO sparse_summaries
          SET tenant = FIRST(input.tenant),
              samples = COUNT(input.value),
              total = SUM(input.value),
              mean_value = AVG(input.value),
              lowest = MIN(input.value),
              first_value = FIRST(input.value),
              value_var_samp = VAR_SAMP(input.value),
              healthy_samples = COUNT_IF(input.healthy),
              all_healthy = BOOL_AND(input.healthy),
              lowest_label = ARG_MIN(input.label, input.value)
          ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION sparse_summaries_subscription TO sparse_summaries;
      START;
      """
    When http payload is posted to node "node-1" with host "sparse-{{test_id}}.example.com" path "/sparse"
      """
      {"tenant":"acme","label":"missing"}
      """
    And http payload is posted to node "node-1" with host "sparse-{{test_id}}.example.com" path "/sparse"
      """
      {"tenant":"beta"}
      """
    And http payload is posted to node "node-1" with host "sparse-{{test_id}}.example.com" path "/sparse"
      """
      {"tenant":"acme","value":4,"healthy":true}
      """
    And http payload is posted to node "node-1" with host "sparse-{{test_id}}.example.com" path "/sparse"
      """
      {"tenant":"beta","healthy":null}
      """
    And http payload is posted to node "node-1" with host "sparse-{{test_id}}.example.com" path "/sparse"
      """
      {"tenant":"beta","value":null,"label":"orphan"}
      """
    Then within "15s" the relay subscription receives a payload
      """
      "samples":3
      """
    And the last relay subscription payload contains key fragment '{"tenant":"beta"}'
    And the last relay subscription payload contains
      """
      "healthy_samples":0
      """
    And the last relay subscription payload does not contain "total\""
    And the last relay subscription payload does not contain "mean_value\""
    And the last relay subscription payload does not contain "lowest\""
    And the last relay subscription payload does not contain "first_value\""
    And the last relay subscription payload does not contain "value_var_samp\""
    And the last relay subscription payload does not contain "all_healthy\""
    And the last relay subscription payload does not contain "lowest_label\""
    When http payload is posted to node "node-1" with host "sparse-{{test_id}}.example.com" path "/sparse"
      """
      {"tenant":"acme","value":10,"healthy":false,"label":"ten"}
      """
    Then within "15s" the relay subscription receives a payload
      """
      "total":14
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'
    And the last relay subscription payload contains
      """
      "samples":3
      "mean_value":7.0
      "lowest":4
      "first_value":4
      "value_var_samp":18.0
      "healthy_samples":1
      "all_healthy":false
      "lowest_label":"ten"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: An outlier that leaves a sliding window leaves no residue in later statistics
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA measurement (
        tenant STRING,
        reading F64
      );
      CREATE SCHEMA measurement_summary (
        tenant STRING,
        total F64,
        mean_reading F64,
        reading_var_pop F64,
        highest F64
      );
      CREATE WIRE JSON SCHEMA measurement_wire MODE STRICT (
        tenant string,
        reading number
      );
      CREATE WIRE JSON CODEC measurement_codec
        FROM WIRE SCHEMA measurement_wire
        TO SCHEMA measurement;
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_measurement_tenant SCHEMA tenant_branch TTL 5m;
      CREATE RELAY measurements SCHEMA measurement PARAMETRIZED BY by_measurement_tenant;
      CREATE RELAY measurement_summaries SCHEMA measurement_summary PARAMETRIZED BY by_measurement_tenant;
      CREATE VHOST edge outlier-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/measurements';
      CREATE HTTP ENDPOINT INGESTOR measurement_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING measurement_codec
        TO measurements
        INHERIT ALL
        PARAMETRIZED BY by_measurement_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR outlier_window FROM measurements
        WIDTH 2 MESSAGES
        STEP 1 MESSAGES
        PARAMETRIZED BY by_measurement_tenant
        TO measurement_summaries
          SET tenant = FIRST(input.tenant),
              total = SUM(input.reading),
              mean_reading = AVG(input.reading),
              reading_var_pop = VAR_POP(input.reading),
              highest = MAX(input.reading)
          ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION measurement_summaries_subscription TO measurement_summaries;
      START;
      """
    When http payload is posted to node "node-1" with host "outlier-{{test_id}}.example.com" path "/measurements"
      """
      {"tenant":"acme","reading":1e16}
      """
    And http payload is posted to node "node-1" with host "outlier-{{test_id}}.example.com" path "/measurements"
      """
      {"tenant":"beta","reading":5.0}
      """
    And http payload is posted to node "node-1" with host "outlier-{{test_id}}.example.com" path "/measurements"
      """
      {"tenant":"acme","reading":1.0}
      """
    And http payload is posted to node "node-1" with host "outlier-{{test_id}}.example.com" path "/measurements"
      """
      {"tenant":"beta","reading":7.0}
      """
    And http payload is posted to node "node-1" with host "outlier-{{test_id}}.example.com" path "/measurements"
      """
      {"tenant":"acme","reading":3.0}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "total":4.0 | "mean_reading":2.0 | "reading_var_pop":1.0 | "highest":3.0
      key={"tenant":"beta"} | "total":12.0 | "mean_reading":6.0 | "reading_var_pop":1.0 | "highest":7.0
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Window statistic contracts are enforced when the processor is applied
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA tagged_reading (
        tenant STRING,
        value I64,
        load F64,
        healthy BOOL,
        tags <tags_type>
      );
      CREATE SCHEMA contract_summary (
        spread F64,
        mean_value F64 OPTIONAL,
        healthy_samples I64 OPTIONAL,
        lowest_tenant STRING OPTIONAL,
        correlation F64 OPTIONAL
      );
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_contract_tenant SCHEMA tenant_branch TTL 5m;
      CREATE RELAY tagged_readings SCHEMA tagged_reading PARAMETRIZED BY by_contract_tenant;
      CREATE RELAY contract_summaries SCHEMA contract_summary PARAMETRIZED BY by_contract_tenant;
      """
    When these Plexus commands fail with "<error>"
      """
      CREATE WINDOW PROCESSOR invalid_statistics FROM tagged_readings
        WIDTH 3 MESSAGES
        STEP 3 MESSAGES
        PARAMETRIZED BY by_contract_tenant
        TO contract_summaries
          SET <assignment>
          ON MESSAGE ERROR LOG;
      """

    Examples:
      | cluster_size | tags_type   | assignment                                                                       | error                                                           |
      | 1            | VEC<STRING> | spread = VAR_SAMP(input.value)                                                   | SET field 'spread' may be null but the output field is required |
      | 3            | VEC<STRING> | spread = VAR_SAMP(input.value)                                                   | SET field 'spread' may be null but the output field is required |
      | 1            | VEC<STRING> | spread = VAR_POP(input.value), mean_value = AVG(input.tenant)                    | function 'AVG' requires a numeric argument                      |
      | 3            | VEC<STRING> | spread = VAR_POP(input.value), mean_value = AVG(input.tenant)                    | function 'AVG' requires a numeric argument                      |
      | 1            | VEC<STRING> | spread = VAR_POP(input.value), healthy_samples = COUNT_IF(input.value)           | function 'COUNT_IF' requires a BOOL argument                    |
      | 3            | VEC<STRING> | spread = VAR_POP(input.value), healthy_samples = COUNT_IF(input.value)           | function 'COUNT_IF' requires a BOOL argument                    |
      | 1            | VEC<STRING> | spread = VAR_POP(input.value), lowest_tenant = ARG_MIN(input.tenant, input.tags) | function 'ARG_MIN' requires an orderable key                    |
      | 3            | VEC<STRING> | spread = VAR_POP(input.value), lowest_tenant = ARG_MIN(input.tenant, input.tags) | function 'ARG_MIN' requires an orderable key                    |
      | 1            | VEC<STRING> | spread = VAR_POP(input.value), correlation = CORR(input.value)                   | CORR expects 2 argument(s), found 1                             |
      | 3            | VEC<STRING> | spread = VAR_POP(input.value), correlation = CORR(input.value)                   | CORR expects 2 argument(s), found 1                             |

  Scenario Outline: Window statistics resume from retained rows after cluster restart
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (
        tenant STRING,
        value I64,
        healthy BOOL
      );
      CREATE SCHEMA reading_summary (
        tenant STRING,
        samples I64,
        mean_value F64,
        value_stddev_samp F64 OPTIONAL,
        highest_value I64,
        all_healthy BOOL
      );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        tenant string,
        value integer,
        healthy boolean
      );
      CREATE WIRE JSON CODEC reading_codec
        FROM WIRE SCHEMA reading_wire
        TO SCHEMA reading;
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_restart_tenant SCHEMA tenant_branch TTL 5m;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_restart_tenant;
      CREATE RELAY reading_summaries SCHEMA reading_summary PARAMETRIZED BY by_restart_tenant;
      CREATE VHOST edge restart-statistics-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings
        INHERIT ALL
        PARAMETRIZED BY by_restart_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR restart_statistics FROM readings
        WIDTH 3 MESSAGES
        STEP 3 MESSAGES
        PARAMETRIZED BY by_restart_tenant
        TO reading_summaries
          SET tenant = FIRST(input.tenant),
              samples = COUNT(input.value),
              mean_value = AVG(input.value),
              value_stddev_samp = STDDEV_SAMP(input.value),
              highest_value = MAX(input.value),
              all_healthy = BOOL_AND(input.healthy)
          ON MESSAGE ERROR LOG;
      START;
      """
    Then node "node-1" eventually accepts http traffic for host "restart-statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":2,"healthy":true}
      """
    When http payload is posted to node "node-1" with host "restart-statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":10,"healthy":true}
      """
    And http payload is posted to node "node-1" with host "restart-statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":4,"healthy":false}
      """
    And http payload is posted to node "node-1" with host "restart-statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":20,"healthy":true}
      """
    Then within "5s" DESCRIBE DOMAIN section "processed" metric "messages_total" "received" relay "readings" across physical nodes totals 4
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION reading_summaries_subscription TO reading_summaries;
      """
    And http payload is posted to node "node-1" with host "restart-statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":30,"healthy":true}
      """
    And http payload is posted to node "node-1" with host "restart-statistics-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":9,"healthy":true}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "samples":3 | "mean_value":5.0 | "value_stddev_samp":3.605551275463989 | "highest_value":9 | "all_healthy":false
      key={"tenant":"beta"} | "samples":3 | "mean_value":20.0 | "value_stddev_samp":10.0 | "highest_value":30 | "all_healthy":true
      """
    And the relay subscription does not receive a payload within "500ms"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Describe window processor reports shared statistic structures
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (
        tenant STRING,
        sensor STRING,
        value I64,
        load F64,
        healthy BOOL
      );
      CREATE SCHEMA described_statistics (
        tenant STRING,
        mean_value F64,
        value_var_samp F64 OPTIONAL,
        value_stddev_pop F64,
        load_covar_pop F64,
        load_corr F64 OPTIONAL,
        healthy_samples I64,
        all_healthy BOOL,
        any_healthy BOOL,
        lowest_sensor STRING,
        highest_sensor STRING,
        lowest_value I64
      );
      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
      CREATE IF NOT EXISTS PARAMETRIZER by_described_tenant SCHEMA tenant_branch TTL 5m;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_described_tenant;
      CREATE RELAY described_statistics SCHEMA described_statistics PARAMETRIZED BY by_described_tenant;
      CREATE WINDOW PROCESSOR described_statistics FROM readings
        WIDTH 3 MESSAGES
        STEP 1 MESSAGES
        PARAMETRIZED BY by_described_tenant
        TO described_statistics
          SET tenant = FIRST(input.tenant),
              mean_value = AVG(input.value),
              value_var_samp = VAR_SAMP(input.value),
              value_stddev_pop = STDDEV_POP(input.value),
              load_covar_pop = COVAR_POP(input.value, input.load),
              load_corr = CORR(input.value, input.load),
              healthy_samples = COUNT_IF(input.healthy),
              all_healthy = BOOL_AND(input.healthy),
              any_healthy = BOOL_OR(input.healthy),
              lowest_sensor = ARG_MIN(input.sensor, input.value),
              highest_sensor = ARG_MAX(input.sensor, input.value),
              lowest_value = MIN(input.value)
          ON MESSAGE ERROR LOG;
      DESCRIBE WINDOW PROCESSOR described_statistics;
      """
    Then the last command output contains
      """
      aggregate structures: 6
      """
    And the last command output contains
      """
      structure 1:
        functions: AVG, STDDEV_POP, VAR_SAMP
        storage: moments
        references: 3
        input: input.value
      structure 2:
        functions: CORR, COVAR_POP
        storage: co_moments
        references: 2
        inputs: input.value, input.load
      structure 3:
        functions: BOOL_AND, BOOL_OR, COUNT_IF
        storage: truth_counter
        references: 3
        input: input.healthy
      structure 4:
        functions: ARG_MAX, ARG_MIN
        storage: arg_extremes
        references: 2
        inputs: input.sensor, input.value
      structure 5:
        functions: MIN
        storage: extremes
        references: 1
        input: input.value
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
