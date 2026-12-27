Feature: SUM, AVG, sum and mean return the type the author chooses
  A total takes the type of the field it fills, or the type written after its name. An integer
  total is added up exactly and checked against that type when it is read, a float result is the
  closest value of its type, and every other pair of types is refused when the statement is
  created.

  Scenario Outline: Window totals take the type of the field they fill or the type written after their name, branch by branch, on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (tenant STRING, small U8, count I32, level F32, precise F64);
      CREATE SCHEMA summary (
        tenant STRING,
        small_total I64,
        busy BOOL,
        count_total I16,
        level_total F64,
        precise_total F32,
        small_average F32,
        count_average F64,
        doubled_level F64
      );
      CREATE JAQ JSON CODEC reading_codec TO SCHEMA reading WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge window-totals-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant),
          small_total = SUM(input.small),
          busy = SUM::< U16 >(input.small) > CAST::< U16 >(300),
          count_total = SUM(input.count),
          level_total = SUM(input.level),
          precise_total = SUM(input.precise),
          small_average = AVG(input.small),
          count_average = AVG(input.count),
          doubled_level = AVG::< F64 >(input.level) * 2.0;
      CREATE SUBSCRIPTION summary_subscription TO summaries;
      START;
      """
    When http payload is posted to node "node-1" with host "window-totals-{{test_id}}.example.com" path "/readings"
      """
      [{"tenant":"acme","small":200,"count":5,"level":0.5,"precise":1.5},
       {"tenant":"beta","small":10,"count":-1,"level":1.5,"precise":0.5},
       {"tenant":"acme","small":100,"count":-3,"level":0.25,"precise":2.25},
       {"tenant":"beta","small":20,"count":-2,"level":1.5,"precise":0.5},
       {"tenant":"acme","small":51,"count":10,"level":0.75,"precise":0.25},
       {"tenant":"beta","small":30,"count":-3,"level":1.5,"precise":1.0}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "small_total":351 | "busy":true | "count_total":12 | "level_total":1.5 | "precise_total":4.0 | "small_average":117.0 | "count_average":4.0 | "doubled_level":1.0
      key={"tenant":"beta"} | "small_total":60 | "busy":false | "count_total":-6 | "level_total":4.5 | "precise_total":2.0 | "small_average":20.0 | "count_average":-2.0 | "doubled_level":3.0
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE WINDOW PROCESSOR totals;
      """
    Then the last command output contains
      """
      functions: <small_totals>
      """
    And the last command output contains
      """
      functions: <count_total>
      """
    And the last command output contains
      """
      functions: <small_average>
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE WINDOW PROCESSOR totals;
      """
    Then the last command output contains
      """
      small_total = sum(input.small)
      """
    And the last command output contains
      """
      busy = <busy>
      """
    And the last command output contains
      """
      doubled_level = <doubled_level>
      """

    # Gherkin reads a word between angle brackets as an example placeholder, so each exact type
    # the window reports comes from the table.
    Examples:
      | cluster_size | small_totals           | count_total | small_average | busy                                       | doubled_level                 |
      | 1            | SUM::<I64>, SUM::<U16> | SUM::<I16>  | AVG::<F32>    | sum::<U16>(input.small) > CAST::<U16>(300) | avg::<F64>(input.level) * 2.0 |
      | 3            | SUM::<I64>, SUM::<U16> | SUM::<I16>  | AVG::<F32>    | sum::<U16>(input.small) > CAST::<U16>(300) | avg::<F64>(input.level) * 2.0 |

  Scenario Outline: List totals take the type of the field they fill or the type written after their name, on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA source (id STRING, counts VEC< U8 >, levels VEC< F32 >, precise ARRAY< F64, 3 >);
      CREATE SCHEMA result (
        id STRING,
        total I64 OPTIONAL,
        busy BOOL OPTIONAL,
        level_total F64 OPTIONAL,
        precise_total F32 OPTIONAL,
        average F32 OPTIONAL,
        doubled_level F64 OPTIONAL
      );
      CREATE SCHEMA total_error (input_id STRING, error_message STRING);
      CREATE JAQ JSON CODEC source_codec TO SCHEMA source WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY sources SCHEMA source UNPARAMETRIZED;
      CREATE RELAY results SCHEMA result UNPARAMETRIZED;
      CREATE RELAY total_errors SCHEMA total_error UNPARAMETRIZED;
      CREATE VHOST edge list-totals-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT source_ingress ON edge PATH '/totals';
      CREATE HTTP ENDPOINT INGESTOR source_ingestor
        FROM source_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING source_codec
        TO sources INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE JUNCTION list_totals
        FROM sources
        WHERE sum::< I64 >(input.counts) > 0
        UNPARAMETRIZED
        TO results
          SET id = input.id,
              total = sum(input.counts),
              busy = sum::< U16 >(input.counts) > CAST::< U16 >(300),
              level_total = sum(input.levels),
              precise_total = sum(input.precise),
              average = mean(input.counts),
              doubled_level = mean::< F64 >(input.levels) * 2.0
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO total_errors
          SET input_id = input.id,
              error_message = error.message;
      CREATE SUBSCRIPTION results_subscription TO results;
      CREATE SUBSCRIPTION total_errors_subscription TO total_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "list-totals-{{test_id}}.example.com" path "/totals"
      """
      [{"id":"zero","counts":[0,0],"levels":[2.0],"precise":[1.0,1.0,1.0]},
       {"id":"large","counts":[200,100,51],"levels":[0.5,0.25,0.75],"precise":[1.5,2.25,0.25]},
       {"id":"modest","counts":[10,20,30],"levels":[1.5,1.5,1.5],"precise":[0.5,0.5,1.0]}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"large" | "total":351 | "busy":true | "level_total":1.5 | "precise_total":4.0 | "average":117.0 | "doubled_level":1.0
      "id":"modest" | "total":60 | "busy":false | "level_total":4.5 | "precise_total":2.0 | "average":20.0 | "doubled_level":3.0
      """
    And the relay subscription does not receive a payload containing fragments within "1s"
      """
      "id":"zero"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A total that does not fit the type it returns fails only its own message, on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (tenant STRING, count I32, counts VEC< U16 >);
      CREATE SCHEMA summary (tenant STRING, narrow I8);
      CREATE SCHEMA list_summary (tenant STRING, narrow U8 OPTIONAL);
      CREATE SCHEMA overflow (tenant STRING, reason STRING);
      CREATE JAQ JSON CODEC reading_codec TO SCHEMA reading WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE RELAY list_summaries SCHEMA list_summary PARAMETRIZED BY by_tenant;
      CREATE RELAY overflows SCHEMA overflow PARAMETRIZED BY by_tenant;
      CREATE VHOST edge total-overflow-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR narrow_totals FROM readings
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), narrow = SUM(input.count)
          ON EVALUATION ERROR SEND TO overflows SET tenant = 'window', reason = error.message;
      CREATE JUNCTION narrow_list_totals FROM readings PARAMETRIZED BY by_tenant
        TO list_summaries SET tenant = input.tenant, narrow = sum(input.counts)
          FLUSH IMMEDIATE
          ON EVALUATION ERROR SEND TO overflows SET tenant = input.tenant, reason = error.message;
      CREATE SUBSCRIPTION summary_subscription TO summaries;
      CREATE SUBSCRIPTION list_summary_subscription TO list_summaries;
      CREATE SUBSCRIPTION overflow_subscription TO overflows;
      START;
      """
    When http payload is posted to node "node-1" with host "total-overflow-{{test_id}}.example.com" path "/readings"
      """
      [{"tenant":"acme","count":100,"counts":[200,100]},
       {"tenant":"beta","count":10,"counts":[10,20]},
       {"tenant":"acme","count":100,"counts":[1]},
       {"tenant":"beta","count":-30,"counts":[2]}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "narrow":-20
      key={"tenant":"acme"} | "tenant":"window" | SUM of the window does not fit
      key={"tenant":"acme"} | "tenant":"acme" | overflow
      key={"tenant":"beta"} | "tenant":"beta" | "narrow":30
      key={"tenant":"acme"} | "tenant":"acme" | "narrow":1
      key={"tenant":"beta"} | "tenant":"beta" | "narrow":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A window total without a type to take, or with a type it cannot return, is refused when the processor is created, on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (small U8, precise F64);
      CREATE SCHEMA summary (total I64 OPTIONAL, label STRING OPTIONAL, busy BOOL OPTIONAL, averages VEC< F64 > OPTIONAL);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY summaries SCHEMA summary UNPARAMETRIZED;
      """
    When these Plexus commands fail with "<error>"
      """
      CREATE WINDOW PROCESSOR refused FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES UNPARAMETRIZED
        TO summaries SET <assignment>;
      """

    Examples:
      | cluster_size | assignment                           | error                                                                                  |
      | 1            | busy = SUM(input.small) > 300        | sum needs a result type here. Write sum::<I64>(...) with the intended type             |
      | 3            | busy = SUM(input.small) > 300        | sum needs a result type here. Write sum::<I64>(...) with the intended type             |
      | 1            | averages = [AVG(input.precise)]      | avg needs a result type here. Write avg::<F64>(...) with the intended type             |
      | 3            | averages = [AVG(input.precise)]      | avg needs a result type here. Write avg::<F64>(...) with the intended type             |
      | 1            | total = SUM(input.precise)           | SUM of F64 values returns F32 or F64, not I64; convert the total with CAST             |
      | 3            | total = SUM(input.precise)           | SUM of F64 values returns F32 or F64, not I64; convert the total with CAST             |
      | 1            | label = SUM(input.small)             | SUM of U8 values returns an integer type, not STRING; convert the total with CAST      |
      | 3            | label = SUM(input.small)             | SUM of U8 values returns an integer type, not STRING; convert the total with CAST      |
      | 1            | total = AVG(input.small)             | AVG of U8 values returns a DECIMAL, F32 or F64, not I64; convert the average with CAST |
      | 3            | total = AVG(input.small)             | AVG of U8 values returns a DECIMAL, F32 or F64, not I64; convert the average with CAST |
      | 1            | busy = SUM::<F32>(input.small) > 1.0 | SUM of U8 values returns an integer type, not F32; convert the total with CAST         |
      | 3            | busy = SUM::<F32>(input.small) > 1.0 | SUM of U8 values returns an integer type, not F32; convert the total with CAST         |

  Scenario Outline: A list total without a type to take, or with a type it cannot return, is refused when the junction is created, on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA source (counts VEC< U8 >, levels VEC< F32 >);
      CREATE SCHEMA result (total I64 OPTIONAL, label STRING OPTIONAL);
      CREATE RELAY sources SCHEMA source UNPARAMETRIZED;
      CREATE RELAY results SCHEMA result UNPARAMETRIZED;
      """
    When these Plexus commands fail with "<error>"
      """
      CREATE JUNCTION refused FROM sources <filter> UNPARAMETRIZED
        TO results <route> FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size | filter                      | route                                | error                                                                                   |
      | 1            | WHERE sum(input.counts) > 0 | SET total = sum::<I64>(input.counts) | sum needs a result type here. Write sum::<I64>(...) with the intended type              |
      | 3            | WHERE sum(input.counts) > 0 | SET total = sum::<I64>(input.counts) | sum needs a result type here. Write sum::<I64>(...) with the intended type              |
      | 1            |                             | SET total = mean(input.counts) + 1   | mean needs a result type here. Write mean::<F64>(...) with the intended type            |
      | 3            |                             | SET total = mean(input.counts) + 1   | mean needs a result type here. Write mean::<F64>(...) with the intended type            |
      | 1            |                             | SET total = sum(input.levels)        | sum of F32 values returns F32 or F64, not I64; convert the total with CAST              |
      | 3            |                             | SET total = sum(input.levels)        | sum of F32 values returns F32 or F64, not I64; convert the total with CAST              |
      | 1            |                             | SET label = sum(input.counts)        | sum of U8 values returns an integer type, not STRING; convert the total with CAST       |
      | 3            |                             | SET label = sum(input.counts)        | sum of U8 values returns an integer type, not STRING; convert the total with CAST       |
      | 1            |                             | SET total = mean(input.counts)       | mean of U8 values returns a DECIMAL, F32 or F64, not I64; convert the average with CAST |
      | 3            |                             | SET total = mean(input.counts)       | mean of U8 values returns a DECIMAL, F32 or F64, not I64; convert the average with CAST |

  Scenario Outline: An evicted branch adds up only the rows it holds after it returns, on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (tenant STRING, small U8);
      CREATE SCHEMA summary (tenant STRING, small_total I64, small_average F32);
      CREATE JAQ JSON CODEC reading_codec TO SCHEMA reading WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge evicted-totals-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR evicted_totals FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), small_total = SUM(input.small),
          small_average = AVG(input.small);
      CREATE SUBSCRIPTION summary_subscription TO summaries;
      START;
      """
    When http payload is posted to node "node-1" with host "evicted-totals-{{test_id}}.example.com" path "/readings"
      """
      [{"tenant":"acme","small":200},{"tenant":"acme","small":100}]
      """
    Then within "10s" node "node-1" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY readings WHERE (tenant = 'acme');
      """
    When http payload is posted to node "node-1" with host "evicted-totals-{{test_id}}.example.com" path "/readings"
      """
      [{"tenant":"beta","small":10},{"tenant":"beta","small":20},{"tenant":"beta","small":30}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "small_total":60 | "small_average":20.0
      """
    And within "10s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY readings WHERE (tenant = 'acme');
      """
    When http payload is posted to node "node-1" with host "evicted-totals-{{test_id}}.example.com" path "/readings"
      """
      [{"tenant":"acme","small":51},{"tenant":"acme","small":2},{"tenant":"acme","small":1}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "small_total":54 | "small_average":18.0
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A relocated window keeps the totals it chose for the rows it holds
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (tenant STRING, small U8);
      CREATE SCHEMA summary (tenant STRING, small_total I64, small_average F32);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, small integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge moved-totals-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR moving_totals FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries
          SET tenant = FIRST(input.tenant),
              small_total = SUM(input.small),
              small_average = AVG::<F32>(input.small);
      CREATE SUBSCRIPTION summary_subscription TO summaries;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "moving_totals" is saved as placeholder "window_owner"
    And the first replica for scheduled "window_processor" "moving_totals" in the last cluster status is saved as placeholder "window_destination"
    When http payload is posted to node "node-1" with host "moved-totals-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","small":200}
      """
    And http payload is posted to node "node-1" with host "moved-totals-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","small":10}
      """
    When these Plexus commands are executed on the active session
      """
      RELOCATE WINDOW PROCESSOR moving_totals ONTO NODE {{window_destination}} IGNORE PREFERENCES;
      """
    Then within "60s" node "{{window_destination}}" eventually reports scheduled "window_processor" "moving_totals" owner equals placeholder "window_destination"
    When http payload is posted to node "node-1" with host "moved-totals-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","small":100}
      """
    And http payload is posted to node "node-1" with host "moved-totals-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","small":20}
      """
    And http payload is posted to node "node-1" with host "moved-totals-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","small":51}
      """
    And http payload is posted to node "node-1" with host "moved-totals-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","small":30}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "small_total":351 | "small_average":117.0
      key={"tenant":"beta"} | "small_total":60 | "small_average":20.0
      """

  Scenario Outline: A restarted window keeps the totals it chose for the rows it holds, on <cluster_size> nodes with <replica_count> replicas
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (tenant STRING, small U8);
      CREATE SCHEMA summary (tenant STRING, small_total I64, small_average F32);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, small integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge restarted-totals-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE WINDOW PROCESSOR restarted_totals FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), small_total = SUM(input.small),
          small_average = AVG(input.small);
      START;
      """
    Then node "node-1" eventually accepts http traffic for host "restarted-totals-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","small":200}
      """
    When http payload is posted to node "node-1" with host "restarted-totals-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","small":10}
      """
    And http payload is posted to node "node-1" with host "restarted-totals-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","small":100}
      """
    And http payload is posted to node "node-1" with host "restarted-totals-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","small":20}
      """
    Then within "5s" DESCRIBE DOMAIN section "processed" metric "messages_total" "received" relay "readings" across physical nodes totals 4
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION summary_subscription TO summaries;
      """
    And http payload is posted to node "node-1" with host "restarted-totals-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","small":30}
      """
    And http payload is posted to node "node-1" with host "restarted-totals-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","small":51}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "small_total":351 | "small_average":117.0
      key={"tenant":"beta"} | "small_total":60 | "small_average":20.0
      """
    And the relay subscription does not receive a payload within "500ms"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |
