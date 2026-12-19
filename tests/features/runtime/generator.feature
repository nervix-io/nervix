Feature: Generator node
  Scenario Outline: Generators cannot cross parametrizer boundaries
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "generator 'synth_notifications' parametrizer 'output_branch' does not match relay 'notifications' parametrizer 'input_branch'"
      """
      CREATE SCHEMA notification (
        tenant STRING,
        amount I64
      );

      CREATE SCHEMA tenant_branch (
        tenant STRING
      );

      CREATE PARAMETRIZER input_branch
        SCHEMA tenant_branch
        TTL 5m MAX BRANCHES 1024 EVICT LRU;

      CREATE PARAMETRIZER output_branch
        SCHEMA tenant_branch
        TTL 5m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY notifications
        SCHEMA notification
        PARAMETRIZED BY input_branch
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE RELAY generated_notifications
        SCHEMA notification
        PARAMETRIZED BY output_branch;

      CREATE GENERATOR synth_notifications
        USING MATERIALIZED STATE notifications
        EACH 100ms
        PARAMETRIZED BY output_branch
        TO generated_notifications
          SET tenant = relay_state.notifications.tenant,
              amount = relay_state.notifications.amount
          FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @retained_task_handles
  Scenario Outline: Generator materialized state and output remain isolated per branch
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        tenant STRING,
        amount I64
      );

      CREATE SCHEMA generated_notification (
        tenant STRING,
        total I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        amount integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE SCHEMA tenant_branch_schema (
        tenant STRING
      );

      CREATE PARAMETRIZER tenant_branch
        SCHEMA tenant_branch_schema
        TTL 5m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY left_notifications
        SCHEMA notification
        PARAMETRIZED BY tenant_branch
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE RELAY generated_notifications
        SCHEMA generated_notification
        PARAMETRIZED BY tenant_branch;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT left_endpoint
        ON edge
        PATH '/left';

      CREATE HTTP ENDPOINT INGESTOR left_ingestor
        FROM left_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO left_notifications
          INHERIT ALL
          PARAMETRIZED BY tenant_branch
          SET tenant = message.tenant
          FLUSH IMMEDIATE;

      CREATE GENERATOR synth_notifications
        USING MATERIALIZED STATE left_notifications
        EACH 100ms
        PARAMETRIZED BY tenant_branch
        TO generated_notifications
          SET tenant = relay_state.left_notifications.tenant,
              total = relay_state.left_notifications.amount
          FLUSH IMMEDIATE;

      CREATE SUBSCRIPTION generated_notifications_subscription TO generated_notifications;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/left"
      """
      {"tenant":"acme","amount":10}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/left"
      """
      {"tenant":"beta","amount":20}
      """
    Then within "5s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"tenant":"acme","total":10}
      key={"tenant":"beta"} payload={"tenant":"beta","total":20}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: A domain stop waits for generated rows on a <cluster_size> node cluster
    Given HTTP receiver "generated" is running
    And HTTP receiver "generated" answers unscripted requests with "hold response until released"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (amount I64, tenant STRING);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (amount integer, tenant string);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY generated_readings SCHEMA reading PARAMETRIZED BY tenants;
      CREATE VHOST edge generator-stop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR readings_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY tenants
          SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.generated}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM generated_readings ATTACHED
        TO api METHOD 'POST' PATH '/generated'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING reading_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION generated TO generated_readings;
      CREATE PLACEMENT output_owner FOR generated_readings REQUIRE NODES WHERE node.name = '<relay_node>';
      START;
      """
    When http payload is posted to host "generator-stop-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","amount":10}
      """
    And http payload is posted to host "generator-stop-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","amount":20}
      """
    # Wait for both readings before starting the generator. While replies are held,
    # repeated rows for an early reading can fill the output relay.
    Then within "15s" node "node-1" eventually reports materialized state for relay "readings" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"amount":10,"tenant":"acme"}}
      {"branch":{"tenant":"beta"},"fields":{"amount":20,"tenant":"beta"}}
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      CREATE GENERATOR synth USING MATERIALIZED STATE readings EACH 250ms
        PARAMETRIZED BY tenants TO generated_readings
          SET tenant = branch.tenant, amount = relay_state.readings.amount FLUSH IMMEDIATE;
      CREATE PLACEMENT generator_owner FOR synth REQUIRE NODES WHERE node.name = 'node-1';
      COMMIT;
      """
    Then within "15s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"amount":10,"tenant":"acme"}
      key={"tenant":"beta"} payload={"amount":20,"tenant":"beta"}
      """
    And HTTP receiver "generated" eventually receives at least 1 request
    When these Plexus commands begin executing in the background as "stop"
      """
      STOP;
      """
    Then the only waiting operation id is eventually saved as placeholder "stop_id"
    And background Plexus execution "stop" is still running after "200ms"
    When HTTP receiver "generated" releases its held responses with "respond 204"
    Then within "30s" background Plexus execution "stop" reaches a successful outcome
    And the last command output contains
      """
      stopped domain '{{domain}}'
      """
    And HTTP receiver "generated" eventually captures requests that are
      """
      POST /generated

      {"amount":10,"tenant":"acme"}
      """
    And HTTP receiver "generated" eventually captures requests that are
      """
      POST /generated

      {"amount":20,"tenant":"beta"}
      """

    Examples:
      | cluster_size | relay_node |
      | 1            | node-1     |
      | 3            | node-2     |

  @execution_resource_plan
  Scenario Outline: Generator recreates only the evicted branch after restart
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (tenant STRING, amount I64);
      CREATE SCHEMA generated_notification (tenant STRING, total I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (tenant string, amount integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_branch_schema (tenant STRING);
      CREATE PARAMETRIZER tenant_branch SCHEMA tenant_branch_schema TTL 5m MAX BRANCHES 1 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY tenant_branch
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY generated_notifications SCHEMA generated_notification PARAMETRIZED BY tenant_branch;
      CREATE VHOST edge generator-lru-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR notification_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec TIMESTAMP NOW
        TO notifications INHERIT ALL PARAMETRIZED BY tenant_branch
          SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE GENERATOR synth USING MATERIALIZED STATE notifications EACH 100ms
        PARAMETRIZED BY tenant_branch
        TO generated_notifications
          SET tenant = branch.tenant, total = relay_state.notifications.amount
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION generated_subscription TO generated_notifications;
      START;
      """
    When http payload is posted to host "generator-lru-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","amount":10}
      """
    Then within "5s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"tenant":"acme","total":10}
      """
    When http payload is posted to host "generator-lru-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","amount":20}
      """
    Then within "5s" the relay subscription receives payloads
      """
      key={"tenant":"beta"} payload={"tenant":"beta","total":20}
      """
    And within "5s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'acme');
      """
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports status containing "{{domain}} status=Running"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION generated_after_restart TO generated_notifications;
      """
    When http payload is posted to host "generator-lru-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","amount":30}
      """
    Then within "5s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"tenant":"acme","total":30}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: Generator projects columnar materialized state and branch keys
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA generator_metric (
        tenant STRING,
        samples <samples_type>,
        labels <labels_type> OPTIONAL
      );

      CREATE WIRE JSON SCHEMA generator_metric_wire MODE STRICT (
        tenant string,
        samples array,
        labels array OPTIONAL
      );

      CREATE WIRE JSON CODEC generator_metric_codec
        FROM WIRE SCHEMA generator_metric_wire
        TO SCHEMA generator_metric;

      CREATE SCHEMA generator_tenant_branch_schema (
        tenant STRING
      );

      CREATE PARAMETRIZER generator_tenant_branch
        SCHEMA generator_tenant_branch_schema
        TTL 5m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY generator_metrics
        SCHEMA generator_metric
        PARAMETRIZED BY generator_tenant_branch
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE RELAY projected_generator_metrics
        SCHEMA generator_metric
        PARAMETRIZED BY generator_tenant_branch;

      CREATE VHOST edge generator-columnar-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT generator_metric_endpoint
        ON edge
        PATH '/metrics';

      CREATE HTTP ENDPOINT INGESTOR generator_metric_ingestor
        FROM generator_metric_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING generator_metric_codec
        TIMESTAMP NOW
        TO generator_metrics
          INHERIT ALL
          PARAMETRIZED BY generator_tenant_branch
          SET tenant = message.tenant
          FLUSH IMMEDIATE;

      CREATE GENERATOR project_generator_metrics
        USING MATERIALIZED STATE generator_metrics
        EACH 100ms
        PARAMETRIZED BY generator_tenant_branch
        TO projected_generator_metrics
          SET tenant = branch.tenant,
              samples = relay_state.generator_metrics.samples,
              labels = relay_state.generator_metrics.labels
          FLUSH IMMEDIATE;

      CREATE SUBSCRIPTION projected_generator_metrics_subscription TO projected_generator_metrics;
      START;
      """
    When http payload is posted to host "generator-columnar-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"acme","samples":[1.0,2.5],"labels":["api","prod"]}
      """
    And http payload is posted to host "generator-columnar-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","samples":[3.0,4.5],"labels":["worker"]}
      """
    Then within "5s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"labels":["api","prod"],"samples":[1.0,2.5],"tenant":"acme"}
      key={"tenant":"beta"} payload={"labels":["worker"],"samples":[3.0,4.5],"tenant":"beta"}
      """

    Examples:
      | cluster_size | replica_count | samples_type  | labels_type |
      | 1            | 0             | ARRAY<F32, 2> | VEC<STRING> |
      | 3            | 0             | ARRAY<F32, 2> | VEC<STRING> |

  Scenario Outline: Generator emits records from materialized relay state
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        amount I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        amount integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE RELAY notifications
        SCHEMA notification UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE RELAY generated_notifications
        SCHEMA notification UNPARAMETRIZED;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE GENERATOR synth_notifications
        USING MATERIALIZED STATE notifications
        EACH 100ms
        UNPARAMETRIZED
        TO generated_notifications
          SET user_id = relay_state.notifications.user_id,
              amount = relay_state.notifications.amount
          FLUSH IMMEDIATE;

      CREATE SUBSCRIPTION generated_notifications_subscription TO generated_notifications;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42,"amount":7}
      """
    Then the relay subscription receives a payload
      """
      {"amount":7,"user_id":42}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Generator flushes buffered records on flush cadence
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        amount I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        amount integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE RELAY notifications
        SCHEMA notification UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE RELAY generated_notifications
        SCHEMA notification UNPARAMETRIZED;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE GENERATOR synth_notifications
        USING MATERIALIZED STATE notifications
        EACH 100ms
        UNPARAMETRIZED
        TO generated_notifications
          SET user_id = relay_state.notifications.user_id,
              amount = relay_state.notifications.amount
          FLUSH EACH 3s MAX BATCH SIZE 1MiB;

      CREATE SUBSCRIPTION generated_notifications_subscription TO generated_notifications;
      START;
      """
    # The route's flush bounds its hold from above only: a node that applies a newer runtime
    # revision during the hold, as every node does after a failover, flushes the route early.
    When the runtime revision each node applied is recorded
    And http payload is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42,"amount":7}
      """
    Then the relay subscription receives a payload no sooner than "3s" after it was published, unless a node applied a newer runtime revision
      """
      {"amount":7,"user_id":42}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |
  @domain_cadence
  Scenario Outline: Paced generators follow domain logical time
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 1s;
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64,
        amount I64
      );

      CREATE SCHEMA generated_notification (
        tenant STRING,
        user_id I64,
        amount I64,
        generated_at DATETIME
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer,
        amount integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE SCHEMA tenant_branch_schema (
        tenant STRING
      );

      CREATE PARAMETRIZER tenant_branch
        SCHEMA tenant_branch_schema
        TTL 2d MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY notifications
        SCHEMA notification PARAMETRIZED BY tenant_branch
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE RELAY generated_notifications
        SCHEMA generated_notification PARAMETRIZED BY tenant_branch;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY tenant_branch
          SET tenant = message.tenant
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE GENERATOR synth_notifications
        USING MATERIALIZED STATE notifications
        EACH <cadence>
        PARAMETRIZED BY tenant_branch
        TO generated_notifications
          SET tenant = relay_state.notifications.tenant,
              user_id = relay_state.notifications.user_id,
              amount = relay_state.notifications.amount,
              generated_at = now()
          FLUSH IMMEDIATE;

      CREATE SUBSCRIPTION generated_notifications_subscription TO generated_notifications;
      START AT NOW TIME RATE <time_rate>;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":42,"amount":7}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","user_id":84,"amount":9}
      """
    Then within "30s" 4 generator occurrences preserve rows by "tenant" on "<cadence>" logical cadence with shared timestamp field "generated_at"
      """
      [
        {"tenant":"acme","user_id":42,"amount":7},
        {"tenant":"beta","user_id":84,"amount":9}
      ]
      """

    Examples:
      | cluster_size | replica_count | cadence | time_rate |
      | 1            | 0             | 2s      | 20.0      |
      | 3            | 0             | 2s      | 20.0      |
      | 3            | 1             | 2s      | 20.0      |
      | 1            | 0             | 200ms   | 0.1       |
      | 3            | 0             | 200ms   | 0.1       |
      | 3            | 1             | 200ms   | 0.1       |

  @domain_execution_time
  Scenario Outline: Generator routes share one immutable state snapshot per tick
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA generator_source_value (
        id STRING,
        value I64
      );
      CREATE SCHEMA generated_value (
        id STRING,
        route STRING,
        value I64,
        tick DATETIME
      );
      CREATE WIRE JSON SCHEMA generator_source_wire MODE STRICT (
        id string,
        value integer
      );
      CREATE WIRE JSON CODEC generator_source_codec
        FROM WIRE SCHEMA generator_source_wire
        TO SCHEMA generator_source_value;
      CREATE RELAY generator_source_values
        SCHEMA generator_source_value
        UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY generated_values SCHEMA generated_value UNPARAMETRIZED;
      CREATE VHOST edge generator-snapshot-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT generator_source_endpoint ON edge PATH '/values';
      CREATE HTTP ENDPOINT INGESTOR generator_ingestor
        FROM generator_source_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING generator_source_codec
        TIMESTAMP NOW
        TO generator_source_values
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE GENERATOR project_generator_state
        USING MATERIALIZED STATE generator_source_values
        EACH 100ms
        UNPARAMETRIZED
        TO generated_values
          SET id = relay_state.generator_source_values.id,
              route = 'original',
              value = relay_state.generator_source_values.value,
              tick = now()
          FLUSH IMMEDIATE
        TO generated_values
          SET id = relay_state.generator_source_values.id,
              route = 'doubled',
              value = relay_state.generator_source_values.value * 2,
              tick = now()
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION generated_values_subscription TO generated_values;
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    When http payload is posted to node "node-1" with host "generator-snapshot-{{test_id}}.example.com" path "/values"
      """
      {"id":"source-1","value":7}
      """
    Then within "5s" generated routes "original" value 7 and "doubled" value 14 share field "tick"
    And the last relay subscription payload field "tick" is saved as timestamp placeholder "generator_execution_time"
    And timestamp placeholder "generator_execution_time" is before "2001-01-01T00:00:00Z"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Generator message errors expose state and partial output to standard SET functions
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA generator_error_source (
        id STRING,
        divisor I64
      );
      CREATE SCHEMA generator_error_output (
        id STRING,
        result I64
      );
      CREATE SCHEMA generator_error_record (
        id STRING,
        code STRING,
        attempted_id STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA generator_error_wire MODE STRICT (
        id string,
        divisor integer
      );
      CREATE WIRE JSON CODEC generator_error_codec
        FROM WIRE SCHEMA generator_error_wire
        TO SCHEMA generator_error_source;
      CREATE RELAY generator_error_sources
        SCHEMA generator_error_source
        UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY generator_error_outputs SCHEMA generator_error_output UNPARAMETRIZED;
      CREATE RELAY generator_error_records SCHEMA generator_error_record UNPARAMETRIZED;
      CREATE VHOST edge generator-errors-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT generator_error_endpoint ON edge PATH '/values';
      CREATE HTTP ENDPOINT INGESTOR generator_error_ingestor
        FROM generator_error_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING generator_error_codec
        TIMESTAMP NOW
        TO generator_error_sources
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE GENERATOR failing_generator
        USING MATERIALIZED STATE generator_error_sources
        EACH 100ms
        UNPARAMETRIZED
        TO generator_error_outputs
          SET id = relay_state.generator_error_sources.id,
              result = 10 / relay_state.generator_error_sources.divisor
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO generator_error_records
          SET id = relay_state.generator_error_sources.id,
              code = upper(error.class),
              attempted_id = partial_output.id;
      CREATE SUBSCRIPTION generator_error_subscription TO generator_error_records;
      START;
      """
    When http payload is posted to node "node-1" with host "generator-errors-{{test_id}}.example.com" path "/values"
      """
      {"id":"generator-division-by-zero","divisor":0}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "attempted_id":"generator-division-by-zero","code":"EVALUATION","id":"generator-division-by-zero"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
