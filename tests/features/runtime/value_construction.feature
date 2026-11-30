Feature: Route-local value construction
  Scenario Outline: Transforming routes explicitly inherit and construct output in order
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA source_event (
        id STRING,
        amount I64,
        raw STRING,
        note STRING OPTIONAL
      );
      CREATE SCHEMA projected_event (
        id STRING,
        amount I64,
        normalized STRING,
        note STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA source_event_wire MODE STRICT (
        id string,
        amount integer,
        raw string,
        note string OPTIONAL
      );
      CREATE WIRE JSON CODEC source_event_codec
        FROM WIRE SCHEMA source_event_wire
        TO SCHEMA source_event;
      CREATE RELAY source_events SCHEMA source_event UNPARAMETRIZED;
      CREATE RELAY projected_events SCHEMA projected_event UNPARAMETRIZED;
      CREATE VHOST edge value-construction-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING source_event_codec
        TO source_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE JUNCTION project_events
        FROM source_events
        UNPARAMETRIZED
        TO projected_events
          INHERIT ALL EXCEPT raw
          SET amount = amount + 1,
              amount = amount * 2,
              normalized = lower(trim(input.raw))
          WHERE output.amount = 20
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION projected_events_subscription TO projected_events;
      START;
      """
    When http payload is posted to node "node-1" with host "value-construction-{{test_id}}.example.com" path "/events"
      """
      {"id":"selected","amount":9,"raw":"  READY  "}
      """
    And http payload is posted to node "node-1" with host "value-construction-{{test_id}}.example.com" path "/events"
      """
      {"id":"filtered","amount":2,"raw":"  DROP  ","note":"not emitted"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "amount":20,"id":"selected","normalized":"ready"
      """
    And the last relay subscription payload does not contain "note\""
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Header-capable ingestor error routes read the source envelope and follow FLUSH
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA header_calculation (
        id STRING,
        numerator I64,
        denominator I64
      );
      CREATE SCHEMA header_calculation_result (
        id STRING,
        result I64
      );
      CREATE SCHEMA header_calculation_error (
        input_id STRING,
        source_route STRING OPTIONAL,
        operation STRING
      );
      CREATE WIRE JSON SCHEMA header_calculation_wire MODE STRICT (
        id string,
        numerator integer,
        denominator integer
      );
      CREATE WIRE JSON CODEC header_calculation_codec
        FROM WIRE SCHEMA header_calculation_wire
        TO SCHEMA header_calculation;
      CREATE RELAY header_calculation_results SCHEMA header_calculation_result UNPARAMETRIZED;
      CREATE RELAY header_calculation_errors SCHEMA header_calculation_error UNPARAMETRIZED;
      CREATE VHOST edge header-error-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT header_calculation_ingress ON edge PATH '/calculations';
      CREATE HTTP ENDPOINT INGESTOR header_calculation_ingestor
        FROM header_calculation_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING header_calculation_codec
        TO header_calculation_results
          SET id = input.id,
              result = input.numerator / input.denominator
          UNPARAMETRIZED
          FLUSH EACH 3s MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR SEND TO header_calculation_errors
          SET input_id = input.id,
              source_route = read_header('route'),
              operation = error.operation
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION header_calculation_errors_subscription TO header_calculation_errors;
      START;
      """
    # The error route's flush bounds its hold from above only: a node that applies a newer runtime
    # revision during the hold, as every node does after a failover, flushes the route early.
    When the runtime revision each node applied is recorded
    And http payload is posted to node "node-1" with host "header-error-{{test_id}}.example.com" path "/calculations" and header "route" value "error-route-header"
      """
      {"id":"header-division-by-zero","numerator":10,"denominator":0}
      """
    Then the relay subscription receives a payload no sooner than "3s" after it was published, unless a node applied a newer runtime revision
      """
      "input_id":"header-division-by-zero","operation":"set","source_route":"error-route-header"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Error routes expose typed error metadata and captured construction state
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA calculation (
        id STRING,
        numerator I64,
        denominator I64,
        secret STRING SENSITIVE
      );
      CREATE SCHEMA calculation_result (
        id STRING,
        result I64
      );
      CREATE SCHEMA calculation_error (
        input_id STRING,
        error_reference STRING,
        error_code STRING,
        error_message STRING,
        operation STRING,
        operation_index U32 OPTIONAL,
        affected_fields <affected_fields_type>,
        occurred_at DATETIME,
        message_digest STRING,
        attempted_result I64 OPTIONAL
      );
      CREATE WIRE JSON SCHEMA calculation_wire MODE STRICT (
        id string,
        numerator integer,
        denominator integer,
        secret string
      );
      CREATE WIRE JSON CODEC calculation_codec
        FROM WIRE SCHEMA calculation_wire
        TO SCHEMA calculation;
      CREATE RELAY calculations SCHEMA calculation UNPARAMETRIZED;
      CREATE RELAY calculation_results SCHEMA calculation_result UNPARAMETRIZED;
      CREATE RELAY calculation_errors SCHEMA calculation_error UNPARAMETRIZED;
      CREATE VHOST edge error-construction-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT calculation_ingress ON edge PATH '/calculations';
      CREATE HTTP ENDPOINT INGESTOR calculation_ingestor
        FROM calculation_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING calculation_codec
        TO calculations
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE JUNCTION calculate
        FROM calculations
        UNPARAMETRIZED
        TO calculation_results
          SET id = input.id,
              result = input.numerator,
              result = result / input.denominator
          FLUSH IMMEDIATE
          ON MESSAGE ERROR SEND TO calculation_errors
          SET input_id = input.id,
              error_reference = error.reference,
              error_code = upper(error.class),
              error_message = error.message,
              operation = error.operation,
              operation_index = error.operation_index,
              affected_fields = error.fields,
              occurred_at = error.occurred_at,
              message_digest = md5(error.message),
              attempted_result = partial_output.result;
      CREATE SUBSCRIPTION calculation_errors_subscription TO calculation_errors;
      START;
      """
    When http payload is posted to node "node-1" with host "error-construction-{{test_id}}.example.com" path "/calculations"
      """
      {"id":"division-by-zero","numerator":10,"denominator":0,"secret":"sensitive-error-input"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "input_id":"division-by-zero"
      """
    And the last relay subscription payload contains
      """
      "attempted_result":10,"error_code":"EVALUATION"
      """
    And the last relay subscription payload contains
      """
      "message_digest":"
      """
    And the last relay subscription payload contains
      """
      "operation":"set","operation_index":2
      """
    And the last relay subscription payload contains
      """
      "affected_fields":["input.denominator","output.result"]
      """
    And the last relay subscription payload contains
      """
      "error_reference":"
      """
    And the last relay subscription payload contains
      """
      "error_message":"junction 'calculate' FILTER-MAP side error division_by_zero
      """
    And the last relay subscription payload contains
      """
      "occurred_at":"
      """
    And the last relay subscription payload does not contain "sensitive-error-input"

    Examples:
      | cluster_size | replica_count | affected_fields_type |
      | 1            | 0             | VEC<STRING>          |
      | 3            | 0             | VEC<STRING>          |
