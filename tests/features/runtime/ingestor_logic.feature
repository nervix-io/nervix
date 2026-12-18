Feature: Ingestor filter-map logic
  Scenario Outline: Ingestor filter-map rewrites and filters records for supported transports
    Given ingestor logic dependency "<transport_fixture>" is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When the ingestor logic fixture "<transport_fixture>" starts with output schema "rewritten" and program
      """
      INHERIT ALL EXCEPT raw
      SET amount = message.amount + 1, normalized = lower(input.raw)
      WHERE message.active
      """
    And the ingestor logic transport "<transport_fixture>" delivers payload fixture "mixed_filter_messages"
    Then the ingestor logic expectation "rewritten_filtered_once" is observed

    Examples:
      | cluster_size | transport_fixture  |
      | 1            | http_endpoint      |
      | 3            | http_endpoint      |
      | 1            | websocket_endpoint |
      | 3            | websocket_endpoint |
      | 1            | zeromq             |
      | 3            | zeromq             |

  Scenario Outline: Ingestor filter-map can route protocol headers explicitly
    Given ingestor logic dependency "<transport_fixture>" is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When the ingestor logic fixture "<transport_fixture>" starts with output schema "header_routed" and program
      """
      INHERIT ALL EXCEPT raw
      SET amount = message.amount + count(read_headers(lower("ROUTE"))),
          normalized = first(read_headers(lower("ROUTE")))
      WHERE read_header(lower("TENANT")) = message.tenant AND count(read_headers("missing")) = 0
      """
    And the ingestor logic transport "<transport_fixture>" delivers payload fixture "header_message" with headers
    Then the ingestor logic expectation "header_routed_once" is observed

    Examples:
      | cluster_size | transport_fixture |
      | 1            | http_endpoint     |
      | 3            | http_endpoint     |
      | 1            | kafka             |
      | 3            | kafka             |
      | 1            | nats              |
      | 3            | nats              |

  Scenario Outline: Ingestor filter-map leader validation rejects invalid programs
    Given ingestor logic dependency "<transport_fixture>" is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When the ingestor logic fixture "<transport_fixture>" fails to start with output schema "<output_schema_fixture>" and program
      """
      <logic_program>
      """
    Then the ingestor logic expectation "compile_error" is observed

    Examples:
      | cluster_size | transport_fixture  | output_schema_fixture | logic_program                                |
      | 1            | http_endpoint      | input                 | SET total = message.missing + 1              |
      | 3            | http_endpoint      | input                 | SET total = message.missing + 1              |
      | 1            | kafka              | input                 | SET total = message.missing + 1              |
      | 3            | kafka              | input                 | SET total = message.missing + 1              |
      | 1            | websocket_endpoint | input                 | SET total = message.missing + 1              |
      | 3            | websocket_endpoint | input                 | SET total = message.missing + 1              |
      | 1            | zeromq             | input                 | SET total = message.missing + 1              |
      | 3            | zeromq             | input                 | SET total = message.missing + 1              |
      | 1            | http_endpoint      | input                 | SET total = metadata.offset                  |
      | 3            | http_endpoint      | input                 | SET total = metadata.offset                  |
      | 1            | zeromq             | input                 | WHERE read_header("tenant") = message.tenant |
      | 3            | zeromq             | input                 | WHERE read_header("tenant") = message.tenant |

  Scenario Outline: Ingestor filter-map runtime failures emit errors and drop messages
    Given ingestor logic dependency "<transport_fixture>" is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When the ingestor logic fixture "<transport_fixture>" starts with output schema "parsed" and program
      """
      INHERIT ALL EXCEPT active, amount, raw
      SET parsed = PARSE::< I64 >(input.raw)
      """
    And the ingestor logic transport "<transport_fixture>" delivers payload fixture "runtime_failure_message"
    Then the ingestor logic expectation "runtime_error_drop" is observed

    Examples:
      | cluster_size | transport_fixture  |
      | 1            | http_endpoint      |
      | 3            | http_endpoint      |
      | 1            | websocket_endpoint |
      | 3            | websocket_endpoint |
      | 1            | zeromq             |
      | 3            | zeromq             |
