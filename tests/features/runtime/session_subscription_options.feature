Feature: Session subscription delivery options
  Scenario Outline: Dropping sampled session subscriptions suppress matching records
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA telemetry (
        device STRING,
        active BOOL,
        reading I64
      );
        CREATE WIRE JSON SCHEMA telemetry_wire MODE STRICT (
        device string,
        active boolean,
        reading integer
      );
        CREATE WIRE JSON CODEC telemetry_codec
        FROM WIRE SCHEMA telemetry_wire
        TO SCHEMA telemetry;
        CREATE IF NOT EXISTS SCHEMA device_branch ( device STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_telemetry_http SCHEMA device_branch TTL 5m;
        CREATE RELAY telemetry SCHEMA telemetry PARAMETRIZED BY by_telemetry_http;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT telemetry_endpoint
        ON edge
        PATH '/telemetry';
        CREATE HTTP ENDPOINT INGESTOR telemetry_http
        FROM telemetry_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING telemetry_codec
        TIMESTAMP NOW
        TO telemetry
        INHERIT ALL
        PARAMETRIZED BY by_telemetry_http
        SET device = message.device
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION telemetry_subscription TO telemetry DROPPING BATCH SAMPLE RATE 0.0 WHERE active;
        START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/telemetry"
      """
      {"device":"edge-1","active":true,"reading":42}
      """
    Then the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: A fractional sample rate passes part of the rows, drawn independently per subscription
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA metric (
        value I64
      );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT (
        value integer
      );
      CREATE WIRE JSON CODEC metric_codec
        FROM WIRE SCHEMA metric_wire
        TO SCHEMA metric;
      CREATE RELAY metrics SCHEMA metric UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT metric_endpoint
        ON edge
        PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_http
        FROM metric_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TIMESTAMP NOW
        TO metrics
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 1s MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION first_sample TO metrics BLOCKING BATCH SAMPLE RATE 0.5 WHERE value > 0;
      CREATE SUBSCRIPTION second_sample TO metrics BLOCKING BATCH SAMPLE RATE 0.5 WHERE value > 0;
      START;
      """
    # Values 1 through 200 are the sample. Rows arrive in the order they are posted, so the first
    # of the 64 values after them that passes shows every earlier value has been drawn for.
    When 264 sequential metric http payloads are posted to host "http-{{test_id}}.example.com" path "/metrics"
    Then within "60s" subscriptions "first_sample" and "second_sample" each pass between 50 and 150 of the metric values up to 200
    And subscriptions "first_sample" and "second_sample" passed different metric values

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Rows a subscription filter cannot evaluate are skipped and reported
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA ratio (
        device STRING,
        reading I64,
        divisor I64
      );
      CREATE WIRE JSON SCHEMA ratio_wire MODE STRICT (
        device string,
        reading integer,
        divisor integer
      );
      CREATE WIRE JSON CODEC ratio_codec
        FROM WIRE SCHEMA ratio_wire
        TO SCHEMA ratio;
      CREATE RELAY ratios SCHEMA ratio UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ratio_endpoint
        ON edge
        PATH '/ratios';
      CREATE HTTP ENDPOINT INGESTOR ratio_http
        FROM ratio_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ratio_codec
        TIMESTAMP NOW
        TO ratios
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION ratio_subscription TO ratios WHERE reading / divisor > 0;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/ratios"
      """
      {"device":"edge-1","reading":42,"divisor":0}
      """
    Then within "30s" the active session observes a server error containing
      """
      session subscription predicate failed
      """
    And the last server error contains
      """
      division by zero
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/ratios"
      """
      {"device":"edge-2","reading":42,"divisor":2}
      """
    Then within "30s" the relay subscription receives a payload
      """
      {"device":"edge-2","divisor":2,"reading":42}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Blocking sampled session subscriptions deliver records after filtering
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA telemetry (
        device STRING,
        active BOOL,
        reading I64
      );
        CREATE WIRE JSON SCHEMA telemetry_wire MODE STRICT (
        device string,
        active boolean,
        reading integer
      );
        CREATE WIRE JSON CODEC telemetry_codec
        FROM WIRE SCHEMA telemetry_wire
        TO SCHEMA telemetry;
        CREATE IF NOT EXISTS SCHEMA device_branch ( device STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_telemetry_http SCHEMA device_branch TTL 5m;
        CREATE RELAY telemetry SCHEMA telemetry PARAMETRIZED BY by_telemetry_http;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT telemetry_endpoint
        ON edge
        PATH '/telemetry';
        CREATE HTTP ENDPOINT INGESTOR telemetry_http
        FROM telemetry_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING telemetry_codec
        TIMESTAMP NOW
        TO telemetry
        INHERIT ALL
        PARAMETRIZED BY by_telemetry_http
        SET device = message.device
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION telemetry_subscription TO telemetry BLOCKING BATCH SAMPLE RATE 1.0 WHERE active;
        START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/telemetry"
      """
      {"device":"edge-1","active":false,"reading":7}
      """
    Then the relay subscription does not receive a payload within "500ms"
    When http payload is posted to host "http-{{test_id}}.example.com" path "/telemetry"
      """
      {"device":"edge-1","active":true,"reading":42}
      """
    Then within "5s" the relay subscription receives a payload
      """
      {"active":true,"device":"edge-1","reading":42}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
