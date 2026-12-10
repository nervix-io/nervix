Feature: Error arms
  A route, and an emitter, handles the errors of its rows with the ON ... ERROR arms it writes. The
  first arm whose class covers a failed row's error and whose WHERE holds handles the row. An arm
  that ends normally acknowledges it, once every record the arm sends is accepted; RETHROW, an error
  no arm handles and an arm that fails refuse it. LOG, an unhandled error and a failed arm are
  reported, and RETHROW reports nothing. A statement whose arm no error can reach, or whose arm could
  never build the record it sends, is refused before it is stored. The rows of these scenarios say in
  their handling field which arm is written for them.

  @error_arms
  Scenario Outline: A <kind> resolves each failed row as the first arm that fits it decides
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, id STRING, handling STRING, divisor I64 );
      CREATE SCHEMA ratio ( tenant STRING, id STRING, ratio I64 );
      CREATE SCHEMA failure ( tenant STRING, id STRING, reason STRING, ratio I64 OPTIONAL );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        tenant string, id string, handling string, divisor integer
      );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY ratios SCHEMA ratio <ratios>;
      CREATE RELAY stored SCHEMA failure PARAMETRIZED BY by_tenant;
      CREATE RELAY audited SCHEMA failure PARAMETRIZED BY by_tenant;
      CREATE VHOST edge error-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    When these Plexus statements fail with "error arm 3 (ON DESTINATION LIMIT ERROR) can never run, because error arm 2 (ON LIMIT ERROR) above it covers every error it covers and has no WHERE"
      """
      <head>
        FLUSH IMMEDIATE
        ON LIMIT ERROR WHERE input.divisor = 0 DROP
        ON LIMIT ERROR LOG
        ON DESTINATION LIMIT ERROR WHERE input.divisor = 0 DROP;
      """
    And these Plexus statements fail with "<kind> 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'audited' in error arm 2: SET leaves required fields 'tenant', 'reason' of schema 'failure' unset"
      """
      <head>
        FLUSH IMMEDIATE
        ON LIMIT ERROR DROP
        ON ANY ERROR
          SEND TO stored SET tenant = input.tenant, id = input.id, reason = error.class
          SEND TO audited SET id = input.id, ratio = partial_output.ratio;
      """
    And these Plexus statements are executed
      """
      <head>
        FLUSH IMMEDIATE
        ON EVALUATION ERROR WHERE input.handling = 'stored'
          SEND TO stored SET tenant = input.tenant, id = input.id, reason = error.class
        ON REJECTED ERROR WHERE input.handling = 'dropped' DROP
        ON ANY ERROR WHERE input.handling = 'logged' LOG
        ON EVALUATION ERROR WHERE input.handling = 'stored twice'
          SEND TO stored SET tenant = input.tenant, id = input.id, reason = error.node
          SEND TO audited SET tenant = input.tenant, id = input.id, reason = error.operation
        ON EVALUATION ERROR WHERE input.handling = 'rethrown' RETHROW
        ON FAILED ERROR DROP
        ON EVALUATION ERROR WHERE input.handling = 'audited and rethrown'
          SEND TO audited SET tenant = input.tenant, id = input.id, reason = error.class
          LOG RETHROW
        ON EVALUATION ERROR WHERE input.handling = 'failing'
          SEND TO stored SET tenant = input.tenant, id = input.id, reason = 'unreachable',
            ratio = 1 / input.divisor
        ON EVALUATION ERROR
          WHERE CASE WHEN input.handling = 'unevaluable' THEN 1 / input.divisor > 0 ELSE FALSE END
          DROP
        ON VALIDATION ERROR DROP;
      CREATE SUBSCRIPTION ratios_subscription TO ratios;
      CREATE SUBSCRIPTION stored_subscription TO stored;
      CREATE SUBSCRIPTION audited_subscription TO audited;
      START;
      """
    And endpoint request "healthy" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"healthy","handling":"dropped","divisor":5}
      """
    And endpoint request "stored alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"stored-alpha","handling":"stored","divisor":0}
      """
    And endpoint request "dropped beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"dropped-beta","handling":"dropped","divisor":0}
      """
    And endpoint request "stored beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"stored-beta","handling":"stored","divisor":0}
      """
    And endpoint request "rethrown alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"rethrown-alpha","handling":"rethrown","divisor":0}
      """
    And endpoint request "stored twice beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"twice-beta","handling":"stored twice","divisor":0}
      """
    Then endpoint request "healthy" answers HTTP 200 with "completed" cause "none"
    And endpoint request "stored alpha" answers HTTP 200 with "completed" cause "none"
    And endpoint request "dropped beta" answers HTTP 200 with "completed" cause "none"
    And endpoint request "stored beta" answers HTTP 200 with "completed" cause "none"
    And endpoint request "rethrown alpha" answers HTTP 503 with "processing_failed" cause "rejected"
    And endpoint request "stored twice beta" answers HTTP 200 with "completed" cause "none"
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"healthy" | "ratio":2 | "tenant":"alpha"
      key={"tenant":"alpha"} | "id":"stored-alpha" | "reason":"evaluation"
      key={"tenant":"beta"} | "id":"stored-beta" | "reason":"evaluation"
      key={"tenant":"beta"} | "id":"twice-beta" | "reason":"handling"
      key={"tenant":"beta"} | "id":"twice-beta" | "reason":"set"
      """
    And the active session observes no server error containing "'handling' message error" within "1s"
    When endpoint request "logged beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"logged-beta","handling":"logged","divisor":0}
      """
    Then endpoint request "logged beta" answers HTTP 200 with "completed" cause "none"
    And within "10s" the active session observes a server error containing
      """
      <kind> 'handling' message error in domain '{{domain}}'
      """
    And the last server error reports the class "evaluation" of the <kind> "handling"
    When endpoint request "audited alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"audited-alpha","handling":"audited and rethrown","divisor":0}
      """
    Then endpoint request "audited alpha" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "id":"audited-alpha" | "reason":"evaluation"
      """
    And within "10s" the active session observes a server error containing
      """
      <kind> 'handling' message error in domain '{{domain}}'
      """
    When endpoint request "failing beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"failing-beta","handling":"failing","divisor":0}
      """
    Then endpoint request "failing beta" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      <kind> 'handling' error arm 8 failed to send to relay 'stored' for message error
      """
    And the last server error reports the class "evaluation" of the <kind> "handling"
    When endpoint request "unevaluable alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"unevaluable-alpha","handling":"unevaluable","divisor":0}
      """
    Then endpoint request "unevaluable alpha" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      <kind> 'handling' error arm 9 failed to evaluate its WHERE for message error
      """
    When endpoint request "unhandled beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"unhandled-beta","handling":"unhandled","divisor":0}
      """
    Then endpoint request "unhandled beta" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      <kind> 'handling' message error in domain '{{domain}}'
      """
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 10 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="<kind>"
      node="handling"
      class="evaluation"
      operation="set"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | kind         | cluster_size | ratios                    | head                                                                                                                                                                  |
      | junction     | 1            | PARAMETRIZED BY by_tenant | CREATE JUNCTION handling FROM readings PARAMETRIZED BY by_tenant TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor                                          |
      | junction     | 3            | PARAMETRIZED BY by_tenant | CREATE JUNCTION handling FROM readings PARAMETRIZED BY by_tenant TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor                                          |
      | deduplicator | 1            | PARAMETRIZED BY by_tenant | CREATE DEDUPLICATOR handling FROM readings DEDUPLICATE ON input.id MAX TIME 10m PARAMETRIZED BY by_tenant TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor |
      | deduplicator | 3            | PARAMETRIZED BY by_tenant | CREATE DEDUPLICATOR handling FROM readings DEDUPLICATE ON input.id MAX TIME 10m PARAMETRIZED BY by_tenant TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor |
      | reorderer    | 1            | PARAMETRIZED BY by_tenant | CREATE REORDERER handling FROM readings BY input.id MAX TIME 100ms PARAMETRIZED BY by_tenant TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor              |
      | reorderer    | 3            | PARAMETRIZED BY by_tenant | CREATE REORDERER handling FROM readings BY input.id MAX TIME 100ms PARAMETRIZED BY by_tenant TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor              |
      | reingestor   | 1            | UNPARAMETRIZED            | CREATE REINGESTOR handling FROM readings TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor UNPARAMETRIZED                                                   |
      | reingestor   | 3            | UNPARAMETRIZED            | CREATE REINGESTOR handling FROM readings TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor UNPARAMETRIZED                                                   |

  # An ingestor refuses a row before it enters the graph, so its endpoint answers a row its arms
  # rethrow or do not handle at once. Its error relays are unparametrized, as its errors are.
  @error_arms
  Scenario Outline: An ingestor resolves each failed row as the first arm that fits it decides
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, id STRING, handling STRING, divisor I64 );
      CREATE SCHEMA ratio ( tenant STRING, id STRING, ratio I64 );
      CREATE SCHEMA failure ( tenant STRING, id STRING, reason STRING, ratio I64 OPTIONAL );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        tenant string, id string, handling string, divisor integer
      );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY ratios SCHEMA ratio PARAMETRIZED BY by_tenant;
      CREATE RELAY stored SCHEMA failure UNPARAMETRIZED;
      CREATE VHOST edge error-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      """
    When these Plexus statements fail with "error arm 2 (ON CODEC ERROR) can never run, because error arm 1 (ON REJECTED ERROR) above it covers every error it covers and has no WHERE"
      """
      CREATE HTTP ENDPOINT INGESTOR handling
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON REJECTED ERROR RETHROW
        ON CODEC ERROR DROP
        ON GENERAL ERROR LOG;
      """
    And these Plexus statements fail with "ingestor 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: SET leaves required field 'reason' of schema 'failure' unset"
      """
      CREATE HTTP ENDPOINT INGESTOR handling
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO stored SET tenant = input.tenant, id = input.id
        ON GENERAL ERROR LOG;
      """
    And these Plexus statements are executed
      """
      CREATE HTTP ENDPOINT INGESTOR handling
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON EVALUATION ERROR WHERE input.handling = 'stored'
          SEND TO stored SET tenant = input.tenant, id = input.id, reason = error.class
        ON REJECTED ERROR WHERE input.handling = 'dropped' DROP
        ON ANY ERROR WHERE input.handling = 'logged' LOG
        ON EVALUATION ERROR WHERE input.handling = 'rethrown' RETHROW
        ON FAILED ERROR DROP
        ON EVALUATION ERROR WHERE input.handling = 'failing'
          SEND TO stored SET tenant = input.tenant, id = input.id, reason = 'unreachable',
            ratio = 1 / input.divisor
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION ratios_subscription TO ratios;
      CREATE SUBSCRIPTION stored_subscription TO stored;
      START;
      """
    And endpoint request "healthy" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"healthy","handling":"dropped","divisor":5}
      """
    And endpoint request "stored alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"stored-alpha","handling":"stored","divisor":0}
      """
    And endpoint request "dropped beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"dropped-beta","handling":"dropped","divisor":0}
      """
    And endpoint request "stored beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"stored-beta","handling":"stored","divisor":0}
      """
    And endpoint request "rethrown alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"rethrown-alpha","handling":"rethrown","divisor":0}
      """
    Then endpoint request "healthy" answers HTTP 200 with "completed" cause "none"
    And endpoint request "stored alpha" answers HTTP 200 with "completed" cause "none"
    And endpoint request "dropped beta" answers HTTP 200 with "completed" cause "none"
    And endpoint request "stored beta" answers HTTP 200 with "completed" cause "none"
    And endpoint request "rethrown alpha" answers HTTP 400 with "processing_failed" cause "rejected"
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "id":"healthy" | "ratio":2
      "id":"stored-alpha" | "reason":"evaluation" | "tenant":"alpha"
      "id":"stored-beta" | "reason":"evaluation" | "tenant":"beta"
      """
    And the active session observes no server error containing "'handling' message error" within "1s"
    When endpoint request "logged beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"logged-beta","handling":"logged","divisor":0}
      """
    Then endpoint request "logged beta" answers HTTP 200 with "completed" cause "none"
    And within "10s" the active session observes a server error containing
      """
      ingestor 'handling' message error in domain '{{domain}}'
      """
    And the last server error reports the class "evaluation" of the ingestor "handling"
    When endpoint request "failing beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"failing-beta","handling":"failing","divisor":0}
      """
    Then endpoint request "failing beta" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      ingestor 'handling' error arm 6 failed to send to relay 'stored' for message error
      """
    When endpoint request "unhandled beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"unhandled-beta","handling":"unhandled","divisor":0}
      """
    Then endpoint request "unhandled beta" answers HTTP 400 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      ingestor 'handling' message error in domain '{{domain}}'
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The application refuses the one batch it is offered, so the class of that error is the
  # destination's, and its arm reads both the source row and the record the emitter built from it.
  @error_arms
  Scenario Outline: An emitter resolves each failed row as the first arm that fits it decides
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, id STRING, handling STRING, divisor I64 );
      CREATE SCHEMA ratio ( tenant STRING, id STRING, ratio I64 );
      CREATE SCHEMA failure ( tenant STRING, id STRING, reason STRING, ratio I64 OPTIONAL );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        tenant string, id string, handling string, divisor integer
      );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY stored SCHEMA failure PARAMETRIZED BY by_tenant;
      CREATE VHOST edge error-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    And client "app" is connected to the leader node
    When these Plexus statements fail with "error arm 2 (ON UNAVAILABLE ERROR) can never run, because error arm 1 (ON ANY ERROR) above it covers every error it covers and has no WHERE"
      """
      CREATE CLIENT CONSUMER EMITTER handling FROM readings TO SCHEMA ratio
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT tenant, id SET ratio = 10 / input.divisor
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON ANY ERROR RETHROW
        ON UNAVAILABLE ERROR DROP
        ON GENERAL ERROR LOG;
      """
    And these Plexus statements fail with "emitter 'handling' route 'readings' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 2: SET leaves required field 'id' of schema 'failure' unset"
      """
      CREATE CLIENT CONSUMER EMITTER handling FROM readings TO SCHEMA ratio
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT tenant, id SET ratio = 10 / input.divisor
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON LIMIT ERROR DROP
        ON ANY ERROR SEND TO stored SET tenant = input.tenant, reason = error.class
        ON GENERAL ERROR LOG;
      """
    And these Plexus statements are executed
      """
      CREATE CLIENT CONSUMER EMITTER handling FROM readings TO SCHEMA ratio
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT tenant, id SET ratio = 10 / input.divisor
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON REFUSED ERROR WHERE error.operation = 'publish'
          SEND TO stored SET tenant = input.tenant, id = input.id, reason = error.message,
            ratio = partial_output.ratio
        ON EVALUATION ERROR WHERE input.handling = 'stored'
          SEND TO stored SET tenant = input.tenant, id = input.id, reason = error.class
        ON REJECTED ERROR WHERE input.handling = 'dropped' DROP
        ON ANY ERROR WHERE input.handling = 'logged' LOG
        ON EVALUATION ERROR WHERE input.handling = 'rethrown' RETHROW
        ON FAILED ERROR DROP
        ON EVALUATION ERROR WHERE input.handling = 'failing'
          SEND TO stored SET tenant = input.tenant, id = input.id, reason = 'unreachable',
            ratio = 1 / input.divisor
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION stored_subscription TO stored;
      START;
      """
    And client "app" opens consumer "output" on emitter "handling" expecting fields "tenant STRING, id STRING, ratio I64"
    And endpoint request "refused alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"refused-alpha","handling":"none","divisor":5}
      """
    And consumer "output" reads output batch "refused"
    And output batch "refused" is rejected because "application refused"
    And endpoint request "stored alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"stored-alpha","handling":"stored","divisor":0}
      """
    And endpoint request "dropped beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"dropped-beta","handling":"dropped","divisor":0}
      """
    And endpoint request "stored beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"stored-beta","handling":"stored","divisor":0}
      """
    And endpoint request "rethrown alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"rethrown-alpha","handling":"rethrown","divisor":0}
      """
    Then endpoint request "refused alpha" answers HTTP 200 with "completed" cause "none"
    And endpoint request "stored alpha" answers HTTP 200 with "completed" cause "none"
    And endpoint request "dropped beta" answers HTTP 200 with "completed" cause "none"
    And endpoint request "stored beta" answers HTTP 200 with "completed" cause "none"
    And endpoint request "rethrown alpha" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "id":"refused-alpha" | "ratio":2 | application refused
      key={"tenant":"alpha"} | "id":"stored-alpha" | "reason":"evaluation"
      key={"tenant":"beta"} | "id":"stored-beta" | "reason":"evaluation"
      """
    And the active session observes no server error containing "'handling' message error" within "1s"
    When endpoint request "logged beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"logged-beta","handling":"logged","divisor":0}
      """
    Then endpoint request "logged beta" answers HTTP 200 with "completed" cause "none"
    And within "10s" the active session observes a server error containing
      """
      emitter 'handling' message error in domain '{{domain}}'
      """
    And the last server error reports the class "evaluation" of the emitter "handling"
    When endpoint request "failing beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"failing-beta","handling":"failing","divisor":0}
      """
    Then endpoint request "failing beta" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      emitter 'handling' error arm 7 failed to send to relay 'stored' for message error
      """
    When endpoint request "unhandled beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"unhandled-beta","handling":"unhandled","divisor":0}
      """
    Then endpoint request "unhandled beta" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      emitter 'handling' message error in domain '{{domain}}'
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A pair's error is offered with both of its records, and its outcome resolves both sources.
  @error_arms
  Scenario Outline: A correlator resolves each failed pair as the first arm that fits it decides
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA left_reading ( tenant STRING, id STRING, handling STRING, amount I64 );
      CREATE SCHEMA right_reading ( tenant STRING, id STRING, divisor I64 );
      CREATE SCHEMA ratio ( tenant STRING, id STRING, ratio I64 );
      CREATE SCHEMA failure ( tenant STRING, id STRING, reason STRING, divisor I64 );
      CREATE WIRE JSON SCHEMA left_wire MODE STRICT (
        tenant string, id string, handling string, amount integer
      );
      CREATE WIRE JSON SCHEMA right_wire MODE STRICT ( tenant string, id string, divisor integer );
      CREATE WIRE JSON CODEC left_codec FROM WIRE SCHEMA left_wire TO SCHEMA left_reading;
      CREATE WIRE JSON CODEC right_codec FROM WIRE SCHEMA right_wire TO SCHEMA right_reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY left_readings SCHEMA left_reading PARAMETRIZED BY by_tenant;
      CREATE RELAY right_readings SCHEMA right_reading PARAMETRIZED BY by_tenant;
      CREATE RELAY ratios SCHEMA ratio PARAMETRIZED BY by_tenant;
      CREATE RELAY stored SCHEMA failure PARAMETRIZED BY by_tenant;
      CREATE VHOST edge error-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT left_intake ON edge PATH '/left';
      CREATE HTTP ENDPOINT right_intake ON edge PATH '/right';
      CREATE HTTP ENDPOINT INGESTOR left_ingestor
        FROM left_intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING left_codec
        TO left_readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR right_ingestor
        FROM right_intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING right_codec
        TO right_readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    When these Plexus statements fail with "error arm 2 (ON TIMEOUT ERROR) can never run, because error arm 1 (ON FAILED ERROR) above it covers every error it covers and has no WHERE"
      """
      CREATE CORRELATOR handling
        LEFT FROM left_readings RIGHT FROM right_readings
        CORRELATE WHERE left.id = right.id MATCH EARLIEST MAX TIME 2m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO ratios SET tenant = left.tenant, id = left.id, ratio = left.amount / right.divisor
        FLUSH IMMEDIATE
        ON FAILED ERROR LOG
        ON TIMEOUT ERROR DROP;
      """
    And these Plexus statements fail with "correlator 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: SET leaves required fields 'id', 'reason' of schema 'failure' unset"
      """
      CREATE CORRELATOR handling
        LEFT FROM left_readings RIGHT FROM right_readings
        CORRELATE WHERE left.id = right.id MATCH EARLIEST MAX TIME 2m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO ratios SET tenant = left.tenant, id = left.id, ratio = left.amount / right.divisor
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO stored SET tenant = left.tenant, divisor = right.divisor;
      """
    And these Plexus statements are executed
      """
      CREATE CORRELATOR handling
        LEFT FROM left_readings RIGHT FROM right_readings
        CORRELATE WHERE left.id = right.id MATCH EARLIEST MAX TIME 2m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO ratios SET tenant = left.tenant, id = left.id, ratio = left.amount / right.divisor
        FLUSH IMMEDIATE
        ON EVALUATION ERROR WHERE left.handling = 'stored'
          SEND TO stored SET tenant = left.tenant, id = right.id, reason = error.class,
            divisor = right.divisor
        ON REJECTED ERROR WHERE left.handling = 'dropped' DROP
        ON ANY ERROR WHERE left.handling = 'logged' LOG
        ON EVALUATION ERROR WHERE left.handling = 'rethrown' RETHROW
        ON FAILED ERROR DROP
        ON EVALUATION ERROR WHERE left.handling = 'failing'
          SEND TO stored SET tenant = left.tenant, id = left.id, reason = 'unreachable',
            divisor = 1 / right.divisor;
      CREATE SUBSCRIPTION ratios_subscription TO ratios;
      CREATE SUBSCRIPTION stored_subscription TO stored;
      START;
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/left"
      """
      {"tenant":"alpha","id":"healthy","handling":"dropped","amount":10}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/left"
      """
      {"tenant":"beta","id":"stored-beta","handling":"stored","amount":10}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/left"
      """
      {"tenant":"alpha","id":"stored-alpha","handling":"stored","amount":10}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/left"
      """
      {"tenant":"beta","id":"dropped-beta","handling":"dropped","amount":10}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/left"
      """
      {"tenant":"alpha","id":"rethrown-alpha","handling":"rethrown","amount":10}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/right"
      """
      {"tenant":"alpha","id":"healthy","divisor":5}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/right"
      """
      {"tenant":"alpha","id":"rethrown-alpha","divisor":0}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/right"
      """
      {"tenant":"beta","id":"dropped-beta","divisor":0}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/right"
      """
      {"tenant":"alpha","id":"stored-alpha","divisor":0}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/right"
      """
      {"tenant":"beta","id":"stored-beta","divisor":0}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "id":"healthy" | "ratio":2
      key={"tenant":"alpha"} | "id":"stored-alpha" | "reason":"evaluation"
      key={"tenant":"beta"} | "id":"stored-beta" | "reason":"evaluation"
      """
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 4 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="correlator"
      node="handling"
      class="evaluation"
      operation="set"
      """
    And the active session observes no server error containing "'handling' message error" within "1s"
    When http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/left"
      """
      {"tenant":"beta","id":"logged-beta","handling":"logged","amount":10}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/right"
      """
      {"tenant":"beta","id":"logged-beta","divisor":0}
      """
    Then within "10s" the active session observes a server error containing
      """
      correlator 'handling' message error in domain '{{domain}}'
      """
    When http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/left"
      """
      {"tenant":"alpha","id":"failing-alpha","handling":"failing","amount":10}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/right"
      """
      {"tenant":"alpha","id":"failing-alpha","divisor":0}
      """
    Then within "10s" the active session observes a server error containing
      """
      correlator 'handling' error arm 6 failed to send to relay 'stored' for message error
      """
    When http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/left"
      """
      {"tenant":"beta","id":"unhandled-beta","handling":"unhandled","amount":10}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/right"
      """
      {"tenant":"beta","id":"unhandled-beta","divisor":0}
      """
    Then within "10s" the active session observes a server error containing
      """
      correlator 'handling' message error in domain '{{domain}}'
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The route divides by the model's score, which is zero for these features.
  @error_arms
  Scenario Outline: An inferencer resolves each failed row as the first arm that fits it decides
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA reading ( tenant STRING, id STRING, handling STRING, vector <vector_type> );
      CREATE SCHEMA ratio ( ratio F32 );
      CREATE SCHEMA failure ( tenant STRING, id STRING, reason STRING, divisor I64 OPTIONAL );
      CREATE JAQ JSON CODEC reading_codec TO SCHEMA reading
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY ratios SCHEMA ratio PARAMETRIZED BY by_tenant;
      CREATE RELAY stored SCHEMA failure PARAMETRIZED BY by_tenant;
      CREATE VHOST edge error-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    When these Plexus statements fail with "error arm 2 (ON INTERNAL ERROR) can never run, because error arm 1 (ON INTERNAL ERROR) above it covers every error it covers and has no WHERE"
      """
      CREATE INFERENCER handling FROM readings
        USING RESOURCE inference VERSION 1 FILE 'models/simple_score.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO ratios SET ratio = 1 AS F32 / dot(score, score) FLUSH IMMEDIATE
          ON INTERNAL ERROR LOG
          ON INTERNAL ERROR DROP;
      """
    And these Plexus statements fail with "inferencer 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: SET leaves required field 'reason' of schema 'failure' unset"
      """
      CREATE INFERENCER handling FROM readings
        USING RESOURCE inference VERSION 1 FILE 'models/simple_score.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO ratios SET ratio = 1 AS F32 / dot(score, score) FLUSH IMMEDIATE
          ON ANY ERROR SEND TO stored SET tenant = input.tenant, id = input.id;
      """
    And these Plexus statements are executed
      """
      CREATE INFERENCER handling FROM readings
        USING RESOURCE inference VERSION 1 FILE 'models/simple_score.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO ratios SET ratio = 1 AS F32 / dot(score, score) FLUSH IMMEDIATE
          ON EVALUATION ERROR WHERE input.handling = 'stored'
            SEND TO stored SET tenant = input.tenant, id = input.id, reason = error.class
          ON REJECTED ERROR WHERE input.handling = 'dropped' DROP
          ON ANY ERROR WHERE input.handling = 'logged' LOG
          ON EVALUATION ERROR WHERE input.handling = 'rethrown' RETHROW
          ON FAILED ERROR DROP
          ON EVALUATION ERROR WHERE input.handling = 'failing'
            SEND TO stored SET tenant = input.tenant, id = input.id, reason = 'unreachable',
              divisor = 1 / length(input.handling) / (length(input.handling) - 7);
      CREATE SUBSCRIPTION ratios_subscription TO ratios;
      CREATE SUBSCRIPTION stored_subscription TO stored;
      START;
      """
    And endpoint request "healthy" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"healthy","handling":"dropped","vector":[0.5,0.0]}
      """
    And endpoint request "stored alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"stored-alpha","handling":"stored","vector":[0.5,1.0]}
      """
    And endpoint request "dropped beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"dropped-beta","handling":"dropped","vector":[0.5,1.0]}
      """
    And endpoint request "stored beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"stored-beta","handling":"stored","vector":[0.5,1.0]}
      """
    And endpoint request "rethrown alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"rethrown-alpha","handling":"rethrown","vector":[0.5,1.0]}
      """
    Then endpoint request "healthy" answers HTTP 200 with "completed" cause "none"
    And endpoint request "stored alpha" answers HTTP 200 with "completed" cause "none"
    And endpoint request "dropped beta" answers HTTP 200 with "completed" cause "none"
    And endpoint request "stored beta" answers HTTP 200 with "completed" cause "none"
    And endpoint request "rethrown alpha" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "ratio":4.0
      key={"tenant":"alpha"} | "id":"stored-alpha" | "reason":"evaluation"
      key={"tenant":"beta"} | "id":"stored-beta" | "reason":"evaluation"
      """
    And the active session observes no server error containing "'handling' message error" within "1s"
    When endpoint request "logged beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"logged-beta","handling":"logged","vector":[0.5,1.0]}
      """
    Then endpoint request "logged beta" answers HTTP 200 with "completed" cause "none"
    And within "10s" the active session observes a server error containing
      """
      inferencer 'handling' message error in domain '{{domain}}'
      """
    When endpoint request "failing beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"failing-beta","handling":"failing","vector":[0.5,1.0]}
      """
    Then endpoint request "failing beta" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      inferencer 'handling' error arm 6 failed to send to relay 'stored' for message error
      """
    When endpoint request "unhandled beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"unhandled-beta","handling":"unhandled","vector":[0.5,1.0]}
      """
    Then endpoint request "unhandled beta" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      inferencer 'handling' message error in domain '{{domain}}'
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | vector_type   | tensor_type       |
      | 1            | ARRAY<F32, 2> | DENSE TENSOR<F32> |
      | 3            | ARRAY<F32, 2> | DENSE TENSOR<F32> |

  # The guest reports the first row of a batch as a message error when its value is -100, which is a
  # refusal, so each row is posted once the row before it is answered.
  @error_arms
  Scenario Outline: A WASM processor resolves each row its guest refuses as the first arm that fits it decides
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_error_arms;
      UPLOAD RESOURCE wasm_error_arms VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( value I32, tenant STRING, id STRING, handling STRING );
      CREATE SCHEMA filtered ( value I32 );
      CREATE SCHEMA failure ( tenant STRING, id STRING, reason STRING, value I32 OPTIONAL );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        value integer, tenant string, id string, handling string
      );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY filtered SCHEMA filtered PARAMETRIZED BY by_tenant;
      CREATE RELAY stored SCHEMA failure PARAMETRIZED BY by_tenant;
      CREATE VHOST edge error-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    And these Plexus statements fail with "error arm 2 (ON REFUSED ERROR) can never run, because error arm 1 (ON REJECTED ERROR) above it covers every error it covers and has no WHERE"
      """
      CREATE WASM PROCESSOR handling FROM readings
        USING RESOURCE wasm_error_arms VERSION 1 FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered SET value = value
        ON REJECTED ERROR LOG
        ON REFUSED ERROR DROP
        ON GLOBAL ERROR LOG;
      """
    And these Plexus statements fail with "wasm_processor 'handling' route 'filtered' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: SET leaves required field 'tenant' of schema 'failure' unset"
      """
      CREATE WASM PROCESSOR handling FROM readings
        USING RESOURCE wasm_error_arms VERSION 1 FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered SET value = value
        ON ANY ERROR SEND TO stored SET id = input.id, reason = error.message, value = input.value
        ON GLOBAL ERROR LOG;
      """
    And these Plexus statements are executed
      """
      CREATE WASM PROCESSOR handling FROM readings
        USING RESOURCE wasm_error_arms VERSION 1 FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered SET value = value
        ON REFUSED ERROR WHERE input.handling = 'stored' AND error.operation = 'wasm'
          SEND TO stored SET tenant = input.tenant, id = input.id, reason = error.message,
            value = input.value
        ON REJECTED ERROR WHERE input.handling = 'dropped' DROP
        ON ANY ERROR WHERE input.handling = 'logged' LOG
        ON REFUSED ERROR WHERE input.handling = 'rethrown' RETHROW
        ON FAILED ERROR DROP
        ON REFUSED ERROR WHERE input.handling = 'failing'
          SEND TO stored SET tenant = input.tenant, id = input.id, reason = 'unreachable',
            value = input.value / (input.value + 100 AS I32)
        ON GLOBAL ERROR LOG;
      CREATE SUBSCRIPTION stored_subscription TO stored;
      START;
      """
    And endpoint request "stored alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"value":-100,"tenant":"alpha","id":"stored-alpha","handling":"stored"}
      """
    Then endpoint request "stored alpha" answers HTTP 200 with "completed" cause "none"
    When endpoint request "dropped beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"value":-100,"tenant":"beta","id":"dropped-beta","handling":"dropped"}
      """
    Then endpoint request "dropped beta" answers HTTP 200 with "completed" cause "none"
    When endpoint request "rethrown alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"value":-100,"tenant":"alpha","id":"rethrown-alpha","handling":"rethrown"}
      """
    Then endpoint request "rethrown alpha" answers HTTP 503 with "processing_failed" cause "rejected"
    When endpoint request "stored beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"value":-100,"tenant":"beta","id":"stored-beta","handling":"stored"}
      """
    Then endpoint request "stored beta" answers HTTP 200 with "completed" cause "none"
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "id":"stored-alpha" | guest message error for value -100
      key={"tenant":"beta"} | "id":"stored-beta" | guest message error for value -100
      """
    And the active session observes no server error containing "'handling' message error" within "1s"
    When endpoint request "logged beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"value":-100,"tenant":"beta","id":"logged-beta","handling":"logged"}
      """
    Then endpoint request "logged beta" answers HTTP 200 with "completed" cause "none"
    And within "10s" the active session observes a server error containing
      """
      wasm_processor 'handling' message error in domain '{{domain}}': guest message error for value -100
      """
    When endpoint request "failing beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"value":-100,"tenant":"beta","id":"failing-beta","handling":"failing"}
      """
    Then endpoint request "failing beta" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      wasm_processor 'handling' error arm 6 failed to send to relay 'stored' for message error
      """
    When endpoint request "unhandled alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"value":-100,"tenant":"alpha","id":"unhandled-alpha","handling":"unhandled"}
      """
    Then endpoint request "unhandled alpha" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      wasm_processor 'handling' message error in domain '{{domain}}': guest message error for value -100
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A window's result has no single input row, so its arms read what the window built before the
  # route's WHERE failed for it. The window confirmed each reading when it admitted it, so every
  # request completes, and how an arm ends a failed result never reaches the readings' source.
  @error_arms
  Scenario Outline: A window processor resolves each failed result as the first arm that fits it decides
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, id STRING, handling STRING, divisor I64 );
      CREATE SCHEMA result ( id STRING, handling STRING, divisor I64 );
      CREATE SCHEMA failure ( id STRING, reason STRING, ratio I64 OPTIONAL );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        tenant string, id string, handling string, divisor integer
      );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY results SCHEMA result PARAMETRIZED BY by_tenant;
      CREATE RELAY stored SCHEMA failure PARAMETRIZED BY by_tenant;
      CREATE VHOST edge error-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    When these Plexus statements fail with "error arm 2 (ON EVALUATION ERROR) can never run, because error arm 1 (ON EVALUATION ERROR) above it covers every error it covers and has no WHERE"
      """
      CREATE WINDOW PROCESSOR handling FROM readings
        WIDTH 1 MESSAGES STEP 1 MESSAGES PARAMETRIZED BY by_tenant
        TO results
          SET id = FIRST(input.id), handling = FIRST(input.handling), divisor = FIRST(input.divisor)
          WHERE 10 / divisor > 0
          ON EVALUATION ERROR DROP
          ON EVALUATION ERROR WHERE partial_output.handling = 'stored' LOG;
      """
    And these Plexus statements fail with "window_processor 'handling' route 'results' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: SET leaves required field 'id' of schema 'failure' unset"
      """
      CREATE WINDOW PROCESSOR handling FROM readings
        WIDTH 1 MESSAGES STEP 1 MESSAGES PARAMETRIZED BY by_tenant
        TO results
          SET id = FIRST(input.id), handling = FIRST(input.handling), divisor = FIRST(input.divisor)
          WHERE 10 / divisor > 0
          ON ANY ERROR SEND TO stored SET reason = error.class;
      """
    And these Plexus statements are executed
      """
      CREATE WINDOW PROCESSOR handling FROM readings
        WIDTH 1 MESSAGES STEP 1 MESSAGES PARAMETRIZED BY by_tenant
        TO results
          SET id = FIRST(input.id), handling = FIRST(input.handling), divisor = FIRST(input.divisor)
          WHERE 10 / divisor > 0
          ON EVALUATION ERROR WHERE partial_output.handling = 'stored'
            SEND TO stored SET id = coalesce(partial_output.id, ''), reason = error.class
          ON REJECTED ERROR WHERE partial_output.handling = 'dropped' DROP
          ON ANY ERROR WHERE partial_output.handling = 'logged' LOG
          ON EVALUATION ERROR WHERE partial_output.handling = 'rethrown' RETHROW
          ON FAILED ERROR DROP
          ON EVALUATION ERROR WHERE partial_output.handling = 'failing'
            SEND TO stored SET id = coalesce(partial_output.id, ''), reason = 'unreachable',
              ratio = 1 / partial_output.divisor;
      CREATE SUBSCRIPTION results_subscription TO results;
      CREATE SUBSCRIPTION stored_subscription TO stored;
      START;
      """
    And endpoint request "healthy" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"healthy","handling":"dropped","divisor":5}
      """
    And endpoint request "stored beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"stored-beta","handling":"stored","divisor":0}
      """
    And endpoint request "rethrown alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"rethrown-alpha","handling":"rethrown","divisor":0}
      """
    And endpoint request "dropped beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"dropped-beta","handling":"dropped","divisor":0}
      """
    And endpoint request "stored alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"stored-alpha","handling":"stored","divisor":0}
      """
    Then endpoint request "healthy" answers HTTP 200 with "completed" cause "none"
    And endpoint request "stored beta" answers HTTP 200 with "completed" cause "none"
    And endpoint request "rethrown alpha" answers HTTP 200 with "completed" cause "none"
    And endpoint request "dropped beta" answers HTTP 200 with "completed" cause "none"
    And endpoint request "stored alpha" answers HTTP 200 with "completed" cause "none"
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "id":"healthy" | "divisor":5
      key={"tenant":"alpha"} | "id":"stored-alpha" | "reason":"evaluation"
      key={"tenant":"beta"} | "id":"stored-beta" | "reason":"evaluation"
      """
    And the active session observes no server error containing "'handling' message error" within "1s"
    When endpoint request "logged beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"logged-beta","handling":"logged","divisor":0}
      """
    Then endpoint request "logged beta" answers HTTP 200 with "completed" cause "none"
    And within "10s" the active session observes a server error containing
      """
      window_processor 'handling' message error in domain '{{domain}}'
      """
    When endpoint request "failing alpha" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"failing-alpha","handling":"failing","divisor":0}
      """
    Then endpoint request "failing alpha" answers HTTP 200 with "completed" cause "none"
    And within "10s" the active session observes a server error containing
      """
      window_processor 'handling' error arm 6 failed to send to relay 'stored' for message error
      """
    When endpoint request "unhandled beta" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"unhandled-beta","handling":"unhandled","divisor":0}
      """
    Then endpoint request "unhandled beta" answers HTTP 200 with "completed" cause "none"
    And within "10s" the active session observes a server error containing
      """
      window_processor 'handling' message error in domain '{{domain}}'
      """
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 7 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="window_processor"
      node="handling"
      class="evaluation"
      operation="route_where"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @error_arms @window_result_error
  Scenario Outline: A failed window calculation keeps the branch's readings for the next result
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (tenant STRING, value I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA total_result (total I64);
      CREATE SCHEMA ratio_result (ratio I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant STRING, value INTEGER);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY totals SCHEMA total_result PARAMETRIZED BY by_tenant;
      CREATE RELAY ratios SCHEMA ratio_result PARAMETRIZED BY by_tenant;
      CREATE VHOST edge window-result-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT acknowledged ON edge PATH '/ack';
      CREATE HTTP ENDPOINT unacknowledged ON edge PATH '/no-ack';
      CREATE HTTP ENDPOINT INGESTOR ack_readings
        FROM acknowledged MODE ACK MAX 8 ACK TIMEOUT 1m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR no_ack_readings
        FROM unacknowledged MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR rolling_readings FROM readings
        WIDTH 2 MESSAGES STEP 1 MESSAGES PARAMETRIZED BY by_tenant
        TO ratios SET ratio = 100 / SUM(input.value)
          ON EVALUATION ERROR RETHROW
        TO totals SET total = SUM(input.value);
      CREATE SUBSCRIPTION watch_totals TO totals;
      CREATE SUBSCRIPTION watch_ratios TO ratios;
      START;
      """
    And client "reader" is connected to node "node-1"
    When endpoint request "alpha first" is posted on node "node-1" host "window-result-{{test_id}}.example.com" path "/ack"
      """
      {"tenant":"alpha","value":-5}
      """
    And endpoint request "beta first" is posted on node "node-1" host "window-result-{{test_id}}.example.com" path "/ack"
      """
      {"tenant":"beta","value":10}
      """
    Then within "30s" client "reader" sees window "rolling_readings" hold 2 rows
    When endpoint request "alpha second" is posted on node "node-1" host "window-result-{{test_id}}.example.com" path "/ack"
      """
      {"tenant":"alpha","value":5}
      """
    And endpoint request "beta second" is posted on node "node-1" host "window-result-{{test_id}}.example.com" path "/ack"
      """
      {"tenant":"beta","value":10}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "total":0
      key={"tenant":"beta"} | "total":20
      key={"tenant":"beta"} | "ratio":5
      """
    When http payload is posted to node "node-1" with host "window-result-{{test_id}}.example.com" path "/no-ack"
      """
      {"tenant":"alpha","value":15}
      """
    And http payload is posted to node "node-1" with host "window-result-{{test_id}}.example.com" path "/no-ack"
      """
      {"tenant":"beta","value":15}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "total":20
      key={"tenant":"alpha"} | "ratio":5
      key={"tenant":"beta"} | "total":25
      key={"tenant":"beta"} | "ratio":4
      """
    And endpoint request "alpha first" answers HTTP 200 with "completed" cause "none"
    And endpoint request "alpha second" answers HTTP 200 with "completed" cause "none"
    And endpoint request "beta first" answers HTTP 200 with "completed" cause "none"
    And endpoint request "beta second" answers HTTP 200 with "completed" cause "none"
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 1 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="window_processor"
      node="rolling_readings"
      class="evaluation"
      operation="window"
      """
    And the active session observes no server error containing "'rolling_readings'" within "1s"
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @error_arms @window_result_error
  Scenario Outline: A failed window result is reported <policy> without losing the next result
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (value I64);
      CREATE SCHEMA ratio_result (total I64, ratio I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (value INTEGER);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY ratios SCHEMA ratio_result UNPARAMETRIZED;
      CREATE VHOST edge window-result-report-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR source
        FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR ratio_window FROM readings
        WIDTH 2 MESSAGES STEP 1 MESSAGES UNPARAMETRIZED
        TO ratios SET total = SUM(input.value), ratio = 100 / SUM(input.value)
          <arm>;
      CREATE SUBSCRIPTION watch_ratios TO ratios;
      START;
      """
    And client "reader" is connected to node "node-1"
    When http payload is posted to node "node-1" with host "window-result-report-{{test_id}}.example.com" path "/readings"
      """
      {"value":-5}
      """
    And http payload is posted to node "node-1" with host "window-result-report-{{test_id}}.example.com" path "/readings"
      """
      {"value":5}
      """
    Then within "10s" the active session observes a server error containing
      """
      window_processor 'ratio_window' message error in domain '{{domain}}'
      """
    And the last server error reports the class "evaluation" of the window_processor "ratio_window"
    When http payload is posted to node "node-1" with host "window-result-report-{{test_id}}.example.com" path "/readings"
      """
      {"value":15}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "ratio":5
      """
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 1 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="window_processor"
      node="ratio_window"
      class="evaluation"
      operation="window"
      """
    And the active session observes no server error containing "'ratio_window'" within "1s"

    Examples:
      | cluster_size | policy                                     | arm                                                                                     |
      | 1            | by LOG when the earlier total is available | ON EVALUATION ERROR WHERE partial_output.total = 0 LOG RETHROW ON EVALUATION ERROR DROP |
      | 3            | when no rule matches                       | ON LIMIT ERROR DROP                                                                     |

  @error_arms @window_admission
  Scenario Outline: A failed window argument refuses only the reading that raised it
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (value I64);
      CREATE SCHEMA result (adjusted_total I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (value INTEGER);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY results SCHEMA result UNPARAMETRIZED;
      CREATE VHOST edge window-arg-error-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR source
        FROM intake MODE ACK MAX 8 ACK TIMEOUT 1m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR adjusted_window FROM readings
        WIDTH 2 MESSAGES STEP 2 MESSAGES UNPARAMETRIZED
        TO results SET adjusted_total = SUM(120 / input.value);
      CREATE SUBSCRIPTION watch_results TO results;
      START;
      """
    And client "reader" is connected to node "node-1"
    When endpoint request "first valid reading" is posted on node "node-1" host "window-arg-error-{{test_id}}.example.com" path "/readings"
      """
      {"value":10}
      """
    Then within "30s" client "reader" sees window "adjusted_window" hold 1 rows
    When endpoint request "zero reading" is posted on node "node-1" host "window-arg-error-{{test_id}}.example.com" path "/readings"
      """
      {"value":0}
      """
    Then endpoint request "zero reading" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      window processor 'adjusted_window' aggregate input failed
      """
    And the last server error reports the class "evaluation" of the window_processor "adjusted_window"
    And within "30s" client "reader" sees window "adjusted_window" hold 1 rows
    When endpoint request "second valid reading" is posted on node "node-1" host "window-arg-error-{{test_id}}.example.com" path "/readings"
      """
      {"value":30}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "adjusted_total":16
      """
    And endpoint request "first valid reading" answers HTTP 200 with "completed" cause "none"
    And endpoint request "second valid reading" answers HTTP 200 with "completed" cause "none"
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 1 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="window_processor"
      node="adjusted_window"
      class="evaluation"
      operation="window"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A generator has no input row either; its arms read the state it generates from. It generates on
  # its own cadence, so the scenario moves one branch from one handling to the next.
  @error_arms
  Scenario Outline: A generator resolves each failed row as the first arm that fits it decides
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA source ( tenant STRING, handling STRING, divisor I64 );
      CREATE SCHEMA ratio ( handling STRING, ratio I64 );
      CREATE SCHEMA failure ( handling STRING, reason STRING, ratio I64 OPTIONAL );
      CREATE WIRE JSON SCHEMA source_wire MODE STRICT (
        tenant string, handling string, divisor integer
      );
      CREATE WIRE JSON CODEC source_codec FROM WIRE SCHEMA source_wire TO SCHEMA source;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY sources SCHEMA source PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY ratios SCHEMA ratio PARAMETRIZED BY by_tenant;
      CREATE RELAY stored SCHEMA failure PARAMETRIZED BY by_tenant;
      CREATE VHOST edge error-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/sources';
      CREATE HTTP ENDPOINT INGESTOR source_ingestor
        FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING source_codec
        TIMESTAMP NOW
        TO sources INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    When these Plexus statements fail with "error arm 3 (ON THROTTLED ERROR) can never run, because error arm 2 (ON FAILED ERROR) above it covers every error it covers and has no WHERE"
      """
      CREATE GENERATOR handling USING MATERIALIZED STATE sources EACH 100ms
        PARAMETRIZED BY by_tenant
        TO ratios
          SET handling = relay_state.sources.handling, ratio = 10 / relay_state.sources.divisor
          FLUSH IMMEDIATE
          ON EVALUATION ERROR DROP
          ON FAILED ERROR LOG
          ON THROTTLED ERROR DROP;
      """
    And these Plexus statements fail with "generator 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: SET leaves required fields 'handling', 'reason' of schema 'failure' unset"
      """
      CREATE GENERATOR handling USING MATERIALIZED STATE sources EACH 100ms
        PARAMETRIZED BY by_tenant
        TO ratios
          SET handling = relay_state.sources.handling, ratio = 10 / relay_state.sources.divisor
          FLUSH IMMEDIATE
          ON ANY ERROR SEND TO stored SET ratio = partial_output.ratio;
      """
    And these Plexus statements are executed
      """
      CREATE GENERATOR handling USING MATERIALIZED STATE sources EACH 100ms
        PARAMETRIZED BY by_tenant
        TO ratios
          SET handling = relay_state.sources.handling, ratio = 10 / relay_state.sources.divisor
          FLUSH IMMEDIATE
          ON EVALUATION ERROR WHERE relay_state.sources.handling = 'stored'
            SEND TO stored SET handling = relay_state.sources.handling, reason = error.class
          ON REJECTED ERROR WHERE relay_state.sources.handling = 'dropped' DROP
          ON ANY ERROR WHERE relay_state.sources.handling = 'logged' LOG
          ON EVALUATION ERROR WHERE relay_state.sources.handling = 'rethrown' RETHROW
          ON FAILED ERROR DROP
          ON EVALUATION ERROR WHERE relay_state.sources.handling = 'failing'
            SEND TO stored SET handling = 'failing', reason = 'unreachable',
              ratio = 1 / relay_state.sources.divisor;
      CREATE SUBSCRIPTION ratios_subscription TO ratios;
      CREATE SUBSCRIPTION stored_subscription TO stored;
      START;
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/sources"
      """
      {"tenant":"beta","handling":"rethrown","divisor":0}
      """
    And http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/sources"
      """
      {"tenant":"alpha","handling":"stored","divisor":0}
      """
    Then within "10s" the relay subscription receives a payload
      """
      "handling":"stored","reason":"evaluation"
      """
    And the last relay subscription payload contains key fragment '{"tenant":"alpha"}'
    When http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/sources"
      """
      {"tenant":"alpha","handling":"dropped","divisor":0}
      """
    Then the active session observes no server error containing "'handling' message error" within "1s"
    When http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/sources"
      """
      {"tenant":"alpha","handling":"failing","divisor":0}
      """
    Then within "10s" the active session observes a server error containing
      """
      generator 'handling' error arm 6 failed to send to relay 'stored' for message error
      """
    When http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/sources"
      """
      {"tenant":"alpha","handling":"logged","divisor":0}
      """
    Then within "10s" the active session observes a server error containing
      """
      generator 'handling' message error in domain '{{domain}}'
      """
    And the last server error reports the class "evaluation" of the generator "handling"
    When http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/sources"
      """
      {"tenant":"alpha","handling":"healthy","divisor":5}
      """
    Then within "10s" the relay subscription receives a payload
      """
      "handling":"healthy","ratio":2
      """
    When http payload is posted to node "node-1" with host "error-arms-{{test_id}}.example.com" path "/sources"
      """
      {"tenant":"beta","handling":"unhandled","divisor":0}
      """
    Then within "10s" the active session observes a server error containing
      """
      generator 'handling' message error in domain '{{domain}}'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # What an arm's SET must set is decided by the schema of the relay it sends to, so it is checked
  # when the arm is written and again whenever that relay or its schema changes.
  @error_arms
  Scenario Outline: A record that can never be built is refused before its statement is stored
    Given entity gate deadline is configured as "30s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( id STRING, divisor I64 );
      CREATE SCHEMA ratio ( id STRING, ratio I64 );
      CREATE SCHEMA failure ( id STRING, reason STRING, ratio I64 OPTIONAL );
      CREATE SCHEMA audited_failure ( id STRING, reason STRING, ratio I64 OPTIONAL, auditor STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( id string, divisor integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY ratios SCHEMA ratio UNPARAMETRIZED;
      CREATE RELAY stored SCHEMA failure UNPARAMETRIZED;
      CREATE VHOST edge error-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    When these Plexus statements fail with "junction 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: SET leaves required field 'reason' of schema 'failure' unset"
      """
      CREATE JUNCTION handling FROM readings UNPARAMETRIZED
        TO ratios INHERIT id SET ratio = 10 / input.divisor FLUSH IMMEDIATE
        ON ANY ERROR SEND TO stored SET id = input.id;
      """
    # A misspelled field is refused by its own name, not only by the one it leaves unset.
    And these Plexus statements fail with "junction 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: unknown_set: SET field 'raeson' is not declared in the output schema"
      """
      CREATE JUNCTION handling FROM readings UNPARAMETRIZED
        TO ratios INHERIT id SET ratio = 10 / input.divisor FLUSH IMMEDIATE
        ON ANY ERROR SEND TO stored SET id = input.id, raeson = error.class;
      """
    # A field is unset until its own assignment runs, so no record is built from its value before.
    And these Plexus statements fail with "junction 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: null_for_required_field: SET field 'id' may be null but the output field is required"
      """
      CREATE JUNCTION handling FROM readings UNPARAMETRIZED
        TO ratios INHERIT id SET ratio = 10 / input.divisor FLUSH IMMEDIATE
        ON ANY ERROR SEND TO stored SET id = reason, reason = error.class;
      """
    And these Plexus statements are executed
      """
      CREATE JUNCTION handling FROM readings UNPARAMETRIZED
        TO ratios INHERIT id SET ratio = 10 / input.divisor FLUSH IMMEDIATE
        ON ANY ERROR SEND TO stored SET id = input.id, reason = concat(id, ' ', error.class);
      CREATE SUBSCRIPTION stored_subscription TO stored;
      START;
      """
    And endpoint request "stored" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-1","divisor":0}
      """
    Then endpoint request "stored" answers HTTP 200 with "completed" cause "none"
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"r-1" | "reason":"r-1 evaluation"
      """
    And the last relay subscription payload does not contain "ratio"
    When these Plexus statements fail with "junction 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: SET leaves required field 'auditor' of schema 'failure' unset"
      """
      ALTER SCHEMA failure ADD FIELD auditor STRING;
      """
    And these Plexus statements fail with "junction 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: SET leaves required field 'ratio' of schema 'failure' unset"
      """
      ALTER SCHEMA failure ALTER FIELD ratio DROP OPTIONAL;
      """
    And these Plexus statements fail with "junction 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: SET leaves required field 'auditor' of schema 'audited_failure' unset"
      """
      ALTER RELAY stored SET SCHEMA audited_failure;
      """
    And these Plexus statements are executed
      """
      ALTER SCHEMA failure ADD FIELD note STRING OPTIONAL;
      BEGIN;
      ALTER RELAY stored SET SCHEMA audited_failure;
      ALTER JUNCTION handling ALTER ROUTE TO ratios REPLACE ON ERROR 1
        ON ANY ERROR SEND TO stored SET id = input.id, reason = error.class, auditor = error.node;
      COMMIT;
      CREATE SUBSCRIPTION audited_subscription TO stored;
      """
    And endpoint request "audited" is posted on node "node-1" host "error-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-2","divisor":0}
      """
    Then endpoint request "audited" answers HTTP 200 with "completed" cause "none"
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"r-2" | "reason":"evaluation" | "auditor":"handling"
      """
    And the last relay subscription payload does not contain "ratio"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
