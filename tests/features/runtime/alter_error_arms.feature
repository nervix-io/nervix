Feature: Altering error arms
  The error arms of a route are numbered from 1 in the order it writes them, and DESCRIBE shows every
  arm with its number. ALTER adds, drops and replaces single arms by that number inside ALTER ROUTE
  TO, or directly on an emitter, and replaces or removes the whole list. A position outside the list
  is refused, and the resulting list is validated as the CREATE that writes it would be.

  @error_arms @alter_error_arms
  Scenario Outline: The arms of a running <kind> are altered by position
    Given entity gate deadline is configured as "30s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( id STRING, handling STRING, divisor I64 );
      CREATE SCHEMA handling_key (id STRING);
      CREATE SCHEMA ratio ( id STRING, ratio I64 );
      CREATE SCHEMA failure ( id STRING, reason STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        id string, handling string, divisor integer
      );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY ratios SCHEMA ratio UNPARAMETRIZED;
      CREATE RELAY stored SCHEMA failure UNPARAMETRIZED;
      CREATE VHOST edge alter-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      <create>
        ON VALIDATION ERROR DROP
        ON ANY ERROR RETHROW
        <tail>;
      START;
      """
    When endpoint request "rethrown first" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-1","handling":"dropped","divisor":0}
      """
    Then endpoint request "rethrown first" answers HTTP 503 with "processing_failed" cause "rejected"
    When these Plexus statements are executed
      """
      <alter> ADD ON EVALUATION ERROR WHERE input.handling = 'dropped' DROP AT 1;
      <describe>;
      """
    Then the last command output contains
      """
      error arm 1: ON EVALUATION ERROR WHERE input.handling = 'dropped' DROP
      """
    And the last command output contains
      """
      error arm 2: ON VALIDATION ERROR DROP
      """
    And the last command output contains
      """
      error arm 3: ON ANY ERROR RETHROW
      """
    When endpoint request "dropped" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-2","handling":"dropped","divisor":0}
      """
    And endpoint request "rethrown second" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-3","handling":"stored","divisor":0}
      """
    Then endpoint request "dropped" answers HTTP 200 with "completed" cause "none"
    And endpoint request "rethrown second" answers HTTP 503 with "processing_failed" cause "rejected"
    When these Plexus statements fail with "error arm 4 (ON LIMIT ERROR) can never run, because error arm 3 (ON ANY ERROR) above it covers every error it covers and has no WHERE"
      """
      <alter> ADD ON LIMIT ERROR DROP;
      """
    And these Plexus statements fail with "3 error arms are written, so there is no error arm 4"
      """
      <alter> DROP ON ERROR 4;
      """
    And these Plexus statements fail with "3 error arms are written, so there is no error arm 9"
      """
      <alter> REPLACE ON ERROR 9 ON LIMIT ERROR DROP;
      """
    And these Plexus statements fail with "3 error arms are written, so an error arm cannot be added at position 5"
      """
      <alter> ADD ON LIMIT ERROR DROP AT 5;
      """
    And these Plexus statements fail with "<owner> in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 2: SET leaves required field 'reason' of schema 'failure' unset"
      """
      <alter> ADD ON LIMIT ERROR SEND TO stored SET id = input.id AT 2;
      """
    And these Plexus statements fail with "<owner> in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 3: SET leaves required field 'id' of schema 'failure' unset"
      """
      <alter> REPLACE ON ERROR 3 ON ANY ERROR SEND TO stored SET reason = error.class;
      """
    And these Plexus statements fail with "<owner> in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: SET leaves required field 'reason' of schema 'failure' unset"
      """
      <alter> SET ON ANY ERROR SEND TO stored SET id = input.id;
      """
    And these Plexus statements are executed
      """
      <alter> REPLACE ON ERROR 3 ON EVALUATION ERROR WHERE input.handling = 'stored'
        SEND TO stored SET id = input.id, reason = error.class;
      <alter> ADD ON ANY ERROR WHERE input.handling = 'logged' LOG;
      <alter> DROP ON ERROR 2;
      <describe>;
      """
    Then the last command output contains
      """
      error arm 1: ON EVALUATION ERROR WHERE input.handling = 'dropped' DROP
      """
    And the last command output contains
      """
      error arm 2: ON EVALUATION ERROR WHERE input.handling = 'stored' SEND TO stored SET id = input.id, reason = error.class
      """
    And the last command output contains
      """
      error arm 3: ON ANY ERROR WHERE input.handling = 'logged' LOG
      """
    When these Plexus statements are executed
      """
      CREATE SUBSCRIPTION stored_subscription TO stored;
      """
    And endpoint request "stored" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-4","handling":"stored","divisor":0}
      """
    And endpoint request "logged" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-5","handling":"logged","divisor":0}
      """
    Then endpoint request "stored" answers HTTP 200 with "completed" cause "none"
    And endpoint request "logged" answers HTTP 200 with "completed" cause "none"
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"r-4" | "reason":"evaluation"
      """
    And within "10s" the active session observes a server error containing
      """
      <kind> 'handling' message error in domain '{{domain}}'
      """
    When these Plexus statements are executed
      """
      <alter> SET ON FAILED ERROR LOG RETHROW ON REJECTED ERROR DROP;
      <describe>;
      """
    Then the last command output contains
      """
      error arm 1: ON FAILED ERROR LOG RETHROW
      """
    And the last command output contains
      """
      error arm 2: ON REJECTED ERROR DROP
      """
    And the last command output does not contain
      """
      error arm 3
      """
    When endpoint request "dropped last" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-6","handling":"stored","divisor":0}
      """
    Then endpoint request "dropped last" answers HTTP 200 with "completed" cause "none"
    When these Plexus statements are executed
      """
      <alter> DROP ON ERROR;
      <describe>;
      """
    Then the last command output contains
      """
      error arms: none
      """
    When these Plexus statements fail with "no error arm is written, so there is none to drop"
      """
      <alter> DROP ON ERROR;
      """
    And these Plexus statements are executed
      """
      CREATE SUBSCRIPTION ratios_subscription TO ratios;
      """
    And endpoint request "unhandled" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-7","handling":"dropped","divisor":0}
      """
    Then endpoint request "unhandled" answers HTTP 503 with "processing_failed" cause "rejected"
    And within "10s" the active session observes a server error containing
      """
      <kind> 'handling' message error in domain '{{domain}}'
      """

    Examples:
      | kind         | cluster_size | owner                                  | create                                                                                                                                                                                                                                   | tail | alter                                             | describe                       |
      | junction     | 1            | junction 'handling' route 'ratios'     | CREATE JUNCTION handling FROM readings UNPARAMETRIZED TO ratios INHERIT id SET ratio = 10 / input.divisor FLUSH IMMEDIATE                                                                                                                |      | ALTER JUNCTION handling ALTER ROUTE TO ratios     | DESCRIBE JUNCTION handling     |
      | junction     | 3            | junction 'handling' route 'ratios'     | CREATE JUNCTION handling FROM readings UNPARAMETRIZED TO ratios INHERIT id SET ratio = 10 / input.divisor FLUSH IMMEDIATE                                                                                                                |      | ALTER JUNCTION handling ALTER ROUTE TO ratios     | DESCRIBE JUNCTION handling     |
      | deduplicator | 1            | deduplicator 'handling' route 'ratios' | CREATE DEDUPLICATOR handling FROM readings DEDUPLICATE ON SCHEMA handling_key INHERIT id MAX TIME 10m UNPARAMETRIZED TO ratios INHERIT id SET ratio = 10 / input.divisor FLUSH IMMEDIATE                                                 |      | ALTER DEDUPLICATOR handling ALTER ROUTE TO ratios | DESCRIBE DEDUPLICATOR handling |
      | deduplicator | 3            | deduplicator 'handling' route 'ratios' | CREATE DEDUPLICATOR handling FROM readings DEDUPLICATE ON SCHEMA handling_key INHERIT id MAX TIME 10m UNPARAMETRIZED TO ratios INHERIT id SET ratio = 10 / input.divisor FLUSH IMMEDIATE                                                 |      | ALTER DEDUPLICATOR handling ALTER ROUTE TO ratios | DESCRIBE DEDUPLICATOR handling |
      | reorderer    | 1            | reorderer 'handling' route 'ratios'    | CREATE REORDERER handling FROM readings BY input.id MAX TIME 100ms UNPARAMETRIZED TO ratios INHERIT id SET ratio = 10 / input.divisor FLUSH IMMEDIATE                                                                                    |      | ALTER REORDERER handling ALTER ROUTE TO ratios    | DESCRIBE REORDERER handling    |
      | reorderer    | 3            | reorderer 'handling' route 'ratios'    | CREATE REORDERER handling FROM readings BY input.id MAX TIME 100ms UNPARAMETRIZED TO ratios INHERIT id SET ratio = 10 / input.divisor FLUSH IMMEDIATE                                                                                    |      | ALTER REORDERER handling ALTER ROUTE TO ratios    | DESCRIBE REORDERER handling    |
      | reingestor   | 1            | reingestor 'handling' route 'ratios'   | CREATE REINGESTOR handling FROM readings TO ratios INHERIT id SET ratio = 10 / input.divisor UNPARAMETRIZED FLUSH IMMEDIATE                                                                                                              |      | ALTER REINGESTOR handling ALTER ROUTE TO ratios   | DESCRIBE REINGESTOR handling   |
      | reingestor   | 3            | reingestor 'handling' route 'ratios'   | CREATE REINGESTOR handling FROM readings TO ratios INHERIT id SET ratio = 10 / input.divisor UNPARAMETRIZED FLUSH IMMEDIATE                                                                                                              |      | ALTER REINGESTOR handling ALTER ROUTE TO ratios   | DESCRIBE REINGESTOR handling   |
      | emitter      | 1            | emitter 'handling'                     | CREATE CLIENT CONSUMER EMITTER handling FROM readings TO SCHEMA ratio MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s INHERIT id SET ratio = 10 / input.divisor BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE |      | ALTER CLIENT CONSUMER EMITTER handling            | DESCRIBE EMITTER handling      |
      | emitter      | 3            | emitter 'handling'                     | CREATE CLIENT CONSUMER EMITTER handling FROM readings TO SCHEMA ratio MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s INHERIT id SET ratio = 10 / input.divisor BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE |      | ALTER CLIENT CONSUMER EMITTER handling            | DESCRIBE EMITTER handling      |

  @error_arms @alter_error_arms
  Scenario Outline: The arms of a running ingestor are altered by position
    Given entity gate deadline is configured as "30s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( id STRING, handling STRING, divisor I64 );
      CREATE SCHEMA ratio ( id STRING, ratio I64 );
      CREATE SCHEMA failure ( id STRING, reason STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        id string, handling string, divisor integer
      );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY ratios SCHEMA ratio UNPARAMETRIZED;
      CREATE RELAY stored SCHEMA failure UNPARAMETRIZED;
      CREATE VHOST edge alter-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR handling
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO ratios INHERIT id SET ratio = 10 / input.divisor UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON ANY ERROR RETHROW;
      START;
      """
    When endpoint request "rethrown" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-1","handling":"dropped","divisor":0}
      """
    Then endpoint request "rethrown" answers HTTP 400 with "processing_failed" cause "rejected"
    When these Plexus statements are executed
      """
      ALTER HTTP ENDPOINT INGESTOR handling
        ALTER ROUTE TO ratios ADD ON EVALUATION ERROR WHERE input.handling = 'dropped' DROP AT 1,
        ALTER ROUTE TO ratios ADD ON EVALUATION ERROR WHERE input.handling = 'stored'
          SEND TO stored SET id = input.id, reason = error.class AT 2,
        ALTER ROUTE TO ratios REPLACE ON ERROR 3 ON ANY ERROR WHERE input.handling = 'logged' LOG;
      DESCRIBE INGESTOR handling;
      """
    Then the last command output contains
      """
      output 0 error arm 1: ON EVALUATION ERROR WHERE input.handling = 'dropped' DROP
      output 0 error arm 2: ON EVALUATION ERROR WHERE input.handling = 'stored' SEND TO stored SET id = input.id, reason = error.class
      output 0 error arm 3: ON ANY ERROR WHERE input.handling = 'logged' LOG
      """
    When these Plexus statements are executed
      """
      CREATE SUBSCRIPTION stored_subscription TO stored;
      """
    And endpoint request "dropped" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-2","handling":"dropped","divisor":0}
      """
    And endpoint request "stored" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-3","handling":"stored","divisor":0}
      """
    And endpoint request "logged" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-4","handling":"logged","divisor":0}
      """
    Then endpoint request "dropped" answers HTTP 200 with "completed" cause "none"
    And endpoint request "stored" answers HTTP 200 with "completed" cause "none"
    And endpoint request "logged" answers HTTP 200 with "completed" cause "none"
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"r-3" | "reason":"evaluation"
      """
    And within "10s" the active session observes a server error containing
      """
      ingestor 'handling' message error in domain '{{domain}}'
      """
    When these Plexus statements fail with "3 error arms are written, so there is no error arm 4"
      """
      ALTER HTTP ENDPOINT INGESTOR handling ALTER ROUTE TO ratios DROP ON ERROR 4;
      """
    And these Plexus statements fail with "error arm 2 (ON CODEC ERROR) can never run, because error arm 1 (ON REJECTED ERROR) above it covers every error it covers and has no WHERE"
      """
      ALTER HTTP ENDPOINT INGESTOR handling
        ALTER ROUTE TO ratios SET ON REJECTED ERROR DROP ON CODEC ERROR LOG;
      """
    And these Plexus statements fail with "ingestor 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 4: SET leaves required field 'reason' of schema 'failure' unset"
      """
      ALTER HTTP ENDPOINT INGESTOR handling
        ALTER ROUTE TO ratios ADD ON LIMIT ERROR SEND TO stored SET id = input.id;
      """
    And these Plexus statements fail with "ingestor 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 2: SET leaves required field 'id' of schema 'failure' unset"
      """
      ALTER HTTP ENDPOINT INGESTOR handling
        ALTER ROUTE TO ratios REPLACE ON ERROR 2 ON EVALUATION ERROR WHERE input.handling = 'stored'
          SEND TO stored SET reason = error.class;
      """
    And these Plexus statements are executed
      """
      ALTER HTTP ENDPOINT INGESTOR handling
        ALTER ROUTE TO ratios DROP ON ERROR 1,
        ALTER ROUTE TO ratios DROP ON ERROR;
      DESCRIBE INGESTOR handling;
      """
    Then the last command output contains
      """
      output 0 error arms: none
      """
    When endpoint request "unhandled" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"r-5","handling":"dropped","divisor":0}
      """
    Then endpoint request "unhandled" answers HTTP 400 with "processing_failed" cause "rejected"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @error_arms @alter_error_arms
  Scenario Outline: The arms of a running generator are altered by position
    Given entity gate deadline is configured as "30s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA source ( id STRING, divisor I64 );
      CREATE SCHEMA ratio ( id STRING, ratio I64 );
      CREATE SCHEMA failure ( id STRING, reason STRING );
      CREATE WIRE JSON SCHEMA source_wire MODE STRICT ( id string, divisor integer );
      CREATE WIRE JSON CODEC source_codec FROM WIRE SCHEMA source_wire TO SCHEMA source;
      CREATE RELAY sources SCHEMA source UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY ratios SCHEMA ratio UNPARAMETRIZED;
      CREATE RELAY stored SCHEMA failure UNPARAMETRIZED;
      CREATE VHOST edge alter-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/sources';
      CREATE HTTP ENDPOINT INGESTOR source_ingestor
        FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING source_codec
        TIMESTAMP NOW
        TO sources INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE GENERATOR handling USING MATERIALIZED STATE sources EACH 100ms
        UNPARAMETRIZED
        TO ratios
          SET id = relay_state.sources.id, ratio = 10 / relay_state.sources.divisor
          FLUSH IMMEDIATE
          ON ANY ERROR RETHROW;
      """
    When these Plexus statements are executed
      """
      CREATE SUBSCRIPTION stored_subscription TO stored;
      START;
      """
    And http payload is posted to node "node-1" with host "alter-arms-{{test_id}}.example.com" path "/sources"
      """
      {"id":"failing","divisor":0}
      """
    Then the active session observes no server error containing "'handling' message error" within "2s"
    When these Plexus commands are executed on the active session
      """
      ALTER GENERATOR handling ALTER ROUTE TO ratios ADD ON EVALUATION ERROR
        SEND TO stored SET id = relay_state.sources.id, reason = error.class AT 1;
      """
    Then within "10s" the relay subscription receives a payload
      """
      "id":"failing","reason":"evaluation"
      """
    When these Plexus commands fail on the active session
      """
      ALTER GENERATOR handling ALTER ROUTE TO ratios ADD ON REJECTED ERROR DROP;
      """
    And these Plexus commands fail on the active session
      """
      ALTER GENERATOR handling ALTER ROUTE TO ratios REPLACE ON ERROR 1 ON EVALUATION ERROR
        SEND TO stored SET id = relay_state.sources.id;
      """
    Then the last command error contains
      """
      generator 'handling' route 'ratios' in domain '{{domain}}' has an invalid SEND TO 'stored' in error arm 1: SET leaves required field 'reason' of schema 'failure' unset
      """
    When these Plexus commands are executed on the active session
      """
      ALTER GENERATOR handling ALTER ROUTE TO ratios SET ON FAILED ERROR DROP ON EVALUATION ERROR LOG;
      """
    Then within "10s" the active session observes a server error containing
      """
      generator 'handling' message error in domain '{{domain}}'
      """
    When these Plexus commands are executed on the active session
      """
      SHOW CREATE GENERATOR handling;
      """
    Then the last command output contains
      """
      ON FAILED ERROR DROP
      """
    And the last command output contains
      """
      ON EVALUATION ERROR LOG
      """
    And the last command output does not contain
      """
      SEND TO
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The records of the arm's SEND TO wait for the route's hour-long cadence. Replacing the list
  # retires what buffers them, which delivers them, so their rows are acknowledged and none is lost.
  @error_arms @alter_error_arms
  Scenario Outline: Records buffered by an arm are delivered when the list is altered
    Given entity gate deadline is configured as "30s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( id STRING, divisor I64 );
      CREATE SCHEMA ratio ( id STRING, ratio I64 );
      CREATE SCHEMA failure ( id STRING, reason STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( id string, divisor integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY ratios SCHEMA ratio UNPARAMETRIZED;
      CREATE RELAY stored SCHEMA failure UNPARAMETRIZED;
      CREATE VHOST edge alter-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 120s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION handling FROM readings UNPARAMETRIZED
        TO ratios INHERIT id SET ratio = 10 / input.divisor
        FLUSH EACH 1h MAX BATCH SIZE 1MiB
        ON EVALUATION ERROR SEND TO stored SET id = input.id, reason = error.class;
      """
    When these Plexus statements are executed
      """
      CREATE SUBSCRIPTION stored_subscription TO stored;
      START;
      """
    And endpoint request "buffered" is posted on node "node-1" host "alter-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"buffered","divisor":0}
      """
    Then cluster observability metric "nervix_message_errors_total" with labels eventually totals 1 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="junction"
      node="handling"
      class="evaluation"
      operation="set"
      """
    And endpoint request "buffered" has not answered within "1s"
    When these Plexus commands are executed on the active session
      """
      ALTER JUNCTION handling ALTER ROUTE TO ratios
        REPLACE ON ERROR 1 ON EVALUATION ERROR SEND TO stored SET id = input.id, reason = error.node;
      """
    Then endpoint request "buffered" answers HTTP 200 with "completed" cause "none"
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"buffered" | "reason":"evaluation"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
