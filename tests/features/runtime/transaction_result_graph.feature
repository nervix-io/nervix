@transaction_result_graph
Feature: A transaction is judged by the graph it leaves
  No in-between state of a transaction ever runs. Nervix applies every model statement of a run
  first, builds the graph once from the result, and checks only that graph. The order the
  statements were written in never decides the answer: a transaction is refused for a loop or for an
  entity still in use only when the graph it leaves has one.

  Scenario Outline: A link is reversed by creating the new direction before dropping the old one
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY a SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY b SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-reversed-link.example.com;
      CREATE HTTP ENDPOINT reversal_ingress ON edge PATH '/records';
      CREATE HTTP ENDPOINT INGESTOR reversal_ingestor
        FROM reversal_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO b INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION forward FROM a UNPARAMETRIZED
        TO b INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    # Between the two statements the relays would feed each other. That graph never runs.
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      CREATE JUNCTION backward FROM b UNPARAMETRIZED
        TO a INHERIT ALL FLUSH IMMEDIATE;
      DROP JUNCTION forward;
      COMMIT;
      """
    And these Plexus commands fail with "junction 'forward' does not exist"
      """
      SHOW CREATE JUNCTION forward;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION a_subscription TO a;
      """
    And http payload is posted to host "http-{{test_id}}-reversed-link.example.com" path "/records"
      """
      {"k":"reversed","v":1}
      """
    Then the relay subscription receives a payload
      """
      "k":"reversed"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An ingestor is dropped before the placement that names it is changed
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA pinned_event ( id I64 );
      CREATE RELAY pinned_input SCHEMA pinned_event UNPARAMETRIZED;
      CREATE RELAY pinned_stage SCHEMA pinned_event UNPARAMETRIZED;
      CREATE RELAY pinned_output SCHEMA pinned_event UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR ing
        FROM SCHEMA pinned_event MODE ACK SEQUENTIAL ACK TIMEOUT 1m
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO pinned_input INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_source FROM pinned_input UNPARAMETRIZED
        TO pinned_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_target FROM pinned_stage UNPARAMETRIZED
        TO pinned_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT pin_ing FROM ing TO corridor_target PREFER COLOCATION;
      """
    # The placement still names the ingestor in the graph this transaction would leave.
    When these Plexus commands fail with "cannot delete model 'ing' in domain '{{domain}}' because it is used by pin_ing"
      """
      BEGIN;
      DROP INGESTOR ing;
      ALTER PLACEMENT pin_ing SET POLICY SUGGEST SEPARATION;
      COMMIT;
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      DROP INGESTOR ing;
      ALTER PLACEMENT pin_ing SET FROM corridor_source TO corridor_target;
      COMMIT;
      SHOW CREATE PLACEMENT pin_ing;
      """
    Then the last command output contains
      """
      CREATE PLACEMENT pin_ing FROM corridor_source TO corridor_target PREFER COLOCATION;
      """
    When these Plexus commands fail with "ingestor 'ing' does not exist"
      """
      SHOW CREATE INGESTOR ing;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A relay is dropped before the graph node that reads it
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE RELAY stage SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY output SCHEMA rec UNPARAMETRIZED;
      CREATE JUNCTION reader FROM stage UNPARAMETRIZED
        TO output INHERIT ALL FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      DROP RELAY stage;
      DROP JUNCTION reader;
      COMMIT;
      SHOW CREATE RELAY output;
      """
    Then the last command output contains
      """
      CREATE RELAY output
      """
    When these Plexus commands fail with "relay 'stage' does not exist"
      """
      SHOW CREATE RELAY stage;
      """
    And these Plexus commands fail with "junction 'reader' does not exist"
      """
      SHOW CREATE JUNCTION reader;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A transaction that leaves a loop is refused in either order and the running graph keeps working
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY a SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY b SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY c SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-left-loop.example.com;
      CREATE HTTP ENDPOINT loop_ingress ON edge PATH '/records';
      CREATE HTTP ENDPOINT INGESTOR loop_ingestor
        FROM loop_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO a INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION forward FROM a UNPARAMETRIZED
        TO b INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION spare FROM b UNPARAMETRIZED
        TO c INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION b_subscription TO b;
      START;
      """
    # The subscription's session stays open while the refused transactions run on their own.
    Given client "owner" is connected to the leader node
    When client "owner" fails to execute these Plexus commands
      """
      BEGIN;
      CREATE JUNCTION backward FROM b UNPARAMETRIZED
        TO a INHERIT ALL FLUSH IMMEDIATE;
      DROP JUNCTION spare;
      COMMIT;
      """
    Then the last command error contains
      """
      the graph of domain '{{domain}}' would contain a loop: RELAY 'a' → JUNCTION 'forward' → RELAY 'b' → JUNCTION 'backward' → RELAY 'a'
      """
    When client "owner" fails to execute these Plexus commands
      """
      BEGIN;
      DROP JUNCTION spare;
      CREATE JUNCTION backward FROM b UNPARAMETRIZED
        TO a INHERIT ALL FLUSH IMMEDIATE;
      COMMIT;
      """
    Then the last command error contains
      """
      the graph of domain '{{domain}}' would contain a loop: RELAY 'a' → JUNCTION 'forward' → RELAY 'b' → JUNCTION 'backward' → RELAY 'a'
      """
    When http payload is posted to host "http-{{test_id}}-left-loop.example.com" path "/records"
      """
      {"k":"after","v":2}
      """
    Then the relay subscription receives a payload
      """
      "k":"after"
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE JUNCTION spare;
      """
    Then the last command output contains
      """
      CREATE JUNCTION spare
      """
    When these Plexus commands fail with "junction 'backward' does not exist"
      """
      SHOW CREATE JUNCTION backward;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A transaction that drops a relay its result still reads is refused naming every reader
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE RELAY stage SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY spare SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY output SCHEMA rec UNPARAMETRIZED;
      CREATE JUNCTION second_reader FROM stage UNPARAMETRIZED
        TO output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION first_reader FROM stage UNPARAMETRIZED
        TO output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION dropped_reader FROM stage UNPARAMETRIZED
        TO output INHERIT ALL FLUSH IMMEDIATE;
      """
    # Only the readers the result keeps are named, whichever statement comes first.
    When these Plexus commands fail with "cannot delete model 'stage' in domain '{{domain}}' because it is used by first_reader, second_reader"
      """
      BEGIN;
      DROP RELAY stage;
      DROP JUNCTION dropped_reader;
      CREATE SCHEMA must_not_exist ( id I64 );
      COMMIT;
      """
    And these Plexus commands fail with "cannot delete model 'stage' in domain '{{domain}}' because it is used by first_reader, second_reader"
      """
      BEGIN;
      CREATE SCHEMA must_not_exist ( id I64 );
      DROP JUNCTION dropped_reader;
      DROP RELAY stage;
      COMMIT;
      """
    # A reader the same transaction creates counts as well.
    And these Plexus commands fail with "cannot delete model 'spare' in domain '{{domain}}' because it is used by late_reader"
      """
      BEGIN;
      DROP RELAY spare;
      CREATE JUNCTION late_reader FROM spare UNPARAMETRIZED
        TO output INHERIT ALL FLUSH IMMEDIATE;
      COMMIT;
      """
    And these Plexus commands fail with "cannot delete model 'spare' in domain '{{domain}}' because it is used by late_reader"
      """
      BEGIN;
      CREATE JUNCTION late_reader FROM spare UNPARAMETRIZED
        TO output INHERIT ALL FLUSH IMMEDIATE;
      DROP RELAY spare;
      COMMIT;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE RELAY stage;
      SHOW CREATE RELAY spare;
      SHOW CREATE JUNCTION dropped_reader;
      """
    Then the last command output contains
      """
      CREATE JUNCTION dropped_reader
      """
    When these Plexus commands fail with "schema 'must_not_exist' does not exist"
      """
      SHOW CREATE SCHEMA must_not_exist;
      """
    And these Plexus commands fail with "junction 'late_reader' does not exist"
      """
      SHOW CREATE JUNCTION late_reader;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Every name the result leaves unresolved is read in one order, so the plan a statement was queued
  # with and the plan COMMIT makes agree on what is missing.
  Scenario Outline: A transaction whose graph nodes read a relay it never creates is refused naming the relay
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE RELAY output SCHEMA rec UNPARAMETRIZED;
      """
    When these Plexus commands fail with "model 'first_reader' in domain '{{domain}}' requires missing relay 'late'"
      """
      BEGIN;
      CREATE JUNCTION third_reader FROM late UNPARAMETRIZED
        TO output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION first_reader FROM late UNPARAMETRIZED
        TO output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION second_reader FROM late UNPARAMETRIZED
        TO output INHERIT ALL FLUSH IMMEDIATE;
      COMMIT;
      """
    And these Plexus commands fail with "junction 'first_reader' does not exist"
      """
      SHOW CREATE JUNCTION first_reader;
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      CREATE JUNCTION third_reader FROM late UNPARAMETRIZED
        TO output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION first_reader FROM late UNPARAMETRIZED
        TO output INHERIT ALL FLUSH IMMEDIATE;
      CREATE RELAY late SCHEMA rec UNPARAMETRIZED;
      COMMIT;
      SHOW CREATE JUNCTION first_reader;
      """
    Then the last command output contains
      """
      CREATE JUNCTION first_reader
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
