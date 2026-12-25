@reference_completion
Feature: CLI completion offers the codecs and relays a statement can accept

  REPL completion of a codec or relay reference applies the rules the visual creation forms apply
  to the same reference. A codec is offered where its clause uses it in a direction the codec
  supports, and a relay where it is compatible with the relays the statement has already named.
  The first input of a statement is compatible with every relay, because the clauses that would
  narrow it come after it. A correlator's first right input keeps the parametrization its left inputs
  read, and a generator's materialized relay needs materialized state under whichever
  parametrization follows it. A
  correlator's timeout relay keeps the correlator's parametrization, and its schema only has to provide the
  fields of the side's records, which completion leaves to validation.

  Scenario Outline: Codec completion follows the direction its clause uses the codec in on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( id I64, value STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( id integer, value string );
      CREATE WIRE JSON CODEC both_ways FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE JAQ JSON CODEC decode_only TO SCHEMA reading WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC encode_only TO SCHEMA reading WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      """
    Then the current leader node is saved as placeholder "leader"
    And the CLI completion after each input on node "{{leader}}" offers exactly
      | input                                                                                                                              | offers                              |
      | CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING       | both_ways, decode_only              |
      | ALTER HTTP ENDPOINT INGESTOR source SET DECODE USING                                                                               | both_ways, decode_only              |
      | CREATE HASH MAP lookup_by_id KEY id FROM RESOURCE bundle VERSION 1 PATH 'lookup.jsonl' DECODE USING                                | both_ways, decode_only              |
      | CREATE KAFKA TOPIC EMITTER sink FROM readings TO broker TOPIC 'events' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING | both_ways, encode_only              |
      | ALTER KAFKA TOPIC EMITTER sink SET ENCODE USING                                                                                    | both_ways, encode_only              |
      | DROP CODEC                                                                                                                         | both_ways, decode_only, encode_only |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Relay completion follows the relays the statement already names on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( id I64, value STRING );
      CREATE SCHEMA label ( id I64, name STRING );
      CREATE SCHEMA reading_key ( id I64 );
      CREATE PARAMETRIZER by_reading SCHEMA reading_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY more_readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY labels SCHEMA label UNPARAMETRIZED;
      CREATE RELAY reading_ids SCHEMA reading_key UNPARAMETRIZED;
      CREATE RELAY parametrized_readings SCHEMA reading PARAMETRIZED BY by_reading;
      CREATE RELAY state_readings SCHEMA reading UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY parametrized_state SCHEMA reading PARAMETRIZED BY by_reading WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      """
    Then the current leader node is saved as placeholder "leader"
    And the CLI completion after each input on node "{{leader}}" offers exactly
      | input                                                                                                                                                                                                          | offers                                                                                                  |
      | CREATE JUNCTION copy FROM                                                                                                                                                                                      | parametrized_readings, parametrized_state, labels, more_readings, reading_ids, readings, state_readings |
      | CREATE JUNCTION copy FROM readings,                                                                                                                                                                            | more_readings, readings, state_readings                                                                 |
      | CREATE JUNCTION copy FROM readings UNPARAMETRIZED USING MATERIALIZED STATE                                                                                                                                     | state_readings                                                                                          |
      | CREATE JUNCTION copy FROM readings UNPARAMETRIZED TO                                                                                                                                                           | labels, more_readings, reading_ids, readings, state_readings                                            |
      | CREATE JUNCTION copy FROM readings UNPARAMETRIZED TO more_readings INHERIT ALL FLUSH IMMEDIATE ON ANY ERROR SEND TO                                                                                            | labels, more_readings, reading_ids, readings, state_readings                                            |
      | CREATE CORRELATOR pairs LEFT FROM readings RIGHT FROM                                                                                                                                                          | labels, more_readings, reading_ids, readings, state_readings                                            |
      | CREATE CORRELATOR pairs LEFT FROM parametrized_readings RIGHT FROM                                                                                                                                             | parametrized_readings, parametrized_state                                                               |
      | CREATE CORRELATOR pairs LEFT FROM readings RIGHT FROM labels,                                                                                                                                                  | labels                                                                                                  |
      | CREATE CORRELATOR pairs LEFT FROM readings RIGHT FROM labels CORRELATE WHERE left.id = right.id MATCH EARLIEST MAX TIME 5s ON CORRELATION TIMEOUT SEND TO                                                      | labels, more_readings, reading_ids, readings, state_readings                                            |
      | CREATE GENERATOR synth USING MATERIALIZED STATE                                                                                                                                                                | parametrized_state, state_readings                                                                      |
      | CREATE KAFKA TOPIC EMITTER sink FROM readings,                                                                                                                                                                 | parametrized_readings, parametrized_state, more_readings, readings, state_readings                      |
      | CREATE KAFKA TOPIC EMITTER sink FROM readings USING MATERIALIZED STATE                                                                                                                                         | state_readings                                                                                          |
      | CREATE KAFKA TOPIC EMITTER sink FROM readings TO broker TOPIC 'events' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING codec INHERIT ALL FLUSH IMMEDIATE ON ANY ERROR SEND TO                      | labels, more_readings, reading_ids, readings, state_readings                                            |
      | CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING codec TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON ANY ERROR SEND TO | labels, more_readings, reading_ids, readings, state_readings                                            |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Completion inside a state update offers what its SET list names on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( quota I64, label STRING );
      CREATE SCHEMA profile_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA profile_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      """
    Then the current leader node is saved as placeholder "leader"
    And the CLI completion after each input on node "{{leader}}" offers exactly
      | input                                                          | offers       |
      | UPDATE RELAY profiles MATERIALIZED STATE                       | record       |
      | UPDATE RELAY profiles MATERIALIZED STATE record                | SET          |
      | UPDATE RELAY profiles MATERIALIZED STATE record SET            | label, quota |
      | UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 1, | label, quota |
      | UPDATE DEDUPLICATOR seen STATE                                 |              |
    And the CLI completion of the word ending each input on node "{{leader}}" offers exactly
      | input                                                                           | offers                                                              |
      | UPDATE RELAY profiles MATERIALIZED STATE record SET quota = state.              | ingested_at_high_watermark, ingested_at_low_watermark, label, quota |
      | UPDATE RELAY profiles MATERIALIZED STATE record SET quota = state.q             | quota                                                               |
      | UPDATE RELAY profiles MATERIALIZED STATE record SET label = branch.             | tenant                                                              |
      | UPDATE RELAY profiles MATERIALIZED STATE record SET label = low                 | lower                                                               |
      | UPDATE RELAY profiles MATERIALIZED STATE record SET label = uuid_               |                                                                     |
      | UPDATE RELAY profiles MATERIALIZED STATE record SET quota = 1 WHERE state.label | label                                                               |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
