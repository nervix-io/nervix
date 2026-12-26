Feature: Entity-pause model alterations
  @entity_pause_junction_swap_sibling_uninterrupted @retained_task_handles
  Scenario Outline: A junction swap preserves sibling delivery and branch identity
    Given entity gate deadline is configured as "5s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE SCHEMA routed_event ( tenant STRING, seq I64, route STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_branch_schema ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch_schema TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY outgoing SCHEMA routed_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}-entity-swap.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION altered_path FROM incoming PARAMETRIZED BY by_tenant
        TO outgoing
        SET tenant = input.tenant, seq = input.seq, route = 'altered'
        FLUSH IMMEDIATE;
      CREATE JUNCTION sibling_path FROM incoming PARAMETRIZED BY by_tenant
        TO outgoing
        SET tenant = input.tenant, seq = input.seq, route = 'sibling'
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION outgoing_subscription TO outgoing;
      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-entity-swap.example.com" path "/events"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-entity-swap.example.com" path "/events"
      """
      {"tenant":"globex","seq":2}
      """
    Then within "5s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"acme" | "seq":1 | "route":"altered"
      "tenant":"acme" | "seq":1 | "route":"sibling"
      "tenant":"globex" | "seq":2 | "route":"altered"
      "tenant":"globex" | "seq":2 | "route":"sibling"
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER JUNCTION altered_path SET DETACHED;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-entity-swap.example.com" path "/events"
      """
      {"tenant":"acme","seq":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-entity-swap.example.com" path "/events"
      """
      {"tenant":"globex","seq":4}
      """
    Then within "5s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"acme" | "seq":3 | "route":"altered"
      "tenant":"acme" | "seq":3 | "route":"sibling"
      "tenant":"globex" | "seq":4 | "route":"altered"
      "tenant":"globex" | "seq":4 | "route":"sibling"
      """
    And the relay subscription does not receive a payload within "500ms"
    When these Plexus commands are executed on the leader node
      """
      ALTER JUNCTION altered_path SET ATTACHED;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-entity-swap.example.com" path "/events"
      """
      {"tenant":"acme","seq":5}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-entity-swap.example.com" path "/events"
      """
      {"tenant":"globex","seq":6}
      """
    Then within "5s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"acme" | "seq":5 | "route":"altered"
      "tenant":"acme" | "seq":5 | "route":"sibling"
      "tenant":"globex" | "seq":6 | "route":"altered"
      "tenant":"globex" | "seq":6 | "route":"sibling"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @entity_pause_drain_timeout_rollback
  Scenario Outline: A timed-out entity drain preserves the junction model
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge http-{{test_id}}-entity-timeout.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION altered_path FROM incoming UNPARAMETRIZED
        TO outgoing INHERIT ALL FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT emitter CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER blocked_emitter FROM outgoing
        TO emitter MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING event_codec INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And emitter "blocked_emitter" enters stall mode
    When http payload is posted to node "node-1" with host "http-{{test_id}}-entity-timeout.example.com" path "/events"
      """
      {"seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-entity-timeout.example.com" path "/events"
      """
      {"seq":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-entity-timeout.example.com" path "/events"
      """
      {"seq":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-entity-timeout.example.com" path "/events"
      """
      {"seq":4}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-entity-timeout.example.com" path "/events"
      """
      {"seq":5}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-entity-timeout.example.com" path "/events"
      """
      {"seq":6}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-entity-timeout.example.com" path "/events"
      """
      {"seq":7}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-entity-timeout.example.com" path "/events"
      """
      {"seq":8}
      """
    Then within "5s" DESCRIBE EMITTER "blocked_emitter" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    Given the next pending entity drain in domain "{{domain}}" is forced to time out
    When these Plexus commands fail with "timed out draining domain"
      """
      ALTER JUNCTION altered_path SET DETACHED;
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE JUNCTION altered_path;
      """
    Then the last command output contains
      """
      CREATE JUNCTION altered_path
      """
    When emitter "blocked_emitter" leaves stall mode
    Then within "5s" the observed broker receives payloads
      """
      "seq":1
      "seq":2
      "seq":3
      "seq":4
      "seq":5
      "seq":6
      "seq":7
      "seq":8
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER JUNCTION altered_path SET DETACHED;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @transaction_exact_entity_scope
  Scenario Outline: A transaction entity pause leaves a disjoint graph live and resumes every shared path
    Given entity gate deadline is configured as "10s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA scoped_event ( seq I64 );
      CREATE SCHEMA scoped_output ( seq I64, route STRING );
      CREATE WIRE JSON SCHEMA scoped_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC scoped_codec FROM WIRE SCHEMA scoped_wire TO SCHEMA scoped_event;
      CREATE RELAY affected_input SCHEMA scoped_event UNPARAMETRIZED;
      CREATE RELAY affected_output SCHEMA scoped_output UNPARAMETRIZED;
      CREATE RELAY disjoint_input SCHEMA scoped_event UNPARAMETRIZED;
      CREATE RELAY disjoint_output SCHEMA scoped_output UNPARAMETRIZED;
      CREATE VHOST affected_edge http-{{test_id}}-affected-scope.example.com;
      CREATE VHOST disjoint_edge http-{{test_id}}-disjoint-scope.example.com;
      CREATE HTTP ENDPOINT affected_ingress ON affected_edge PATH '/events';
      CREATE HTTP ENDPOINT disjoint_ingress ON disjoint_edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR affected_ingestor
        FROM affected_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING scoped_codec
        TO affected_input INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR disjoint_ingestor
        FROM disjoint_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING scoped_codec
        TO disjoint_input INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION altered_path FROM affected_input UNPARAMETRIZED
        TO affected_output SET seq = input.seq, route = 'altered'
        FLUSH IMMEDIATE;
      CREATE JUNCTION shared_path FROM affected_input UNPARAMETRIZED
        TO affected_output SET seq = input.seq, route = 'shared'
        FLUSH IMMEDIATE;
      CREATE JUNCTION disjoint_path FROM disjoint_input UNPARAMETRIZED
        TO disjoint_output SET seq = input.seq, route = 'disjoint'
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION affected_subscription TO affected_output;
      CREATE SUBSCRIPTION disjoint_subscription TO disjoint_output;
      START;
      """
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER JUNCTION altered_path SET DETACHED;
      COMMIT;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When http payload is posted to node "node-1" with host "http-{{test_id}}-disjoint-scope.example.com" path "/events"
      """
      {"seq":10}
      """
    Then within "5s" the relay subscription receives payloads containing all fragments
      """
      "seq":10 | "route":"disjoint"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-affected-scope.example.com" path "/events"
      """
      {"seq":20}
      """
    And the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "5s" the relay subscription receives payloads containing all fragments
      """
      "seq":20 | "route":"altered"
      "seq":20 | "route":"shared"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # `staying` carries the rows of `shared` on into `late`, and the transaction gates both relays.
  # Once `late` is gated, `staying` soon takes nothing more in, so `shared` has to empty before that.
  # A busy generator keeps `shared` full all the time. The test reads its subscription only within its
  # steps, so the subscription drops what finds no room: a blocking one would hold the busy graph back
  # while the transaction waits for it. `staying` runs beside the relays it writes into, and the
  # altered junctions on other servers. The generator runs beside its relays too, or on a server that
  # sends every batch over the interconnect to their owner. That server's part of the hold closes
  # before the owner's: a batch the generator sends could otherwise wait at the owner's closed relay
  # while the generator's server waits for that batch.
  @entity_pause_reader_between_gated_relays
  Scenario Outline: A transaction alters two junctions while a third one carries rows from one gated relay into the other, the altered junctions on <one> and <two>, the generator on <busy>
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE VHOST edge http-{{test_id}}-between-gates.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON edge PATH '/readings';
      CREATE RELAY seed SCHEMA reading UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY shared SCHEMA reading UNPARAMETRIZED CAPACITY 16;
      CREATE RELAY late SCHEMA reading UNPARAMETRIZED CAPACITY 16;
      CREATE RELAY spare SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY result_one SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY result_two SCHEMA reading UNPARAMETRIZED;
      CREATE HTTP ENDPOINT INGESTOR source FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO seed INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE GENERATOR busy USING MATERIALIZED STATE seed EACH 50ms UNPARAMETRIZED
        TO shared SET k = relay_state.seed.k, v = relay_state.seed.v FLUSH IMMEDIATE;
      CREATE JUNCTION one FROM shared UNPARAMETRIZED TO result_one INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION staying FROM shared UNPARAMETRIZED TO late INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION two FROM late UNPARAMETRIZED TO result_two INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION staying, RELAY seed, RELAY shared, RELAY late, RELAY spare, RELAY result_one, RELAY result_two ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE GENERATOR busy ONTO NODE <busy> IGNORE PREFERENCES;
      RELOCATE JUNCTION one ONTO NODE <one> IGNORE PREFERENCES;
      RELOCATE JUNCTION two ONTO NODE <two> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result_two DROPPING;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-between-gates.example.com" path "/readings"
      """
      {"k":"first","v":1}
      """
    Then within "90s" the relay subscription receives payloads
      """
      "k":"first","v":1
      """
    Given relay owner fan-out for domain "{{domain}}" waits "300ms" before each batch
    When physical time passes for "5s"
    And these Plexus commands are executed on the leader node
      """
      BEGIN;
      ALTER JUNCTION one ADD FROM spare;
      ALTER JUNCTION two ADD FROM spare;
      COMMIT;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-between-gates.example.com" path "/readings"
      """
      {"k":"second","v":2}
      """
    Then within "90s" the relay subscription receives payloads
      """
      "k":"second","v":2
      """

    Examples:
      | cluster_size | one    | two    | busy   |
      | 1            | node-1 | node-1 | node-1 |
      | 3            | node-2 | node-3 | node-1 |
      | 3            | node-2 | node-3 | node-3 |

  @entity_gate_waits_for_parked_required_wait @slots_2
  Scenario Outline: An entity gate waits for the message its junction parked on required materialized state
    Given entity gate deadline is configured as "5s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And junction "enrich_parked" takes "0s" to read its materialized state
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA parked_event ( tenant STRING, value STRING, state STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA parked_event_wire MODE STRICT (
        tenant string,
        value string,
        state string OPTIONAL
      );
      CREATE WIRE JSON CODEC parked_event_codec
        FROM WIRE SCHEMA parked_event_wire
        TO SCHEMA parked_event;
      CREATE SCHEMA parked_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_parked_tenant SCHEMA parked_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parked_state
        SCHEMA parked_event
        PARAMETRIZED BY by_parked_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY parked_input SCHEMA parked_event PARAMETRIZED BY by_parked_tenant;
      CREATE RELAY parked_output SCHEMA parked_event PARAMETRIZED BY by_parked_tenant;
      CREATE VHOST edge http-{{test_id}}-parked-gate.example.com;
      CREATE HTTP ENDPOINT parked_state_ingress ON edge PATH '/state';
      CREATE HTTP ENDPOINT parked_input_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR parked_state_ingestor
        FROM parked_state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING parked_event_codec
        TO parked_state
          INHERIT ALL
          PARAMETRIZED BY by_parked_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR parked_input_ingestor
        FROM parked_input_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING parked_event_codec
        TO parked_input
          INHERIT ALL
          PARAMETRIZED BY by_parked_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE JUNCTION enrich_parked
        FROM parked_input
        PARAMETRIZED BY by_parked_tenant
        USING MATERIALIZED STATE parked_state REQUIRED WAIT
        TO parked_output
          INHERIT ALL
          SET state = relay_state.parked_state.value
          FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-parked-gate.example.com" path "/events"
      """
      {"tenant":"acme","value":"input-acme"}
      """
    Then junction "enrich_parked" has parked a message on its materialized state
    Given the flush completion of junction "enrich_parked" is held
    # One parked batch and its deliberately unsettled flush obligation both prevent a drain.
    When these Plexus commands fail with "node_work_items=2"
      """
      ALTER JUNCTION enrich_parked SET DETACHED;
      """
    Then the flush completion hold of junction "enrich_parked" is reached
    When the flush completion hold of junction "enrich_parked" is released
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE JUNCTION enrich_parked;
      """
    Then the last command output contains
      """
      CREATE JUNCTION enrich_parked
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION parked_output_subscription TO parked_output;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-parked-gate.example.com" path "/state"
      """
      {"tenant":"acme","value":"state-acme"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"state":"state-acme","tenant":"acme","value":"input-acme"}
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER JUNCTION enrich_parked SET DETACHED;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Altering a generator together with the sole writer of its sampled relay succeeds
    Given entity gate deadline is configured as "10s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64, label STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer, label string OPTIONAL );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY sampled SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY results SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-alter-gen.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION feeder FROM incoming UNPARAMETRIZED
        TO sampled INHERIT ALL SET label = 'v1' FLUSH IMMEDIATE;
      CREATE GENERATOR sampler USING MATERIALIZED STATE sampled EACH 200ms UNPARAMETRIZED
        TO results SET tenant = relay_state.sampled.tenant, seq = relay_state.sampled.seq, label = relay_state.sampled.label
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO results;
      START;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-alter-gen.example.com" path "/events"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"acme" | "seq":1 | "label":"v1"
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      ALTER JUNCTION feeder
        REPLACE ROUTE TO sampled INHERIT ALL SET label = 'v2' FLUSH IMMEDIATE;
      ALTER GENERATOR sampler
        SET EACH 250ms,
        REPLACE ROUTE TO results
          SET tenant = relay_state.sampled.tenant, seq = relay_state.sampled.seq + 100, label = relay_state.sampled.label
          FLUSH IMMEDIATE;
      COMMIT;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-alter-gen.example.com" path "/events"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"acme" | "seq":102 | "label":"v2"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
