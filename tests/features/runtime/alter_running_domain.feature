Feature: Altering schemas on a running domain
  @alter_running_domain @routing_snapshot_alter
  Scenario Outline: ALTER publishes one routing snapshot around in-flight work
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA running_event (
        seq I64
      );

      CREATE WIRE JSON SCHEMA running_event_wire MODE STRICT (
        seq integer
      );

      CREATE WIRE JSON CODEC running_event_codec
        FROM WIRE SCHEMA running_event_wire
        TO SCHEMA running_event;

      CREATE RELAY running_events SCHEMA running_event UNPARAMETRIZED;

      CREATE ZEROMQ CLIENT running_event_sink
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };

      CREATE VHOST edge http-{{test_id}}-alter.example.com;
      CREATE HTTP ENDPOINT running_event_ingress ON edge PATH '/alter-running';

      CREATE HTTP ENDPOINT INGESTOR running_event_ingestor
        FROM running_event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING running_event_codec
        TO running_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;

      CREATE ZEROMQ PUSH EMITTER running_event_out
        FROM running_events
        TO running_event_sink MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING running_event_codec
        INHERIT ALL
        FLUSH EACH 30s MAX BATCH SIZE 1MiB;

      START;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-alter.example.com" path "/alter-running"
      """
      {"seq":1}
      """
    When this Plexus command request is executed on the leader node
      """
      BEGIN;
      ALTER WIRE JSON SCHEMA running_event_wire
        ADD FIELD note string;
      ALTER SCHEMA running_event
        ADD FIELD note STRING;
      DROP EMITTER running_event_out;
      CREATE ZEROMQ PUSH EMITTER running_event_out
        FROM running_events
        TO running_event_sink MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING running_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      COMMIT;
      """
    Then the observed broker receives a payload
      """
      "seq":1
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-alter.example.com" path "/alter-running"
      """
      {"seq":2,"note":"new graph"}
      """
    Then the observed broker receives a payload
      """
      "seq":2,"note":"new graph"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @alter_drain_timeout
  Scenario Outline: ALTER drain timeout leaves the old graph running
    Given schema change drain timeout is configured as "250ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA timeout_event ( seq I64 );
      CREATE WIRE JSON SCHEMA timeout_event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC timeout_event_codec
        FROM WIRE SCHEMA timeout_event_wire
        TO SCHEMA timeout_event;
      CREATE RELAY timeout_events SCHEMA timeout_event UNPARAMETRIZED;

      CREATE ZEROMQ CLIENT timeout_sink
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };
      CREATE VHOST timeout_edge http-{{test_id}}-alter-timeout.example.com;
      CREATE HTTP ENDPOINT timeout_ingress
        ON timeout_edge PATH '/alter-timeout';
      CREATE HTTP ENDPOINT INGESTOR timeout_ingestor
        FROM timeout_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING timeout_event_codec
        TO timeout_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE ZEROMQ PUSH EMITTER timeout_out
        FROM timeout_events
        TO timeout_sink MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING timeout_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And emitter "timeout_out" enters stall mode
    And http payload is posted to node "node-1" with host "http-{{test_id}}-alter-timeout.example.com" path "/alter-timeout"
      """
      {"seq":1}
      """
    When these Plexus commands fail with "timed out draining domain"
      """
      BEGIN;
      ALTER WIRE JSON SCHEMA timeout_event_wire
        ADD FIELD note string OPTIONAL;
      ALTER SCHEMA timeout_event
        ADD FIELD note STRING OPTIONAL;
      COMMIT;
      """
    And emitter "timeout_out" leaves stall mode
    Then the observed broker receives a payload
      """
      "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE SCHEMA timeout_event;
      """
    Then the last command output does not contain
      """
      note
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-alter-timeout.example.com" path "/alter-timeout"
      """
      {"seq":2}
      """
    Then the observed broker receives a payload
      """
      "seq":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The drain poll interval is far longer than the bound, so only a node that answers as soon as its
  # work in flight is gone lets the alteration continue within it. The bound stays when the poll
  # interval is gone.
  @alter_running_domain @alter_drain_answer
  Scenario Outline: ALTER continues as soon as its paused domain drains, not at the next drain poll
    Given schema change drain timeout is configured as "3m"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET DOMAIN_DRAIN_POLL_INTERVAL = 1m;
      CREATE SCHEMA drain_event ( seq I64 );
      CREATE WIRE JSON SCHEMA drain_event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC drain_event_codec
        FROM WIRE SCHEMA drain_event_wire
        TO SCHEMA drain_event;
      CREATE RELAY drain_events SCHEMA drain_event UNPARAMETRIZED;

      CREATE ZEROMQ CLIENT drain_sink
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };
      CREATE VHOST drain_edge http-{{test_id}}-alter-drain.example.com;
      CREATE HTTP ENDPOINT drain_ingress
        ON drain_edge PATH '/alter-drain';
      CREATE HTTP ENDPOINT INGESTOR drain_ingestor
        FROM drain_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING drain_event_codec
        TO drain_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE ZEROMQ PUSH EMITTER drain_out
        FROM drain_events
        TO drain_sink MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 100ms ENCODE USING drain_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And emitter "drain_out" enters stall mode
    And http payload is posted to node "node-1" with host "http-{{test_id}}-alter-drain.example.com" path "/alter-drain"
      """
      {"seq":1}
      """
    Given client "operator" is connected to the leader node
    And the next domain drain waiting for work in domain "{{domain}}" is observed
    When client "operator" begins executing these Plexus commands in the background
      """
      BEGIN;
      ALTER WIRE JSON SCHEMA drain_event_wire
        ADD FIELD note string OPTIONAL;
      ALTER SCHEMA drain_event
        ADD FIELD note STRING OPTIONAL;
      COMMIT;
      """
    Then the domain drain waiting for work in domain "{{domain}}" is observed
    When emitter "drain_out" leaves stall mode
    Then within "10s" the background Plexus execution succeeds after the release
    And the observed broker receives a payload
      """
      "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE SCHEMA drain_event;
      """
    Then the last command output contains
      """
      note
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @alter_state_invalidation
  Scenario Outline: ALTER clears affected materialized branches and preserves independent branches
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA mutable_event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA mutable_event_wire MODE STRICT (
        tenant string,
        seq integer
      );
      CREATE WIRE JSON CODEC mutable_event_codec
        FROM WIRE SCHEMA mutable_event_wire
        TO SCHEMA mutable_event;

      CREATE SCHEMA stable_event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA stable_event_wire MODE STRICT (
        tenant string,
        seq integer
      );
      CREATE WIRE JSON CODEC stable_event_codec
        FROM WIRE SCHEMA stable_event_wire
        TO SCHEMA stable_event;

      CREATE SCHEMA tenant_branch_schema ( tenant STRING );
      CREATE PARAMETRIZER tenant_branch SCHEMA tenant_branch_schema TTL 5m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY mutable_state
        SCHEMA mutable_event
        PARAMETRIZED BY tenant_branch
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY stable_state
        SCHEMA stable_event
        PARAMETRIZED BY tenant_branch
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE VHOST state_edge http-{{test_id}}-alter-state.example.com;
      CREATE HTTP ENDPOINT mutable_ingress
        ON state_edge PATH '/mutable';
      CREATE HTTP ENDPOINT stable_ingress
        ON state_edge PATH '/stable';

      CREATE HTTP ENDPOINT INGESTOR mutable_ingestor
        FROM mutable_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING mutable_event_codec
        TO mutable_state
        INHERIT ALL
        PARAMETRIZED BY tenant_branch
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR stable_ingestor
        FROM stable_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING stable_event_codec
        TO stable_state
        INHERIT ALL
        PARAMETRIZED BY tenant_branch
        SET tenant = message.tenant
        FLUSH IMMEDIATE;

      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-alter-state.example.com" path "/mutable"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-alter-state.example.com" path "/stable"
      """
      {"tenant":"beta","seq":20}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-alter-state.example.com" path "/mutable"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-alter-state.example.com" path "/stable"
      """
      {"tenant":"acme","seq":10}
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "mutable_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"seq":1,"tenant":"acme"}}
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "mutable_state" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"seq":2,"tenant":"beta"}}
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "stable_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"seq":10,"tenant":"acme"}}
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "stable_state" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"seq":20,"tenant":"beta"}}
      """
    When this Plexus command request is executed on the leader node
      """
      BEGIN;
      ALTER WIRE JSON SCHEMA mutable_event_wire
        ADD FIELD note string OPTIONAL;
      ALTER SCHEMA mutable_event
        ADD FIELD note STRING OPTIONAL;
      COMMIT;
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "mutable_state" containing
      """
      rows: 0
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "stable_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"seq":10,"tenant":"acme"}}
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "stable_state" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"seq":20,"tenant":"beta"}}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @alter_publish_failure_rollback
  Scenario Outline: A failed schedule publication rolls the committed models back
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA rollback_event ( seq I64 );

      CREATE WIRE JSON SCHEMA rollback_event_wire MODE STRICT ( seq integer );

      CREATE WIRE JSON CODEC rollback_event_codec
        FROM WIRE SCHEMA rollback_event_wire
        TO SCHEMA rollback_event;

      CREATE RELAY rollback_events SCHEMA rollback_event UNPARAMETRIZED CAPACITY 3;

      CREATE ZEROMQ CLIENT rollback_sink
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };

      CREATE VHOST rollback_edge http-{{test_id}}-rollback.example.com;
      CREATE HTTP ENDPOINT rollback_ingress ON rollback_edge PATH '/alter-rollback';

      CREATE HTTP ENDPOINT INGESTOR rollback_ingestor
        FROM rollback_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rollback_event_codec
        TO rollback_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;

      CREATE ZEROMQ PUSH EMITTER rollback_out
        FROM rollback_events
        TO rollback_sink MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING rollback_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-rollback.example.com" path "/alter-rollback"
      """
      {"seq":1}
      """
    Then the observed broker receives a payload
      """
      "seq":1
      """
    When the next schedule publication for domain "{{domain}}" fails
    And these Plexus commands fail with "failed to publish schedule for domain"
      """
      ALTER RELAY rollback_events SET CAPACITY 7;
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE RELAY rollback_events;
      """
    Then the last command output contains
      """
      CAPACITY 3
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-rollback.example.com" path "/alter-rollback"
      """
      {"seq":2}
      """
    Then the observed broker receives a payload
      """
      "seq":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
