Feature: Altering relay materialized state
  @relay_materialized_state_add_no_gap
  Scenario Outline: Adding materialized state has no post-commit state gap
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
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_branch_schema ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch_schema TTL 5m;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}-materialized-add.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER RELAY events SET MATERIALIZED STATE LAST BY TIMESTAMP;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-materialized-add.example.com" path "/events"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-materialized-add.example.com" path "/events"
      """
      {"tenant":"globex","seq":2}
      """
    Then within "5s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"acme" | "seq":1
      "tenant":"globex" | "seq":2
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"seq":1,"tenant":"acme"}}
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"globex"},"fields":{"seq":2,"tenant":"globex"}}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @relay_materialized_state_schema_change
  Scenario Outline: A schema change recreates materialized state and a restart restores only the recreated state
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_branch_schema ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch_schema TTL 5m;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge http-{{test_id}}-materialized-schema.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-materialized-schema.example.com" path "/events"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-materialized-schema.example.com" path "/events"
      """
      {"tenant":"initech","seq":2}
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"seq":1,"tenant":"acme"}}
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"initech"},"fields":{"seq":2,"tenant":"initech"}}
      """
    When this Plexus command request is executed on the leader node
      """
      BEGIN;
      ALTER WIRE JSON SCHEMA event_wire ADD FIELD note string OPTIONAL;
      ALTER SCHEMA event ADD FIELD note STRING OPTIONAL;
      COMMIT;
      """
    Then the last command output contains
      """
      quiesce level: DOMAIN_PAUSE
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      rows: 0
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-materialized-schema.example.com" path "/events"
      """
      {"tenant":"acme","seq":3,"note":"recreated"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-materialized-schema.example.com" path "/events"
      """
      {"tenant":"globex","seq":4,"note":"recreated"}
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"note":"recreated","seq":3,"tenant":"acme"}}
      """
    And within "5s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"globex"},"fields":{"note":"recreated","seq":4,"tenant":"globex"}}
      """
    When the cluster is restarted
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"note":"recreated","seq":3,"tenant":"acme"}}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"globex"},"fields":{"note":"recreated","seq":4,"tenant":"globex"}}
      """
    And the last command output does not contain
      """
      "tenant":"initech"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @relay_materialized_state_drop
  Scenario Outline: Dropping materialized state purges state without interrupting relay flow
    Given entity gate deadline is configured as "5s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY projected SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-materialized-drop.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE JUNCTION materialized_consumer FROM events UNPARAMETRIZED
        USING MATERIALIZED STATE events REQUIRED SKIP
        TO projected INHERIT ALL FLUSH IMMEDIATE ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    When these Plexus commands fail with "must declare materialized state"
      """
      ALTER RELAY events DROP MATERIALIZED STATE;
      """
    And these Plexus commands are executed on the leader node
      """
      DROP JUNCTION materialized_consumer;
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER RELAY events DROP MATERIALIZED STATE;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION events_after_drop TO events;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-materialized-drop.example.com" path "/events"
      """
      {"seq":9}
      """
    Then the relay subscription receives a payload
      """
      "seq":9
      """
    Given client "inspection" is connected to node "node-1"
    When client "inspection" submits this Plexus command request
      """
      SHOW RELAY events MATERIALIZED STATE FORMAT JSON;
      """
    Then the typed inspection refuses the read with "not_materialized"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
