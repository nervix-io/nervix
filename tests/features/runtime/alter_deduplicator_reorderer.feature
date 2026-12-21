Feature: Altering deduplicators and reorderers
  @alter_deduplicator_show_create_roundtrip
  Scenario Outline: ALTER DEDUPLICATOR applies ordered operations and SHOW CREATE renders the result
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( key I64, alternate I64 );
      CREATE RELAY incoming_a SCHEMA event UNPARAMETRIZED;
      CREATE RELAY incoming_b SCHEMA event UNPARAMETRIZED;
      CREATE RELAY state_events SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE RELAY audit SCHEMA event UNPARAMETRIZED;
      CREATE IF NOT EXISTS SCHEMA dedup_events_key (key I64);
      CREATE DEDUPLICATOR dedup_events
        FROM incoming_a
        DEDUPLICATE ON SCHEMA dedup_events_key INHERIT key
        MAX TIME 10m
        UNPARAMETRIZED
        TO outgoing INHERIT ALL FLUSH IMMEDIATE;

      CREATE SCHEMA combined_event_key (alternate I64, key I64);
      ALTER DEDUPLICATOR dedup_events
        ADD FROM incoming_b WHERE input.key > 0,
        SET COLLECT FOR 10ms MAX BATCH SIZE 1MiB,
        SET FILTER WHERE input.alternate > 0,
        SET DEDUPLICATE ON SCHEMA combined_event_key INHERIT ALL,
        SET MAX TIME 20m,
        SET DETACHED,
        ADD MATERIALIZED STATE state_events REQUIRED SKIP,
        ADD ROUTE TO audit INHERIT ALL FLUSH IMMEDIATE;
      SHOW CREATE DEDUPLICATOR dedup_events;
      """
    Then the last command output contains
      """
      CREATE DEDUPLICATOR dedup_events
        FROM incoming_a, incoming_b WHERE input.key > 0 COLLECT FOR 10ms MAX BATCH SIZE 1MiB
        DETACHED
        FILTER WHERE input.alternate > 0
        DEDUPLICATE ON SCHEMA combined_event_key
        INHERIT ALL
        MAX TIME 20m
        UNPARAMETRIZED
        USING MATERIALIZED STATE state_events REQUIRED SKIP
        TO outgoing
          INHERIT ALL
          FLUSH IMMEDIATE
        TO audit
          INHERIT ALL
          FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @alter_reorderer_show_create_roundtrip
  Scenario Outline: ALTER REORDERER applies ordered operations and SHOW CREATE renders the result
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( primary_key I64, secondary_key I64 );
      CREATE RELAY incoming_a SCHEMA event UNPARAMETRIZED;
      CREATE RELAY incoming_b SCHEMA event UNPARAMETRIZED;
      CREATE RELAY state_events SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE RELAY audit SCHEMA event UNPARAMETRIZED;
      CREATE SCHEMA primary_order ( primary_key I64 );
      CREATE SCHEMA combined_order ( secondary_key I64, primary_key I64 );
      CREATE REORDERER order_events
        FROM incoming_a
        BY SCHEMA primary_order INHERIT primary_key
        MAX TIME 10m
        UNPARAMETRIZED
        TO outgoing INHERIT ALL FLUSH IMMEDIATE;

      ALTER REORDERER order_events
        ADD FROM incoming_b WHERE input.primary_key > 0,
        SET COLLECT FOR 10ms MAX BATCH SIZE 1MiB,
        SET FILTER WHERE input.secondary_key > 0,
        SET BY SCHEMA combined_order INHERIT ALL,
        SET MAX TIME 20m,
        SET DETACHED,
        ADD MATERIALIZED STATE state_events REQUIRED SKIP,
        ADD ROUTE TO audit INHERIT ALL FLUSH IMMEDIATE;
      SHOW CREATE REORDERER order_events;
      """
    Then the last command output contains
      """
      CREATE REORDERER order_events
        FROM incoming_a, incoming_b WHERE input.primary_key > 0 COLLECT FOR 10ms MAX BATCH SIZE 1MiB
        DETACHED
        FILTER WHERE input.secondary_key > 0
        BY SCHEMA combined_order
        INHERIT ALL
        MAX TIME 20m
        UNPARAMETRIZED
        USING MATERIALIZED STATE state_events REQUIRED SKIP
        TO outgoing
          INHERIT ALL
          FLUSH IMMEDIATE
        TO audit
          INHERIT ALL
          FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @dynamic_deduplicator_max_time
  Scenario Outline: Deduplicator MAX TIME changes dynamically without losing its state
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( key I64, alternate I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( key integer, alternate integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-alter-dedup-dynamic.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_events_key (key I64);
      CREATE DEDUPLICATOR dedup_events
        FROM incoming
        DEDUPLICATE ON SCHEMA dedup_events_key INHERIT key
        MAX TIME 1h
        UNPARAMETRIZED
        TO outgoing INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION outgoing_subscription TO outgoing;
      START;
      """
    When http payload is posted to host "http-{{test_id}}-alter-dedup-dynamic.example.com" path "/events"
      """
      {"key":1,"alternate":1}
      """
    Then the relay subscription receives a payload
      """
      "key":1
      """
    When http payload is posted to host "http-{{test_id}}-alter-dedup-dynamic.example.com" path "/events"
      """
      {"key":1,"alternate":2}
      """
    Then the relay subscription does not receive a payload within "300ms"
    When these Plexus commands are executed on the leader node
      """
      ALTER DEDUPLICATOR dedup_events SET MAX TIME 1ms;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    Then within "5s" repeatedly posting http payload to host "http-{{test_id}}-alter-dedup-dynamic.example.com" path "/events" yields a relay subscription payload
      """
      {"key":1,"alternate":3}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @entity_pause_deduplicator_keyspace
  Scenario Outline: Deduplicator key changes use entity pause and purge the old keyspace
    Given entity gate deadline is configured as "5s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( key I64, alternate I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( key integer, alternate integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-alter-dedup-key.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_events_key (key I64);
      CREATE DEDUPLICATOR dedup_events
        FROM incoming
        DEDUPLICATE ON SCHEMA dedup_events_key INHERIT key
        MAX TIME 1h
        UNPARAMETRIZED
        TO outgoing INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION outgoing_subscription TO outgoing;
      START;
      """
    When http payload is posted to host "http-{{test_id}}-alter-dedup-key.example.com" path "/events"
      """
      {"key":1,"alternate":1}
      """
    Then the relay subscription receives a payload
      """
      "key":1
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER DEDUPLICATOR dedup_events SET DEDUPLICATE ON SCHEMA dedup_events_key SET key = input.alternate;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When http payload is posted to host "http-{{test_id}}-alter-dedup-key.example.com" path "/events"
      """
      {"key":2,"alternate":1}
      """
    Then the relay subscription receives a payload
      """
      "key":2
      """
    When http payload is posted to host "http-{{test_id}}-alter-dedup-key.example.com" path "/events"
      """
      {"key":3,"alternate":1}
      """
    Then the relay subscription does not receive a payload within "300ms"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @dynamic_reorderer_max_time
  Scenario Outline: Reorderer MAX TIME changes dynamically and releases buffered output
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( primary_key I64, secondary_key I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( primary_key integer, secondary_key integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-alter-reorder-dynamic.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SCHEMA primary_order ( primary_key I64 );
      CREATE REORDERER order_events
        FROM incoming
        BY SCHEMA primary_order INHERIT primary_key
        MAX TIME 1h
        UNPARAMETRIZED
        TO outgoing INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION outgoing_subscription TO outgoing;
      START;
      """
    When http payload is posted to host "http-{{test_id}}-alter-reorder-dynamic.example.com" path "/events"
      """
      {"primary_key":1,"secondary_key":1}
      """
    Then the relay subscription does not receive a payload within "300ms"
    When these Plexus commands are executed on the leader node
      """
      ALTER REORDERER order_events SET MAX TIME 1ms;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    Then the relay subscription receives a payload
      """
      "primary_key":1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @entity_pause_reorderer_ordering
  Scenario Outline: Reorderer ordering changes use entity pause and the new order takes effect
    Given entity gate deadline is configured as "5s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( primary_key I64, secondary_key I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-alter-reorder-key.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SCHEMA primary_order ( primary_key I64 );
      CREATE SCHEMA secondary_order ( secondary_key I64 );
      CREATE REORDERER order_events
        FROM incoming
        BY SCHEMA primary_order INHERIT primary_key
        MAX TIME 1s
        UNPARAMETRIZED
        TO outgoing INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION outgoing_subscription TO outgoing;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER REORDERER order_events SET BY SCHEMA secondary_order INHERIT secondary_key;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    # Both candidates enter one ingestion batch and share the reorder interval.
    When http payload is posted to host "http-{{test_id}}-alter-reorder-key.example.com" path "/events"
      """
      [{"primary_key":1,"secondary_key":2},{"primary_key":2,"secondary_key":1}]
      """
    Then within "5s" the relay subscription receives payloads in order
      """
      "primary_key":2
      "primary_key":1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @entity_pause_reorderer_held_rows
  Scenario Outline: An ordering change releases held rows in the order that admitted them, then orders new rows by the new key
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( primary_key I64, secondary_key I64, note STRING );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-alter-reorder-held.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SCHEMA primary_order ( primary_key I64 );
      CREATE SCHEMA secondary_order ( secondary_key I64 );
      CREATE REORDERER order_events
        FROM incoming
        BY SCHEMA primary_order INHERIT primary_key
        MAX TIME 1h
        UNPARAMETRIZED
        TO outgoing INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION outgoing_subscription TO outgoing;
      START;
      """
    # Neither MAX TIME nor the route's flush comes due during the scenario, so only the alteration
    # can release these rows.
    When http payload is posted to host "http-{{test_id}}-alter-reorder-held.example.com" path "/events"
      """
      [{"primary_key":2,"secondary_key":1,"note":"held-second"},{"primary_key":1,"secondary_key":2,"note":"held-first"}]
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees reorderer "order_events" hold 2 rows
    When these Plexus commands are executed on the leader node
      """
      ALTER REORDERER order_events SET BY SCHEMA secondary_order INHERIT secondary_key;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    And within "30s" the relay subscription receives payloads in order
      """
      "note":"held-first"
      "note":"held-second"
      """
    When http payload is posted to host "http-{{test_id}}-alter-reorder-held.example.com" path "/events"
      """
      [{"primary_key":1,"secondary_key":2,"note":"new-second"},{"primary_key":2,"secondary_key":1,"note":"new-first"}]
      """
    Then within "30s" client "reader" sees reorderer "order_events" hold 2 rows
    When these Plexus commands are executed on the leader node
      """
      ALTER REORDERER order_events SET MAX TIME 1ms;
      """
    Then within "30s" the relay subscription receives payloads in order
      """
      "note":"new-first"
      "note":"new-second"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
