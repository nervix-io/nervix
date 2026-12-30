Feature: Placement policies

  Scenario Outline: Placement rules and domain-wide rules are inspectable through Plexus
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT domain_policy DOMAIN WIDE PREFER COLOCATION;
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY placement_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage_one SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage_two SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION corridor_source FROM placement_input UNPARAMETRIZED
        TO placement_stage_one INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_middle FROM placement_stage_one UNPARAMETRIZED
        TO placement_stage_two INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_emitter FROM placement_stage_two UNPARAMETRIZED
        TO placement_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT corridor_policy
        FROM corridor_source
        TO corridor_emitter
        PREFER COLOCATION
        RANK 3;
      START;
      SHOW CREATE PLACEMENT corridor_policy;
      """
    Then the last command output contains
      """
      CREATE PLACEMENT corridor_policy FROM corridor_source TO corridor_emitter PREFER COLOCATION RANK 3;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW PLACEMENTS;
      """
    Then the last command output contains
      """
      corridor_policy
      """
    And the last command output contains
      """
      PREFER COLOCATION
      """
    And the last command output contains
      """
      rank=3
      """
    And the last command output contains
      """
      coverage=effective
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE PLACEMENT corridor_policy;
      """
    Then the last command output contains
      """
      placement: corridor_policy
      """
    And the last command output contains
      """
      policy: PREFER COLOCATION
      """
    And the last command output contains
      """
      rank: 3
      """
    And the last command output contains
      """
      connected: true
      """
    And the last command output contains
      """
      covered: corridor_source, placement_stage_one, corridor_middle, placement_stage_two, corridor_emitter
      """
    And the last command output contains
      """
      witness: corridor_source -> placement_stage_one -> corridor_middle -> placement_stage_two -> corridor_emitter
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      placement:
      """
    And the last command output contains
      """
      scope=domain-wide policy=PREFER COLOCATION
      """
    And the last command output contains
      """
      rule count: 2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: REQUIRE COLOCATION keeps a complete corridor on one cluster node
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT domain_policy DOMAIN WIDE SUGGEST SEPARATION;
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY placement_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage_one SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage_two SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION corridor_source FROM placement_input UNPARAMETRIZED
        TO placement_stage_one INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_middle FROM placement_stage_one UNPARAMETRIZED
        TO placement_stage_two INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_emitter FROM placement_stage_two UNPARAMETRIZED
        TO placement_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT keep_corridor_local
        FROM corridor_source
        TO corridor_emitter
        REQUIRE COLOCATION
        RANK 1;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "corridor_source" is saved as placeholder "corridor_owner"
    And within "5s" node "node-1" eventually reports scheduled "relay" "placement_stage_one" owner equals placeholder "corridor_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "corridor_middle" owner equals placeholder "corridor_owner"
    And within "5s" node "node-1" eventually reports scheduled "relay" "placement_stage_two" owner equals placeholder "corridor_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "corridor_emitter" owner equals placeholder "corridor_owner"
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      members: corridor_emitter, corridor_middle, corridor_source, placement_stage_one, placement_stage_two
      """
    And the last command output contains
      """
      host: {{corridor_owner}}
      """

  # The group got both of its servers while a third one took no work. Later that one runs the least,
  # so by load the copy of a new member would go there. A failover would then find no server that has
  # a copy of every member.
  Scenario: A graph node that joins a running REQUIRE COLOCATION group has its copy where the group has its copies
    Given the production sticky scheduler is configured
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA purchase ( purchase_id STRING );
      CREATE RELAY incoming SCHEMA purchase UNPARAMETRIZED;
      CREATE RELAY first_seen SCHEMA purchase UNPARAMETRIZED;
      BEGIN;
      CREATE DEDUPLICATOR first_check FROM incoming
        DEDUPLICATE ON SCHEMA purchase INHERIT purchase_id MAX TIME 10m
        UNPARAMETRIZED
        TO first_seen INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT first_together FROM incoming TO first_seen REQUIRE COLOCATION;
      COMMIT;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "deduplicator" "first_check" is saved as placeholder "owner"
    And the first replica for scheduled "deduplicator" "first_check" in the last cluster status is saved as placeholder "copy"
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE node-1;
      BEGIN;
      CREATE RELAY kept SCHEMA purchase UNPARAMETRIZED;
      CREATE DEDUPLICATOR second_check FROM first_seen
        DEDUPLICATE ON SCHEMA purchase INHERIT purchase_id MAX TIME 10m
        UNPARAMETRIZED
        TO kept INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT second_together FROM first_seen TO second_check REQUIRE COLOCATION;
      COMMIT;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=deduplicator name=first_check owner={{owner}} replicas={{copy}}
      """
    And the last command output contains
      """
      kind=deduplicator name=second_check owner={{owner}} replicas={{copy}}
      """

  Scenario: A materialized-state dependency forms a placement corridor
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT domain_policy DOMAIN WIDE SUGGEST SEPARATION;
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY state_writer_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY state_cache SCHEMA placement_event UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY state_reader_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY state_reader_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION state_writer FROM state_writer_input UNPARAMETRIZED
        TO state_cache INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION state_reader FROM state_reader_input UNPARAMETRIZED
        USING MATERIALIZED STATE state_cache REQUIRED SKIP
        TO state_reader_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT state_dependency_local
        FROM state_cache
        TO state_reader
        REQUIRE COLOCATION
        RANK 1;
      START;
      DESCRIBE PLACEMENT state_dependency_local;
      """
    Then the last command output contains
      """
      pair: state_cache -> state_reader
      """
    And the last command output contains
      """
      connected: true
      """
    And the last command output contains
      """
      covered: state_cache, state_reader
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "relay" "state_cache" is saved as placeholder "state_group_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "state_reader" owner equals placeholder "state_group_owner"

  Scenario: PREFER COLOCATION overrides the spreading domain-wide rule for a new assignment
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT domain_policy DOMAIN WIDE SUGGEST SEPARATION;
      BEGIN;
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY placement_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY control_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY control_stage SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY control_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION corridor_source FROM placement_input UNPARAMETRIZED
        TO placement_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_emitter FROM placement_stage UNPARAMETRIZED
        TO placement_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION control_source FROM control_input UNPARAMETRIZED
        TO control_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION control_sink FROM control_stage UNPARAMETRIZED
        TO control_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT prefer_local
        FROM corridor_source
        TO corridor_emitter
        PREFER COLOCATION RANK 1;
      COMMIT;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "corridor_source" is saved as placeholder "source_owner"
    And within "5s" node "node-1" eventually reports scheduled "relay" "placement_stage" owner equals placeholder "source_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "corridor_emitter" owner equals placeholder "source_owner"
    And the last cluster status owner for scheduled "junction" "control_source" is saved as placeholder "control_owner"
    And the last cluster status owner for scheduled "relay" "control_stage" is saved as placeholder "control_stage_owner"
    And within "5s" node "node-1" eventually reports scheduled "relay" "control_stage" owner different from placeholder "control_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "control_sink" owner different from placeholder "control_stage_owner"

  Scenario: SUGGEST SEPARATION overrides upstream locality for a new assignment
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT domain_policy DOMAIN WIDE PREFER COLOCATION;
      BEGIN;
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY placement_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION corridor_source FROM placement_input UNPARAMETRIZED
        TO placement_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_emitter FROM placement_stage UNPARAMETRIZED
        TO placement_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT spread_corridor
        FROM corridor_source
        TO corridor_emitter
        SUGGEST SEPARATION RANK 1;
      COMMIT;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "corridor_source" is saved as placeholder "source_owner"
    And the last cluster status owner for scheduled "relay" "placement_stage" is saved as placeholder "stage_owner"
    And within "5s" node "node-1" eventually reports scheduled "relay" "placement_stage" owner different from placeholder "source_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "corridor_emitter" owner different from placeholder "stage_owner"

  Scenario: Changing a soft placement policy does not migrate existing assignments
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      BEGIN;
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY placement_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION corridor_source FROM placement_input UNPARAMETRIZED
        TO placement_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_emitter FROM placement_stage UNPARAMETRIZED
        TO placement_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT existing_soft_policy
        FROM corridor_source
        TO corridor_emitter
        SUGGEST SEPARATION;
      COMMIT;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "corridor_source" is saved as placeholder "original_source_owner"
    And the last cluster status owner for scheduled "relay" "placement_stage" is saved as placeholder "original_stage_owner"
    And the last cluster status owner for scheduled "junction" "corridor_emitter" is saved as placeholder "original_sink_owner"
    And within "5s" node "node-1" eventually reports scheduled "relay" "placement_stage" owner different from placeholder "original_source_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "corridor_emitter" owner different from placeholder "original_stage_owner"
    When these Plexus commands are executed on the leader node
      """
      ALTER PLACEMENT existing_soft_policy SET POLICY PREFER COLOCATION;
      SHOW CLUSTER STATUS;
      """
    Then within "5s" node "node-1" eventually reports scheduled "junction" "corridor_source" owner equals placeholder "original_source_owner"
    And within "5s" node "node-1" eventually reports scheduled "relay" "placement_stage" owner equals placeholder "original_stage_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "corridor_emitter" owner equals placeholder "original_sink_owner"
    And within "5s" node "node-1" eventually reports scheduled "relay" "placement_stage" owner different from placeholder "original_source_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "corridor_emitter" owner different from placeholder "original_stage_owner"

  Scenario Outline: A stronger rank overrides a claim and equal-rank policy claims conflict
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY placement_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION corridor_source FROM placement_input UNPARAMETRIZED
        TO placement_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_emitter FROM placement_stage UNPARAMETRIZED
        TO placement_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT keep_local
        FROM corridor_source
        TO corridor_emitter
        REQUIRE COLOCATION
        RANK 2;
      CREATE PLACEMENT carve_out
        FROM corridor_source
        TO corridor_emitter
        NEUTRAL
        RANK 1;
      DESCRIBE PLACEMENT keep_local;
      """
    Then the last command output contains
      """
      overridden by: carve_out
      """
    And the last command output contains
      """
      effective policy: NEUTRAL
      """
    When these Plexus commands fail
      """
      ALTER PLACEMENT carve_out SET RANK 2;
      """
    Then the last command error contains
      """
      keep_local
      """
    And the last command error contains
      """
      carve_out
      """
    And the last command error contains
      """
      conflict at equal rank
      """
    And the last command error contains
      """
      runtime nodes
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE PLACEMENT carve_out;
      """
    Then the last command output contains
      """
      CREATE PLACEMENT carve_out FROM corridor_source TO corridor_emitter NEUTRAL RANK 1;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A placement with no connected endpoint pair is valid and visibly empty
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY left_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY left_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY right_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY right_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION disconnected_source FROM left_input UNPARAMETRIZED
        TO left_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION disconnected_sink FROM right_input UNPARAMETRIZED
        TO right_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT disconnected_corridor
        FROM disconnected_source
        TO disconnected_sink
        REQUIRE COLOCATION;
      SHOW PLACEMENTS;
      """
    Then the last command output contains
      """
      disconnected_corridor
      """
    And the last command output contains
      """
      coverage=empty
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE PLACEMENT disconnected_corridor;
      """
    Then the last command output contains
      """
      connected: false
      """
    And the last command output contains
      """
      covered: (none)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Placement coverage grows and shrinks with topology edits
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY left_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY left_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY right_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY right_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION disconnected_source FROM left_input UNPARAMETRIZED
        TO left_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION disconnected_sink FROM right_input UNPARAMETRIZED
        TO right_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT changing_corridor
        FROM disconnected_source
        TO disconnected_sink
        REQUIRE COLOCATION
        RANK 1;
      START;
      DESCRIBE PLACEMENT changing_corridor;
      """
    Then the last command output contains
      """
      connected: false
      """
    And the last command output contains
      """
      covered: (none)
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE JUNCTION corridor_bridge FROM left_output UNPARAMETRIZED
        TO right_input INHERIT ALL FLUSH IMMEDIATE;
      DESCRIBE PLACEMENT changing_corridor;
      """
    Then the last command output contains
      """
      connected: true
      """
    And the last command output contains
      """
      covered: disconnected_source, left_output, corridor_bridge, right_input, disconnected_sink
      """
    And the last command output contains
      """
      witness: disconnected_source -> left_output -> corridor_bridge -> right_input -> disconnected_sink
      """
    When these Plexus commands are executed on the leader node
      """
      DROP JUNCTION corridor_bridge;
      DESCRIBE PLACEMENT changing_corridor;
      """
    Then the last command output contains
      """
      connected: false
      """
    And the last command output contains
      """
      covered: (none)
      """

  Scenario Outline: ALTER and DROP PLACEMENT preserve operation order and member pins
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY placement_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION corridor_source FROM placement_input UNPARAMETRIZED
        TO placement_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_emitter FROM placement_stage UNPARAMETRIZED
        TO placement_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT managed_corridor
        FROM corridor_source
        TO corridor_emitter
        REQUIRE COLOCATION
        RANK 3;
      ALTER PLACEMENT managed_corridor
        SET POLICY PREFER COLOCATION,
        SET RANK 2,
        RENAME TO renamed_corridor,
        DROP RANK;
      SHOW CREATE PLACEMENT renamed_corridor;
      """
    Then the last command output contains
      """
      CREATE PLACEMENT renamed_corridor FROM corridor_source TO corridor_emitter PREFER COLOCATION;
      """
    When these Plexus commands fail
      """
      DROP JUNCTION corridor_emitter;
      """
    Then the last command error contains
      """
      corridor_emitter
      """
    And the last command error contains
      """
      renamed_corridor
      """
    When these Plexus commands are executed on the leader node
      """
      DROP PLACEMENT renamed_corridor;
      DROP JUNCTION corridor_emitter;
      SHOW PLACEMENTS;
      """
    Then the last command output does not contain
      """
      renamed_corridor
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Invalid placement ranks and members report semantic diagnostics
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA placement_event ( id I64 );
      CREATE WIRE JSON SCHEMA placement_event_wire MODE STRICT ( id integer );
      CREATE WIRE JSON CODEC placement_event_codec
        FROM WIRE SCHEMA placement_event_wire
        TO SCHEMA placement_event;
      CREATE RELAY placement_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE VHOST edge placement-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT placement_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR endpoint_ingestor
        FROM placement_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING placement_event_codec
        TO placement_input INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_source FROM placement_input UNPARAMETRIZED
        TO placement_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_emitter FROM placement_stage UNPARAMETRIZED
        TO placement_output INHERIT ALL FLUSH IMMEDIATE;
      """
    When these Plexus commands fail
      """
      CREATE PLACEMENT bad_rank
        FROM corridor_source
        TO corridor_emitter
        REQUIRE COLOCATION
        RANK 0;
      """
    Then the last command error contains
      """
      RANK 0
      """
    When these Plexus commands fail
      """
      CREATE PLACEMENT unknown_member
        FROM missing_runtime_node
        TO corridor_emitter
        REQUIRE COLOCATION;
      """
    Then the last command error contains
      """
      missing_runtime_node
      """
    When these Plexus commands fail
      """
      CREATE PLACEMENT endpoint_member
        FROM endpoint_ingestor
        TO corridor_emitter
        REQUIRE COLOCATION;
      """
    Then the last command error contains
      """
      endpoint_ingestor
      """
    And the last command error contains
      """
      not placement-eligible
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @planned-handoff
  Scenario: Changing a domain-wide rule to REQUIRE COLOCATION uses one gated handoff
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT domain_policy DOMAIN WIDE SUGGEST SEPARATION;
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY placement_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION corridor_source FROM placement_input UNPARAMETRIZED
        TO placement_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_emitter FROM placement_stage UNPARAMETRIZED
        TO placement_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      SHOW CLUSTER STATUS;
      """
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      ALTER PLACEMENT domain_policy SET POLICY REQUIRE COLOCATION;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE; planned relocations:
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "corridor_source" is saved as placeholder "consolidated_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "corridor_emitter" owner equals placeholder "consolidated_owner"

  @command_completion
  Scenario: A disconnected standalone command resumes by execution reference
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT domain_policy DOMAIN WIDE SUGGEST SEPARATION;
      CREATE SCHEMA detached_event ( id I64 );
      CREATE RELAY detached_input SCHEMA detached_event UNPARAMETRIZED;
      CREATE RELAY detached_stage SCHEMA detached_event UNPARAMETRIZED;
      CREATE RELAY detached_output SCHEMA detached_event UNPARAMETRIZED;
      CREATE JUNCTION detached_source FROM detached_input UNPARAMETRIZED
        TO detached_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION detached_sink FROM detached_stage UNPARAMETRIZED
        TO detached_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When this Plexus command request with execution reference "detached-placement" begins executing in the background on the leader node
      """
      ALTER PLACEMENT domain_policy SET POLICY REQUIRE COLOCATION;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When the background command request connection is dropped
    And the entity gate pause for domain "{{domain}}" is released
    And this Plexus command request with execution reference "detached-placement" is executed on the leader node
      """
      ALTER PLACEMENT domain_policy SET POLICY REQUIRE COLOCATION;
      """
    Then the last command output contains
      """
      altered placement 'domain_policy'
      """
    When these Plexus commands are executed on node "node-2"
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      scope=domain-wide policy=REQUIRE COLOCATION
      """

  @command_completion
  Scenario: A caller deadline detaches from standalone command execution
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT domain_policy DOMAIN WIDE SUGGEST SEPARATION;
      CREATE SCHEMA deadline_event ( id I64 );
      CREATE RELAY deadline_input SCHEMA deadline_event UNPARAMETRIZED;
      CREATE RELAY deadline_stage SCHEMA deadline_event UNPARAMETRIZED;
      CREATE RELAY deadline_output SCHEMA deadline_event UNPARAMETRIZED;
      CREATE JUNCTION deadline_source FROM deadline_input UNPARAMETRIZED
        TO deadline_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION deadline_sink FROM deadline_stage UNPARAMETRIZED
        TO deadline_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When this Plexus command request with execution reference "deadline-placement" begins executing in the background on the leader node
      """
      ALTER PLACEMENT domain_policy SET POLICY REQUIRE COLOCATION;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When the background command caller deadline expires after "100ms"
    And the entity gate pause for domain "{{domain}}" is released
    And this Plexus command request with execution reference "deadline-placement" is executed on the leader node
      """
      ALTER PLACEMENT domain_policy SET POLICY REQUIRE COLOCATION;
      """
    Then the last command output contains
      """
      altered placement 'domain_policy'
      """
    When these Plexus commands are executed on node "node-3"
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      scope=domain-wide policy=REQUIRE COLOCATION
      """

  @transaction-planned-handoff
  Scenario: A transactional placement consolidation commits one gated schedule
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT domain_policy DOMAIN WIDE SUGGEST SEPARATION;
      CREATE SCHEMA transaction_placement_event ( id I64 );
      CREATE RELAY transaction_placement_input SCHEMA transaction_placement_event UNPARAMETRIZED;
      CREATE RELAY transaction_placement_stage SCHEMA transaction_placement_event UNPARAMETRIZED;
      CREATE RELAY transaction_placement_output SCHEMA transaction_placement_event UNPARAMETRIZED;
      CREATE JUNCTION transaction_corridor_source FROM transaction_placement_input UNPARAMETRIZED
        TO transaction_placement_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION transaction_corridor_sink FROM transaction_placement_stage UNPARAMETRIZED
        TO transaction_placement_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "transaction_corridor_source" is saved as placeholder "transaction_source_owner"
    And the last cluster status owner for scheduled "junction" "transaction_corridor_sink" is saved as placeholder "transaction_sink_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "transaction_corridor_sink" owner different from placeholder "transaction_source_owner"
    Given client "owner" is connected to the leader node
    When client "owner" executes these Plexus commands
      """
      BEGIN;
      CREATE PLACEMENT transaction_corridor_local
        FROM transaction_corridor_source
        TO transaction_corridor_sink
        REQUIRE COLOCATION RANK 1;
      """
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When client "owner" begins executing these Plexus commands in the background
      """
      COMMIT;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    And within "5s" node "node-1" eventually reports scheduled "junction" "transaction_corridor_source" owner equals placeholder "transaction_source_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "transaction_corridor_sink" owner equals placeholder "transaction_sink_owner"
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    And the last command output contains
      """
      planned relocations: 2
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "transaction_corridor_source" is saved as placeholder "transaction_consolidated_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "transaction_corridor_sink" owner equals placeholder "transaction_consolidated_owner"

  @planned-handoff-timeout
  Scenario: A timed-out placement consolidation leaves its model and schedule unchanged
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT domain_policy DOMAIN WIDE SUGGEST SEPARATION;
      CREATE SCHEMA placement_timeout_event ( seq I64 );
      CREATE WIRE JSON SCHEMA placement_timeout_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC placement_timeout_codec
        FROM WIRE SCHEMA placement_timeout_wire
        TO SCHEMA placement_timeout_event;
      CREATE RELAY placement_timeout_input SCHEMA placement_timeout_event UNPARAMETRIZED;
      CREATE RELAY placement_timeout_output SCHEMA placement_timeout_event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge placement-timeout-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT placement_timeout_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR placement_timeout_ingestor
        FROM placement_timeout_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING placement_timeout_codec
        TO placement_timeout_input INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION placement_timeout_junction FROM placement_timeout_input UNPARAMETRIZED
        TO placement_timeout_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT placement_timeout_sink CONFIG {
        addr = '{{zeromq_emit_addr}}',
        bind = 'false',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER placement_timeout_emitter FROM placement_timeout_output
        TO placement_timeout_sink MODE NO ACK RETRY POLICY BACKOFF 10ms MAX 100ms
          ENCODE USING placement_timeout_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "placement_timeout_junction" is saved as placeholder "placement_timeout_source_owner"
    And the last cluster status owner for scheduled "emitter" "placement_timeout_emitter" is saved as placeholder "placement_timeout_emitter_owner"
    And within "5s" node "node-1" eventually reports scheduled "emitter" "placement_timeout_emitter" owner different from placeholder "placement_timeout_source_owner"
    When emitter "placement_timeout_emitter" enters stall mode
    And http payload is posted to node "node-1" with host "placement-timeout-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then within "5s" DESCRIBE EMITTER "placement_timeout_emitter" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    Given the next pending entity drain in domain "{{domain}}" is forced to time out
    When these Plexus commands fail with "timed out draining domain"
      """
      CREATE PLACEMENT placement_timeout_local
        FROM placement_timeout_junction
        TO placement_timeout_emitter
        REQUIRE COLOCATION RANK 1;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then within "5s" node "node-1" eventually reports scheduled "junction" "placement_timeout_junction" owner equals placeholder "placement_timeout_source_owner"
    And within "5s" node "node-1" eventually reports scheduled "emitter" "placement_timeout_emitter" owner equals placeholder "placement_timeout_emitter_owner"
    When emitter "placement_timeout_emitter" leaves fault mode
    Then the observed broker receives a payload
      """
      "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE PLACEMENT placement_timeout_local
        FROM placement_timeout_junction
        TO placement_timeout_emitter
        REQUIRE COLOCATION RANK 1;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    And the last command output contains
      """
      planned relocations: 1
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "placement_timeout_junction" is saved as placeholder "placement_timeout_consolidated_owner"
    And within "5s" node "node-1" eventually reports scheduled "emitter" "placement_timeout_emitter" owner equals placeholder "placement_timeout_consolidated_owner"

  Scenario: Draining a REQUIRE COLOCATION host relocates the group atomically
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY placement_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION corridor_source FROM placement_input UNPARAMETRIZED
        TO placement_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_emitter FROM placement_stage UNPARAMETRIZED
        TO placement_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT keep_corridor_local
        FROM corridor_source TO corridor_emitter REQUIRE COLOCATION RANK 1;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "corridor_source" is saved as placeholder "drained_group_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "corridor_emitter" owner equals placeholder "drained_group_owner"
    When these Plexus commands are executed on the leader node
      """
      DRAIN NODE {{drained_group_owner}};
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "corridor_source" is saved as placeholder "relocated_group_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "corridor_source" owner different from placeholder "drained_group_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "corridor_emitter" owner equals placeholder "relocated_group_owner"

  Scenario: Failover relocates a REQUIRE COLOCATION group atomically
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA placement_event ( id I64 );
      CREATE RELAY placement_input SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_stage SCHEMA placement_event UNPARAMETRIZED;
      CREATE RELAY placement_output SCHEMA placement_event UNPARAMETRIZED;
      CREATE JUNCTION corridor_source FROM placement_input UNPARAMETRIZED
        TO placement_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_emitter FROM placement_stage UNPARAMETRIZED
        TO placement_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT keep_corridor_local
        FROM corridor_source TO corridor_emitter REQUIRE COLOCATION RANK 1;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "corridor_source" is saved as placeholder "failed_group_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "corridor_emitter" owner equals placeholder "failed_group_owner"
    And a node other than placeholder "failed_group_owner" is saved as placeholder "failover_query_node"
    When node "{{failed_group_owner}}" is stopped
    Then node "{{failover_query_node}}" eventually observes a stable leader
    And within "20s" node "{{failover_query_node}}" eventually reports scheduled "junction" "corridor_source" owner different from placeholder "failed_group_owner"
    Then the last cluster status owner for scheduled "junction" "corridor_source" is saved as placeholder "failover_group_owner"
    And within "5s" node "{{failover_query_node}}" eventually reports scheduled "junction" "corridor_emitter" owner equals placeholder "failover_group_owner"
