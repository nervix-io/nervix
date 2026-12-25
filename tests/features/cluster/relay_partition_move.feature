Feature: A relay partition that moves while it takes over a row from another partition

  # Under four partitions beta lies in partition 1, and under eight in partition 5. As soon as the
  # new count applies, the relay's partition 5 asks partition 1 for beta's profile. Every scenario
  # holds that profile just before partition 5 takes it in, so a step decides when it arrives.
  #
  # A planned move copies what partition 5 holds, commits, and only then lets the next owner run the
  # partition. Every scenario also holds the move between the copy and the commit. A profile that
  # the former owner took in there would be in no partition once the move is over: the copy lacks it,
  # and partition 1 would have been asked to forget it.
  Background:
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA profile ( tenant STRING, tier STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge moved-relay-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec TIMESTAMP NOW
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    When http payload is posted to node "node-1" with host "moved-relay-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"beta","tier":"bronze"}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"bronze"}}
      """
    Given the claimant of a moved row of relay "profiles" pauses before handling it
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then the claimant of a moved row of relay "profiles" reaches its pause
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the owner of every partition of relay "profiles" is saved with placeholder prefix "before"
    And a cluster node other than placeholder "before_5" is saved as placeholder "destination"
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      RELOCATE RELAY profiles PARTITION 5 ONTO NODE {{destination}} IGNORE PREFERENCES;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached

  # The former owner puts the profile off, and partition 1 keeps it for as long as the move is held.
  # The next owner finds it there and takes it over itself.
  @ownership-state-handoff
  Scenario: A profile that arrives after its new partition was copied is there once the partition has moved
    When the claimant of a moved row of relay "profiles" is released from its pause
    Then for "5s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" keeps reporting these moves, whatever their owners
      """
      relay profiles partition 1: held=1 claiming=0 waiting=0 claimed=0
      relay profiles partition 5: held=0 claiming=1 waiting=0 claimed=0
      """
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the owner of every partition of relay "profiles" is saved with placeholder prefix "after"
    And placeholder "after_5" equals placeholder "destination"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" reports no partition transition
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"bronze"}}
      """

  # The destination stops taking new units while the move is held, so the commit is refused and the
  # move is given up. The owner that stays then takes in the profile it had put off.
  @ownership-state-handoff
  Scenario: A profile that arrives while its new partition's move is held is there once the move is given up
    When the claimant of a moved row of relay "profiles" is released from its pause
    Then for "5s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" keeps reporting these moves, whatever their owners
      """
      relay profiles partition 1: held=1 claiming=0 waiting=0 claimed=0
      relay profiles partition 5: held=0 claiming=1 waiting=0 claimed=0
      """
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE {{destination}};
      """
    And the ownership handoff commit pause for domain "{{domain}}" is released
    Then the background Plexus execution fails with "failed to commit the relocation onto node"
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the owner of every partition of relay "profiles" is saved with placeholder prefix "after"
    And placeholder "after_5" equals placeholder "before_5"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" reports no partition transition
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"bronze"}}
      """

  # The same steps with one difference: the profile arrives only after the move. The former owner
  # takes nothing over any more, so the next owner asks partition 1 for the profile again.
  @ownership-state-handoff
  Scenario: A profile that arrives after its new partition has moved is there too
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    When the claimant of a moved row of relay "profiles" is released from its pause
    And these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the owner of every partition of relay "profiles" is saved with placeholder prefix "after"
    And placeholder "after_5" equals placeholder "destination"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" reports no partition transition
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"bronze"}}
      """
