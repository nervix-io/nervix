Feature: Materialized capture under bulk memory contention

  @restore_installation @deloxide_stress_restore
  Scenario Outline: A stopped materialized capture waits for bulk memory other work holds and succeeds once it frees on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, value I64, source STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, value integer, source string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY state SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY generated SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge backup-bulk-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/state';
      CREATE HTTP ENDPOINT INGESTOR ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO state INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE GENERATOR produce USING MATERIALIZED STATE state EACH 100ms PARAMETRIZED BY by_tenant
        TO generated SET tenant = branch.tenant, value = relay_state.state.value, source = relay_state.state.source
          FLUSH IMMEDIATE;
      START;
      CREATE SUBSCRIPTION initial_output TO generated;
      """
    And http payload is posted to host "backup-bulk-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"alpha","value":1,"source":"alpha-first"}
      """
    And http payload is posted to host "backup-bulk-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"beta","value":2,"source":"beta-state"}
      """
    And http payload is posted to host "backup-bulk-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"alpha","value":3,"source":"alpha-state"}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":3 | "source":"alpha-state"
      key={"tenant":"beta"} | "tenant":"beta" | "value":2 | "source":"beta-state"
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then the current leader node is saved as placeholder "leader"
    # The capture's bulk share is larger than the free room, so the owner waits for it while it
    # holds nothing of the class, and the cut stays pending instead of being refused.
    When bulk memory on every node keeps only "3145728" bytes free
    And the CLI begins backing up "domain {{domain}} --timeout 60s" from node "{{leader}}" into "accepted.nvxb" in the background
    Then the background CLI backup remains pending for "3s"
    When bulk memory on every node is released
    Then the background CLI backup finishes
    And the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    # A hostname belongs to one domain, so the original gives its own up before its copy is
    # restored beside it.
    When these Plexus commands are executed on the leader node
      """
      DROP INGESTOR ingestor;
      DROP ENDPOINT ingress;
      DROP VHOST edge;
      """
    Given the restore coordinator uses remote placement in a multi-node cluster
    When the CLI restores "domain {{domain}} --as {{domain}}_copy --resume" from "accepted.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}_copy" with 0 resource versions and 11 models
    Given the active domain is "{{domain}}_copy"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_output TO generated;
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":3 | "source":"alpha-state"
      key={"tenant":"beta"} | "tenant":"beta" | "value":2 | "source":"beta-state"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
