@snapshot_receive_admission @deloxide_stress_restore
Feature: Snapshot receive decoding under overlapping bulk memory

  # A full bulk class holds a snapshot receive's decoding back until it frees room; nothing refuses
  # the receive, and the exact checkpoint transfers once the class frees.
  Scenario Outline: A snapshot receive waits for overlapping decode memory and preserves both branches on <cluster_size> nodes with <key_bytes> byte keys
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And two snapshot tenant placeholders contain <key_bytes> bytes each
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, value I64, source STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, value integer, source string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY accepted SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge snapshot-receive-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_events_key (value I64, source STRING);
      CREATE DEDUPLICATOR unique_events FROM events DEDUPLICATE ON SCHEMA unique_events_key INHERIT value, source
        MAX TIME 30m PARAMETRIZED BY by_tenant
        TO accepted INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE DEDUPLICATOR unique_events ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO accepted;
      """
    And http payload is posted to host "snapshot-receive-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"{{snapshot_alpha}}","value":1,"source":"alpha-one"}
      """
    And http payload is posted to host "snapshot-receive-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"{{snapshot_beta}}","value":1,"source":"beta-one"}
      """
    And http payload is posted to host "snapshot-receive-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"{{snapshot_alpha}}","value":2,"source":"alpha-two"}
      """
    And http payload is posted to host "snapshot-receive-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"{{snapshot_beta}}","value":2,"source":"beta-two"}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"{{snapshot_alpha}}"} | "tenant":"{{snapshot_alpha}}" | "value":1 | "source":"alpha-one"
      key={"tenant":"{{snapshot_beta}}"} | "tenant":"{{snapshot_beta}}" | "value":1 | "source":"beta-one"
      key={"tenant":"{{snapshot_alpha}}"} | "tenant":"{{snapshot_alpha}}" | "value":2 | "source":"alpha-two"
      key={"tenant":"{{snapshot_beta}}"} | "tenant":"{{snapshot_beta}}" | "value":2 | "source":"beta-two"
      """
    And the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}} --timeout 60s" from node "{{leader}}" into "snapshot.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And snapshot checkpoints in backup "snapshot.nvxb" wait for overlapping receive memory on node "node-1" and transfer completely after release
    And within "60s" every node reserves only the bulk memory the scenario holds

    Examples:
      | cluster_size | key_bytes |
      | 1            | 1400      |
      | 3            | 1400      |
      | 1            | 2400      |
      | 3            | 2400      |
