@large_state_copies
Feature: Large state copies move in bounded chunks
  A copy of a unit's state travels between nodes in chunks of the bulk transport. The owner reads
  each chunk from its state store, and the receiver writes each chunk to its own store as it
  arrives, so neither holds the whole copy in memory for transport. A node that must decode a
  whole copy to run the unit checks it against Data and the Quiesce Extra. If it can never fit,
  the destination refuses the move before it commits.

  Each deduplicator key carries a 1 MiB note. Four keys make an image longer than 4 MiB and
  require many chunks, even when the receiving node has room to decode the complete copy.

  Background:
    Given a repeated text placeholder "large_note" of 1048576 bytes is prepared

  Scenario: A single node restarts with a deduplicator state that spans many chunks
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64, note STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer, note string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA accepted_event ( tenant STRING, seq I64, note_bytes I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY accepted SCHEMA accepted_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge large-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_events_key (seq I64, note STRING);
      CREATE DEDUPLICATOR unique_events FROM events DEDUPLICATE ON SCHEMA unique_events_key INHERIT seq, note
        MAX TIME 30m PARAMETRIZED BY by_tenant
        TO accepted SET tenant = input.tenant, seq = input.seq, note_bytes = octet_length(input.note)
        FLUSH IMMEDIATE;
      START;
      CREATE SUBSCRIPTION observed TO accepted;
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":2,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":3,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":4,"note":"{{large_note}}"}
      """
    Then within "60s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":1,"tenant":"acme"}
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":2,"tenant":"acme"}
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":3,"tenant":"acme"}
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":4,"tenant":"acme"}
      """
    When the cluster is restarted
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restarted TO accepted;
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":4,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1,"note":"{{large_note}}"}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":5,"note":"{{large_note}}"}
      """
    Then within "60s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":5,"tenant":"acme"}
      """

  Scenario: A replica takes over a deduplicator state that spans many chunks
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64, note STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer, note string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA accepted_event ( tenant STRING, seq I64, note_bytes I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY accepted SCHEMA accepted_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge large-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_events_key (seq I64, note STRING);
      CREATE DEDUPLICATOR unique_events FROM events DEDUPLICATE ON SCHEMA unique_events_key INHERIT seq, note
        MAX TIME 30m PARAMETRIZED BY by_tenant
        TO accepted SET tenant = input.tenant, seq = input.seq, note_bytes = octet_length(input.note)
        FLUSH IMMEDIATE;
      START;
      RELOCATE DEDUPLICATOR unique_events ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "60s" node "node-1" eventually reports scheduled "deduplicator" "unique_events" owner "node-2"
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the first replica for scheduled "deduplicator" "unique_events" in the last cluster status is saved as placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION observed TO accepted;
      """
    And http payload is acknowledged within "60s" by node "{{promoted_replica}}" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "{{promoted_replica}}" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":2,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "{{promoted_replica}}" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":3,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "{{promoted_replica}}" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":4,"note":"{{large_note}}"}
      """
    Then within "60s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":1,"tenant":"acme"}
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":2,"tenant":"acme"}
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":3,"tenant":"acme"}
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":4,"tenant":"acme"}
      """
    # The owner persists and announces its keys every 100 ms, and its replica catches up within a
    # second; the copy is twice the owner's restore pool.
    When physical time passes for "5s"
    And node "node-2" is stopped
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "90s" node "{{promoted_replica}}" eventually reports scheduled "deduplicator" "unique_events" owner equals placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION promoted TO accepted;
      """
    And http payload is acknowledged within "60s" by node "{{promoted_replica}}" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":4,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "{{promoted_replica}}" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":3,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "{{promoted_replica}}" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":2,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "{{promoted_replica}}" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1,"note":"{{large_note}}"}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is acknowledged within "60s" by node "{{promoted_replica}}" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":5,"note":"{{large_note}}"}
      """
    Then within "60s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":5,"tenant":"acme"}
      """

  Scenario: A deduplicator state that spans many chunks moves with a relocation
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64, note STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer, note string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA accepted_event ( tenant STRING, seq I64, note_bytes I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY accepted SCHEMA accepted_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge large-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_events_key (seq I64, note STRING);
      CREATE DEDUPLICATOR unique_events FROM events DEDUPLICATE ON SCHEMA unique_events_key INHERIT seq, note
        MAX TIME 30m PARAMETRIZED BY by_tenant
        TO accepted SET tenant = input.tenant, seq = input.seq, note_bytes = octet_length(input.note)
        FLUSH IMMEDIATE;
      START;
      RELOCATE DEDUPLICATOR unique_events ONTO NODE node-2 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO accepted;
      """
    Then within "60s" node "node-1" eventually reports scheduled "deduplicator" "unique_events" owner "node-2"
    When http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":2,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":3,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":4,"note":"{{large_note}}"}
      """
    Then within "60s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":1,"tenant":"acme"}
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":2,"tenant":"acme"}
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":3,"tenant":"acme"}
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":4,"tenant":"acme"}
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE DEDUPLICATOR unique_events ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then within "60s" node "node-1" eventually reports scheduled "deduplicator" "unique_events" owner "node-3"
    When http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":4,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":3,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":2,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1,"note":"{{large_note}}"}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":5,"note":"{{large_note}}"}
      """
    Then within "60s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":5,"tenant":"acme"}
      """

  Scenario: A relocation is refused before it commits if the checkpoint cannot fit at its destination
    Given node-3 starts with execution-data-memory-bytes = 3MiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    And node-3 starts with execution-quiesce-extra-bytes = 512KiB
    And node-3 starts with execution-relay-encoded-bytes = 512KiB
    And node-3 starts with execution-relay-decoded-bytes = 512KiB
    And node-3 starts with execution-relay-scratch-bytes = 384KiB
    And node-3 starts with endpoint-http-max-request-body-bytes = 64KiB
    And node-3 starts with public-listener-http1-buffer-bytes = 8KiB
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64, note STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer, note string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA accepted_event ( tenant STRING, seq I64, note_bytes I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY accepted SCHEMA accepted_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge large-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_events_key (seq I64, note STRING);
      CREATE DEDUPLICATOR unique_events FROM events DEDUPLICATE ON SCHEMA unique_events_key INHERIT seq, note
        MAX TIME 30m PARAMETRIZED BY by_tenant
        TO accepted SET tenant = input.tenant, seq = input.seq, note_bytes = octet_length(input.note)
        FLUSH IMMEDIATE;
      CREATE PLACEMENT input_rows FOR events REQUIRE NODES WHERE node.name = 'node-2';
      CREATE PLACEMENT output_rows FOR accepted REQUIRE NODES WHERE node.name = 'node-2';
      START;
      RELOCATE DEDUPLICATOR unique_events ONTO NODE node-2 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO accepted;
      """
    Then within "60s" node "node-1" eventually reports scheduled "deduplicator" "unique_events" owner "node-2"
    When http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":2,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":3,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":4,"note":"{{large_note}}"}
      """
    Then within "60s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":1,"tenant":"acme"}
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":2,"tenant":"acme"}
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":3,"tenant":"acme"}
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":4,"tenant":"acme"}
      """
    When these Plexus commands fail with "more than the 3670016 bytes node node-3 can reserve to restore it"
      """
      RELOCATE DEDUPLICATOR unique_events ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then within "60s" node "node-1" eventually reports scheduled "deduplicator" "unique_events" owner "node-2"
    # The refused command ended the session that held the subscription.
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION after_refusal TO accepted;
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":4,"note":"{{large_note}}"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1,"note":"{{large_note}}"}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is acknowledged within "60s" by node "node-1" with host "large-state-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":5,"note":"{{large_note}}"}
      """
    Then within "60s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"note_bytes":1048576,"seq":5,"tenant":"acme"}
      """
