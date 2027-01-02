Feature: Recorded moves of runtime units
  Every planned move of a unit is recorded in the cluster's record of that unit: when it begins,
  when the unit switches to its new node and when the move ends. One executor on the leader runs
  every recorded move, a new leader finishes a move that switched and ends one that did not, every
  node keeps or drops what a move left on it by that record, and a unit never starts on its new node
  without its state unless an explicit reset is recorded and reported.

  The graph of every scenario feeds a deduplicator into a window that pairs two transactions of a
  tenant. A pair shows both states at once: a transaction the deduplicator forgot passes twice and
  pairs with itself, and a window row lost in a move leaves a pair that never completes. Two tenants
  interleave, so a move that mixed their state would pair the wrong transactions.

  @ownership-state-handoff
  Scenario: A move is recorded beside the units it moves while it prepares and once it switched, and its end leaves them on their new node with their state
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE SCHEMA transaction_pair ( tenant STRING, first_id STRING, last_id STRING, collected VEC<I64> );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY pairs SCHEMA transaction_pair PARAMETRIZED BY by_tenant;
      CREATE VHOST edge moves-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/moves';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_txns FROM deduped
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO pairs
          SET tenant = FIRST(input.tenant),
              first_id = FIRST(input.transaction_id),
              last_id = LAST(input.transaction_id),
              collected = COLLECT_VEC(input.amount);
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION pairs_seen TO pairs;
      """
    Then node "node-1" eventually accepts http traffic for host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup-2","amount":2}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "first_id":"txn-warmup" | "last_id":"txn-warmup-2"
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    And ownership handoff for domain "{{domain}}" pauses before activation
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR dedup_txns, WINDOW PROCESSOR pair_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    And within "10s" node "node-3" eventually reports scheduled "deduplicator" "dedup_txns" moving in phase "preparing"
    And the move recorded for scheduled "deduplicator" "dedup_txns" on node "node-3" is saved as placeholder "relocation_move"
    And within "10s" node "node-3" eventually reports scheduled "window_processor" "pair_txns" with "move={{relocation_move}}"
    And within "10s" node "node-3" eventually reports scheduled "window_processor" "pair_txns" moving in phase "preparing"
    And within "10s" node "node-3" eventually reports scheduled "deduplicator" "dedup_txns" with "owner=node-1"
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then the ownership handoff activation pause for domain "{{domain}}" is reached
    And within "10s" node "node-3" eventually reports scheduled "deduplicator" "dedup_txns" moving in phase "switched"
    And within "10s" node "node-3" eventually reports scheduled "deduplicator" "dedup_txns" with "move={{relocation_move}}"
    And within "10s" node "node-3" eventually reports scheduled "deduplicator" "dedup_txns" with "owner=node-2"
    And within "10s" node "node-3" eventually reports scheduled "window_processor" "pair_txns" with "owner=node-2"
    When the ownership handoff activation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      relocated 2 of 2 execution unit(s) onto node 'node-2'
      """
    And within "30s" node "node-3" eventually reports scheduled "deduplicator" "dedup_txns" with no recorded move
    And within "30s" node "node-3" eventually reports scheduled "window_processor" "pair_txns" with no recorded move
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":200}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[10,20]
      key={"tenant":"beta"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[100,200]
      """

  # The leader that runs the move stops before the move switches. The command's run under the next
  # leader continues the move it recorded rather than planning another: it takes the move's holds up
  # again, switches the units, activates them on their new node, ends the move and answers once.
  @ownership-state-handoff
  Scenario: A move whose leader stops before it switches is continued by its command under the next leader, which moves the units once and answers once
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE SCHEMA transaction_pair ( tenant STRING, first_id STRING, last_id STRING, collected VEC<I64> );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY pairs SCHEMA transaction_pair PARAMETRIZED BY by_tenant;
      CREATE VHOST edge moves-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/moves';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_txns FROM deduped
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO pairs
          SET tenant = FIRST(input.tenant),
              first_id = FIRST(input.transaction_id),
              last_id = LAST(input.transaction_id),
              collected = COLLECT_VEC(input.amount);
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION pairs_seen TO pairs;
      """
    Then node "node-1" eventually accepts http traffic for host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup-2","amount":2}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "first_id":"txn-warmup" | "last_id":"txn-warmup-2"
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    # The units run on node-1, so stopping the leader that runs the move fails none of them over.
    When leadership is transferred to node "node-3"
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When this Plexus command request with execution reference "relocation" begins executing in the background on the leader node
      """
      RELOCATE DEDUPLICATOR dedup_txns, WINDOW PROCESSOR pair_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    And within "10s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" moving in phase "preparing"
    And the move recorded for scheduled "deduplicator" "dedup_txns" on node "node-1" is saved as placeholder "first_move"
    When node "node-3" is stopped
    Then node "node-1" eventually reports a leader other than "node-3"
    # The command's run under the next leader continues and ends the move, after which nothing is
    # recorded of it any longer.
    And within "60s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" without "move={{first_move}}"
    And within "60s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" without "move={{first_move}}"
    And within "60s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with "owner=node-2"
    And within "60s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with "owner=node-2"
    And within "60s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with no recorded move
    And within "60s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with no recorded move
    When node "node-3" is started
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    When this Plexus command request with execution reference "relocation" is executed on the leader node
      """
      RELOCATE DEDUPLICATOR dedup_txns, WINDOW PROCESSOR pair_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 2 of 2 execution unit(s) onto node 'node-2'
      """
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with "owner=node-2"
    And within "30s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with "owner=node-2"
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with no recorded move
    And within "30s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with no recorded move
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":200}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[10,20]
      key={"tenant":"beta"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[100,200]
      """

  # The leader that runs the move cannot confirm its lease when it commits the switch, nor when it
  # ends the move that did not switch, so the move stays recorded as preparing. Its command stays
  # applying, and the command's resumed run continues that move rather than planning another: it
  # switches the units and activates them on their new node. The leader cannot confirm its lease for
  # that end either, so the executor on the leader ends the switched move once a majority has
  # acknowledged the leader since. Repeating the command's execution reference answers with the move.
  @ownership-state-handoff
  Scenario: A move whose ends the leader's unconfirmed lease refuses is continued by its command and ended by the executor on the leader, and its repeated command moves the units once
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE SCHEMA transaction_pair ( tenant STRING, first_id STRING, last_id STRING, collected VEC<I64> );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY pairs SCHEMA transaction_pair PARAMETRIZED BY by_tenant;
      CREATE VHOST edge moves-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/moves';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_txns FROM deduped
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO pairs
          SET tenant = FIRST(input.tenant),
              first_id = FIRST(input.transaction_id),
              last_id = LAST(input.transaction_id),
              collected = COLLECT_VEC(input.amount);
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION pairs_seen TO pairs;
      """
    Then node "node-1" eventually accepts http traffic for host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup-2","amount":2}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "first_id":"txn-warmup" | "last_id":"txn-warmup-2"
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    # The units run on node-1, and node-3 leads and runs the move.
    When leadership is transferred to node "node-3"
    Then node "node-3" eventually reports raft state "Leader"
    Given client "leader_check" is connected to node "node-3"
    Then within "20s" client "leader_check" completes these Plexus statements
      """
      CREATE USER leader_writable_check WITH PASSWORD 'created-password';
      SHOW CLUSTER STATUS;
      """
    Given the leader refuses the next relocation commit in domain "{{domain}}" as a leader whose lease lapsed
    And the leader refuses the next 2 ends of a recorded move in domain "{{domain}}" as a leader whose lease lapsed
    When this Plexus command request with execution reference "relocation" is sent once to node "node-3"
      """
      RELOCATE DEDUPLICATOR dedup_txns, WINDOW PROCESSOR pair_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the refusal of the relocation commit in domain "{{domain}}" was delivered
    And within "30s" the leader refused 2 ends of a recorded move in domain "{{domain}}"
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with no recorded move
    And within "30s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with no recorded move
    When this Plexus command request with execution reference "relocation" is executed on the leader node
      """
      RELOCATE DEDUPLICATOR dedup_txns, WINDOW PROCESSOR pair_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 2 of 2 execution unit(s) onto node 'node-2'
      """
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with "owner=node-2"
    And within "30s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with "owner=node-2"
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with no recorded move
    And within "30s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with no recorded move
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":200}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[10,20]
      key={"tenant":"beta"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[100,200]
      """

  # The leader that runs the move stops once the move switched. The next leader activates the units
  # on their new node and ends the move, and the command's run under it answers with the move that
  # was made rather than planning again from a schedule that already holds it.
  @ownership-state-handoff
  Scenario: A move whose leader stops after it switched is activated and ended by the next leader, keeps the units' state and its command answers with the move it made
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE SCHEMA transaction_pair ( tenant STRING, first_id STRING, last_id STRING, collected VEC<I64> );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY pairs SCHEMA transaction_pair PARAMETRIZED BY by_tenant;
      CREATE VHOST edge moves-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/moves';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_txns FROM deduped
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO pairs
          SET tenant = FIRST(input.tenant),
              first_id = FIRST(input.transaction_id),
              last_id = LAST(input.transaction_id),
              collected = COLLECT_VEC(input.amount);
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION pairs_seen TO pairs;
      """
    Then node "node-1" eventually accepts http traffic for host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup-2","amount":2}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "first_id":"txn-warmup" | "last_id":"txn-warmup-2"
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    # The units run on node-1, so stopping the leader that runs the move fails none of them over.
    When leadership is transferred to node "node-3"
    Given ownership handoff for domain "{{domain}}" pauses before activation
    When this Plexus command request with execution reference "relocation" begins executing in the background on the leader node
      """
      RELOCATE DEDUPLICATOR dedup_txns, WINDOW PROCESSOR pair_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff activation pause for domain "{{domain}}" is reached
    And within "10s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" moving in phase "switched"
    And within "10s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with "owner=node-2"
    When node "node-3" is stopped
    Then node "node-1" eventually reports a leader other than "node-3"
    And within "60s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with no recorded move
    And within "60s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with no recorded move
    And within "10s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with "owner=node-2"
    And within "10s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with "owner=node-2"
    When node "node-3" is started
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    When this Plexus command request with execution reference "relocation" is executed on the leader node
      """
      RELOCATE DEDUPLICATOR dedup_txns, WINDOW PROCESSOR pair_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 2 of 2 execution unit(s) onto node 'node-2'
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":200}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[10,20]
      key={"tenant":"beta"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[100,200]
      """

  # The destination loses the copy it prepared just before it would install it, after the move
  # switched. It does not start the deduplicator silently empty: it refuses to run it, the move's
  # executor records an explicit reset of the deduplicator's state, the status output and the
  # command's answer report it, and the deduplicator then runs on its new node from that reset.
  @ownership-state-handoff
  Scenario: A destination that lost its prepared copy after the move switched starts the deduplicator only from an explicit reset that the command and the status report
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE SCHEMA transaction_pair ( tenant STRING, first_id STRING, last_id STRING, collected VEC<I64> );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY pairs SCHEMA transaction_pair PARAMETRIZED BY by_tenant;
      CREATE VHOST edge moves-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/moves';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_txns FROM deduped
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO pairs
          SET tenant = FIRST(input.tenant),
              first_id = FIRST(input.transaction_id),
              last_id = LAST(input.transaction_id),
              collected = COLLECT_VEC(input.amount);
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION pairs_seen TO pairs;
      """
    Then node "node-1" eventually accepts http traffic for host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup-2","amount":2}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "first_id":"txn-warmup" | "last_id":"txn-warmup-2"
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    Given node "node-2" loses the next ownership handoff copy it installs for domain "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node 'node-2'
      """
    And the last command output contains
      """
      state reset: deduplicator 'dedup_txns' started on node 'node-2' without its state, because no copy of it reached that node
      """
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with "owner=node-2"
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with no recorded move
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with "state_recovery=reset"
    # The deduplicator runs on its new node from the reset: the window, which did not move, pairs a
    # transaction it admits now with the one it held from before the move.
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-3","amount":30}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-3","amount":300}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "first_id":"txn-1" | "last_id":"txn-3" | "collected":[10,30]
      key={"tenant":"beta"} | "first_id":"txn-1" | "last_id":"txn-3" | "collected":[100,300]
      """

  # The deduplicator and the window move together, so the relay between them stays open while the
  # move drains them. A batch the deduplicator handed on before the move began still waits on that
  # relay when the move reads its drain: the move copies no state until the window took that batch
  # in, so the window on its new node continues from it and no pair repeats or shifts.
  @ownership-state-handoff
  Scenario: A move copies the units it moves only once a batch on its way between them has arrived
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE SCHEMA transaction_pair ( tenant STRING, first_id STRING, last_id STRING, collected VEC<I64> );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY pairs SCHEMA transaction_pair PARAMETRIZED BY by_tenant;
      CREATE VHOST edge moves-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/moves';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_txns FROM deduped
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO pairs
          SET tenant = FIRST(input.tenant),
              first_id = FIRST(input.transaction_id),
              last_id = LAST(input.transaction_id),
              collected = COLLECT_VEC(input.amount);
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION pairs_seen TO pairs;
      """
    Then node "node-1" eventually accepts http traffic for host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup-2","amount":2}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "first_id":"txn-warmup" | "last_id":"txn-warmup-2"
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    # The deduplicator hands the next transaction on, and the relay between the two units holds it
    # before the window takes it in.
    Given relay owner fan-out of relay "deduped" in domain "{{domain}}" is paused before dispatch
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":200}
      """
    Then the relay owner fan-out pause of relay "deduped" in domain "{{domain}}" is reached
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR dedup_txns, WINDOW PROCESSOR pair_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "10s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" moving in phase "preparing"
    And the ownership handoff commit pause for domain "{{domain}}" is not reached within "3s"
    When the relay owner fan-out pause of relay "deduped" in domain "{{domain}}" is released
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      relocated 2 of 2 execution unit(s) onto node 'node-2'
      """
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with "owner=node-2"
    And within "30s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with "owner=node-2"
    And within "30s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with no recorded move
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-3","amount":300}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-4","amount":400}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[100,200]
      key={"tenant":"acme"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[10,20]
      key={"tenant":"beta"} | "first_id":"txn-3" | "last_id":"txn-4" | "collected":[300,400]
      """

  # The leader that began the move stops before it switches, and the next leader plans the resumed
  # RELOCATE while the departing leader's loss is not yet committed. Once the departing leader is
  # recorded lost before commit, the next leader plans again instead of failing the command, moves
  # both units once and answers once.
  @ownership-state-handoff
  Scenario: A resumed relocation whose departing leader is recorded lost between plan and commit plans again, moves the units once and answers once
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE SCHEMA transaction_pair ( tenant STRING, first_id STRING, last_id STRING, collected VEC<I64> );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY pairs SCHEMA transaction_pair PARAMETRIZED BY by_tenant;
      CREATE VHOST edge moves-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/moves';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_txns FROM deduped
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO pairs
          SET tenant = FIRST(input.tenant),
              first_id = FIRST(input.transaction_id),
              last_id = LAST(input.transaction_id),
              collected = COLLECT_VEC(input.amount);
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION pairs_seen TO pairs;
      """
    Then node "node-1" eventually accepts http traffic for host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup-2","amount":2}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "first_id":"txn-warmup" | "last_id":"txn-warmup-2"
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    When leadership is transferred to node "node-3"
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When this Plexus command request with execution reference "relocation" begins executing in the background on the leader node
      """
      RELOCATE DEDUPLICATOR dedup_txns, WINDOW PROCESSOR pair_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    And within "10s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" moving in phase "preparing"
    And the move recorded for scheduled "deduplicator" "dedup_txns" on node "node-1" is saved as placeholder "first_move"
    Given relocation publication for domain "{{domain}}" pauses after planning
    When leadership is transferred to node "node-1"
    Then node "node-1" eventually reports a leader other than "node-3"
    And the relocation publication pause for domain "{{domain}}" is reached
    When node "node-3" is stopped
    Then within "60s" node "node-1" reports node "node-3" lost
    When the relocation publication pause for domain "{{domain}}" is released
    Then within "60s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" without "move={{first_move}}"
    And within "60s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" without "move={{first_move}}"
    And within "60s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with "owner=node-2"
    And within "60s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with "owner=node-2"
    And within "60s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with no recorded move
    And within "60s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with no recorded move
    When node "node-3" is started
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    When this Plexus command request with execution reference "relocation" is executed on the leader node
      """
      RELOCATE DEDUPLICATOR dedup_txns, WINDOW PROCESSOR pair_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 2 of 2 execution unit(s) onto node 'node-2'
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":200}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[10,20]
      key={"tenant":"beta"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[100,200]
      """

  # On the first run of RELOCATE, a server that only holds an ingestor gate leaves between planning
  # and commit. Once its departure is recorded, the leader plans again without it and completes the
  # move cleanly instead of failing the command.
  @ownership-state-handoff
  Scenario: A first-run relocation whose gate-only participant is recorded lost between plan and commit plans again and moves the units once
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE SCHEMA transaction_pair ( tenant STRING, first_id STRING, last_id STRING, collected VEC<I64> );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY pairs SCHEMA transaction_pair PARAMETRIZED BY by_tenant;
      CREATE VHOST edge moves-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/moves';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_txns FROM deduped
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO pairs
          SET tenant = FIRST(input.tenant),
              first_id = FIRST(input.transaction_id),
              last_id = LAST(input.transaction_id),
              collected = COLLECT_VEC(input.amount);
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION pairs_seen TO pairs;
      """
    Then node "node-1" eventually accepts http traffic for host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-warmup-2","amount":2}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "first_id":"txn-warmup" | "last_id":"txn-warmup-2"
      """
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    When leadership is transferred to node "node-1"
    Given relocation publication for domain "{{domain}}" pauses after planning
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR dedup_txns, WINDOW PROCESSOR pair_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the relocation publication pause for domain "{{domain}}" is reached
    When node "node-3" is stopped
    Then within "60s" node "node-1" reports node "node-3" lost
    When the relocation publication pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      relocated 2 of 2 execution unit(s) onto node 'node-2'
      """
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with "owner=node-2"
    And within "30s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with "owner=node-2"
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with no recorded move
    And within "30s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with no recorded move
    When http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":100}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "node-1" with host "moves-{{test_id}}.example.com" path "/moves"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":200}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[10,20]
      key={"tenant":"beta"} | "first_id":"txn-1" | "last_id":"txn-2" | "collected":[100,200]
      """

  # When the relocation destination itself leaves between planning and commit, re-planning sees that
  # the destination is no longer eligible and fails the command with that explicit reason while
  # leaving both units on their original owner.
  @ownership-state-handoff
  Scenario: A relocation whose destination is recorded lost between plan and commit fails naming why and leaves the units on their owner
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE SCHEMA transaction_pair ( tenant STRING, first_id STRING, last_id STRING, collected VEC<I64> );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY pairs SCHEMA transaction_pair PARAMETRIZED BY by_tenant;
      CREATE VHOST edge moves-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/moves';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_txns FROM deduped
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO pairs
          SET tenant = FIRST(input.tenant),
              first_id = FIRST(input.transaction_id),
              last_id = LAST(input.transaction_id),
              collected = COLLECT_VEC(input.amount);
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    When leadership is transferred to node "node-1"
    Given relocation publication for domain "{{domain}}" pauses after planning
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR dedup_txns, WINDOW PROCESSOR pair_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the relocation publication pause for domain "{{domain}}" is reached
    When node "node-2" is stopped
    Then within "60s" node "node-1" reports node "node-2" lost
    When the relocation publication pause for domain "{{domain}}" is released
    Then the background Plexus execution fails with "node 'node-2' is not a live raft voter"
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with "owner=node-1"
    And within "30s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with "owner=node-1"
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with no recorded move
    And within "30s" node "node-1" eventually reports scheduled "window_processor" "pair_txns" with no recorded move
