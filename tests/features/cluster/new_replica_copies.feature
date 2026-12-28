@new_replica_copies
Feature: A server that becomes a replica while a domain runs gets everything its owner has
  A cluster can begin to keep more copies while a domain runs. Every part of the domain gets the
  replicas it lacks then, and a new replica has to end up with everything its owner has: what the
  owner had before the replica was there, what the owner brought back from its disk, and every
  change from then on. Otherwise the replica takes over with less than its owner had, once the
  owner is lost.

  No scenario here sends a SYNC, which would ask every owner to save and hand out its state at once.
  A replica needs a second server, so each scenario runs on three nodes.

  # Both processors go on where their lost owner stood: the deduplicator still knows the payments
  # that come a second time, and the window still counts the ones it took before the restart.
  Scenario: A new replica gets the branches of a restarted owner that has taken no input since
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    # A restart takes less than these five minutes, so the restarted server keeps its work.
    And the leader node is configured with these Plexus commands
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 5m;
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When leadership is transferred to node "node-1"
    # The partition that keeps the list of branches goes to the owner of its relays when one
    # transaction creates them together. So one node owns both processors and the list, and all of
    # it is lost together.
    And these Plexus commands are executed on the leader node
      """
      CREATE PLACEMENT lost_node DOMAIN WIDE PREFER NODES WHERE node.name = 'node-3';
      CREATE SCHEMA payment ( tenant STRING, payment_id I64 );
      CREATE SCHEMA payment_key ( payment_id I64 );
      CREATE SCHEMA payment_count ( tenant STRING, payments I64, last_payment I64 );
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT ( tenant string, payment_id integer );
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE SCHEMA tenant_key ( tenant STRING );
      BEGIN;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY by_tenant;
      CREATE RELAY payment_counts SCHEMA payment_count PARAMETRIZED BY by_tenant;
      COMMIT;
      CREATE VHOST edge new-replica-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 1h PARAMETRIZED BY by_tenant TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR payment_window FROM unique_payments
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO payment_counts SET tenant = FIRST(input.tenant), payments = COUNT(input.payment_id),
          last_payment = LAST(input.payment_id);
      START;
      """
    Then within "60s" node "node-1" eventually reports scheduled "window_processor" "payment_window" owner "node-3"
    And within "60s" node "node-1" eventually reports scheduled "deduplicator" "ledger" owner "node-3"
    And the last cluster status owner for scheduled "deduplicator" "ledger" is saved as placeholder "owner"
    Given client "reader" is connected to node "node-1" with cluster seeds
    When http payload is posted to node "node-1" with host "new-replica-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","payment_id":1}
      """
    And http payload is posted to node "node-1" with host "new-replica-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":1}
      """
    And http payload is posted to node "node-1" with host "new-replica-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","payment_id":2}
      """
    And http payload is posted to node "node-1" with host "new-replica-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":2}
      """
    Then within "30s" client "reader" sees deduplicator "ledger" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
    And within "30s" client "reader" sees window "payment_window" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
    # The archive only names the branches for the steps below. A backup taken after the restart
    # would itself have the owner hand out its list of branches.
    When the CLI backs up "domain {{domain}}" from node "node-1" into "before-restart.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When node "node-3" is stopped
    And node "node-3" is started
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports interconnect to "node-3" as "connected"
    And every other node's gossip eventually lists a run of node "node-3" that is not terminating
    And within "60s" node "node-1" eventually reports scheduled "deduplicator" "ledger" owner "node-3"
    And within "60s" client "reader" sees deduplicator "ledger" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
    And within "60s" client "reader" sees window "payment_window" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
    # The owner has the branches back and no payment comes, so nothing changes any more. The
    # replicas get the branches only if the owner tells of what it brought back.
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 1;
      """
    Then within "60s" node "node-1" eventually reports scheduled "deduplicator" "ledger" replicas without placeholder "owner"
    And the first replica for scheduled "deduplicator" "ledger" in the last cluster status is saved as placeholder "ledger_replica"
    And replica "{{ledger_replica}}" of owner "{{owner}}" eventually holds the list of branches of deduplicator "ledger" and a copy of both branches that backup "before-restart.nvxb" names
    And within "60s" node "node-1" eventually reports scheduled "window_processor" "payment_window" replicas without placeholder "owner"
    And the first replica for scheduled "window_processor" "payment_window" in the last cluster status is saved as placeholder "window_replica"
    And replica "{{window_replica}}" of owner "{{owner}}" eventually holds the list of branches of window_processor "payment_window" and a copy of both branches that backup "before-restart.nvxb" names
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 10s;
      """
    # From here the replicas keep the copies they hold, so nothing the owner does as it stops
    # reaches them.
    And runtime state replicas stop following their owners
    And node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    And within "60s" node "node-1" eventually reports scheduled "deduplicator" "ledger" taken over from "node-3" with no reset caused by "no_replica"
    And within "60s" node "node-1" eventually reports scheduled "window_processor" "payment_window" taken over from "node-3" with no reset caused by "no_replica"
    # A subscription waits for every node its own node counts as a member, so the stopped owner has
    # to be gone from that count first.
    And within "90s" node "node-1" eventually reports status containing "raft member 'node-3' is not currently visible in gossip"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION counted_payments TO payment_counts;
      """
    # The first payment of each tenant comes a second time.
    And http payload is posted to node "node-1" with host "new-replica-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","payment_id":1}
      """
    And http payload is posted to node "node-1" with host "new-replica-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":1}
      """
    And http payload is posted to node "node-1" with host "new-replica-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","payment_id":3}
      """
    And http payload is posted to node "node-1" with host "new-replica-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":3}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "payments":3 | "last_payment":3
      key={"tenant":"beta"} | "payments":3 | "last_payment":3
      """

  # The owner of a relay offers its replicas what it saves. The row of gamma never changes again
  # once there is a replica, so the replica has to ask for the rows that came before it.
  Scenario: A new replica of a relay gets the rows from before it and follows every later one
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE PLACEMENT lost_node DOMAIN WIDE PREFER NODES WHERE node.name = 'node-3';
      CREATE SCHEMA reading ( tenant STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      BEGIN;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      COMMIT;
      CREATE VHOST edge new-relay-replica-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" node "node-1" eventually reports scheduled "relay" "readings" owner "node-3"
    And the last cluster status owner for scheduled "relay" "readings" is saved as placeholder "owner"
    When http payload is posted to node "node-1" with host "new-relay-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":100}
      """
    And http payload is posted to node "node-1" with host "new-relay-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":1}
      """
    And http payload is posted to node "node-1" with host "new-relay-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":10}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "readings" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","value":1}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","value":10}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","value":100}}
      """
    # The relay takes rows while it gets its replica, and goes on taking them afterwards.
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 1;
      """
    And http payload is posted to node "node-1" with host "new-relay-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":2}
      """
    And http payload is posted to node "node-1" with host "new-relay-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":20}
      """
    Then within "60s" node "node-1" eventually reports scheduled "relay" "readings" replicas without placeholder "owner"
    And the first replica for scheduled "relay" "readings" in the last cluster status is saved as placeholder "replica"
    When http payload is posted to node "node-1" with host "new-relay-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":3}
      """
    And http payload is posted to node "node-1" with host "new-relay-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":30}
      """
    # The relay answers for a row before its state takes it, so the rows are awaited in the state.
    Then within "30s" node "node-1" eventually reports materialized state for relay "readings" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","value":3}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","value":30}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","value":100}}
      """
    And replica "{{replica}}" eventually holds every row relay "readings" has now
    # From here the replica keeps the rows it holds, so nothing the owner does as it stops reaches
    # it.
    When runtime state replicas stop following their owners
    And node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    And within "60s" node "node-1" eventually reports scheduled "relay" "readings" taken over from "node-3" with no reset caused by "no_replica"
    And within "60s" node "node-1" eventually reports materialized state for relay "readings" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","value":3}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","value":30}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","value":100}}
      """
    When http payload is posted to node "node-1" with host "new-relay-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":40}
      """
    And http payload is posted to node "node-1" with host "new-relay-replica-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":4}
      """
    Then within "60s" node "node-1" eventually reports materialized state for relay "readings" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","value":4}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","value":40}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","value":100}}
      """
