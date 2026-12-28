@domain_sync @domain_sync_state_changes
Feature: What an operator deleted or corrected before a SYNC stays so when its server is lost
  DELETE ... STATE takes a wrong row out of a running graph at once, and UPDATE ... STATE corrects a
  wrong value in one. What the graph saved and copied before still holds the wrong row until the next
  regular save, so losing the server until then brings it back. A SYNC after the change saves and
  copies what the change left, and answers once that is done.

  # The first SYNC saves everything while it still holds the wrong rows, and the schedule for
  # saving never comes due, so only the second statement can save what the changes left. The row
  # whose second statement saves nothing is the control: the deleted rows and the wrong amount come
  # back. Payments of both tenants keep arriving at the same deduplicator until the crash ends them.
  Scenario Outline: After "<statement>" a crash of every server undoes <undone> of 3 deletions and 1 correction on <cluster_size> servers
    Given a <cluster_size> node nervix-server process cluster is started with state snapshot interval "10h"
    And the server process cluster leader is saved as placeholder "entry"
    # A slow restart of one server must not count as its loss, which would move its partitions.
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 0, NODE_UNAVAILABILITY_TIMEOUT = 5m;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (tenant STRING, payment_id STRING);
      CREATE SCHEMA spending_limit (tenant STRING, amount I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_key (payment_id STRING);
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (tenant string, payment_id string);
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE WIRE JSON SCHEMA limit_wire MODE STRICT (tenant string, amount integer);
      CREATE WIRE JSON CODEC limit_codec FROM WIRE SCHEMA limit_wire TO SCHEMA spending_limit;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 24h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY limits SCHEMA spending_limit PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge sync-delete-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM payment_ingress MODE ACK MAX 8 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT limit_ingress ON edge PATH '/limits';
      CREATE HTTP ENDPOINT INGESTOR limits_in FROM limit_ingress MODE ACK MAX 8 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING limit_codec
        TO limits INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 24h PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to server process node "{{entry}}"
    When server process node "{{entry}}" eventually acknowledges http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1"}
      """
    And acknowledged HTTP load on server process node "{{entry}}" begins at id 1 with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"load-{{load_id}}"}
      {"tenant":"beta","payment_id":"load-{{load_id}}"}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-1"}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-2"}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-2"}
      """
    And server process node "{{entry}}" eventually acknowledges http payload with host "sync-delete-{{test_id}}.example.com" path "/limits"
      """
      {"tenant":"alpha","amount":100}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/limits"
      """
      {"tenant":"beta","amount":200}
      """
    Then within "60s" client "app" sees relay "limits" hold 2 materialized rows
    And the HTTP load admits at least 50 payloads
    And the number of payloads the HTTP load got admitted is saved as placeholder "loaded_before"
    When client "app" executes these Plexus commands
      """
      SYNC DURABLE TO OWNER;
      DELETE DEDUPLICATOR ledger STATE keys WHERE state.payment_id = 'paid-1';
      """
    Then the typed state change report is
      """
      delete keys of deduplicator ledger
      single unit: applied, examined 2, changed 2, rows 2, in flight 0
      """
    When client "app" executes these Plexus commands
      """
      DELETE RELAY limits MATERIALIZED STATE record WHERE branch.tenant = 'beta';
      """
    Then the typed state change report is
      """
      delete record of relay limits
      single unit: applied, examined 1, changed 1, rows 1, in flight 0
      """
    When client "app" executes these Plexus commands
      """
      UPDATE RELAY limits MATERIALIZED STATE record SET amount = 150 WHERE branch.tenant = 'alpha';
      """
    Then the typed state change report is
      """
      update record of relay limits
      single unit: applied, examined 1, changed 1, rows 1, in flight 0
      """
    And the HTTP load admits 20 more payloads
    And the number of payloads the HTTP load got admitted is saved as placeholder "loaded_after"
    When these Plexus commands are executed on the server process cluster
      """
      <statement>;
      """
    And all server process cluster nodes are killed by SIGKILL
    And all server process cluster nodes restart from their existing databases
    And client "after-restart" is connected to server process node "{{entry}}"
    Then within "60s" client "after-restart" sees deduplicator "ledger" hold at least "<loaded>" rows
    And within "60s" client "after-restart" sees relay "limits" hold <limits> materialized rows
    When client "after-restart" executes these Plexus commands
      """
      SHOW RELAY limits MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last typed inspection rows match
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","amount":<alpha_limit>}}
      <beta_limit>
      """
    When client "after-restart" executes these Plexus commands
      """
      SHOW DEDUPLICATOR ledger STATE keys WHERE starts_with(state.payment_id, 'paid-') FORMAT JSON;
      """
    Then the last processor state section "keys" rows match
      """
      {"branch":{"tenant":"alpha"},"fields":{"payment_id":"paid-2"}}
      {"branch":{"tenant":"beta"},"fields":{"payment_id":"paid-2"}}
      <alpha_deleted>
      <beta_deleted>
      """
    # The next copy of a deleted payment passes as a first one does, and a payment that stayed is
    # still known.
    When server process node "{{entry}}" eventually acknowledges http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"after-the-crash"}
      """
    And client "after-restart" executes these Plexus commands
      """
      CREATE SUBSCRIPTION passed TO unique_payments WHERE starts_with(input.payment_id, 'paid-');
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-2"}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1"}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-3"}
      """
    Then within "30s" client "after-restart" receives a subscription payload
      """
      key={"tenant":"alpha"} payload={"payment_id":"<passes>","tenant":"alpha"}
      """

    Examples:
      | cluster_size | statement             | undone | passes | limits | alpha_limit | beta_limit                                                           | loaded            | alpha_deleted                                                  | beta_deleted                                                  |
      | 1            | SYNC DURABLE TO OWNER | none   | paid-1 | 1      | 150         |                                                                      | {{loaded_after}}  |                                                                |                                                               |
      | 3            | SYNC DURABLE TO OWNER | none   | paid-1 | 1      | 150         |                                                                      | {{loaded_after}}  |                                                                |                                                               |
      | 1            | SHOW OPERATIONS       | all    | paid-3 | 2      | 100         | {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","amount":200}} | {{loaded_before}} | {"branch":{"tenant":"alpha"},"fields":{"payment_id":"paid-1"}} | {"branch":{"tenant":"beta"},"fields":{"payment_id":"paid-1"}} |
      | 3            | SHOW OPERATIONS       | all    | paid-3 | 2      | 100         | {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","amount":200}} | {{loaded_before}} | {"branch":{"tenant":"alpha"},"fields":{"payment_id":"paid-1"}} | {"branch":{"tenant":"beta"},"fields":{"payment_id":"paid-1"}} |

  # The first SYNC copies everything to a second server while it still holds the wrong rows, and
  # the schedules for saving and copying never come due. So only the second statement can tell the
  # other server what changed. Payments of both tenants keep arriving at the same deduplicator.
  Scenario Outline: After "<statement>" the server that takes over undoes <undone> of 3 deletions and 1 correction
    Given node-1 starts with runtime-state-publication-interval = 10h
    And node-2 starts with runtime-state-publication-interval = 10h
    And node-3 starts with runtime-state-publication-interval = 10h
    And a 3 node nervix-server process cluster is started with state snapshot interval "10h"
    And the server process cluster leader is saved as placeholder "entry"
    And a server process cluster node other than placeholder "entry" is saved as placeholder "owner"
    And a server process cluster node other than placeholders "entry" and "owner" is saved as placeholder "spare"
    # The whole graph starts on the one server that takes work, and the other two keep its copies
    # once they take work again. A slow step must not count as the loss of a server.
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 1, NODE_UNAVAILABILITY_TIMEOUT = 5m;
      CORDON NODE {{entry}};
      CORDON NODE {{spare}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (tenant STRING, payment_id STRING);
      CREATE SCHEMA spending_limit (tenant STRING, amount I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_key (payment_id STRING);
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (tenant string, payment_id string);
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE WIRE JSON SCHEMA limit_wire MODE STRICT (tenant string, amount integer);
      CREATE WIRE JSON CODEC limit_codec FROM WIRE SCHEMA limit_wire TO SCHEMA spending_limit;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 24h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY limits SCHEMA spending_limit PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge sync-delete-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM payment_ingress MODE ACK MAX 8 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT limit_ingress ON edge PATH '/limits';
      CREATE HTTP ENDPOINT INGESTOR limits_in FROM limit_ingress MODE ACK MAX 8 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING limit_codec
        TO limits INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 24h PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE {{entry}};
      UNCORDON NODE {{spare}};
      """
    And client "app" is connected to server process node "{{entry}}"
    Then within "60s" the server process cluster reports status with
      """
      kind=relay name=limits owner={{owner}} replicas=node-
      kind=deduplicator name=ledger owner={{owner}} replicas=node-
      """
    When server process node "{{entry}}" eventually acknowledges http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1"}
      """
    And acknowledged HTTP load on server process node "{{entry}}" begins at id 1 with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"load-{{load_id}}"}
      {"tenant":"beta","payment_id":"load-{{load_id}}"}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-1"}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-2"}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-2"}
      """
    And server process node "{{entry}}" eventually acknowledges http payload with host "sync-delete-{{test_id}}.example.com" path "/limits"
      """
      {"tenant":"alpha","amount":100}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/limits"
      """
      {"tenant":"beta","amount":200}
      """
    Then within "60s" client "app" sees relay "limits" hold 2 materialized rows
    And the HTTP load admits at least 50 payloads
    And the number of payloads the HTTP load got admitted is saved as placeholder "loaded_before"
    When client "app" executes these Plexus commands
      """
      SYNC IN MEMORY TO 1 REPLICAS;
      DELETE DEDUPLICATOR ledger STATE keys WHERE state.payment_id = 'paid-1';
      """
    Then the typed state change report is
      """
      delete keys of deduplicator ledger
      single unit: applied, examined 2, changed 2, rows 2, in flight 0
      """
    When client "app" executes these Plexus commands
      """
      DELETE RELAY limits MATERIALIZED STATE record WHERE branch.tenant = 'beta';
      """
    Then the typed state change report is
      """
      delete record of relay limits
      single unit: applied, examined 1, changed 1, rows 1, in flight 0
      """
    When client "app" executes these Plexus commands
      """
      UPDATE RELAY limits MATERIALIZED STATE record SET amount = 150 WHERE branch.tenant = 'alpha';
      """
    Then the typed state change report is
      """
      update record of relay limits
      single unit: applied, examined 1, changed 1, rows 1, in flight 0
      """
    And the HTTP load admits 20 more payloads
    And the number of payloads the HTTP load got admitted is saved as placeholder "loaded_after"
    When client "app" executes these Plexus commands
      """
      <statement>;
      """
    And server process node "{{owner}}" receives SIGKILL
    Then server process node "{{owner}}" is terminated by SIGKILL
    When these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
      """
    Then within "60s" client "app" sees deduplicator "ledger" hold at least "<loaded>" rows
    And within "60s" client "app" sees relay "limits" hold <limits> materialized rows
    When client "app" executes these Plexus commands
      """
      SHOW RELAY limits MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last typed inspection rows match
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","amount":<alpha_limit>}}
      <beta_limit>
      """
    When client "app" executes these Plexus commands
      """
      SHOW DEDUPLICATOR ledger STATE keys WHERE starts_with(state.payment_id, 'paid-') FORMAT JSON;
      """
    Then the last processor state section "keys" rows match
      """
      {"branch":{"tenant":"alpha"},"fields":{"payment_id":"paid-2"}}
      {"branch":{"tenant":"beta"},"fields":{"payment_id":"paid-2"}}
      <alpha_deleted>
      <beta_deleted>
      """
    When server process node "{{entry}}" eventually acknowledges http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"after-the-loss"}
      """
    And client "app" executes these Plexus commands
      """
      CREATE SUBSCRIPTION passed TO unique_payments WHERE starts_with(input.payment_id, 'paid-');
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-2"}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1"}
      """
    And server process node "{{entry}}" acknowledges one http payload with host "sync-delete-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-3"}
      """
    Then within "30s" client "app" receives a subscription payload
      """
      key={"tenant":"alpha"} payload={"payment_id":"<passes>","tenant":"alpha"}
      """

    Examples:
      | statement                    | undone | passes | limits | alpha_limit | beta_limit                                                           | loaded            | alpha_deleted                                                  | beta_deleted                                                  |
      | SYNC IN MEMORY TO 1 REPLICAS | none   | paid-1 | 1      | 150         |                                                                      | {{loaded_after}}  |                                                                |                                                               |
      | SHOW OPERATIONS              | all    | paid-3 | 2      | 100         | {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","amount":200}} | {{loaded_before}} | {"branch":{"tenant":"alpha"},"fields":{"payment_id":"paid-1"}} | {"branch":{"tenant":"beta"},"fields":{"payment_id":"paid-1"}} |
