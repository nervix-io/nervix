@domain_sync
Feature: SYNC saves and copies what a domain remembers on request, and answers once it is done
  Nervix saves what a graph remembers, and copies it to other servers, on its own schedule. An
  operator who is about to take a server down asks for it now. SYNC runs those saves and copies at
  once for the whole active domain, and answers when every partition is as safe as the statement
  asks. The graph keeps running meanwhile.

  In these scenarios the schedule never comes due, so only a SYNC can have saved or copied anything.

  @domain_sync_refused
  Scenario Outline: A SYNC that is incomplete or cannot be carried out is refused at once on <cluster_size> nodes
    Given runtime replication is configured with replica count 1 and snapshot interval "10h"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands fail with "domain '{{domain}}' does not exist"
      """
      SYNC DURABLE TO OWNER;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment ( tenant STRING, payment_id I64 );
      CREATE RELAY payments SCHEMA payment UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      """
    # Where to save and who must have it are both part of the statement, and neither has a default.
    # The owner has its state in memory already, so IN MEMORY TO OWNER asks for nothing.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                    | diagnostic                                                               |
      | SYNC;                                        | expected DURABLE \| IN MEMORY, found end of input                        |
      | SYNC DURABLE;                                | expected TO, found end of input                                          |
      | SYNC IN MEMORY;                              | expected TO, found end of input                                          |
      | SYNC TO OWNER;                               | expected DURABLE \| IN MEMORY, found TO                                  |
      | SYNC DURABLE TO;                             | expected OWNER \| ALL REPLICAS \| replica_count, found end of input      |
      | SYNC DURABLE TO 1;                           | expected REPLICAS, found end of input                                    |
      | SYNC DURABLE TO 0 REPLICAS;                  | SYNC counts at least 1 replica; write TO OWNER for a save without a copy |
      | SYNC IN MEMORY TO OWNER;                     | expected ALL REPLICAS \| replica_count, found OWNER                      |
      | SYNC DURABLE TO OWNER ENFORCE AFTER 5s;      | CANCEL AFTER                                                             |
      | SYNC DURABLE TO OWNER WHERE tenant = 'acme'; | CANCEL AFTER                                                             |
    # Nothing runs in a domain that was not started, so there is nothing to save.
    And these Plexus commands fail with "domain '{{domain}}' is not running: SYNC saves what a running domain holds"
      """
      SYNC DURABLE TO OWNER;
      """
    And these Plexus commands are executed on the leader node
      """
      START;
      """
    And each of these Plexus statements is refused with its diagnostic
      | statement                                     | diagnostic                                                                                         |
      | SYNC DURABLE TO 2 REPLICAS;                   | SYNC asks for 2 replicas of every partition, and the cluster keeps 1 (RUNTIME_STATE_REPLICA_COUNT) |
      | SYNC IN MEMORY TO 2 REPLICAS CANCEL AFTER 1s; | SYNC asks for 2 replicas of every partition, and the cluster keeps 1 (RUNTIME_STATE_REPLICA_COUNT) |
    And these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 0;
      """
    And each of these Plexus statements is refused with its diagnostic
      | statement                       | diagnostic                                                                                         |
      | SYNC DURABLE TO ALL REPLICAS;   | SYNC asks for all replicas, and the cluster keeps none (RUNTIME_STATE_REPLICA_COUNT is 0)          |
      | SYNC IN MEMORY TO ALL REPLICAS; | SYNC asks for all replicas, and the cluster keeps none (RUNTIME_STATE_REPLICA_COUNT is 0)          |
      | SYNC IN MEMORY TO 1 REPLICAS;   | SYNC asks for 1 replicas of every partition, and the cluster keeps 0 (RUNTIME_STATE_REPLICA_COUNT) |
    # A refused statement leaves nothing waiting behind.
    And these Plexus commands are executed on the leader node
      """
      SHOW OPERATIONS;
      """
    Then the last command output contains
      """
      no operation waits
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A transaction queues what will change the domain's configuration, and a SYNC changes none of it.
  @domain_sync_outside_transactions
  Scenario Outline: A SYNC queued in a transaction is refused, and the transaction keeps its other statements on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      START;
      """
    And client "owner" is connected to the leader node
    When client "owner" fails to execute these Plexus commands
      """
      BEGIN;
      CREATE SCHEMA queued_before_sync (value I64);
      SYNC DURABLE TO OWNER;
      """
    Then the last command error contains
      """
      SYNC cannot be queued in a transaction
      """
    And client "owner" transaction state is "OPEN"
    When client "owner" executes these Plexus commands
      """
      COMMIT;
      """
    Then client "owner" transaction state is "COMMITTED"
    When client "owner" executes these Plexus commands
      """
      SHOW CREATE SCHEMA queued_before_sync;
      """
    Then the last command output contains
      """
      CREATE SCHEMA queued_before_sync (
        value I64
      );
      """
    And the last command carries no sync report
    # The same session runs it outside the transaction. The domain keeps no state yet, so every
    # partition it has is safe at once.
    When client "owner" executes these Plexus commands
      """
      SYNC DURABLE TO OWNER;
      """
    Then the last command output contains
      """
      synced domain '{{domain}}' DURABLE TO OWNER: it keeps no state that is saved
      """
    And the typed sync report is
      """
      domain: {{domain}}
      level: DURABLE TO OWNER
      ending: reached
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # What an emitter has taken in and not sent yet has no saved form, so no statement can save it, and
  # the reply says so. Every payload has a number of its own: the window keeps each payload it takes,
  # so it shows one that was lost and one that came twice.
  @domain_sync_reached
  Scenario Outline: SYNC <level> covers every partition of a busy domain and names what it cannot save on <cluster_size> nodes with <kept> replicas
    Given HTTP receiver "receipts" is running
    And runtime replication is configured with replica count <kept> and snapshot interval "10h"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment ( tenant STRING, payment_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA payment_key ( payment_id I64 );
      CREATE SCHEMA payment_count ( tenant STRING, count I64 );
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT ( tenant string, payment_id integer );
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY ordered_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY payment_counts SCHEMA payment_count PARAMETRIZED BY tenants;
      CREATE VHOST edge domain-sync-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 1h PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR payment_window FROM payments
        WIDTH 100000 MESSAGES 1h DURATION STEP 100000 MESSAGES MAX STATE SIZE 16MiB
        PARAMETRIZED BY tenants
        TO payment_counts SET tenant = FIRST(input.tenant), count = COUNT(input.payment_id);
      CREATE REORDERER held_payments FROM unique_payments BY SCHEMA payment_key INHERIT payment_id
        MAX TIME 10m PARAMETRIZED BY tenants
        TO ordered_payments INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE HTTP CLIENT receipt_api CONFIG {
        'endpoint' = '{{http_receiver.receipts}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER receipts_out FROM unique_payments
        TO receipt_api METHOD 'POST' PATH '/receipts'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING payment_codec
        INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 16MiB;
      START;
      """
    And client "operator" is connected to the leader node
    When HTTP load on node "node-1" begins at id 1 with host "domain-sync-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":{{load_id}}}
      {"tenant":"beta","payment_id":{{load_id}}}
      """
    Then the HTTP load admits at least 50 payloads
    And within "60s" client "operator" sees reorderer "held_payments" hold at least "4" rows
    When client "operator" executes these Plexus commands
      """
      SYNC <level>;
      """
    Then the last command output contains
      """
      synced domain '{{domain}}' <level>: <partitions> partitions reached it
      """
    And the last command output contains
      """
      not saved, because it has no saved form: emitter 'receipts_out' (emitter_uncommitted_records)
      """
    And the typed sync report is
      """
      domain: {{domain}}
      level: <level>
      ending: reached
      ingestor intake: reached, 0 asked<listeners>
      parametrizer tenants: reached, <asked> asked
      relay payments: reached, <asked> asked
      deduplicator ledger: reached, <asked> asked
      window_processor payment_window: reached, <asked> asked
      reorderer held_payments: reached, <asked> asked
      emitter receipts_out: reached, <asked> asked
      not saved: emitter receipts_out: emitter_uncommitted_records
      """
    And the HTTP load admits 20 more payloads
    When the HTTP load ends
    Then within "60s" client "operator" sees window "payment_window" hold one row for each payload the HTTP load got admitted
    And within "60s" client "operator" sees deduplicator "ledger" hold one row for each payload the HTTP load got admitted
    And within "60s" client "operator" sees reorderer "held_payments" hold one row for each payload the HTTP load got admitted
    And the rows client "operator" sees reorderer "held_payments" hold are saved as placeholder "admitted"
    # The emitter held every payment all along, and sends each of them once as soon as it may.
    And HTTP receiver "receipts" has captured exactly 0 requests
    When these Plexus commands are executed on the leader node
      """
      ALTER HTTP REQUEST EMITTER receipts_out SET FLUSH IMMEDIATE;
      """
    Then within "60s" DESCRIBE EMITTER "receipts_out" on the leader node reports "messages_total" "sent" relay "unique_payments" totalling "{{admitted}}"

    Examples:
      | cluster_size | kept | level                   | asked | listeners      | partitions |
      | 1            | 0    | DURABLE TO OWNER        | 0     |                | 7          |
      | 3            | 1    | DURABLE TO OWNER        | 0     | , on 3 servers | 9          |
      | 3            | 1    | DURABLE TO ALL REPLICAS | 1     | , on 3 servers | 9          |
      | 3            | 2    | DURABLE TO 2 REPLICAS   | 2     | , on 3 servers | 9          |
      | 3            | 2    | IN MEMORY TO 1 REPLICAS | 1     | , on 3 servers | 9          |

  # As many copies are asked for as the cluster has servers, and a partition's owner keeps none of
  # them, so one server is missing until another one joins. The endpoint listens on every server, and
  # the reply has the servers it had when the statement was sent.
  @domain_sync_waits_for_servers
  Scenario Outline: A SYNC that asks for more copies than <cluster_size> servers can keep waits, is listed, and succeeds once "<joining>" joins
    Given runtime replication is configured with replica count <cluster_size> and snapshot interval "10h"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment ( tenant STRING, payment_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA payment_count ( tenant STRING, count I64 );
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT ( tenant string, payment_id integer );
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY payment_counts SCHEMA payment_count PARAMETRIZED BY tenants;
      CREATE VHOST edge domain-sync-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR payment_window FROM payments
        WIDTH 100000 MESSAGES 1h DURATION STEP 100000 MESSAGES MAX STATE SIZE 16MiB
        PARAMETRIZED BY tenants
        TO payment_counts SET tenant = FIRST(input.tenant), count = COUNT(input.payment_id);
      START;
      """
    And client "operator" is connected to the leader node
    When HTTP load on node "node-1" begins at id 1 with host "domain-sync-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":{{load_id}}}
      {"tenant":"beta","payment_id":{{load_id}}}
      """
    Then the HTTP load admits at least 50 payloads
    And the current leader node is saved as placeholder "leader"
    When this Plexus command request begins executing in the background on the leader node
      """
      SYNC DURABLE TO ALL REPLICAS;
      """
    Then the only waiting operation id is eventually saved as placeholder "operation"
    And within "60s" client "operator" eventually reads "SHOW OPERATIONS;" with
      """
      operation id={{operation}} kind=sync domain={{domain}} since=
      waits_for=more servers to keep copies (<assigned> assigned)
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      sync: '{{operation}}' DURABLE TO ALL REPLICAS since
      """
    And the last command output contains
      """
      more servers to keep copies (<assigned> assigned)
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      {{domain}} sync: '{{operation}}' DURABLE TO ALL REPLICAS since
      """
    And node "{{leader}}" observability metric "nervix_waiting_operations" with labels eventually equals 1
      """
      domain="{{domain}}"
      kind="sync"
      """
    # The graph takes its input while the statement waits.
    And the HTTP load admits 20 more payloads
    When node "<joining>" attempts to join
    Then node "<joining>" joined the cluster
    And within "90s" the background command request ends
    And the typed sync report is
      """
      domain: {{domain}}
      level: DURABLE TO ALL REPLICAS
      ending: reached
      ingestor intake: reached, 0 asked<listeners>
      parametrizer tenants: reached, <cluster_size> asked
      relay payments: reached, <cluster_size> asked
      window_processor payment_window: reached, <cluster_size> asked
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW OPERATIONS;
      """
    Then the last command output contains
      """
      no operation waits
      """
    And node "{{leader}}" observability metric "nervix_waiting_operations" with labels is eventually absent
      """
      domain="{{domain}}"
      kind="sync"
      """
    And the HTTP load admits 20 more payloads
    When the HTTP load ends
    Then within "60s" client "operator" sees window "payment_window" hold one row for each payload the HTTP load got admitted

    Examples:
      | cluster_size | joining | assigned | listeners      |
      | 1            | node-2  | 0        |                |
      | 3            | node-4  | 2        | , on 3 servers |

  @domain_sync_cancelled
  Scenario Outline: A waiting SYNC ends by CANCEL from another session or after its own limit, and names what it waited for on <cluster_size> nodes
    Given runtime replication is configured with replica count <cluster_size> and snapshot interval "10h"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment ( tenant STRING, payment_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE CLIENT PRODUCER INGESTOR intake FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And client "operator" is connected to the leader node
    When client "operator" opens producer "payments" on ingestor "intake" expecting fields "tenant STRING, payment_id I64"
    And producer "payments" submits batch "first" with rows
      | tenant | payment_id |
      | alpha  | 1          |
      | beta   | 1          |
    Then batch "first" completes
    When this Plexus command request begins executing in the background on the leader node
      """
      SYNC DURABLE TO ALL REPLICAS;
      """
    Then the only waiting operation id is eventually saved as placeholder "operation"
    And within "60s" client "operator" eventually reads "SHOW OPERATIONS;" with
      """
      waits_for=more servers to keep copies (<assigned> assigned)
      """
    # No order can make up for a server that is not there, so the statement cannot be forced.
    When these Plexus commands fail with "operation '{{operation}}' is a SYNC, which cannot be enforced"
      """
      ENFORCE '{{operation}}';
      """
    Then the background command request has not completed within "1s"
    When these Plexus commands are executed on the leader node
      """
      CANCEL '{{operation}}';
      """
    Then the last command output contains
      """
      cancelled SYNC '{{operation}}': the sync of domain '{{domain}}' is called off, and what was saved stays saved
      """
    And the last command output contains
      """
      more servers to keep copies (<assigned> assigned)
      """
    And within "30s" the background command request ends
    And the last command error contains
      """
      the SYNC DURABLE TO ALL REPLICAS of domain '{{domain}}' was cancelled; 0 of 3 partitions had reached it, and what was saved stays saved
      """
    And the typed sync report is
      """
      domain: {{domain}}
      level: DURABLE TO ALL REPLICAS
      ending: cancelled on request
      ingestor intake: cancelled, <cluster_size> asked, waiting for more servers to keep copies (<assigned> assigned)
      parametrizer tenants: cancelled, <cluster_size> asked, waiting for more servers to keep copies (<assigned> assigned)
      relay payments: cancelled, <cluster_size> asked, waiting for more servers to keep copies (<assigned> assigned)
      """
    # Nothing about the statement is stored, so an ended one is not known any more.
    When these Plexus commands fail with "no command with the id '{{operation}}' is known"
      """
      CANCEL '{{operation}}';
      """
    And client "operator" submits this Plexus command request
      """
      SYNC IN MEMORY TO ALL REPLICAS CANCEL AFTER 3s;
      """
    Then the last command error contains
      """
      the SYNC IN MEMORY TO ALL REPLICAS of domain '{{domain}}' was cancelled, because its CANCEL AFTER 3s passed
      """
    And the typed sync report is
      """
      domain: {{domain}}
      level: IN MEMORY TO ALL REPLICAS
      ending: cancelled after 3s
      ingestor intake: cancelled, <cluster_size> asked, waiting for more servers to keep copies (<assigned> assigned)
      parametrizer tenants: cancelled, <cluster_size> asked, waiting for more servers to keep copies (<assigned> assigned)
      relay payments: cancelled, <cluster_size> asked, waiting for more servers to keep copies (<assigned> assigned)
      """
    # The statement belongs to the session that sent it, and ends with that session.
    When this Plexus command request begins executing in the background on the leader node
      """
      SYNC DURABLE TO ALL REPLICAS;
      """
    Then the only waiting operation id is eventually saved as placeholder "abandoned"
    When the background command request connection is dropped
    Then within "60s" client "operator" eventually reads "SHOW OPERATIONS;" with
      """
      no operation waits
      """
    # Running it again is safe, and what the servers at hand can do still succeeds.
    When client "operator" executes these Plexus commands
      """
      SYNC DURABLE TO OWNER;
      """
    Then the last command output contains
      """
      synced domain '{{domain}}' DURABLE TO OWNER: 3 partitions reached it
      """

    Examples:
      | cluster_size | assigned |
      | 1            | 0        |
      | 3            | 2        |

  # The CLI prints the id while its own statement waits, and Ctrl-C calls that statement off.
  @domain_sync_repl_interrupt
  Scenario Outline: The CLI prints a waiting SYNC's id, and Ctrl-C calls it off on <cluster_size> nodes
    Given runtime replication is configured with replica count <cluster_size> and snapshot interval "10h"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment ( tenant STRING, payment_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE CLIENT PRODUCER INGESTOR intake FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI REPL is started on node "{{leader}}"
    And the CLI REPL runs "USE {{domain}};"
    And the CLI REPL runs "SYNC DURABLE TO ALL REPLICAS;"
    Then the CLI REPL eventually displays "SYNC waits since"
    And the only waiting operation id is eventually saved as placeholder "operation"
    And the CLI REPL eventually displays "under id '{{operation}}'"
    When the CLI REPL receives Ctrl-C
    Then the CLI REPL eventually displays "interrupted: CANCEL '{{operation}}'"
    And the CLI REPL eventually displays "the SYNC DURABLE TO ALL REPLICAS of domain '{{domain}}' was cancelled; 0 of 3 partitions had reached it"
    When these Plexus commands are executed on the leader node
      """
      SHOW OPERATIONS;
      """
    Then the last command output contains
      """
      no operation waits
      """
    When the CLI REPL runs "SYNC DURABLE TO OWNER;"
    Then the CLI REPL eventually displays "synced domain '{{domain}}' DURABLE TO OWNER: 3 partitions reached it"
    When the CLI REPL runs "exit"
    Then the CLI REPL ends successfully

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A cluster can begin to keep more copies while a domain runs. The domain's partitions get the
  # ones they lack then, so the statement can be sent at once and waits for them.
  @domain_sync_raised_count
  Scenario: A SYNC waits for the copies that a running domain gets once the cluster keeps more of them
    Given runtime replication is configured with replica count 0 and snapshot interval "10h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment ( tenant STRING, payment_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE CLIENT PRODUCER INGESTOR intake FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And client "operator" is connected to the leader node
    When client "operator" opens producer "payments" on ingestor "intake" expecting fields "tenant STRING, payment_id I64"
    And producer "payments" submits batch "first" with rows
      | tenant | payment_id |
      | alpha  | 1          |
      | beta   | 1          |
    Then batch "first" completes
    When these Plexus commands fail with "SYNC asks for 2 replicas of every partition, and the cluster keeps 0 (RUNTIME_STATE_REPLICA_COUNT)"
      """
      SYNC IN MEMORY TO 2 REPLICAS;
      """
    And client "operator" executes these Plexus commands
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 2;
      SYNC IN MEMORY TO 2 REPLICAS;
      """
    Then the typed sync report is
      """
      domain: {{domain}}
      level: IN MEMORY TO 2 REPLICAS
      ending: reached
      ingestor intake: reached, 2 asked
      parametrizer tenants: reached, 2 asked
      relay payments: reached, 2 asked
      """

  # A filter keeps the first payment of beta from the guest, so the guest has saved nothing for beta
  # yet. There is nothing to copy of it then, and the servers that keep copies lack nothing. The
  # guest's first save for beta is one like any other.
  @domain_sync_guest_without_save
  Scenario Outline: A SYNC <level> does not wait for a guest that has saved nothing yet on <cluster_size> nodes
    Given runtime replication is configured with replica count <kept> and snapshot interval "10h"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "guest_module"
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE guests;
      UPLOAD RESOURCE guests VERSION '{{guest_module}}';
      CREATE SCHEMA payment ( tenant STRING, payment_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA counted_event ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY counted_events SCHEMA counted_event PARAMETRIZED BY tenants;
      CREATE CLIENT PRODUCER INGESTOR intake FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR counting_guest FROM payments FILTER WHERE input.payment_id > 0
        USING RESOURCE guests VERSION 1 FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY tenants
        TO counted_events SET tenant = branch.tenant, note = coalesce(note, "even");
      START;
      """
    And client "operator" is connected to the leader node
    When client "operator" opens producer "payments" on ingestor "intake" expecting fields "tenant STRING, payment_id I64"
    And producer "payments" submits batch "first" with rows
      | tenant | payment_id |
      | alpha  | 1          |
      | beta   | 0          |
    Then batch "first" completes
    When client "operator" begins this Plexus command request in the background
      """
      SYNC <level>;
      """
    Then within "60s" the background command request of client "operator" ends
    And the typed sync report is
      """
      domain: {{domain}}
      level: <level>
      ending: reached
      ingestor intake: reached, <asked> asked
      parametrizer tenants: reached, <asked> asked
      wasm_processor counting_guest: reached, <asked> asked
      """
    When producer "payments" submits batch "second" with rows
      | tenant | payment_id |
      | beta   | 1          |
    Then batch "second" completes
    When client "operator" begins this Plexus command request in the background
      """
      SYNC <level>;
      """
    Then within "60s" the background command request of client "operator" ends
    And the typed sync report is
      """
      domain: {{domain}}
      level: <level>
      ending: reached
      ingestor intake: reached, <asked> asked
      parametrizer tenants: reached, <asked> asked
      wasm_processor counting_guest: reached, <asked> asked
      """

    Examples:
      | cluster_size | kept | asked | level                 |
      | 1            | 0    | 0     | DURABLE TO OWNER      |
      | 3            | 1    | 1     | DURABLE TO 1 REPLICAS |

  # The statement takes no lock, so nothing here waits for it and nothing here calls it off. It
  # covers what the domain had when it was asked: a node dropped meanwhile needs no copy, and one
  # created meanwhile is left to the next SYNC. A deduplicator whose key changes starts over with
  # nothing remembered, so the statement goes on with the copies of that new state.
  @domain_sync_meanwhile
  Scenario Outline: A SYNC goes on with an altered node and skips a dropped one on <cluster_size> nodes
    Given runtime replication is configured with replica count <cluster_size> and snapshot interval "10h"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment ( tenant STRING, payment_id I64, reference I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA payment_key ( payment_id I64 );
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT ( tenant string, payment_id integer, reference integer );
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE VHOST edge domain-sync-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 1h PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR rekeyed_ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 1h PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR spare_ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 1h PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And client "operator" is connected to the leader node
    When HTTP load on node "node-1" begins at id 1 with host "domain-sync-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":{{load_id}},"reference":{{load_id}}}
      {"tenant":"beta","payment_id":{{load_id}},"reference":{{load_id}}}
      """
    Then the HTTP load admits at least 50 payloads
    When this Plexus command request begins executing in the background on the leader node
      """
      SYNC DURABLE TO ALL REPLICAS;
      """
    Then the only waiting operation id is eventually saved as placeholder "operation"
    And within "60s" client "operator" eventually reads "SHOW OPERATIONS;" with
      """
      waits_for=more servers to keep copies (<assigned> assigned)
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER DEDUPLICATOR ledger SET MAX TIME 2h;
      ALTER DEDUPLICATOR rekeyed_ledger SET DEDUPLICATE ON SCHEMA payment_key SET payment_id = input.reference;
      DROP DEDUPLICATOR spare_ledger;
      CREATE DEDUPLICATOR late_ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 1h PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      """
    Then the background command request has not completed within "1s"
    When node "<joining>" attempts to join
    Then node "<joining>" joined the cluster
    And within "90s" the background command request ends
    And the typed sync report is
      """
      domain: {{domain}}
      level: DURABLE TO ALL REPLICAS
      ending: reached
      ingestor intake: reached, 0 asked<listeners>
      parametrizer tenants: reached, <cluster_size> asked
      relay payments: reached, <cluster_size> asked
      deduplicator ledger: reached, <cluster_size> asked
      deduplicator rekeyed_ledger: reached, <cluster_size> asked
      """
    And the HTTP load admits 20 more payloads
    When the HTTP load ends
    Then within "60s" client "operator" sees deduplicator "ledger" hold one row for each payload the HTTP load got admitted
    And within "60s" client "operator" sees deduplicator "rekeyed_ledger" hold at least "20" rows

    Examples:
      | cluster_size | joining | assigned | listeners      |
      | 1            | node-2  | 0        |                |
      | 3            | node-4  | 2        | , on 3 servers |

  # Every server keeps a copy of the ledger or runs it, so the move swaps two servers' roles while
  # the statement still waits for the fourth server.
  @domain_sync_moving
  Scenario: A partition that moves while a SYNC runs is synced on its new server and reported once
    Given runtime replication is configured with replica count 3 and snapshot interval "10h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment ( tenant STRING, payment_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA payment_key ( payment_id I64 );
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT ( tenant string, payment_id integer );
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE VHOST edge domain-sync-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 1h PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE DEDUPLICATOR ledger ONTO NODE node-2 IGNORE PREFERENCES;
      """
    And client "operator" is connected to the leader node
    When HTTP load on node "node-1" begins at id 1 with host "domain-sync-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":{{load_id}}}
      {"tenant":"beta","payment_id":{{load_id}}}
      """
    Then the HTTP load admits at least 50 payloads
    When this Plexus command request begins executing in the background on the leader node
      """
      SYNC DURABLE TO ALL REPLICAS;
      """
    Then the only waiting operation id is eventually saved as placeholder "operation"
    And within "60s" client "operator" eventually reads "SHOW OPERATIONS;" with
      """
      waits_for=more servers to keep copies (2 assigned)
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE DEDUPLICATOR ledger ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then the background command request has not completed within "1s"
    When node "node-4" attempts to join
    Then node "node-4" joined the cluster
    And within "90s" the background command request ends
    And the typed sync report is
      """
      domain: {{domain}}
      level: DURABLE TO ALL REPLICAS
      ending: reached
      ingestor intake: reached, 0 asked, on 3 servers
      parametrizer tenants: reached, 3 asked
      relay payments: reached, 3 asked
      deduplicator ledger: reached, 3 asked
      """
    And the typed sync report has deduplicator "ledger" once, on node "node-3"
    When the HTTP load ends
    Then within "60s" client "operator" sees deduplicator "ledger" hold one row for each payload the HTTP load got admitted

  # A STOP never waits for a SYNC: what the domain holds is saved by the stop itself.
  @domain_sync_stopped
  Scenario Outline: A STOP ends a waiting SYNC on <cluster_size> nodes
    Given runtime replication is configured with replica count <cluster_size> and snapshot interval "10h"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment ( tenant STRING, payment_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE CLIENT PRODUCER INGESTOR intake FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And client "operator" is connected to the leader node
    When client "operator" opens producer "payments" on ingestor "intake" expecting fields "tenant STRING, payment_id I64"
    And producer "payments" submits batch "first" with rows
      | tenant | payment_id |
      | alpha  | 1          |
      | beta   | 1          |
    Then batch "first" completes
    When this Plexus command request begins executing in the background on the leader node
      """
      SYNC DURABLE TO ALL REPLICAS;
      """
    Then the only waiting operation id is eventually saved as placeholder "operation"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then within "30s" the background command request ends
    And the last command error contains
      """
      the SYNC DURABLE TO ALL REPLICAS of domain '{{domain}}' was cancelled, because the domain stops; 0 of 3 partitions had reached it, and what was saved stays saved
      """
    And the typed sync report says the sync was "cancelled by the stop of the domain"
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      status: stopped
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
