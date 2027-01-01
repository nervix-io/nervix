Feature: A branch whose batches are still on their way is not ended by its parametrizer's limit

  A parametrizer that has reached its MAX BRANCHES retires its least recently used branch to make
  room for a new key. An ingestor's or a reingestor's entry point that is still handing that
  branch's batches to their relay delivers them before it ends the branch, and a later batch of the
  same key waits behind them. Ending the branch at once refused those batches, and an acknowledging
  source sent every refused record again, so a path that had already taken a record took it twice.

  # The relay's owner holds acme's first batch before it takes it in, so the entry point waits with
  # that batch in its hand and acme's three later batches wait behind it. It takes nothing further
  # meanwhile, so globex's batch comes through an ingestor of its own. That batch then takes the
  # parametrizer's one branch while acme's deliveries wait, which evicts acme. The table may hold
  # globex for an instant only: a batch of acme that the entry point takes up after globex's places
  # acme anew and evicts globex. The count of evictions never falls, so the scenario waits for the
  # first of them instead of for globex's branch. A batch completes only once the consumer
  # acknowledged every row it carried, so a refused row shows as a row the consumer never receives
  # and a batch that never completes.
  @busy_branch_retirement
  Scenario Outline: A branch the limit retires while its relay is full delivers every row once on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1 EVICT LRU;
      CREATE RELAY rotated SCHEMA incoming PARAMETRIZED BY by_tenant CAPACITY 1;
      CREATE CLIENT PRODUCER INGESTOR input
        FROM SCHEMA incoming
          MODE ACK PARALLEL MAX 8 ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO rotated INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR other_input
        FROM SCHEMA incoming
          MODE ACK PARALLEL MAX 8 ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO rotated INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER output FROM rotated
        TO SCHEMA incoming
          MODE ACK SEQUENTIAL ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    And client "app" is connected to node "node-1"
    When client "app" opens consumer "output" on emitter "output" expecting fields "id STRING, amount I64, tenant STRING"
    And client "app" opens producer "input" on ingestor "input" expecting fields "id STRING, amount I64, tenant STRING"
    And client "app" opens producer "other_input" on ingestor "other_input" expecting fields "id STRING, amount I64, tenant STRING"
    Given relay owner fan-out for domain "{{domain}}" is paused before dispatch
    When producer "input" submits batch "acme 0" with rows
      | id               | amount | tenant |
      | row-0000-xxxxxxx | 0      | acme   |
    Then the relay owner fan-out pause for domain "{{domain}}" is reached
    When producer "input" submits batch "acme 2" with rows
      | id               | amount | tenant |
      | row-0002-xxxxxxx | 2      | acme   |
    And producer "input" submits batch "acme 4" with rows
      | id               | amount | tenant |
      | row-0004-xxxxxxx | 4      | acme   |
    And producer "input" submits batch "acme 6" with rows
      | id               | amount | tenant |
      | row-0006-xxxxxxx | 6      | acme   |
    And producer "other_input" submits batch "globex" with rows
      | id               | amount | tenant |
      | row-0001-xxxxxxx | 1      | globex |
      | row-0003-xxxxxxx | 3      | globex |
      | row-0005-xxxxxxx | 5      | globex |
      | row-0007-xxxxxxx | 7      | globex |
    Then within "30s" cluster observability metric "nervix_branch_evictions_total" with labels eventually totals at least 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="lru"
      """
    When the relay owner fan-out pause for domain "{{domain}}" is released
    Then consumer "output" receives 8 interleaved rows with 16-byte ids exactly once and acknowledges them
    And batch "acme 0" completes
    And batch "acme 2" completes
    And batch "acme 4" completes
    And batch "acme 6" completes
    And batch "globex" completes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
