@relay_branch_subscriptions
Feature: A session subscription reads a relay's branches without keeping any of them

  A BLOCKING subscription holds the place of a branch until it took the batch, so a client that stops
  reading holds back that branch's senders. A DROPPING one takes at once and discards what its
  session cannot hold. Neither counts as a reader a branch waits for before it drains or ends: what
  a subscription had not read when its branch ends is dropped, and its session is told how much.

  # Every record of acme is one batch with one row of 64 KiB. The client reads nothing, so its
  # connection and its session's queue fill, then the subscription takes nothing more, and acme's
  # next batch stays with its sender although the emitter took every batch before it.
  Scenario Outline: A BLOCKING subscription that stopped reading holds back its branch's sender and loses nothing, <placement>
    Given HTTP receiver "orders" is running
    And HTTP receiver "orders" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR acme_in FROM SCHEMA incoming
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR globex_in FROM SCHEMA incoming
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE HTTP CLIENT orders_api CONFIG { 'endpoint' = '{{http_receiver.orders}}', 'timeout_ms' = 600000 };
      CREATE HTTP REQUEST EMITTER orders_out FROM orders ATTACHED
        TO orders_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      <commands>
      """
    And these Plexus commands are executed on node "<subscriber>"
      """
      CREATE SUBSCRIPTION acme_rows TO orders BLOCKING WHERE tenant = 'acme';
      """
    Given client "app" is connected to node "node-1"
    When client "app" opens producer "acme" on ingestor "acme_in" expecting fields "id STRING, amount I64, tenant STRING"
    And client "app" opens producer "globex" on ingestor "globex_in" expecting fields "id STRING, amount I64, tenant STRING"
    And producer "globex" submits 4 batches of tenant "globex" with 16-byte ids as "globex"
    And producer "acme" submits batches of tenant "acme" with 65536-byte ids as "acme" until one stays pending for "3s"
    And producer "globex" submits 1 batch of tenant "globex" with 16-byte ids as "globex"
    Then the last batch of "acme" remains pending for "2s"
    And within "60s" subscription "acme_rows" of the active session delivers every record of "acme" in order
    And every batch of "acme" completes
    And every batch of "globex" completes
    And HTTP receiver "orders" eventually has every record of "acme" once and in order
    And HTTP receiver "orders" eventually has every record of "globex" once and in order

    Examples:
      | cluster_size | placement                     | subscriber | commands                                                                                                                                                          |
      | 1            | on 1 node                     | node-1     | SHOW CLUSTER STATUS;                                                                                                                                              |
      | 3            | on 3 nodes                    | node-1     | SHOW CLUSTER STATUS;                                                                                                                                              |
      | 3            | from a node without the relay | node-3     | RELOCATE INGESTOR acme_in, INGESTOR globex_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders, EMITTER orders_out ONTO NODE node-2 IGNORE PREFERENCES; |

  # The same client, and far more than its connection and its session's queue can hold. The report of
  # what was dropped goes before the next rows the subscription delivers, so one more record follows
  # once the session reads again.
  Scenario Outline: A DROPPING subscription that stopped reading holds back no sender and reports what it lost, <placement>
    Given HTTP receiver "orders" is running
    And HTTP receiver "orders" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR acme_in FROM SCHEMA incoming
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR globex_in FROM SCHEMA incoming
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE HTTP CLIENT orders_api CONFIG { 'endpoint' = '{{http_receiver.orders}}', 'timeout_ms' = 600000 };
      CREATE HTTP REQUEST EMITTER orders_out FROM orders ATTACHED
        TO orders_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      <commands>
      """
    And these Plexus commands are executed on node "<subscriber>"
      """
      CREATE SUBSCRIPTION acme_rows TO orders DROPPING WHERE tenant = 'acme';
      """
    Given client "app" is connected to node "node-1"
    When client "app" opens producer "acme" on ingestor "acme_in" expecting fields "id STRING, amount I64, tenant STRING"
    And client "app" opens producer "globex" on ingestor "globex_in" expecting fields "id STRING, amount I64, tenant STRING"
    And producer "acme" submits 160 batches of tenant "acme" with 65536-byte ids as "acme"
    And producer "globex" submits 4 batches of tenant "globex" with 16-byte ids as "globex"
    Then every batch of "acme" completes
    And every batch of "globex" completes
    When the active session reads its frames for "2s"
    And producer "acme" submits 1 batch of tenant "acme" with 16-byte ids as "acme"
    Then within "60s" subscription "acme_rows" of the active session delivers in order or reports lost every record of "acme", and loses some
    And HTTP receiver "orders" eventually has every record of "acme" once and in order
    And HTTP receiver "orders" eventually has every record of "globex" once and in order

    Examples:
      | cluster_size | placement                     | subscriber | commands                                                                                                                                                          |
      | 1            | on 1 node                     | node-1     | SHOW CLUSTER STATUS;                                                                                                                                              |
      | 3            | on 3 nodes                    | node-1     | SHOW CLUSTER STATUS;                                                                                                                                              |
      | 3            | from a node without the relay | node-3     | RELOCATE INGESTOR acme_in, INGESTOR globex_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders, EMITTER orders_out ONTO NODE node-2 IGNORE PREFERENCES; |

  # The alteration replaces the junction that reads the relay, so it holds the relay's senders and
  # waits until the relay drained. The junction took every batch that is inside. Only the stopped
  # subscription has not, and it is not a reader the drain waits for. The branches live on, so the
  # subscription loses nothing.
  Scenario Outline: A subscription that stopped reading does not keep its relay from draining for an alteration, <placement>
    Given HTTP receiver "orders" is running
    And HTTP receiver "orders" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY spare_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY passed_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR acme_in FROM SCHEMA incoming
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR globex_in FROM SCHEMA incoming
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION pass_on FROM orders PARAMETRIZED BY by_tenant
        TO passed_orders INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP CLIENT orders_api CONFIG { 'endpoint' = '{{http_receiver.orders}}', 'timeout_ms' = 600000 };
      CREATE HTTP REQUEST EMITTER orders_out FROM passed_orders ATTACHED
        TO orders_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      <commands>
      """
    And these Plexus commands are executed on node "<subscriber>"
      """
      CREATE SUBSCRIPTION acme_rows TO orders BLOCKING WHERE tenant = 'acme';
      """
    Given client "app" is connected to node "node-1"
    When client "app" opens producer "acme" on ingestor "acme_in" expecting fields "id STRING, amount I64, tenant STRING"
    And client "app" opens producer "globex" on ingestor "globex_in" expecting fields "id STRING, amount I64, tenant STRING"
    And producer "globex" submits 4 batches of tenant "globex" with 16-byte ids as "globex"
    Then every batch of "globex" completes
    When producer "acme" submits batches of tenant "acme" with 65536-byte ids as "acme" until one stays pending for "3s"
    And these Plexus commands begin executing in the background
      """
      ALTER JUNCTION pass_on ADD FROM spare_orders;
      """
    Then the background Plexus execution succeeds
    And the last batch of "acme" remains pending for "2s"
    And within "60s" subscription "acme_rows" of the active session delivers every record of "acme" in order
    And every batch of "acme" completes
    And HTTP receiver "orders" eventually has every record of "acme" once and in order
    And HTTP receiver "orders" eventually has every record of "globex" once and in order

    Examples:
      | cluster_size | placement                         | subscriber | commands                                                                                                                                                                                                  |
      | 1            | on 1 node                         | node-1     | SHOW CLUSTER STATUS;                                                                                                                                                                                      |
      | 3            | on 3 nodes                        | node-1     | SHOW CLUSTER STATUS;                                                                                                                                                                                      |
      | 3            | from a node without the relay     | node-3     | RELOCATE INGESTOR acme_in, INGESTOR globex_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders, JUNCTION pass_on ONTO NODE node-2 IGNORE PREFERENCES;                                           |
      | 3            | on another node beside the reader | node-3     | RELOCATE INGESTOR acme_in, INGESTOR globex_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES; RELOCATE JUNCTION pass_on ONTO NODE node-3 IGNORE PREFERENCES; |

  # The parametrizer has room for one branch, so globex's first record ends acme's. It takes another
  # relay, so nothing of acme's stands in its way. The emitter took every batch of acme that is
  # inside the relay, and one more waits for the place the subscription holds. That batch still goes
  # to the emitter, and acme's branch ends without its subscription. The session learns before the
  # next row it gets how many of acme's rows it did not get.
  Scenario Outline: A branch ends although a subscription has not read its batch, and the session is told, <placement>
    Given HTTP receiver "orders" is running
    And HTTP receiver "orders" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1 EVICT LRU;
      CREATE WIRE JSON SCHEMA incoming_wire MODE STRICT (id string, amount integer, tenant string);
      CREATE WIRE JSON CODEC incoming_codec FROM WIRE SCHEMA incoming_wire TO SCHEMA incoming;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE RELAY other_orders SCHEMA incoming PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR acme_in FROM SCHEMA incoming
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR globex_in FROM SCHEMA incoming
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO other_orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE HTTP CLIENT orders_api CONFIG { 'endpoint' = '{{http_receiver.orders}}', 'timeout_ms' = 600000 };
      CREATE HTTP REQUEST EMITTER orders_out FROM orders ATTACHED
        TO orders_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER other_orders_out FROM other_orders ATTACHED
        TO orders_api METHOD 'POST' PATH '/orders'
          ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING incoming_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      <commands>
      """
    And these Plexus commands are executed on node "<subscriber>"
      """
      CREATE SUBSCRIPTION acme_rows TO orders BLOCKING WHERE tenant = 'acme';
      """
    Given client "app" is connected to node "node-1"
    When client "app" opens producer "acme" on ingestor "acme_in" expecting fields "id STRING, amount I64, tenant STRING"
    And client "app" opens producer "globex" on ingestor "globex_in" expecting fields "id STRING, amount I64, tenant STRING"
    And producer "acme" submits batches of tenant "acme" with 65536-byte ids as "acme" until one stays pending for "3s"
    And producer "globex" submits 1 batch of tenant "globex" with 16-byte ids as "globex"
    Then every batch of "globex" completes
    And every batch of "acme" completes
    And within "30s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY orders WHERE (tenant = 'acme');
      """
    When the active session reads its frames for "2s"
    And producer "acme" submits 1 batch of tenant "acme" with 16-byte ids as "acme"
    Then within "60s" subscription "acme_rows" of the active session delivers in order or reports lost every record of "acme", and loses some
    And HTTP receiver "orders" eventually has every record of "acme" once and in order
    And HTTP receiver "orders" eventually has every record of "globex" once and in order

    Examples:
      | cluster_size | placement                     | subscriber | commands                                                                                                                                                          |
      | 1            | on 1 node                     | node-1     | SHOW CLUSTER STATUS;                                                                                                                                              |
      | 3            | on 3 nodes                    | node-1     | SHOW CLUSTER STATUS;                                                                                                                                              |
      | 3            | from a node without the relay | node-3     | RELOCATE INGESTOR acme_in, INGESTOR globex_in ONTO NODE node-1 IGNORE PREFERENCES; RELOCATE RELAY orders, EMITTER orders_out ONTO NODE node-2 IGNORE PREFERENCES; |
