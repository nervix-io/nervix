@processor_required_wait_backpressure
Feature: A processor branch stops reading while REQUIRED WAIT holds its input

  When a processor branch parks a batch on a missing REQUIRED WAIT materialized state, it stops
  reading further input for that branch so senders without acknowledgements feel backpressure
  instead of filling the server's memory. Other branches keep flowing, and once the missing row
  arrives every record for the waiting branch leaves once in arrival order.

  Scenario Outline: A waiting processor branch holds back its sender while another branch flows on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    And junction "enrich" takes "0s" to read its materialized state
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA order_event (
        tenant STRING,
        seq I64
      );
      CREATE SCHEMA enriched_order (
        tenant STRING,
        seq I64,
        tier STRING
      );
      CREATE SCHEMA customer_profile (
        tenant STRING,
        tier STRING
      );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT (
        tenant string,
        seq integer
      );
      CREATE WIRE JSON CODEC order_codec
        FROM WIRE SCHEMA order_wire
        TO SCHEMA order_event;
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT (
        tenant string,
        tier string
      );
      CREATE WIRE JSON CODEC profile_codec
        FROM WIRE SCHEMA profile_wire
        TO SCHEMA customer_profile;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles
        SCHEMA customer_profile
        PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY incoming SCHEMA order_event PARAMETRIZED BY by_tenant CAPACITY 1;
      CREATE RELAY enriched SCHEMA enriched_order PARAMETRIZED BY by_tenant;
      CREATE VHOST edge rw-bp-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profiles_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT acme_ingress ON edge PATH '/acme';
      CREATE HTTP ENDPOINT beta_ingress ON edge PATH '/beta';
      CREATE HTTP ENDPOINT INGESTOR profiles_intake
        FROM profiles_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING profile_codec
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR acme_intake
        FROM acme_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING order_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR beta_intake
        FROM beta_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING order_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION enrich FROM incoming
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED WAIT
        TO enriched
          INHERIT ALL
          SET tier = relay_state.profiles.tier
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION enriched_sub TO enriched;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY profiles ONTO NODE <state_node> IGNORE PREFERENCES;
      RELOCATE RELAY incoming ONTO NODE <relay_node> IGNORE PREFERENCES;
      RELOCATE JUNCTION enrich ONTO NODE <processor_node> IGNORE PREFERENCES;
      """
    # Install beta's profile first and confirm beta flows end to end.
    When endpoint request "beta_profile" is posted on node "node-1" host "rw-bp-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"beta","tier":"gold"}
      """
    Then endpoint request "beta_profile" answers HTTP 202
    When endpoint request "beta_warm" is posted on node "node-1" host "rw-bp-{{test_id}}.example.com" path "/beta"
      """
      {"tenant":"beta","seq":0}
      """
    Then endpoint request "beta_warm" answers HTTP 202
    And within "10s" the relay subscription receives a payload
      """
      {"seq":0,"tenant":"beta","tier":"gold"}
      """
    # Interleave acme (missing profile) and beta (profile present) from the two MODE NO ACK senders.
    When endpoint request "acme_1" is posted on node "node-1" host "rw-bp-{{test_id}}.example.com" path "/acme"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint request "acme_1" answers HTTP 202
    And junction "enrich" has parked 1 messages on its materialized state
    When endpoint request "beta_1" is posted on node "node-1" host "rw-bp-{{test_id}}.example.com" path "/beta"
      """
      {"tenant":"beta","seq":1}
      """
    Then endpoint request "beta_1" answers HTTP 202
    And within "10s" the relay subscription receives a payload
      """
      {"seq":1,"tenant":"beta","tier":"gold"}
      """
    # Additional acme records fill acme's relay channel and hold back acme_intake.
    When endpoint requests of branch "acme" from seq 2 up to 10 are posted on node "node-1" host "rw-bp-{{test_id}}.example.com" path "/acme" until request "held_acme" is held back for "2s"
    # While acme's sender is held back, beta's sender keeps flowing through the same relay and junction.
    And endpoint request "beta_2" is posted on node "node-1" host "rw-bp-{{test_id}}.example.com" path "/beta"
      """
      {"tenant":"beta","seq":2}
      """
    Then endpoint request "beta_2" answers HTTP 202
    And within "10s" the relay subscription receives a payload
      """
      {"seq":2,"tenant":"beta","tier":"gold"}
      """
    When endpoint request "beta_3" is posted on node "node-1" host "rw-bp-{{test_id}}.example.com" path "/beta"
      """
      {"tenant":"beta","seq":3}
      """
    Then endpoint request "beta_3" answers HTTP 202
    And within "10s" the relay subscription receives a payload
      """
      {"seq":3,"tenant":"beta","tier":"gold"}
      """
    And endpoint request "held_acme" has not answered within "1s"
    # Once acme's profile arrives, the held sender completes and every acme record arrives once in order.
    When endpoint request "acme_profile" is posted on node "node-1" host "rw-bp-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"acme","tier":"silver"}
      """
    Then endpoint request "acme_profile" answers HTTP 202
    And endpoint request "held_acme" answers HTTP 202
    And within "15s" the relay subscription receives branch "acme" records from seq 1 through "{{held_acme_seq}}" with tier "silver" in order
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size | state_node | relay_node | processor_node |
      | 1            | node-1     | node-1     | node-1         |
      | 3            | node-2     | node-2     | node-3         |

  @processor_required_wait_lifecycle_drain_backup
  Scenario: A backup cut drains unread relay input without hanging, re-enables backpressure on resume, and preserves every record in order
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    And junction "enrich" takes "0s" to read its materialized state
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA order_event (
        tenant STRING,
        seq I64
      );
      CREATE SCHEMA enriched_order (
        tenant STRING,
        seq I64,
        tier STRING
      );
      CREATE SCHEMA customer_profile (
        tenant STRING,
        tier STRING
      );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT (
        tenant string,
        seq integer
      );
      CREATE WIRE JSON CODEC order_codec
        FROM WIRE SCHEMA order_wire
        TO SCHEMA order_event;
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT (
        tenant string,
        tier string
      );
      CREATE WIRE JSON CODEC profile_codec
        FROM WIRE SCHEMA profile_wire
        TO SCHEMA customer_profile;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles
        SCHEMA customer_profile
        PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY incoming SCHEMA order_event PARAMETRIZED BY by_tenant CAPACITY 1;
      CREATE RELAY enriched SCHEMA enriched_order PARAMETRIZED BY by_tenant;
      CREATE VHOST edge rw-life-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profiles_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT orders_ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR profiles_intake
        FROM profiles_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING profile_codec
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR orders_intake
        FROM orders_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING order_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION enrich FROM incoming
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED WAIT
        TO enriched
          INHERIT ALL
          SET tier = relay_state.profiles.tier
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION enriched_sub TO enriched;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY profiles ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY incoming ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE JUNCTION enrich ONTO NODE node-3 IGNORE PREFERENCES;
      """
    # Park acme seq 1 on REQUIRED WAIT, then place acme seq 2 unread in incoming's per-branch channel.
    When endpoint request "acme_1" is posted on node "node-1" host "rw-life-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint request "acme_1" answers HTTP 202
    And junction "enrich" has parked 1 messages on its materialized state
    When endpoint request "acme_2" is posted on node "node-1" host "rw-life-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","seq":2}
      """
    Then endpoint request "acme_2" answers HTTP 202
    # Backup cut drains the unread relay batch into the parked queue without waiting for missing state.
    And the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}} --timeout 15s" from node "{{leader}}" into "rw-paused-intake.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And junction "enrich" has parked 2 messages on its materialized state
    And within "10s" DESCRIBE DOMAIN on node "node-3" contains
      """
      status: running
      """
    # After the backup resumes the domain, backpressure is active again for the still-waiting branch.
    When endpoint requests of branch "acme" from seq 3 up to 40 are posted on node "node-1" host "rw-life-{{test_id}}.example.com" path "/orders" until request "held_after_backup" is held back for "2s"
    # Now provide acme's profile: the held sender completes and every record arrives once in order.
    When endpoint request "acme_profile" is posted on node "node-1" host "rw-life-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"acme","tier":"silver"}
      """
    Then endpoint request "acme_profile" answers HTTP 202
    And endpoint request "held_after_backup" answers HTTP 202
    And within "15s" the relay subscription receives branch "acme" records from seq 1 through "{{held_after_backup_seq}}" with tier "silver" in order
    And the relay subscription does not receive a payload within "2s"

  @processor_required_wait_relocate_repartition
  Scenario: Relocation and repartition complete without hanging and lose or duplicate no record while a branch waits on REQUIRED WAIT
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    And junction "enrich" takes "0s" to read its materialized state
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA order_event (
        tenant STRING,
        seq I64
      );
      CREATE SCHEMA enriched_order (
        tenant STRING,
        seq I64,
        tier STRING
      );
      CREATE SCHEMA customer_profile (
        tenant STRING,
        tier STRING
      );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT (
        tenant string,
        tier string
      );
      CREATE WIRE JSON CODEC profile_codec
        FROM WIRE SCHEMA profile_wire
        TO SCHEMA customer_profile;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles
        SCHEMA customer_profile
        PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY incoming SCHEMA order_event PARAMETRIZED BY by_tenant CAPACITY 2;
      CREATE RELAY enriched SCHEMA enriched_order PARAMETRIZED BY by_tenant;
      CREATE VHOST edge rw-move-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profiles_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT INGESTOR profiles_intake
        FROM profiles_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING profile_codec
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR orders_intake
        FROM SCHEMA order_event
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 2m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION enrich FROM incoming
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED WAIT
        TO enriched
          INHERIT ALL
          SET tier = relay_state.profiles.tier
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION enriched_sub TO enriched;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY profiles ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY incoming ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE JUNCTION enrich ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Given client "app" is connected to the leader node
    When client "app" opens producer "orders" on ingestor "orders_intake" expecting fields "tenant STRING, seq I64"
    And producer "orders" submits batch "b1" with rows
      | tenant | seq |
      | acme   | 1   |
    Then junction "enrich" has parked 1 messages on its materialized state
    When producer "orders" submits batch "b2" with rows
      | tenant | seq |
      | acme   | 2   |
    # Wait for b2 to reach incoming so it sits unread in acme's relay channel behind the parked b1.
    Then within "15s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "incoming" across physical nodes totals 2
    # Use a second client session for the control-plane moves so enriched_sub stays open.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "30s" client "operator" executes these Plexus commands
      """
      RELOCATE JUNCTION enrich ONTO NODE node-1 IGNORE PREFERENCES;
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 2;
      """
    # Relocation refuses parked REQUIRED WAIT batches (including b2, which was drained from incoming
    # into the parked queue) so the acknowledged source knows to resend them without losing or
    # duplicating anything.
    Then batch "b1" reports only row 1 rejected
    And batch "b2" reports only row 1 rejected
    And the relay subscription does not receive a payload within "2s"
    # Once acme's profile arrives, resending the two refused records delivers each once.
    When endpoint request "acme_profile" is posted on node "node-1" host "rw-move-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"acme","tier":"silver"}
      """
    Then endpoint request "acme_profile" answers HTTP 202
    When producer "orders" submits batch "b1_retry" with rows
      | tenant | seq |
      | acme   | 1   |
    And producer "orders" submits batch "b2_retry" with rows
      | tenant | seq |
      | acme   | 2   |
    Then batch "b1_retry" completes
    And batch "b2_retry" completes
    And within "15s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1,"tenant":"acme","tier":"silver"
      "seq":2,"tenant":"acme","tier":"silver"
      """
    And the relay subscription does not receive a payload within "2s"

  @processor_required_wait_stop
  Scenario Outline: STOP completes without hanging when a waiting processor branch leaves batches unread in its relay on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    And junction "enrich" takes "0s" to read its materialized state
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA order_event (
        tenant STRING,
        seq I64
      );
      CREATE SCHEMA enriched_order (
        tenant STRING,
        seq I64,
        tier STRING
      );
      CREATE SCHEMA customer_profile (
        tenant STRING,
        tier STRING
      );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT (
        tenant string,
        seq integer
      );
      CREATE WIRE JSON CODEC order_codec
        FROM WIRE SCHEMA order_wire
        TO SCHEMA order_event;
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT (
        tenant string,
        tier string
      );
      CREATE WIRE JSON CODEC profile_codec
        FROM WIRE SCHEMA profile_wire
        TO SCHEMA customer_profile;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles
        SCHEMA customer_profile
        PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY incoming SCHEMA order_event PARAMETRIZED BY by_tenant CAPACITY 2;
      CREATE RELAY enriched SCHEMA enriched_order PARAMETRIZED BY by_tenant;
      CREATE VHOST edge rw-stop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profiles_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT orders_ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR profiles_intake
        FROM profiles_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING profile_codec
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR orders_intake
        FROM orders_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING order_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION enrich FROM incoming
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED WAIT
        TO enriched
          INHERIT ALL
          SET tier = relay_state.profiles.tier
        FLUSH IMMEDIATE;
      START;
      """
    When endpoint request "acme_1" is posted on node "node-1" host "rw-stop-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint request "acme_1" answers HTTP 202
    And junction "enrich" has parked 1 messages on its materialized state
    When endpoint request "acme_2" is posted on node "node-1" host "rw-stop-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","seq":2}
      """
    Then endpoint request "acme_2" answers HTTP 202
    When within "30s" these Plexus commands complete on the leader node
      """
      STOP;
      """
    Then the last command output contains
      """
      every message in motion finished; cut because it cannot be saved yet
      """
    And the last command output contains
      """
      junction 'enrich': messages a REQUIRED WAIT retains (2)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
