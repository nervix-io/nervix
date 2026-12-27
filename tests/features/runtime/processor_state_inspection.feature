Feature: Bounded typed reorderer and correlator state inspection
  @processor_state_inspection
  Scenario Outline: A reorderer lists the rows it holds with their order keys and release deadline until it releases them
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( region STRING, sequence I64, secret STRING SENSITIVE );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( region string, sequence integer, secret string );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA region_key ( region STRING );
      CREATE PARAMETRIZER by_region SCHEMA region_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_region;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_region;
      CREATE VHOST edge reorderer-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 10m
        PARAMETRIZED BY by_region
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION ordered_evidence TO ordered;
      START;
      """
    And http payload is posted to node "node-1" with host "reorderer-state-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":3,"secret":"east-three"}
      """
    And http payload is posted to node "node-1" with host "reorderer-state-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"west","sequence":2,"secret":"west-two"}
      """
    And http payload is posted to node "node-1" with host "reorderer-state-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":1,"secret":"east-one"}
      """
    And http payload is posted to node "node-1" with host "reorderer-state-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"west","sequence":1,"secret":"west-one"}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
    And the last state page reports private bytes and shared input
    And the last processor state section "pending" rows match
      """
      {"branch":{"region":"east"},"fields":{"region":"east","sequence":3,"secret":"\u003cmasked\u003e","output":0},"ordering_key":{"sequence":3}}
      {"branch":{"region":"east"},"fields":{"region":"east","sequence":1,"secret":"\u003cmasked\u003e","output":0},"ordering_key":{"sequence":1}}
      {"branch":{"region":"west"},"fields":{"region":"west","sequence":2,"secret":"\u003cmasked\u003e","output":0},"ordering_key":{"sequence":2}}
      {"branch":{"region":"west"},"fields":{"region":"west","sequence":1,"secret":"\u003cmasked\u003e","output":0},"ordering_key":{"sequence":1}}
      """
    And the last processor state releases every "pending" row "10m" after the earliest held row of its branch was received
    And the last processor state never carries the bytes of "east-three", "east-one", "west-two" or "west-one"
    When inspection client "reader" connects away from the last relay owner when possible
    And client "reader" executes these Plexus commands
      """
      SHOW REORDERER held_notifications STATE pending WHERE branch.region = 'west' LIMIT 10 FORMAT JSON;
      """
    Then the last processor state counts 2 rows in 1 branches
    And the typed inspection used its unit owner and a remote page when the cluster permits it
    And the last processor state section "pending" rows match
      """
      {"branch":{"region":"west"},"fields":{"region":"west","sequence":2,"secret":"\u003cmasked\u003e","output":0},"ordering_key":{"sequence":2}}
      {"branch":{"region":"west"},"fields":{"region":"west","sequence":1,"secret":"\u003cmasked\u003e","output":0},"ordering_key":{"sequence":1}}
      """
    And the last inspection JSON is the complete typed envelope
    And client "reader" reads reorderer "held_notifications" state one row per page with unchanged complete counts
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE REORDERER held_notifications;
      """
    Then the last command output contains
      """
      branches: 2
      rows: 4
      state bytes:
      """
    And the last command output contains
      """
      private state bytes:
      """
    And the last command output contains
      """
      shared memory held by node:
      """
    When client "reader" saves a one row page of reorderer "held_notifications" state
    And http payload is posted to node "node-1" with host "reorderer-state-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":2,"secret":"east-two"}
      """
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 5 rows
    # The saved page returned the first row the eastern branch holds, and the read goes on after it.
    When client "reader" resumes the saved reorderer "held_notifications" state page
    Then the last processor state section "pending" rows match
      """
      {"branch":{"region":"east"},"fields":{"region":"east","sequence":1,"secret":"\u003cmasked\u003e","output":0},"ordering_key":{"sequence":1}}
      """
    When client "reader" submits this Plexus command request
      """
      SHOW REORDERER absent STATE pending FORMAT JSON;
      """
    Then the typed inspection refuses the read with "unknown_entity"
    When client "reader" submits this Plexus command request
      """
      SHOW REORDERER held_notifications STATE pending WHERE branch.absent = 'value' FORMAT JSON;
      """
    Then the typed inspection refuses the read with "unknown_column"
    # Shortening MAX TIME is dynamic: each branch releases what it holds, in key order, on its next tick.
    When these Plexus commands are executed on the leader node
      """
      ALTER REORDERER held_notifications SET MAX TIME 1ms;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    And within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "region":"east" | "sequence":1
      "region":"east" | "sequence":2
      "region":"east" | "sequence":3
      "region":"west" | "sequence":1
      "region":"west" | "sequence":2
      """
    And within "30s" client "reader" sees reorderer "held_notifications" hold 0 rows
    And the last state page reports less shared input
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE REORDERER held_notifications;
      """
    Then the last command output contains
      """
      rows: 0
      state bytes: 0
      private state bytes: 0
      shared memory held by node: 0
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "state" between 0 and 0 bytes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @processor_state_inspection
  Scenario Outline: A correlator lists unmatched records under their side with the received time and timeout deadline until a match arrives
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA order_event ( tenant STRING SENSITIVE, order_id I64, note STRING SENSITIVE );
      CREATE SCHEMA payment_event ( tenant STRING SENSITIVE, order_id I64, amount I64 );
      CREATE SCHEMA paid_order ( tenant STRING SENSITIVE, order_id I64, amount I64 );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( tenant string, order_id integer, note string );
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT ( tenant string, order_id integer, amount integer );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA order_event;
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment_event;
      CREATE SCHEMA tenant_key ( tenant STRING SENSITIVE );
      CREATE SCHEMA tenant_order_key ( tenant STRING SENSITIVE, order_id I64 );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA order_event PARAMETRIZED BY by_tenant;
      CREATE RELAY payments SCHEMA payment_event PARAMETRIZED BY by_tenant;
      CREATE RELAY paid SCHEMA paid_order PARAMETRIZED BY by_tenant;
      CREATE VHOST edge correlator-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT order_ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR order_ingestor FROM order_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payment_ingestor FROM payment_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CORRELATOR settle_orders
        LEFT FROM orders
        RIGHT FROM payments
        CORRELATE BY SCHEMA tenant_order_key LEFT INHERIT tenant, order_id RIGHT INHERIT tenant, order_id
        MATCH EARLIEST
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO paid
          SET tenant = left.tenant,
            order_id = left.order_id,
            amount = right.amount
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION paid_evidence TO paid;
      START;
      """
    And http payload is posted to node "node-1" with host "correlator-state-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","order_id":1,"note":"acme-note"}
      """
    And http payload is posted to node "node-1" with host "correlator-state-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"globex","order_id":2,"note":"globex-note"}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees correlator "settle_orders" hold 2 rows
    And the last processor state counts 2 rows in 2 branches
    And the last state page reports private bytes and shared input
    And the last processor state section "left" rows match
      """
      {"branch":{"tenant":"\u003cmasked\u003e"},"correlation_key":{"tenant":"\u003cmasked\u003e","order_id":1},"fields":{"tenant":"\u003cmasked\u003e","order_id":1,"note":"\u003cmasked\u003e"}}
      {"branch":{"tenant":"\u003cmasked\u003e"},"correlation_key":{"tenant":"\u003cmasked\u003e","order_id":2},"fields":{"tenant":"\u003cmasked\u003e","order_id":2,"note":"\u003cmasked\u003e"}}
      """
    And the last processor state has no "right" rows
    And every "left" row of the last processor state times out "10m" after it was received
    And the last processor state never carries the bytes of "acme", "globex", "acme-note" or "globex-note"
    When inspection client "reader" connects away from the last relay owner when possible
    And client "reader" executes these Plexus commands
      """
      SHOW CORRELATOR settle_orders STATE left WHERE branch.tenant = 'globex' FORMAT TEXT;
      """
    Then the last processor state counts 1 rows in 1 branches
    And the typed inspection used its unit owner and a remote page when the cluster permits it
    And the last processor state section "left" rows match
      """
      {"branch":{"tenant":"\u003cmasked\u003e"},"correlation_key":{"tenant":"\u003cmasked\u003e","order_id":2},"fields":{"tenant":"\u003cmasked\u003e","order_id":2,"note":"\u003cmasked\u003e"}}
      """
    And the last inspection TEXT uses its typed rows after the owner header
    And client "reader" reads correlator "settle_orders" state one row per page with unchanged complete counts
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE CORRELATOR settle_orders;
      """
    Then the last command output contains
      """
      branches: 2
      rows: 2
      state bytes:
      """
    And the last command output contains
      """
      private state bytes:
      """
    And the last command output contains
      """
      shared memory held by node:
      """
    When http payload is posted to node "node-1" with host "correlator-state-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","order_id":1,"amount":10}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "order_id":1 | "amount":10
      """
    And within "30s" client "reader" sees correlator "settle_orders" hold 1 rows
    And the last state page reports less shared input
    And the last processor state section "left" rows match
      """
      {"branch":{"tenant":"\u003cmasked\u003e"},"correlation_key":{"tenant":"\u003cmasked\u003e","order_id":2},"fields":{"tenant":"\u003cmasked\u003e","order_id":2,"note":"\u003cmasked\u003e"}}
      """
    When http payload is posted to node "node-1" with host "correlator-state-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"globex","order_id":3,"amount":7}
      """
    Then within "30s" client "reader" sees correlator "settle_orders" hold 2 rows
    And the last processor state section "left" rows match
      """
      {"branch":{"tenant":"\u003cmasked\u003e"},"correlation_key":{"tenant":"\u003cmasked\u003e","order_id":2},"fields":{"tenant":"\u003cmasked\u003e","order_id":2,"note":"\u003cmasked\u003e"}}
      """
    And the last processor state section "right" rows match
      """
      {"branch":{"tenant":"\u003cmasked\u003e"},"correlation_key":{"tenant":"\u003cmasked\u003e","order_id":3},"fields":{"tenant":"\u003cmasked\u003e","order_id":3,"amount":7}}
      """
    And every "right" row of the last processor state times out "10m" after it was received
    And the relay subscription does not receive a payload within "1s"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "state" between 0 and 0 bytes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @processor_state_inspection
  Scenario Outline: Inspecting a reorderer during steady input changes neither its output order nor its counts
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( region STRING, sequence I64, secret STRING SENSITIVE );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( region string, sequence integer, secret string );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA region_key ( region STRING );
      CREATE PARAMETRIZER by_region SCHEMA region_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_region;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_region;
      CREATE VHOST edge steady-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE SCHEMA steady_order ( sequence I64 );
      CREATE REORDERER steady_notifications
        FROM incoming
        BY SCHEMA steady_order INHERIT sequence
        MAX TIME 300ms
        PARAMETRIZED BY by_region
        TO ordered INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION ordered_evidence TO ordered;
      START;
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" inspects reorderer "steady_notifications" after each of these payloads posted to node "node-1" with host "steady-state-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":1,"secret":"s"}
      {"region":"west","sequence":1,"secret":"s"}
      {"region":"east","sequence":2,"secret":"s"}
      {"region":"west","sequence":2,"secret":"s"}
      {"region":"east","sequence":3,"secret":"s"}
      {"region":"west","sequence":3,"secret":"s"}
      {"region":"east","sequence":4,"secret":"s"}
      {"region":"west","sequence":4,"secret":"s"}
      {"region":"east","sequence":5,"secret":"s"}
      {"region":"west","sequence":5,"secret":"s"}
      {"region":"east","sequence":6,"secret":"s"}
      {"region":"west","sequence":6,"secret":"s"}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "region":"east" | "sequence":1
      "region":"east" | "sequence":2
      "region":"east" | "sequence":3
      "region":"east" | "sequence":4
      "region":"east" | "sequence":5
      "region":"east" | "sequence":6
      "region":"west" | "sequence":1
      "region":"west" | "sequence":2
      "region":"west" | "sequence":3
      "region":"west" | "sequence":4
      "region":"west" | "sequence":5
      "region":"west" | "sequence":6
      """
    And the relay subscription does not receive a payload within "1s"
    And within "30s" client "reader" sees reorderer "steady_notifications" hold 0 rows
    And the last processor state counts 0 rows in 2 branches

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @processor_state_inspection
  Scenario Outline: A stopped reorderer or correlator reports every state count as unavailable because no unit runs
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( region STRING, sequence I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( region string, sequence integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA region_key ( region STRING );
      CREATE SCHEMA sequence_key ( sequence I64 );
      CREATE PARAMETRIZER by_region SCHEMA region_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_region;
      CREATE RELAY settlements SCHEMA notification PARAMETRIZED BY by_region;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_region;
      CREATE RELAY settled SCHEMA notification PARAMETRIZED BY by_region;
      CREATE VHOST edge stopped-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 10m
        PARAMETRIZED BY by_region
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE CORRELATOR settle_notifications
        LEFT FROM incoming
        RIGHT FROM settlements
        CORRELATE BY SCHEMA sequence_key LEFT INHERIT sequence RIGHT INHERIT sequence
        MATCH EARLIEST
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_region
        TO settled
          SET region = left.region,
            sequence = left.sequence
          FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "stopped-state-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":1}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 1 rows
    And within "30s" client "reader" sees correlator "settle_notifications" hold 1 rows
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE REORDERER held_notifications;
      """
    Then the last command output contains
      """
      branches: 1
      rows: 1
      """
    And the last command output contains
      """
      branch-local: true
      persistent state: true
      replicated state: true
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE REORDERER held_notifications;
      """
    Then the last command output contains
      """
      persistent state: true
      replicated state: true
      error arms: none
      outputs: 1
      output 0: into=ordered construction=present parametrized_by=NODE-WIDE flush=1h max-batch-size=1MiB
      output 0 error arms: none
      labels: {}
      branches: unavailable (owner_unavailable)
      rows: unavailable (owner_unavailable)
      state bytes: unavailable (owner_unavailable)
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE CORRELATOR settle_notifications;
      """
    # Its branches save copies of the records they hold, for a recovery. The counts are still those
    # of the running branches, which a stopped domain has none of.
    Then the last command output contains
      """
      persistent state: true
      replicated state: true
      error arms: none
      outputs: 1
      output 0: into=settled construction=present parametrized_by=NODE-WIDE flush=IMMEDIATE
      output 0 error arms: none
      labels: {}
      branches: unavailable (owner_unavailable)
      rows: unavailable (owner_unavailable)
      state bytes: unavailable (owner_unavailable)
      """
    And the last command output contains
      """
      parametrized by: by_region
      """
    When client "reader" submits this Plexus command request
      """
      SHOW REORDERER held_notifications STATE pending FORMAT JSON;
      """
    Then the typed inspection refuses the read with "owner_unavailable"
    When client "reader" submits this Plexus command request
      """
      SHOW CORRELATOR settle_notifications STATE left FORMAT JSON;
      """
    Then the typed inspection refuses the read with "owner_unavailable"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @processor_state_inspection
  Scenario: A reorderer page read from another node waits for the owner's bulk memory to hold its first row
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, value I64, message STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, value integer, message string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge first-row-reorderer-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 4MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( value I64 );
      CREATE REORDERER held
        FROM incoming
        BY SCHEMA held_order INHERIT value
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 64MiB;
      START;
      """
    And http payload for tenant "east" with value 1 and a 1048576 byte message is posted to host "first-row-reorderer-{{test_id}}.example.com" path "/events"
    And http payload for tenant "west" with value 2 and a 1048576 byte message is posted to host "first-row-reorderer-{{test_id}}.example.com" path "/events"
    Then within "30s" a client of every node sees reorderer "held" hold 2 rows
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      SHOW REORDERER held STATE pending LIMIT 2 FORMAT JSON;
      """
    Then the last processor state counts 2 rows in 2 branches
    # The owner keeps room for the reply's descriptor and its body's framing, but not for its first
    # row's columns and body, which carry a 1 MiB message. The first row is what makes the read
    # progress, so the owner waits for room for it, holding nothing, rather than refusing the read.
    When inspection client "reader" connects away from the last read processor's owner when possible
    And bulk memory on the owner of the last read processor keeps only "524288" bytes free
    And client "reader" begins executing these Plexus commands in the background
      """
      SHOW REORDERER held STATE pending LIMIT 2 FORMAT JSON;
      """
    Then the background Plexus execution is still running after "2s"
    # Once the memory is released, the owner's page runs again within the share its first row
    # needed and carries that row. The reply then asks the owner for the next page, with the other.
    When bulk memory on every node is released
    Then within "30s" the background Plexus execution reaches a successful outcome
    And the background read answered 2 rows of 2 from a remote owner

  @processor_state_inspection
  Scenario Outline: A reorderer read the bulk memory cannot hold in one page pages through every held row
    # A save of the held rows waits for more bulk memory than the scenario leaves free, and every read
    # behind it waits as well, so none is due while the scenario runs.
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, value I64, message STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, value integer, message string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge paged-reorderer-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 4MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( value I64 );
      CREATE REORDERER held
        FROM incoming
        BY SCHEMA held_order INHERIT value
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 64MiB;
      START;
      """
    And http payload for tenant "east" with value 1 and a 1048576 byte message is posted to host "paged-reorderer-{{test_id}}.example.com" path "/events"
    And http payload for tenant "west" with value 2 and a 1048576 byte message is posted to host "paged-reorderer-{{test_id}}.example.com" path "/events"
    And http payload for tenant "east" with value 3 and a 1048576 byte message is posted to host "paged-reorderer-{{test_id}}.example.com" path "/events"
    And http payload for tenant "west" with value 4 and a 1048576 byte message is posted to host "paged-reorderer-{{test_id}}.example.com" path "/events"
    And http payload for tenant "east" with value 5 and a 1048576 byte message is posted to host "paged-reorderer-{{test_id}}.example.com" path "/events"
    And http payload for tenant "west" with value 6 and a 1048576 byte message is posted to host "paged-reorderer-{{test_id}}.example.com" path "/events"
    Then within "30s" a client of every node sees reorderer "held" hold 6 rows
    # Each held row carries a 1 MiB message. Gathering takes that value's bytes, the remaining
    # columns, the selection indices and the branch runs. A page for another node also sets the
    # row's bytes aside for the body that carries it. With 5 MiB left on the reorderer's owner, a page
    # for a reader on its own node holds four rows and one for another node two. Each ends where the
    # next row no longer fits, and the read goes on with the owner's next page. Every other node keeps
    # the room it takes to receive those pages.
    When bulk memory on the owner of the last read processor keeps only "5242880" bytes free
    Then a client of every node reads reorderer "held" state at the default limit with every row once from more than one page of its owner
    When bulk memory on every node is released
    Then within "30s" every node reserves only the bulk memory the scenario holds

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @processor_state_inspection
  Scenario Outline: A reorderer answers inspections while one branch's batch waits for a data-path permit on <cluster_size> nodes
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( region STRING, sequence I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( region string, sequence integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA region_key ( region STRING );
      CREATE PARAMETRIZER by_region SCHEMA region_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_region;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_region;
      CREATE VHOST edge waiting-batch-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 10m
        PARAMETRIZED BY by_region
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION ordered_evidence TO ordered;
      START;
      """
    And http payload is posted to node "node-1" with host "waiting-batch-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":3}
      """
    And http payload is posted to node "node-1" with host "waiting-batch-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"west","sequence":2}
      """
    And http payload is posted to node "node-1" with host "waiting-batch-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":1}
      """
    And http payload is posted to node "node-1" with host "waiting-batch-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"west","sequence":1}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 4 rows
    Given processor "reorderer" "held_notifications" pauses around its accepted input's first poll
    When http payload is posted to node "node-1" with host "waiting-batch-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":2}
      """
    Then processor "reorderer" "held_notifications" has accepted its paused input
    When accepted-work CPU place "data-path" is full on every node
    And processor "reorderer" "held_notifications" first polls its paused input
    And processor "reorderer" "held_notifications" resumes its paused input
    # The east branch's batch waits for a data-path permit for its order key. Its branch answers every
    # read at once with the rows it held before that batch, while the batch keeps waiting.
    Then within "5s" client "reader" sees reorderer "held_notifications" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
    And the last processor state section "pending" rows match
      """
      {"branch":{"region":"east"},"fields":{"region":"east","sequence":3,"output":0},"ordering_key":{"sequence":3}}
      {"branch":{"region":"east"},"fields":{"region":"east","sequence":1,"output":0},"ordering_key":{"sequence":1}}
      {"branch":{"region":"west"},"fields":{"region":"west","sequence":2,"output":0},"ordering_key":{"sequence":2}}
      {"branch":{"region":"west"},"fields":{"region":"west","sequence":1,"output":0},"ordering_key":{"sequence":1}}
      """
    When inspection client "reader" connects away from the last relay owner when possible
    Then within "5s" client "reader" sees reorderer "held_notifications" hold 4 rows
    When accepted-work CPU places are released on every node
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 5 rows
    And the last processor state counts 5 rows in 2 branches

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @processor_state_inspection
  Scenario: A reorderer's relocation waits for a batch that waits for a data-path permit while its branches keep answering inspections
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    # Every entity starts on node-1, so the relocation below moves the reorderer to another node.
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( region STRING, sequence I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( region string, sequence integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA region_key ( region STRING );
      CREATE PARAMETRIZER by_region SCHEMA region_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_region;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_region;
      CREATE VHOST edge moving-batch-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 10m
        PARAMETRIZED BY by_region
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And http payload is posted to node "node-1" with host "moving-batch-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":3}
      """
    And http payload is posted to node "node-1" with host "moving-batch-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"west","sequence":2}
      """
    Given client "reader" is connected to node "node-3"
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 2 rows
    Given processor "reorderer" "held_notifications" pauses around its accepted input's first poll
    When http payload is posted to node "node-1" with host "moving-batch-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":1}
      """
    Then processor "reorderer" "held_notifications" has accepted its paused input
    When accepted-work CPU place "data-path" is full on every node
    And processor "reorderer" "held_notifications" first polls its paused input
    And processor "reorderer" "held_notifications" resumes its paused input
    # A planned move costs backpressure, never data: the relocation drains the batch the east branch
    # accepted, so it waits for that batch's data-path permit. Meanwhile both branches keep answering
    # every read with the rows they held before that batch.
    When these Plexus commands begin executing in the background as "move"
      """
      RELOCATE REORDERER held_notifications ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "5s" client "reader" sees reorderer "held_notifications" hold 2 rows
    And the last processor state counts 2 rows in 2 branches
    And background Plexus execution "move" is still running after "2s"
    And within "5s" client "reader" sees reorderer "held_notifications" hold 2 rows
    When accepted-work CPU places are released on every node
    Then within "60s" background Plexus execution "move" reaches a successful outcome
    And node "node-1" observability metric "nervix_graph_node_shared_state_input_bytes" with labels is eventually absent
      """
      domain="{{domain}}"
      kind="reorderer"
      node="held_notifications"
      """
    When http payload is posted to node "node-1" with host "moving-batch-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":9}
      """
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 1 rows
    And the last state page reports private bytes and shared input
    And node "node-2" observability metric "nervix_graph_node_shared_state_input_bytes" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      kind="reorderer"
      node="held_notifications"
      """

  @processor_state_inspection
  Scenario: A moved correlator counts new waiting records at its destination
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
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
      CREATE SCHEMA event ( tenant STRING, id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA id_key (id I64);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY payments SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY matched SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge moving-correlator-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR incoming_orders FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CORRELATOR pairing LEFT FROM orders RIGHT FROM payments
        CORRELATE BY SCHEMA id_key LEFT INHERIT id RIGHT INHERIT id MATCH EARLIEST MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO matched SET tenant = left.tenant, id = left.id FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And http payload is posted to node "node-1" with host "moving-correlator-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"east","id":1}
      """
    And http payload is posted to node "node-1" with host "moving-correlator-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"west","id":2}
      """
    Given client "reader" is connected to node "node-3"
    Then within "30s" client "reader" sees correlator "pairing" hold 2 rows
    And the last state page reports private bytes and shared input
    And node "node-1" observability metric "nervix_graph_node_shared_state_input_bytes" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      kind="correlator"
      node="pairing"
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE CORRELATOR pairing ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then node "node-1" observability metric "nervix_graph_node_shared_state_input_bytes" with labels is eventually absent
      """
      domain="{{domain}}"
      kind="correlator"
      node="pairing"
      """
    When http payload is posted to node "node-1" with host "moving-correlator-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"east","id":3}
      """
    And http payload is posted to node "node-1" with host "moving-correlator-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"west","id":4}
      """
    Then within "30s" client "reader" sees correlator "pairing" hold 2 rows
    And the last state page reports private bytes and shared input
    And the last processor state section "left" rows match
      """
      {"branch":{"tenant":"east"},"correlation_key":{"id":3},"fields":{"id":3,"tenant":"east"}}
      {"branch":{"tenant":"west"},"correlation_key":{"id":4},"fields":{"id":4,"tenant":"west"}}
      """
    And node "node-2" observability metric "nervix_graph_node_shared_state_input_bytes" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      kind="correlator"
      node="pairing"
      """
