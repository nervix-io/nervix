Feature: Named reorderer keys

  @named_reorderer_key_order
  Scenario Outline: Held rows sort by the field order of the key schema and show their named key beside the input that produced them
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, priority I64 OPTIONAL, sequence I64, step I64, note STRING);
      CREATE SCHEMA event_order (priority I64 OPTIONAL, sequence I64);
      CREATE WIRE JSON SCHEMA wire_event MODE STRICT (
        tenant string, priority integer OPTIONAL, sequence integer, step integer, note string
      );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA wire_event TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge named-order-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE REORDERER held_events FROM incoming
        BY SCHEMA event_order
          INHERIT priority
          SET sequence = input.sequence / input.step, priority = -output.priority
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION ordered_events TO ordered;
      START;
      """
    # Every payload is its own batch. The key schema declares priority before sequence, while SET
    # writes sequence first: east-high sorts before east-low-first by priority although its
    # sequence is larger. The SET of priority overwrites the inherited value with its negation, and
    # a zero step fails its row's sequence alone. The low rows of east and the rows of west tie
    # across batches.
    And http payload is posted to node "node-1" with host "named-order-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":1,"sequence":1,"step":1,"note":"east-low-first"}
      """
    And http payload is posted to node "node-1" with host "named-order-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"west","priority":3,"sequence":5,"step":1,"note":"west-first"}
      """
    And http payload is posted to node "node-1" with host "named-order-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":5,"sequence":2,"step":1,"note":"east-high"}
      """
    And http payload is posted to node "node-1" with host "named-order-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":1,"sequence":9,"step":0,"note":"east-failing"}
      """
    And http payload is posted to node "node-1" with host "named-order-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":null,"sequence":3,"step":1,"note":"east-null"}
      """
    And http payload is posted to node "node-1" with host "named-order-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"west","priority":3,"sequence":10,"step":2,"note":"west-second"}
      """
    And http payload is posted to node "node-1" with host "named-order-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":1,"sequence":2,"step":2,"note":"east-low-second"}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees reorderer "held_events" hold 6 rows
    And the last processor state counts 6 rows in 2 branches
    And the last processor state section "pending" ends with the ordering key fields "priority, sequence"
    And the last processor state section "pending" rows match in arrival order within each branch
      """
      {"branch":{"tenant":"east"},"ordering_key":{"priority":-1,"sequence":1},"fields":{"tenant":"east","priority":1,"sequence":1,"step":1,"note":"east-low-first","output":0}}
      {"branch":{"tenant":"east"},"ordering_key":{"priority":-5,"sequence":2},"fields":{"tenant":"east","priority":5,"sequence":2,"step":1,"note":"east-high","output":0}}
      {"branch":{"tenant":"east"},"ordering_key":{"sequence":3},"fields":{"tenant":"east","sequence":3,"step":1,"note":"east-null","output":0}}
      {"branch":{"tenant":"east"},"ordering_key":{"priority":-1,"sequence":1},"fields":{"tenant":"east","priority":1,"sequence":2,"step":2,"note":"east-low-second","output":0}}
      {"branch":{"tenant":"west"},"ordering_key":{"priority":-3,"sequence":5},"fields":{"tenant":"west","priority":3,"sequence":5,"step":1,"note":"west-first","output":0}}
      {"branch":{"tenant":"west"},"ordering_key":{"priority":-3,"sequence":5},"fields":{"tenant":"west","priority":3,"sequence":10,"step":2,"note":"west-second","output":0}}
      """
    And the last processor state section "pending" has 1 null cells in ordering key field "priority"
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 1 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="reorderer"
      node="held_events"
      class="evaluation"
      operation="reorder"
      """
    When inspection client "reader" connects away from the last relay owner when possible
    And client "reader" executes these Plexus commands
      """
      SHOW REORDERER held_events STATE pending WHERE branch.tenant = 'west' LIMIT 10 FORMAT JSON;
      """
    Then the last processor state counts 2 rows in 1 branches
    And the typed inspection used its unit owner and a remote page when the cluster permits it
    And the last processor state section "pending" rows match in arrival order within each branch
      """
      {"branch":{"tenant":"west"},"ordering_key":{"priority":-3,"sequence":5},"fields":{"tenant":"west","priority":3,"sequence":5,"step":1,"note":"west-first","output":0}}
      {"branch":{"tenant":"west"},"ordering_key":{"priority":-3,"sequence":5},"fields":{"tenant":"west","priority":3,"sequence":10,"step":2,"note":"west-second","output":0}}
      """
    # The key's fields keep the names the row's own fields have, so a condition reads each by its
    # scope: east-high is ordered by priority -5 but arrived with priority 5, so only the west rows
    # pass both tests.
    When client "reader" executes these Plexus commands
      """
      SHOW REORDERER held_events STATE pending WHERE ordering_key.priority < -1 AND state.priority < 5 FORMAT JSON;
      """
    Then the last processor state counts 2 rows in 1 branches
    And the last processor state section "pending" rows match in arrival order within each branch
      """
      {"branch":{"tenant":"west"},"ordering_key":{"priority":-3,"sequence":5},"fields":{"tenant":"west","priority":3,"sequence":5,"step":1,"note":"west-first","output":0}}
      {"branch":{"tenant":"west"},"ordering_key":{"priority":-3,"sequence":5},"fields":{"tenant":"west","priority":3,"sequence":10,"step":2,"note":"west-second","output":0}}
      """
    When client "reader" executes these Plexus commands
      """
      SHOW REORDERER held_events STATE pending WHERE ordering_key.priority = -5 FORMAT TEXT;
      """
    Then the last command output contains
      """
      "state.priority":5,"state.sequence":2,"state.step":1,"state.note":"east-high","state.output":0,
      """
    And the last command output contains
      """
      ,"ordering_key.priority":-5,"ordering_key.sequence":2}
      """
    When client "reader" submits this Plexus command request
      """
      SHOW REORDERER held_events STATE pending WHERE ordering_key.step = 1 FORMAT JSON;
      """
    Then the typed inspection refuses the read with "unknown_column"
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE REORDERER held_events;
      """
    Then the last command output contains
      """
      CREATE REORDERER held_events
        FROM incoming
        ATTACHED
        BY SCHEMA event_order
        INHERIT priority
        SET sequence = input.sequence / input.step,
            priority = -output.priority
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO ordered
          INHERIT ALL
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE REORDERER held_events;
      """
    Then the last command output contains
      """
      order by: SCHEMA event_order INHERIT priority SET sequence = input.sequence / input.step, priority = -output.priority
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER REORDERER held_events SET MAX TIME 1ms;
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      key={"tenant":"east"} | "note":"east-null"
      key={"tenant":"east"} | "note":"east-high"
      key={"tenant":"east"} | "note":"east-low-first"
      key={"tenant":"east"} | "note":"east-low-second"
      key={"tenant":"west"} | "note":"west-first"
      key={"tenant":"west"} | "note":"west-second"
      """
    And within "30s" client "reader" sees reorderer "held_events" hold 0 rows
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @named_reorderer_list_keys
  Scenario Outline: Nested list keys order rows at their first unequal element, with a proper prefix first
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA hop (
        tenant STRING,
        trail <trail_type> OPTIONAL,
        grid <grid_type>,
        note STRING,
        secret STRING SENSITIVE
      );
      CREATE SCHEMA hop_order (trail <trail_type> OPTIONAL, grid <grid_type>, secret STRING SENSITIVE);
      CREATE WIRE JSON SCHEMA wire_hop MODE STRICT (
        tenant string, trail array OPTIONAL, grid array, note string, secret string
      );
      CREATE WIRE JSON CODEC hop_codec FROM WIRE SCHEMA wire_hop TO SCHEMA hop;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA hop PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA hop PARAMETRIZED BY by_tenant;
      CREATE VHOST edge list-order-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/hops';
      CREATE HTTP ENDPOINT INGESTOR hops FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING hop_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE REORDERER held_hops FROM incoming
        BY SCHEMA hop_order INHERIT ALL EXCEPT tenant, note
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION ordered_hops TO ordered;
      START;
      """
    # The two tie rows arrive in different batches. grid breaks the tie of grid-lower with them at
    # its second element, whose first value is smaller.
    And http payload is posted to node "node-1" with host "list-order-{{test_id}}.example.com" path "/hops"
      """
      {"tenant":"east","trail":[[1,2],[3]],"grid":[[0],[0]],"note":"tie-first","secret":"hidden"}
      """
    And http payload is posted to node "node-1" with host "list-order-{{test_id}}.example.com" path "/hops"
      """
      {"tenant":"east","trail":[[1,9]],"grid":[[0],[0]],"note":"leaf-nine","secret":"hidden"}
      """
    And http payload is posted to node "node-1" with host "list-order-{{test_id}}.example.com" path "/hops"
      """
      {"tenant":"west","trail":[],"grid":[[0],[0]],"note":"west-only","secret":"hidden"}
      """
    And http payload is posted to node "node-1" with host "list-order-{{test_id}}.example.com" path "/hops"
      """
      {"tenant":"east","trail":null,"grid":[[0],[0]],"note":"null","secret":"hidden"}
      """
    And http payload is posted to node "node-1" with host "list-order-{{test_id}}.example.com" path "/hops"
      """
      {"tenant":"east","trail":[[1]],"grid":[[0],[0]],"note":"short-leaf","secret":"hidden"}
      """
    And http payload is posted to node "node-1" with host "list-order-{{test_id}}.example.com" path "/hops"
      """
      {"tenant":"east","trail":[],"grid":[[0],[0]],"note":"empty","secret":"hidden"}
      """
    And http payload is posted to node "node-1" with host "list-order-{{test_id}}.example.com" path "/hops"
      """
      {"tenant":"east","trail":[[1,2]],"grid":[[0],[0]],"note":"prefix","secret":"hidden"}
      """
    And http payload is posted to node "node-1" with host "list-order-{{test_id}}.example.com" path "/hops"
      """
      {"tenant":"east","trail":[[1,2],[3]],"grid":[[0],[0]],"note":"tie-second","secret":"hidden"}
      """
    And http payload is posted to node "node-1" with host "list-order-{{test_id}}.example.com" path "/hops"
      """
      {"tenant":"east","trail":[[1,2],[3]],"grid":[[0],[-1,5]],"note":"grid-lower","secret":"hidden"}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees reorderer "held_hops" hold 9 rows
    And the last processor state counts 9 rows in 2 branches
    And the last processor state section "pending" ends with the ordering key fields "trail, grid, secret"
    And the last processor state section "pending" rows match in arrival order within each branch
      """
      {"branch":{"tenant":"east"},"ordering_key":{"trail":[[1,2],[3]],"grid":[[0],[0]],"secret":"\u003cmasked\u003e"},"fields":{"tenant":"east","trail":[[1,2],[3]],"grid":[[0],[0]],"note":"tie-first","secret":"\u003cmasked\u003e","output":0}}
      {"branch":{"tenant":"east"},"ordering_key":{"trail":[[1,9]],"grid":[[0],[0]],"secret":"\u003cmasked\u003e"},"fields":{"tenant":"east","trail":[[1,9]],"grid":[[0],[0]],"note":"leaf-nine","secret":"\u003cmasked\u003e","output":0}}
      {"branch":{"tenant":"east"},"ordering_key":{"grid":[[0],[0]],"secret":"\u003cmasked\u003e"},"fields":{"tenant":"east","grid":[[0],[0]],"note":"null","secret":"\u003cmasked\u003e","output":0}}
      {"branch":{"tenant":"east"},"ordering_key":{"trail":[[1]],"grid":[[0],[0]],"secret":"\u003cmasked\u003e"},"fields":{"tenant":"east","trail":[[1]],"grid":[[0],[0]],"note":"short-leaf","secret":"\u003cmasked\u003e","output":0}}
      {"branch":{"tenant":"east"},"ordering_key":{"trail":[],"grid":[[0],[0]],"secret":"\u003cmasked\u003e"},"fields":{"tenant":"east","trail":[],"grid":[[0],[0]],"note":"empty","secret":"\u003cmasked\u003e","output":0}}
      {"branch":{"tenant":"east"},"ordering_key":{"trail":[[1,2]],"grid":[[0],[0]],"secret":"\u003cmasked\u003e"},"fields":{"tenant":"east","trail":[[1,2]],"grid":[[0],[0]],"note":"prefix","secret":"\u003cmasked\u003e","output":0}}
      {"branch":{"tenant":"east"},"ordering_key":{"trail":[[1,2],[3]],"grid":[[0],[0]],"secret":"\u003cmasked\u003e"},"fields":{"tenant":"east","trail":[[1,2],[3]],"grid":[[0],[0]],"note":"tie-second","secret":"\u003cmasked\u003e","output":0}}
      {"branch":{"tenant":"east"},"ordering_key":{"trail":[[1,2],[3]],"grid":[[0],[-1,5]],"secret":"\u003cmasked\u003e"},"fields":{"tenant":"east","trail":[[1,2],[3]],"grid":[[0],[-1,5]],"note":"grid-lower","secret":"\u003cmasked\u003e","output":0}}
      {"branch":{"tenant":"west"},"ordering_key":{"trail":[],"grid":[[0],[0]],"secret":"\u003cmasked\u003e"},"fields":{"tenant":"west","trail":[],"grid":[[0],[0]],"note":"west-only","secret":"\u003cmasked\u003e","output":0}}
      """
    And the last processor state section "pending" has 1 null cells in ordering key field "trail"
    And the last processor state never carries the bytes of "hidden"
    When these Plexus commands are executed on the leader node
      """
      ALTER REORDERER held_hops SET MAX TIME 1ms;
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      key={"tenant":"east"} | "note":"null"
      key={"tenant":"east"} | "note":"empty"
      key={"tenant":"east"} | "note":"short-leaf"
      key={"tenant":"east"} | "note":"prefix"
      key={"tenant":"east"} | "note":"grid-lower"
      key={"tenant":"east"} | "note":"tie-first"
      key={"tenant":"east"} | "note":"tie-second"
      key={"tenant":"east"} | "note":"leaf-nine"
      key={"tenant":"west"} | "note":"west-only"
      """
    And within "30s" client "reader" sees reorderer "held_hops" hold 0 rows

    Examples:
      | cluster_size | trail_type    | grid_type          |
      | 1            | VEC<VEC<I64>> | ARRAY<VEC<I64>, 2> |
      | 3            | VEC<VEC<I64>> | ARRAY<VEC<I64>, 2> |

  @named_reorderer_key_alteration
  Scenario Outline: A change of the ordering key releases held rows in the order that admitted them before the new key applies
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, priority I64, sequence I64, note STRING);
      CREATE SCHEMA by_sequence (sequence I64);
      CREATE SCHEMA by_priority (priority I64, sequence I64);
      CREATE WIRE JSON SCHEMA wire_event MODE STRICT (
        tenant string, priority integer, sequence integer, note string
      );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA wire_event TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge key-alteration-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE REORDERER held_events FROM incoming
        BY SCHEMA by_sequence INHERIT sequence
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION ordered_events TO ordered;
      START;
      """
    # Neither MAX TIME nor the route's flush comes due during the scenario, so only an alteration
    # releases held rows.
    And http payload is posted to node "node-1" with host "key-alteration-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":1,"sequence":2,"note":"east-held-second"}
      """
    And http payload is posted to node "node-1" with host "key-alteration-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"west","priority":1,"sequence":7,"note":"west-held"}
      """
    And http payload is posted to node "node-1" with host "key-alteration-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":2,"sequence":1,"note":"east-held-first"}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees reorderer "held_events" hold 3 rows
    When these Plexus commands are executed on the leader node
      """
      ALTER REORDERER held_events SET BY SCHEMA by_priority INHERIT priority, sequence;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    And within "30s" the relay subscription receives payloads keeping the order of each key
      """
      key={"tenant":"east"} | "note":"east-held-first"
      key={"tenant":"east"} | "note":"east-held-second"
      key={"tenant":"west"} | "note":"west-held"
      """
    When http payload is posted to node "node-1" with host "key-alteration-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":2,"sequence":1,"note":"east-new-second"}
      """
    And http payload is posted to node "node-1" with host "key-alteration-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":1,"sequence":2,"note":"east-new-first"}
      """
    Then within "30s" client "reader" sees reorderer "held_events" hold 2 rows
    And the last processor state section "pending" ends with the ordering key fields "priority, sequence"
    When these Plexus commands are executed on the leader node
      """
      SET LABELS ON SCHEMA by_priority { 'owner' = 'Operations' };
      """
    Then within "30s" client "reader" sees reorderer "held_events" hold 2 rows
    And the relay subscription does not receive a payload within "1s"
    # A field added to the key schema changes the key on its own: the schema change pauses the
    # domain, and its drain releases the held rows in their old order before the new key applies.
    When these Plexus commands are executed on the leader node
      """
      ALTER SCHEMA by_priority ADD FIELD lane STRING OPTIONAL;
      """
    Then the last command output contains
      """
      quiesce level: DOMAIN_PAUSE
      """
    And within "30s" the relay subscription receives payloads in order
      """
      "note":"east-new-first"
      "note":"east-new-second"
      """
    When http payload is posted to node "node-1" with host "key-alteration-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":2,"sequence":1,"note":"east-added-second"}
      """
    And http payload is posted to node "node-1" with host "key-alteration-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":1,"sequence":2,"note":"east-added-first"}
      """
    Then within "30s" client "reader" sees reorderer "held_events" hold 2 rows
    And the last processor state section "pending" ends with the ordering key fields "priority, sequence, lane"
    And the last processor state section "pending" has 2 null cells in ordering key field "lane"
    # Renaming a key field changes the ordering the held rows were admitted under, so the
    # coordinated change releases them in their old order first.
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      ALTER SCHEMA by_priority RENAME FIELD priority TO urgency;
      ALTER REORDERER held_events SET BY SCHEMA by_priority INHERIT sequence SET urgency = -input.priority;
      COMMIT;
      """
    Then within "30s" the relay subscription receives payloads in order
      """
      "note":"east-added-first"
      "note":"east-added-second"
      """
    When http payload is posted to node "node-1" with host "key-alteration-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":1,"sequence":1,"note":"east-renamed-second"}
      """
    And http payload is posted to node "node-1" with host "key-alteration-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","priority":2,"sequence":2,"note":"east-renamed-first"}
      """
    Then within "30s" client "reader" sees reorderer "held_events" hold 2 rows
    And the last processor state section "pending" rows match in arrival order within each branch
      """
      {"branch":{"tenant":"east"},"ordering_key":{"urgency":-1,"sequence":1},"fields":{"tenant":"east","priority":1,"sequence":1,"note":"east-renamed-second","output":0}}
      {"branch":{"tenant":"east"},"ordering_key":{"urgency":-2,"sequence":2},"fields":{"tenant":"east","priority":2,"sequence":2,"note":"east-renamed-first","output":0}}
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE REORDERER held_events;
      """
    Then the last command output contains
      """
      CREATE REORDERER held_events
        FROM incoming
        ATTACHED
        BY SCHEMA by_priority
        INHERIT sequence
        SET urgency = -input.priority
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO ordered
          INHERIT ALL
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER REORDERER held_events SET MAX TIME 1ms;
      """
    Then within "30s" the relay subscription receives payloads in order
      """
      "note":"east-renamed-first"
      "note":"east-renamed-second"
      """
    # A key schema in use refuses a field change its reorderer's key cannot compile under, and a
    # drop. These steps end the session that held the subscription, so they come last.
    When these Plexus commands fail with "BY compile failed"
      """
      ALTER SCHEMA by_priority ALTER FIELD urgency SET TYPE STRING;
      """
    When these Plexus commands fail with "by_priority"
      """
      DROP SCHEMA by_priority;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @named_reorderer_key_completion
  Scenario Outline: Completion offers a keyed processor's input fields and a reorderer's ordering key fields on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, priority I64, sequence I64, note STRING);
      CREATE SCHEMA event_order (priority I64, sequence I64);
      CREATE SCHEMA seen_key (tenant STRING, sequence I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE REORDERER held_events
        FROM incoming
        BY SCHEMA event_order INHERIT priority, sequence
        MAX TIME 1m
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      CREATE DEDUPLICATOR seen_events
        FROM incoming
        DEDUPLICATE ON SCHEMA seen_key INHERIT tenant, sequence
        MAX TIME 1m
        PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      """
    Then the current leader node is saved as placeholder "leader"
    And the CLI completion of the word ending each input on node "{{leader}}" offers exactly
      | input                                                                                   | offers                           |
      | ALTER REORDERER held_events SET BY SCHEMA event_order SET sequence = input.             | note, priority, sequence, tenant |
      | ALTER DEDUPLICATOR seen_events SET DEDUPLICATE ON SCHEMA seen_key SET sequence = input. | note, priority, sequence, tenant |
      | SHOW REORDERER held_events STATE pending WHERE ordering_key.                            | priority, sequence               |
      | SHOW REORDERER held_events STATE pending WHERE ordering_key.p                           | priority                         |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
