@reorderer_rows_recovery
Feature: The rows a reorderer holds survive the loss of its server
  A reorderer holds rows for a while so it can pass them on in the order of a key. About once a
  second its owner gives the replicas of the reorderer a copy of what each branch holds, and it saves
  that copy on its own disk every RUNTIME_STATE_SNAPSHOT_INTERVAL. A replica that takes over from a
  lost owner, and an owner that starts again after a crash, continue from the newest copy they have:
  every row leaves once, in its branch's order, by its own deadline. A row whose source learns of the
  loss and sends it again is there twice, and leaves twice.

  An operation the cluster plans does not use that copy. A STOP, a restart or a move cuts the rows a
  reorderer holds, and a source that waits for their acknowledgement sends them again. The copy of
  such a branch is empty, so no row comes back beside the one its source sends again. A branch that
  the cluster evicted ends with its rows, whichever copy still holds them.

  The window downstream collects three rows of a branch in the order they leave, so one result shows
  which rows left, how often and in which order.

  Scenario: A promoted replica releases in each branch's order every row its lost owner held
    Given runtime replication is configured with replica count 1 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( tenant STRING, sequence I64 );
      CREATE SCHEMA release ( tenant STRING, sequences VEC<I64> );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY releases SCHEMA release PARAMETRIZED BY by_tenant;
      CREATE VHOST edge held-promoted-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE WINDOW PROCESSOR read_in_order FROM ordered
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO releases SET tenant = FIRST(input.tenant), sequences = COLLECT_VEC(input.sequence);
      START;
      RELOCATE RELAY incoming, RELAY ordered, WINDOW PROCESSOR read_in_order, RELAY releases ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE REORDERER held_notifications ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "kind=reorderer name=held_notifications owner=node-3"
    Given client "reader" is connected to node "node-1" with cluster seeds
    When http payload is posted to node "node-1" with host "held-promoted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":3}
      """
    And http payload is posted to node "node-1" with host "held-promoted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":6}
      """
    And http payload is posted to node "node-1" with host "held-promoted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":1}
      """
    And http payload is posted to node "node-1" with host "held-promoted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":4}
      """
    And http payload is posted to node "node-1" with host "held-promoted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":2}
      """
    And http payload is posted to node "node-1" with host "held-promoted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":5}
      """
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 6 rows
    # The owner's next save is ten minutes away, so the replica holds these rows only if it follows
    # what the owner publishes.
    When physical time passes for "5s"
    # From here the replica keeps the copy it holds, so nothing the owner does as it stops reaches it.
    And runtime state replicas stop following their owners
    And node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    And within "60s" node "node-1" eventually reports scheduled "reorderer" "held_notifications" taken over from "node-3" with no reset caused by "no_replica"
    And within "90s" node "node-1" eventually reports status containing "raft member 'node-3' is not currently visible in gossip"
    And within "30s" client "reader" sees reorderer "held_notifications" hold 6 rows
    And the last processor state counts 6 rows in 2 branches
    # Neither the hour of MAX TIME nor the route's hourly flush comes due, so only the shorter MAX
    # TIME releases the rows, all of them past it.
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION released_notifications TO releases;
      ALTER REORDERER held_notifications SET MAX TIME 1ms;
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sequences":[1,2,3]
      key={"tenant":"beta"} | "sequences":[4,5,6]
      """
    And within "30s" client "reader" sees reorderer "held_notifications" hold 0 rows

  # A source that waits for the reorderer's answer learns that the owner was lost and sends its rows
  # again, beside the ones the replica continues with.
  Scenario: After its owner is lost, a reorderer passes on twice, in order, the rows an acknowledged source sends again
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "held_resent_{{test_id}}" exists with 1 partitions
    When leadership is transferred to node "node-1"
    # Everything else runs on node-1, which survives, the source included.
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT surviving_node DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';
      CREATE SCHEMA notification ( tenant STRING, sequence I64 );
      CREATE SCHEMA release ( tenant STRING, sequences VEC<I64> );
      CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY releases SCHEMA release PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT held_kafka CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR notifications
        FROM held_kafka TOPIC 'held_resent_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'held_resent_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE WINDOW PROCESSOR read_in_order FROM ordered
        WIDTH 6 MESSAGES STEP 6 MESSAGES PARAMETRIZED BY by_tenant
        TO releases SET tenant = FIRST(input.tenant), sequences = COLLECT_VEC(input.sequence);
      START;
      RELOCATE REORDERER held_notifications ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "kind=reorderer name=held_notifications owner=node-3"
    And Kafka consumer group "held_resent_group_{{test_id}}" eventually has 1 consumers
    Given client "reader" is connected to node "node-1" with cluster seeds
    When Kafka message is published to topic "held_resent_{{test_id}}"
      """
      [{"tenant":"acme","sequence":3},{"tenant":"beta","sequence":6},{"tenant":"acme","sequence":1},{"tenant":"beta","sequence":4},{"tenant":"acme","sequence":2},{"tenant":"beta","sequence":5}]
      """
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 6 rows
    When physical time passes for "5s"
    # From here the replica keeps the copy it holds, so nothing the owner does as it stops reaches it.
    And runtime state replicas stop following their owners
    And node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    And within "60s" node "node-1" eventually reports scheduled "reorderer" "held_notifications" taken over from "node-3" with no reset caused by "no_replica"
    And within "90s" node "node-1" eventually reports status containing "raft member 'node-3' is not currently visible in gossip"
    And within "60s" client "reader" sees reorderer "held_notifications" hold 12 rows
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION released_notifications TO releases;
      ALTER REORDERER held_notifications SET MAX TIME 1ms;
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sequences":[1,1,2,2,3,3]
      key={"tenant":"beta"} | "sequences":[4,4,5,5,6,6]
      """

  # The replica keeps the copies of what a reorderer holds apart from the list that says which branches
  # exist, and either can be the newer one when the owner is lost.
  Scenario: A promoted replica ends a branch its list of branches lacks and never releases the rows its copy holds
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    # One node owns the reorderer and the list of branches, so both are lost together.
    When these Plexus commands are executed on the leader node
      """
      CREATE PLACEMENT lost_node DOMAIN WIDE PREFER NODES WHERE node.name = 'node-3';
      CREATE SCHEMA notification ( tenant STRING, sequence I64 );
      CREATE SCHEMA release ( tenant STRING, sequences VEC<I64> );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY greetings SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY releases SCHEMA release PARAMETRIZED BY by_tenant;
      CREATE VHOST edge held-unlisted-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT greeting ON edge PATH '/greetings';
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR greeters FROM greeting MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO greetings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE WINDOW PROCESSOR read_in_order FROM ordered
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO releases SET tenant = FIRST(input.tenant), sequences = COLLECT_VEC(input.sequence);
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "reorderer" "held_notifications" is saved as placeholder "owner"
    And the first replica for scheduled "reorderer" "held_notifications" in the last cluster status is saved as placeholder "replica"
    # A greeting makes the branch of acme appear while the reorderer holds nothing.
    When http payload is posted to node "{{replica}}" with host "held-unlisted-{{test_id}}.example.com" path "/greetings"
      """
      {"tenant":"acme","sequence":0}
      """
    Given a node other than "{{owner}}" holds the current list of branches of parametrizer "by_tenant"
    # From here the replica keeps the list that names only acme, and goes on taking the copies of what
    # the reorderer holds.
    When replicas keep the lists of branches they hold
    And http payload is posted to node "{{replica}}" with host "held-unlisted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":6}
      """
    And http payload is posted to node "{{replica}}" with host "held-unlisted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":3}
      """
    And http payload is posted to node "{{replica}}" with host "held-unlisted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":4}
      """
    And http payload is posted to node "{{replica}}" with host "held-unlisted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":1}
      """
    And http payload is posted to node "{{replica}}" with host "held-unlisted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":5}
      """
    And http payload is posted to node "{{replica}}" with host "held-unlisted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":2}
      """
    Given client "reader" is connected to node "{{replica}}" with cluster seeds
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 6 rows
    When physical time passes for "5s"
    And runtime state replicas stop following their owners
    And node "{{owner}}" is stopped
    Then within "90s" node "{{replica}}" eventually reports scheduled "reorderer" "held_notifications" owner equals placeholder "replica"
    And node "{{replica}}" eventually observes a stable leader
    And within "90s" node "{{replica}}" eventually reports status containing "raft member '{{owner}}' is not currently visible in gossip"
    # The rows of beta ended with its branch.
    And within "60s" client "reader" sees reorderer "held_notifications" hold 3 rows
    When http payload is posted to node "{{replica}}" with host "held-unlisted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":9}
      """
    And http payload is posted to node "{{replica}}" with host "held-unlisted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":7}
      """
    And http payload is posted to node "{{replica}}" with host "held-unlisted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":8}
      """
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 6 rows
    When these Plexus commands are executed on node "{{replica}}"
      """
      CREATE SUBSCRIPTION released_notifications TO releases;
      ALTER REORDERER held_notifications SET MAX TIME 1ms;
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sequences":[1,2,3]
      key={"tenant":"beta"} | "sequences":[7,8,9]
      """
    And the relay subscription does not receive a payload within "2s"

  # The other way round, the list is the newer one: the branch of beta ends after the replica took its
  # last copy of the rows.
  Scenario: A promoted replica never releases the rows of a branch evicted after its last copy
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    # The list of branches stays on node-1, which survives, and only the reorderer moves to node-3.
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT surviving_node DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';
      CREATE SCHEMA notification ( tenant STRING, sequence I64 );
      CREATE SCHEMA release ( tenant STRING, sequences VEC<I64> );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY releases SCHEMA release PARAMETRIZED BY by_tenant;
      CREATE VHOST edge held-evicted-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE WINDOW PROCESSOR read_in_order FROM ordered
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO releases SET tenant = FIRST(input.tenant), sequences = COLLECT_VEC(input.sequence);
      START;
      RELOCATE REORDERER held_notifications ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "kind=reorderer name=held_notifications owner=node-3"
    Given client "reader" is connected to node "node-1" with cluster seeds
    When http payload is posted to node "node-1" with host "held-evicted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":5}
      """
    And http payload is posted to node "node-1" with host "held-evicted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":2}
      """
    And http payload is posted to node "node-1" with host "held-evicted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":4}
      """
    And http payload is posted to node "node-1" with host "held-evicted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":1}
      """
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 4 rows
    When physical time passes for "5s"
    # From here the replica keeps the copy it holds, with the rows of acme and of beta.
    And runtime state replicas stop following their owners
    # A third branch evicts beta, the one used least recently.
    And http payload is posted to node "node-1" with host "held-evicted-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"gamma","sequence":7}
      """
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 3 rows
    When node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    And within "60s" node "node-1" eventually reports scheduled "reorderer" "held_notifications" taken over from "node-3" with no reset caused by "no_replica"
    And within "90s" node "node-1" eventually reports status containing "raft member 'node-3' is not currently visible in gossip"
    # The row of gamma came after the last copy, and the rows of beta ended with its branch.
    And within "60s" client "reader" sees reorderer "held_notifications" hold 2 rows
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION released_notifications TO releases;
      ALTER REORDERER held_notifications SET MAX TIME 1ms;
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sequences":[1,2]
      """
    And the relay subscription does not receive a payload within "2s"

  Scenario Outline: A crash of every node leaves each reorderer the rows it had saved, which leave in order by their own deadline on <cluster_size> nodes
    Given Postgres is running
    And a <cluster_size> node nervix-server process cluster is started with state snapshot interval "100ms"
    And Postgres table "held_rows_{{test_id}}" exists
    # The digits of a release name its three rows in the order they left: 123 for the rows 1, 2 and 3.
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( tenant STRING, sequence I64 );
      CREATE SCHEMA release ( tenant STRING, digits I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY releases SCHEMA release PARAMETRIZED BY by_tenant;
      CREATE VHOST edge held-crashed-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 20s
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE WINDOW PROCESSOR read_in_order FROM ordered
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO releases SET tenant = FIRST(input.tenant),
          digits = FIRST(input.sequence) * 100
            + (<sum>(input.sequence) - FIRST(input.sequence) - LAST(input.sequence)) * 10
            + LAST(input.sequence);
      CREATE POSTGRES CLIENT releases_postgres
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          'addr' = '{{postgres_addr}}'
        };
      CREATE POSTGRES TABLE EMITTER release_output FROM releases
        TO releases_postgres TABLE 'held_rows_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 5s VALUES {
          "postgres_user_id" = input.digits,
          "postgres_now" = CAST::< STRING >(NOW()),
          "postgres_action" = input.tenant
        } BATCH MAX MESSAGES 64 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to server process node "node-1" with host "held-crashed-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"gamma","sequence":7}
      """
    And physical time passes for "1s"
    And http payload is posted to server process node "node-1" with host "held-crashed-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":3}
      """
    And physical time passes for "3s"
    # beta takes the place of gamma, the less recently active branch, which ends with the row it held
    # and had saved.
    And http payload is posted to server process node "node-1" with host "held-crashed-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":6}
      """
    And http payload is posted to server process node "node-1" with host "held-crashed-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":1}
      """
    And http payload is posted to server process node "node-1" with host "held-crashed-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":4}
      """
    And http payload is posted to server process node "node-1" with host "held-crashed-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":2}
      """
    And http payload is posted to server process node "node-1" with host "held-crashed-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":5}
      """
    And physical time passes for "3s"
    When all server processes receive SIGKILL
    And all server processes restart from their existing databases
    Then the Postgres table eventually holds exactly these rows
      """
      {"postgres_user_id":123,"postgres_action":"acme"}
      {"postgres_user_id":456,"postgres_action":"beta"}
      """
    # gamma returns as a new branch. A row its former branch held would come out first, and make
    # these digits 778.
    When server process node "node-1" eventually accepts http payload with host "held-crashed-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"gamma","sequence":9}
      """
    And http payload is posted to server process node "node-1" with host "held-crashed-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"gamma","sequence":7}
      """
    And http payload is posted to server process node "node-1" with host "held-crashed-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"gamma","sequence":8}
      """
    Then the Postgres table eventually holds exactly these rows
      """
      {"postgres_user_id":123,"postgres_action":"acme"}
      {"postgres_user_id":456,"postgres_action":"beta"}
      {"postgres_user_id":789,"postgres_action":"gamma"}
      """

    Examples:
      | cluster_size | sum        |
      | 1            | SUM::<I64> |
      | 3            | SUM::<I64> |

  Scenario Outline: A planned <operation> cuts the held rows, their source sends them again, and each leaves once
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "held_planned_{{test_id}}" exists with 1 partitions
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( tenant STRING, sequence I64 );
      CREATE SCHEMA release ( tenant STRING, sequences <sequence_list> );
      CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY releases SCHEMA release PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT held_kafka CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR notifications
        FROM held_kafka TOPIC 'held_planned_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'held_planned_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE WINDOW PROCESSOR read_in_order FROM ordered
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO releases SET tenant = FIRST(input.tenant), sequences = COLLECT_VEC(input.sequence);
      START;
      RELOCATE RELAY incoming, RELAY ordered, WINDOW PROCESSOR read_in_order, RELAY releases ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE REORDERER held_notifications ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then Kafka consumer group "held_planned_group_{{test_id}}" eventually has 1 consumers
    Given client "reader" is connected to node "node-1" with cluster seeds
    When Kafka message is published to topic "held_planned_{{test_id}}"
      """
      [{"tenant":"acme","sequence":3},{"tenant":"beta","sequence":6},{"tenant":"acme","sequence":1},{"tenant":"beta","sequence":4},{"tenant":"acme","sequence":2},{"tenant":"beta","sequence":5}]
      """
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 6 rows
    # The owner has saved these rows and the replica holds them before the operation begins.
    When physical time passes for "3s"
    And these Plexus commands are executed on the leader node
      """
      <statements>
      """
    # The operation answered the rows "not processed", so the source sends all six again.
    Then within "60s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "incoming" across physical nodes totals 12
    And within "30s" client "reader" sees reorderer "held_notifications" hold 6 rows
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION released_notifications TO releases;
      ALTER REORDERER held_notifications SET MAX TIME 1ms;
      """
    # A row that came back beside the one its source sent again would leave twice.
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sequences":[1,2,3]
      key={"tenant":"beta"} | "sequences":[4,5,6]
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | operation      | sequence_list | statements                                                                 |
      | stop and start | VEC<I64>      | STOP; START;                                                               |
      | move           | VEC<I64>      | RELOCATE REORDERER held_notifications ONTO NODE node-2 IGNORE PREFERENCES; |

  # An enforced stop waits for nothing and saves nothing more, so what each node saved before it is what
  # START continues from.
  Scenario Outline: An enforced STOP leaves the rows of the last copy, which continue after START on <cluster_size> nodes
    Given HTTP receiver "stuck" is running
    And HTTP receiver "stuck" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( tenant STRING, sequence I64 );
      CREATE SCHEMA release ( tenant STRING, sequences <sequence_list> );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY calls SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY releases SCHEMA release PARAMETRIZED BY by_tenant;
      CREATE VHOST edge held-enforced-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT calling ON edge PATH '/calls';
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR callers FROM calling MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO calls INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT stuck_api CONFIG {
        'endpoint' = '{{http_receiver.stuck}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER called FROM calls
        ATTACHED
        TO stuck_api METHOD 'POST' PATH '/calls'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE WINDOW PROCESSOR read_in_order FROM ordered
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO releases SET tenant = FIRST(input.tenant), sequences = COLLECT_VEC(input.sequence);
      START;
      """
    Given client "reader" is connected to node "node-1"
    When http payload is posted to node "node-1" with host "held-enforced-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":3}
      """
    And http payload is posted to node "node-1" with host "held-enforced-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":6}
      """
    And http payload is posted to node "node-1" with host "held-enforced-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":1}
      """
    And http payload is posted to node "node-1" with host "held-enforced-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":4}
      """
    And http payload is posted to node "node-1" with host "held-enforced-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":2}
      """
    And http payload is posted to node "node-1" with host "held-enforced-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":5}
      """
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 6 rows
    # The reorderer's node has saved these rows. A publish that never completes then keeps a stop from
    # ending by itself.
    When physical time passes for "5s"
    And http payload is posted to node "node-1" with host "held-enforced-{{test_id}}.example.com" path "/calls"
      """
      {"tenant":"acme","sequence":0}
      """
    Then HTTP receiver "stuck" eventually receives at least 1 request
    When these Plexus commands are executed on the leader node
      """
      STOP ENFORCE AFTER 0s;
      """
    Then the last command output contains
      """
      enforced
      """
    When HTTP receiver "stuck" releases its held responses with "respond 204"
    And these Plexus commands are executed on the leader node
      """
      START;
      """
    Then within "60s" client "reader" sees reorderer "held_notifications" hold 6 rows
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION released_notifications TO releases;
      ALTER REORDERER held_notifications SET MAX TIME 1ms;
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sequences":[1,2,3]
      key={"tenant":"beta"} | "sequences":[4,5,6]
      """

    Examples:
      | cluster_size | sequence_list |
      | 1            | VEC<I64>      |
      | 3            | VEC<I64>      |
