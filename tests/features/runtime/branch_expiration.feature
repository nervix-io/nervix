Feature: Parametrized branch expiration
  @slots_2
  Scenario Outline: Subscription survives reingestor branch expiration and re-creation
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 500ms MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE IF NOT EXISTS PARAMETRIZER by_reproject_notifications SCHEMA user_id_branch TTL 500ms MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY reingested_notifications SCHEMA notification PARAMETRIZED BY by_reproject_notifications;
        CREATE RELAY projected_notifications SCHEMA notification PARAMETRIZED BY by_reproject_notifications;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE REINGESTOR reproject_notifications FROM notifications
        TO reingested_notifications
        INHERIT ALL
        PARAMETRIZED BY by_reproject_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE DEDUPLICATOR passthrough FROM reingested_notifications
        DEDUPLICATE ON SCHEMA notification INHERIT ALL
        MAX TIME 10m
        PARAMETRIZED BY by_reproject_notifications
        TO projected_notifications
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION projected_notifications_subscription TO projected_notifications;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    And within "30s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY projected_notifications WHERE (user_id = 42);
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Paced branch expiration follows domain logical time
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    # SKEW equals PERIOD, so every TIMESTAMP NOW row lies within SKEW of a reached tick center and
    # is admitted.
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    When these Plexus commands are executed on the leader node
      """
      START AT NOW TIME RATE 0.01;

      CREATE SCHEMA notification (
        user_id I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );

      CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );

      CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA user_id_branch TTL 200ms MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;

      CREATE RELAY projected_notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE DEDUPLICATOR passthrough FROM notifications
        DEDUPLICATE ON SCHEMA notification INHERIT ALL
        MAX TIME 10m
        PARAMETRIZED BY by_http_notifications
        TO projected_notifications
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42}
      """
    # At TIME RATE 0.01 the ingestor's and the deduplicator's 100ms logical flushes each take ten
    # physical seconds, and the 200ms TTL keeps the branch for twenty more after its batch arrives.
    Then within "60s" node "node-1" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY projected_notifications WHERE (user_id = 42);
      """
    And within "60s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY projected_notifications WHERE (user_id = 42);
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # A record a correlator holds waits for its match, so its branch lives until the match arrives or
  # MAX TIME ends the wait. User 42's match arrives after three TTLs, and user 7's never does.
  Scenario Outline: A correlator's unmatched records keep their branches until they match or time out on <cluster_size> nodes
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        user_id I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );

      CREATE IF NOT EXISTS PARAMETRIZER by_correlated_users SCHEMA user_id_branch TTL 3s MAX BRANCHES 1024 EVICT LRU;

      CREATE SCHEMA correlated_user_key ( user_id I64 );

      CREATE RELAY left_events SCHEMA notification PARAMETRIZED BY by_correlated_users;

      CREATE RELAY right_events SCHEMA notification PARAMETRIZED BY by_correlated_users;

      CREATE RELAY correlated_events SCHEMA notification PARAMETRIZED BY by_correlated_users;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT left_endpoint
        ON edge
        PATH '/left';

      CREATE HTTP ENDPOINT right_endpoint
        ON edge
        PATH '/right';

      CREATE HTTP ENDPOINT INGESTOR left_ingestor
        FROM left_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO left_events
        INHERIT ALL
        PARAMETRIZED BY by_correlated_users
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE HTTP ENDPOINT INGESTOR right_ingestor
        FROM right_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO right_events
        INHERIT ALL
        PARAMETRIZED BY by_correlated_users
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE CORRELATOR match_users
        LEFT FROM left_events
        RIGHT FROM right_events
        CORRELATE BY SCHEMA correlated_user_key LEFT INHERIT user_id RIGHT INHERIT user_id
        MATCH EARLIEST
        MAX TIME 20s
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_correlated_users
        TO correlated_events
        SET user_id = left.user_id
        FLUSH IMMEDIATE;

      CREATE SUBSCRIPTION correlated_events_subscription TO correlated_events;

      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/left"
      """
      {"user_id":42}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/left"
      """
      {"user_id":7}
      """
    Then cluster observability metric "nervix_branches" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_correlated_users"
      """
    And cluster observability metric "nervix_branches" with labels totals 2 throughout "9s"
      """
      domain="{{domain}}"
      parametrizer="by_correlated_users"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/right"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    # Both waits are over: one matched, the other reached MAX TIME.
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_correlated_users"
      """
    And cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_correlated_users"
      reason="ttl"
      """
    # The next records of an expired key start a new branch, which correlates them.
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/right"
      """
      {"user_id":7}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/left"
      """
      {"user_id":7}
      """
    Then the relay subscription receives a payload
      """
      "user_id":7
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Each branch has a deduplicator of its own, which ends with the branch. When the partition removes
  # an idle branch, the next record of its key starts a new branch with a new deduplicator, although
  # MAX TIME is far from over. Both branches receive the same user_id, so a key one branch's
  # deduplicator holds never drops the other's record. Each record carries its own visit number: a
  # repeat that passed, or a record that did not, names itself.
  @branch_deduplicator_history
  Scenario Outline: An expired branch takes its deduplicator and its keys with it on <cluster_size> nodes with <replica_count> replicas
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA visit ( tenant STRING, user_id I64, visit I64 );
      CREATE WIRE JSON SCHEMA visit_wire MODE STRICT (
        tenant string, user_id integer, visit integer
      );
      CREATE WIRE JSON CODEC visit_codec FROM WIRE SCHEMA visit_wire TO SCHEMA visit;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 3s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY visits SCHEMA visit PARAMETRIZED BY by_tenant;
      CREATE RELAY first_visits SCHEMA visit PARAMETRIZED BY by_tenant;
      CREATE VHOST edge expired-keys-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/visits';
      CREATE HTTP ENDPOINT INGESTOR visit_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING visit_codec
        TO visits INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA remember_users_key (user_id I64);
      CREATE DEDUPLICATOR remember_users FROM visits
        DEDUPLICATE ON SCHEMA remember_users_key INHERIT user_id MAX TIME 10m PARAMETRIZED BY by_tenant
        TO first_visits INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO first_visits;
      START;
      """
    When http payload is posted to node "node-1" with host "expired-keys-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","user_id":10,"visit":1}
      """
    And http payload is posted to node "node-1" with host "expired-keys-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"beta","user_id":10,"visit":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "visit":1
      "tenant":"beta" | "visit":1
      """
    And within "60s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY visits WHERE (tenant = 'acme');
      """
    And within "60s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY visits WHERE (tenant = 'beta');
      """
    # Each new branch lets the same user_id through once, and drops its repeat again.
    When http payload is posted to node "node-1" with host "expired-keys-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","user_id":10,"visit":2}
      """
    And http payload is posted to node "node-1" with host "expired-keys-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"beta","user_id":10,"visit":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "visit":2
      "tenant":"beta" | "visit":2
      """
    When http payload is posted to node "node-1" with host "expired-keys-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","user_id":10,"visit":3}
      """
    And http payload is posted to node "node-1" with host "expired-keys-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","user_id":11,"visit":4}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "visit":4
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Reorderer LRU eviction drops the least recently used branch task
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        user_id I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );

      CREATE IF NOT EXISTS PARAMETRIZER by_limited_users SCHEMA user_id_branch TTL 5m MAX BRANCHES 1 EVICT LRU;

      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_limited_users;

      CREATE RELAY ordered_notifications SCHEMA notification PARAMETRIZED BY by_limited_users;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_limited_users
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE SCHEMA order_users_key ( user_id I64 );
      CREATE REORDERER order_users
        FROM notifications
        BY SCHEMA order_users_key INHERIT user_id
        MAX TIME 2s
        PARAMETRIZED BY by_limited_users
        TO ordered_notifications
        INHERIT ALL
        FLUSH IMMEDIATE;

      CREATE SUBSCRIPTION ordered_notifications_subscription TO ordered_notifications;

      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":7}
      """
    Then the relay subscription receives a payload
      """
      "user_id":7
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
