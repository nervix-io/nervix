Feature: Redis ingestion
  @redis_outcome
  Scenario Outline: A Redis ingestor reports a refused login as misconfigured
    Given Redis is running
    And a Redis login with the wrong password is saved as placeholder "wrong_redis_addr"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 0 MAX 1 CONFIG {
        'addr' = '{{wrong_redis_addr}}',
        'max_message_size' = '1048576',
        'idle_timeout_ms' = '30000'
      };
      CREATE REDIS PUBSUB INGESTOR refused
        FROM redis_main CHANNEL 'login_{{test_id}}' MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    Then within "20s" DESCRIBE INGESTOR "refused" on the leader node contains
      """
      misconfigured: "WRONGPASS":
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @redis_outcome
  Scenario Outline: A Redis ingestor reports <refusal> as misconfigured
    Given a Redis client refused for its "<refusal>" connects at placeholder "refused_redis_addr"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 0 MAX 1 CONFIG {
        'addr' = '{{refused_redis_addr}}',
        'max_message_size' = '1048576',
        'idle_timeout_ms' = '30000'
      };
      CREATE REDIS PUBSUB INGESTOR refused
        FROM redis_main CHANNEL 'refused_{{test_id}}' MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    Then within "20s" DESCRIBE INGESTOR "refused" on the leader node contains
      """
      misconfigured: <failure>
      """

    Examples:
      | refusal           | cluster_size | failure             |
      | needless password | 1            | ResponseError: AUTH |
      | needless password | 3            | ResponseError: AUTH |
      | missing password  | 1            | "NOAUTH":           |
      | missing password  | 3            | "NOAUTH":           |
      | SELECT permission | 1            | NoPerm: User        |
      | SELECT permission | 3            | NoPerm: User        |

  @redis_subscription_backpressure @deloxide_stress
  Scenario Outline: Redis subscription intake stays bounded under <handling>
    Given Redis is running
    And entity gate deadline is configured as "30s"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus statements are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE WIRE JSON CODEC notification_after_hold FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 1 MAX 1 CONFIG {
        'addr' = '{{redis_addr}}',
        'max_message_size' = '1048576',
        'idle_timeout_ms' = '30000'
      };
      CREATE REDIS PUBSUB INGESTOR redis_notifications
        FROM redis_main CHANNEL 'bounded_{{test_id}}' MODE NO ACK
        ON QUIESCE <handling> DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then Redis channel "bounded_{{test_id}}" eventually has 1 subscribers
    When these Plexus statements begin executing in the background
      """
      ALTER REDIS PUBSUB INGESTOR redis_notifications SET DECODE USING notification_after_hold;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    And within "20s" DESCRIBE INGESTOR "redis_notifications" on the leader node contains
      """
      quiesce state: entity hold
      """
    When 256 Redis messages are published to channel "bounded_{{test_id}}"
      """
      {"user_id":8}
      """
    Then within "20s" DESCRIBE INGESTOR "redis_notifications" on the leader node contains
      """
      nervix_ingestor_quiesce_buffered_records: <retained>
      """
    And within "20s" DESCRIBE INGESTOR "redis_notifications" on the leader node contains
      """
      nervix_ingestor_quiesce_buffered_bytes: <bytes>
      """
    And within "20s" DESCRIBE INGESTOR "redis_notifications" on the leader node contains
      """
      nervix_ingestor_quiesce_dropped_total: <dropped>
      """
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    When Redis message is published to channel "bounded_{{test_id}}"
      """
      {"user_id":73}
      """
    Then the relay subscription receives a payload
      """
      "user_id":73
      """
    And within "20s" DESCRIBE INGESTOR "redis_notifications" on the leader node contains
      """
      nervix_ingestor_quiesce_buffered_records: 0
      """

    Examples:
      | cluster_size | handling                                    | retained | bytes | dropped |
      | 1            | BUFFER MAX SIZE 30B ON OVERFLOW DROP NEWEST | 2        | 30    | 254     |
      | 3            | BUFFER MAX SIZE 30B ON OVERFLOW DROP NEWEST | 2        | 30    | 254     |
      | 1            | DROP                                        | 0        | 0     | 256     |
      | 3            | DROP                                        | 0        | 0     | 256     |

  Scenario Outline: A Redis subscription skips a message above max_message_size, counts it and goes on delivering on <cluster_size> nodes
    Given Redis is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed
      """
      CREATE SCHEMA notification (user_id I64, note STRING);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer, note string);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 1 MAX 1 CONFIG {
        'addr' = '{{redis_addr}}',
        'max_message_size' = '160',
        'idle_timeout_ms' = '30000'
      };
      CREATE REDIS PUBSUB INGESTOR redis_notifications
        FROM redis_main CHANNEL 'sized_{{test_id}}' MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then Redis channel "sized_{{test_id}}" eventually has 1 subscribers
    # Each message counts its channel, payload and Redis framing against max_message_size: about
    # 90 bytes for the short ones and about 300 for the long one.
    When Redis message is published to channel "sized_{{test_id}}"
      """
      {"user_id":1,"note":"before"}
      """
    And Redis message is published to channel "sized_{{test_id}}"
      """
      {"user_id":2,"note":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}
      """
    And Redis message is published to channel "sized_{{test_id}}"
      """
      {"user_id":3,"note":"after"}
      """
    Then within "10s" the relay subscription receives payloads in order
      """
      "user_id":1
      "user_id":3
      """
    And within "20s" DESCRIBE INGESTOR "redis_notifications" on the leader node contains
      """
      nervix_ingestor_oversized_payloads_total: 1
      """
    And Redis channel "sized_{{test_id}}" eventually has 1 subscribers

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @redis_idle_subscription @deloxide_stress
  Scenario Outline: An idle Redis subscription detects a silent connection and resubscribes
    Given Redis is running
    And a stallable endpoint "redis_idle_peer" stands in front of "redis_addr"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 1 MAX 1 CONFIG {
        'addr' = '{{redis_idle_peer}}',
        'idle_timeout_ms' = '1000',
        'max_message_size' = '1048576'
      };
      CREATE REDIS PUBSUB INGESTOR redis_notifications
        FROM redis_main CHANNEL 'idle_{{test_id}}' MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then Redis channel "idle_{{test_id}}" eventually has 1 subscribers
    When the stallable endpoint "redis_idle_peer" is paused
    Then within "20s" DESCRIBE INGESTOR "redis_notifications" on the leader node contains
      """
      idle_timeout_ms 1s
      """
    When the stallable endpoint "redis_idle_peer" resets its connections
    Then Redis channel "idle_{{test_id}}" eventually has 0 subscribers
    When the stallable endpoint "redis_idle_peer" is resumed
    Then Redis channel "idle_{{test_id}}" eventually has 1 subscribers
    When Redis message is published to channel "idle_{{test_id}}"
      """
      {"user_id":73}
      """
    Then the relay subscription receives a payload
      """
      "user_id":73
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Redis ingestor delivers JSON payloads to a subscribed relay
    Given Redis is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_redis_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_redis_notifications;
        CREATE REDIS CLIENT redis_main
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          'addr' = '{{redis_addr}}',
          'max_message_size' = '1048576',
          'idle_timeout_ms' = '30000'
        };
        CREATE REDIS PUBSUB INGESTOR redis_notifications
        FROM redis_main CHANNEL '<channel>_{{test_id}}' MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        FILTER WHERE payload.bytes > (0 AS U64)
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_redis_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    When Redis message is published to channel "<channel>_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    And the last relay subscription payload contains key fragment '{"user_id":42}'
    # The broker's channel subscriber count identifies the exact CHANNEL used for delivery.
    And Redis channel "<channel>_{{test_id}}" eventually has 1 subscribers

    Examples:
      | cluster_size | replica_count | channel       |
      | 1            | 0             | notifications |
      | 3            | 0             | notifications |
      | 3            | 1             | notifications |
      | 1            | 0             | Orders:EU/*   |
      | 3            | 0             | Orders:EU/*   |

  @redis_pattern_subscription
  Scenario Outline: A Redis pattern subscription delivers every channel it matches with the delivering channel and pattern as metadata
    Given Redis is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE SCHEMA delivered_notification (
        user_id I64,
        channel STRING OPTIONAL,
        pattern STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA delivered_notification UNPARAMETRIZED;
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 1 MAX 1 CONFIG {
        'addr' = '{{redis_addr}}',
        'max_message_size' = '1048576',
        'idle_timeout_ms' = '30000'
      };
      CREATE REDIS PUBSUB INGESTOR redis_notifications
        FROM redis_main PATTERN 'orders_{{test_id}}.*' MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL
        SET channel = metadata.channel, pattern = metadata.pattern
        WHERE channel != 'orders_{{test_id}}.skip'
        UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    # Redis counts no subscribers per pattern, so the first delivery shows the subscription is live.
    Then within "20s" repeatedly publishing Redis message to channel "orders_{{test_id}}.ready" yields a relay subscription payload
      """
      {"user_id":0}
      """
    When Redis message is published to channel "orders_{{test_id}}.eu"
      """
      {"user_id":1}
      """
    And Redis message is published to channel "orders_{{test_id}}.us"
      """
      {"user_id":2}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      "user_id":1 | "channel":"orders_{{test_id}}.eu" | "pattern":"orders_{{test_id}}.*"
      "user_id":2 | "channel":"orders_{{test_id}}.us" | "pattern":"orders_{{test_id}}.*"
      """
    # One subscription delivers in publication order, so a message from a channel the pattern does
    # not match, or one the route drops by its channel, would arrive before the fence after it.
    When Redis message is published to channel "returns_{{test_id}}.eu" that no subscription receives
      """
      {"user_id":3}
      """
    And Redis message is published to channel "orders_{{test_id}}.skip"
      """
      {"user_id":4}
      """
    And Redis message is published to channel "orders_{{test_id}}.apac"
      """
      {"user_id":5}
      """
    Then within "20s" the relay subscription receives payloads in order
      """
      "user_id":5
      """
    When these Plexus statements are executed
      """
      ALTER REDIS PUBSUB INGESTOR redis_notifications SET FROM redis_main
        CHANNEL 'audit_{{test_id}}' MODE NO ACK ON QUIESCE DROP;
      """
    Then Redis channel "audit_{{test_id}}" eventually has 1 subscribers
    When Redis message is published to channel "audit_{{test_id}}"
      """
      {"user_id":6}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      "user_id":6 | "channel":"audit_{{test_id}}"
      """
    # A subscription payload leaves a null field out, so a channel subscription's null pattern is
    # the absent key.
    And the last relay subscription payload does not contain '"pattern":'
    # The replaced pattern subscription has ended, so Redis delivers its channels to no one.
    When Redis message is published to channel "orders_{{test_id}}.eu" that no subscription receives
      """
      {"user_id":7}
      """
    And Redis message is published to channel "audit_{{test_id}}"
      """
      {"user_id":8}
      """
    Then within "20s" the relay subscription receives payloads in order
      """
      "user_id":8
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @retained_task_handles
  Scenario Outline: Redis ingestor reports transient source failures and recovers
    Given Redis is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When ingestor "redis_notifications" enters fault mode
    And these Plexus commands are executed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_redis_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_redis_notifications;
        CREATE REDIS CLIENT redis_main
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          'addr' = '{{redis_addr}}',
          'max_message_size' = '1048576',
          'idle_timeout_ms' = '30000'
        };
        CREATE REDIS PUBSUB INGESTOR redis_notifications
        FROM redis_main CHANNEL 'notifications_reconnect_{{test_id}}' MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_redis_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "5s" DESCRIBE INGESTOR "redis_notifications" on the leader node contains
      """
      transient error: ingestor fault injector failed intake
      """
    When ingestor "redis_notifications" leaves fault mode
    And Redis message is published to channel "notifications_reconnect_{{test_id}}"
      """
      {"user_id":43}
      """
    Then the relay subscription receives a payload
      """
      "user_id":43
      """
    And within "5s" DESCRIBE INGESTOR "redis_notifications" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |
