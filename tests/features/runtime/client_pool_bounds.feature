Feature: Database client connection pool bounds
  Postgres, MySQL, MongoDB and Redis clients declare their connection capacity as part of the
  client itself, with `POOL SIZE MIN <n> MAX <n>` between the type and the optional mount.
  Both counts are structured client configuration rather than connector strings, so they survive
  persistence and are reported back by `SHOW CREATE CLIENT`.

  Scenario Outline: Pool-capable clients keep both declared bounds across a restart
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE POSTGRES CLIENT postgres_main
        POOL SIZE MIN 2 MAX 8
        CONFIG {
          'addr' = 'postgresql://nervix:nervix@127.0.0.1:5432/nervix?sslmode=disable'
        };
      CREATE MYSQL CLIENT mysql_main
        POOL SIZE MIN 0 MAX 4
        CONFIG {
          'addr' = 'mysql://nervix:nervix@127.0.0.1:3306/nervix'
        };
      CREATE MONGODB CLIENT mongodb_main
        POOL SIZE MIN 3 MAX 3
        CONFIG {
          'addr' = 'mongodb://root:nervix@127.0.0.1:27017/nervix?authSource=admin',
          'database' = 'nervix'
        };
      CREATE REDIS CLIENT redis_main
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          'addr' = 'redis://127.0.0.1:6379/'
        };
      """
    And the cluster is restarted
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT postgres_main;
      """
    Then the last command output contains
      """
      CREATE POSTGRES CLIENT postgres_main
        POOL SIZE MIN 2 MAX 8
        CONFIG {
          'addr' = '********'
        };
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT mysql_main;
      """
    Then the last command output contains
      """
      CREATE MYSQL CLIENT mysql_main
        POOL SIZE MIN 0 MAX 4
        CONFIG {
          'addr' = '********'
        };
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT mongodb_main;
      """
    Then the last command output contains
      """
      CREATE MONGODB CLIENT mongodb_main
        POOL SIZE MIN 3 MAX 3
        CONFIG {
          'addr' = '********',
          'database' = 'nervix'
        };
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT redis_main;
      """
    Then the last command output contains
      """
      CREATE REDIS CLIENT redis_main
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          'addr' = 'redis://127.0.0.1:6379/'
        };
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Pool bounds are checked where the client is declared
    Given a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "expected POOL SIZE"
      """
      CREATE POSTGRES CLIENT no_bounds
        CONFIG { 'addr' = 'postgresql://nervix:nervix@127.0.0.1:5432/nervix?sslmode=disable' };
      """
    And these Plexus commands fail with "expected MAX"
      """
      CREATE MYSQL CLIENT minimum_only POOL SIZE MIN 2
        CONFIG { 'addr' = 'mysql://nervix:nervix@127.0.0.1:3306/nervix' };
      """
    And these Plexus commands fail with "expected MIN"
      """
      CREATE MONGODB CLIENT reversed POOL SIZE MAX 8 MIN 2
        CONFIG { 'addr' = 'mongodb://root:nervix@127.0.0.1:27017/nervix', 'database' = 'nervix' };
      """
    And these Plexus commands fail with "expected POOL SIZE"
      """
      CREATE MYSQL CLIENT bare_bounds MIN 2 MAX 8
        CONFIG { 'addr' = 'mysql://nervix:nervix@127.0.0.1:3306/nervix' };
      """
    And these Plexus commands fail with "expected MAX, found MIN"
      """
      CREATE REDIS CLIENT repeated_minimum POOL SIZE MIN 1 MIN 2 MAX 4
        CONFIG { 'addr' = 'redis://127.0.0.1:6379/' };
      """
    And these Plexus commands fail with "expected MOUNT | CONFIG, found POOL"
      """
      CREATE REDIS CLIENT repeated_clause POOL SIZE MIN 1 MAX 4 POOL SIZE MIN 2 MAX 8
        CONFIG { 'addr' = 'redis://127.0.0.1:6379/' };
      """
    And these Plexus commands fail with "expected POOL SIZE, found MOUNT"
      """
      CREATE REDIS CLIENT mount_first MOUNT dev_tls VERSION 1 POOL SIZE MIN 1 MAX 4
        CONFIG { 'addr' = 'rediss://127.0.0.1:6380/' };
      """
    And these Plexus commands fail with "maximum pool size must be greater than zero"
      """
      CREATE REDIS CLIENT zero_maximum POOL SIZE MIN 0 MAX 0
        CONFIG { 'addr' = 'redis://127.0.0.1:6379/' };
      """
    And these Plexus commands fail with "minimum pool size 9 must not exceed maximum pool size 8"
      """
      CREATE POSTGRES CLIENT inverted POOL SIZE MIN 9 MAX 8
        CONFIG { 'addr' = 'postgresql://nervix:nervix@127.0.0.1:5432/nervix?sslmode=disable' };
      """
    And these Plexus commands fail with "invalid integer '4294967296'; expected 0 through 4294967295"
      """
      CREATE MYSQL CLIENT above_range POOL SIZE MIN 2 MAX 4294967296
        CONFIG { 'addr' = 'mysql://nervix:nervix@127.0.0.1:3306/nervix' };
      """
    And these Plexus commands fail with "invalid integer '1.5'"
      """
      CREATE MONGODB CLIENT fractional POOL SIZE MIN 1.5 MAX 8
        CONFIG { 'addr' = 'mongodb://root:nervix@127.0.0.1:27017/nervix', 'database' = 'nervix' };
      """
    And these Plexus commands fail with "expected MOUNT | CONFIG, found POOL"
      """
      CREATE KAFKA CLIENT kafka_bounds POOL SIZE MIN 2 MAX 8
        CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      """
    And these Plexus commands are executed
      """
      CREATE POSTGRES CLIENT widest_bounds POOL SIZE MIN 4294967295 MAX 4294967295
        CONFIG { 'addr' = 'postgresql://nervix:nervix@127.0.0.1:5432/nervix?sslmode=disable' };
      """
    And these Plexus commands are executed
      """
      SHOW CREATE CLIENT widest_bounds;
      """
    Then the last command output contains
      """
      CREATE POSTGRES CLIENT widest_bounds
        POOL SIZE MIN 4294967295 MAX 4294967295
        CONFIG {
          'addr' = '********'
        };
      """

  @mongodb_pool_wait
  Scenario Outline: A MongoDB emitter reports a wait for the shared pool's only connection
    Given a <nodes> node nervix cluster is started
    And a dedicated MongoDB server with collection "pool_writes_{{test_id}}" is running
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA wire_notification MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC decode_notification FROM WIRE SCHEMA wire_notification TO SCHEMA notification;
      CREATE RELAY first_input SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY second_input SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT first_endpoint ON edge PATH '/first';
      CREATE HTTP ENDPOINT second_endpoint ON edge PATH '/second';
      CREATE HTTP ENDPOINT INGESTOR first_reader FROM first_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING decode_notification
        TO first_input INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR second_reader FROM second_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING decode_notification
        TO second_input INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE MONGODB CLIENT shared_mongo POOL SIZE MIN 1 MAX 1
        CONFIG { 'addr' = '{{mongodb_pool_addr}}', 'database' = 'nervix' };
      CREATE MONGODB COLLECTION EMITTER first_writer FROM first_input
        TO shared_mongo COLLECTION 'pool_writes_{{test_id}}' MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
        VALUES { "user_id" = input.user_id, "writer" = 'first' }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE MONGODB COLLECTION EMITTER second_writer FROM second_input
        TO shared_mongo COLLECTION 'pool_writes_{{test_id}}' MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
        VALUES { "user_id" = input.user_id, "writer" = 'second' }
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE EMITTER first_writer, EMITTER second_writer ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/first"
      """
      {"user_id":41}
      """
    And node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/second"
      """
      {"user_id":41}
      """
    And both MongoDB emitters eventually write one document for user 41
    Given the dedicated MongoDB server has locked writes
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/first"
      """
      {"user_id":42}
      """
    And the dedicated MongoDB server sees the first insert waiting to write
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/second"
      """
      {"user_id":42}
      """
    And within "30s" DESCRIBE EMITTER "second_writer" on the leader node contains
      """
      waiting for a connection from client 'shared_mongo'
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE EMITTER first_writer;
      """
    Then the last command output does not contain
      """
      waiting for a connection
      """
    When the dedicated MongoDB server unlocks writes
    Then both MongoDB emitters eventually write one document for user 42
    And node "node-1" observability metric "nervix_emitter_pool_waits_total" with labels eventually reaches at least 1
      """
      emitter="second_writer"
      """
    And node "node-1" observability metric "nervix_emitter_pool_wait_seconds_total" with labels eventually becomes positive
      """
      emitter="second_writer"
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE EMITTER second_writer;
      """
    Then the last command output does not contain
      """
      waiting for a connection
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |
