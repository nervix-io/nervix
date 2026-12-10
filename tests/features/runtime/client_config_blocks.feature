Feature: Client settings belong to the work that uses them

  Scenario Outline: A client key in the wrong block is refused on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail
      """
      CREATE KAFKA CLIENT broker CONFIG {
        'bootstrap.servers' = '127.0.0.1:9092', 'fetch.max.bytes' = '10485760'
      };
      """
    Then the last command error contains
      """
      client config key 'fetch.max.bytes' belongs in INGESTOR, found in CONFIG
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      """
    When these Plexus commands fail
      """
      ALTER CLIENT broker SET EMITTER { 'fetch.max.bytes' = '10485760' };
      """
    Then the last command error contains
      """
      client config key 'fetch.max.bytes' belongs in INGESTOR, found in EMITTER
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario Outline: Client inspection preserves each written block on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE KAFKA CLIENT broker
        CONFIG { 'bootstrap.servers' = '127.0.0.1:9092', 'receive.message.max.bytes' = '100000000' }
        INGESTOR { 'fetch.max.bytes' = '10485760' }
        EMITTER { 'queue.buffering.max.kbytes' = '1024' };
      ALTER CLIENT broker SET INGESTOR { 'fetch.max.bytes' = '20971520' }
        EMITTER { 'queue.buffering.max.kbytes' = '2048' };
      SHOW CREATE CLIENT broker;
      """
    Then the last command output contains
      """
      'receive.message.max.bytes' = '100000000'
      """
    And the last command output contains
      """
      'fetch.max.bytes' = '20971520'
      """
    And the last command output contains
      """
      'queue.buffering.max.kbytes' = '2048'
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE CLIENT broker;
      """
    Then the last command output contains
      """
      ingestor:
      fetch.max.bytes: 20971520
      """
    And the last command output contains
      """
      max.partition.fetch.bytes: 1048576 (default)
      """
    When these Plexus commands fail
      """
      CREATE KAFKA CLIENT reporting CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' }
        QUERY { 'client.id' = 'reports' };
      """
    Then the last command error contains
      """
      KAFKA CLIENT does not declare QUERY settings
      """
    When these Plexus commands fail
      """
      ALTER CLIENT broker SET QUERY { 'client.id' = 'reports' };
      """
    Then the last command error contains
      """
      KAFKA CLIENT does not declare QUERY settings
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario Outline: A refused client alteration keeps the settings used by a listener on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (host STRING, message STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (host string, message string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT syslog_main CONFIG { 'protocol' = 'udp', 'addr' = '127.0.0.1:5514' };
      CREATE SYSLOG CLIENT incomplete CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5515' };
      CREATE SYSLOG LISTENER INGESTOR intake
        FROM syslog_main MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    When these Plexus commands fail
      """
      CREATE SYSLOG LISTENER INGESTOR refused
        FROM incomplete MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    Then the last command error contains
      """
      SYSLOG LISTENER ingestor 'refused'
      """
    And the last command error contains
      """
      missing client config key 'max_connections' in INGESTOR
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLIENT incomplete SET CONFIG { 'protocol' = '{{ "tcp" }}' };
      """
    When these Plexus commands fail
      """
      CREATE SYSLOG LISTENER INGESTOR refused
        FROM incomplete MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    Then the last command error contains
      """
      SYSLOG LISTENER ingestor 'refused'
      """
    And the last command error contains
      """
      missing client config key 'max_connections' in INGESTOR
      """
    When these Plexus commands fail
      """
      ALTER SYSLOG LISTENER INGESTOR intake SET CLIENT incomplete;
      """
    Then the last command error contains
      """
      SYSLOG LISTENER ingestor 'intake'
      """
    And the last command error contains
      """
      missing client config key 'max_connections' in INGESTOR
      """
    When these Plexus commands fail
      """
      ALTER CLIENT syslog_main SET CONFIG { 'protocol' = 'tcp' };
      """
    Then the last command error contains
      """
      SYSLOG LISTENER ingestor 'intake'
      """
    And the last command error contains
      """
      missing client config key 'max_connections' in INGESTOR
      """
    When these Plexus commands fail
      """
      ALTER CLIENT syslog_main SET CONFIG { 'protocol' = '{{ "tcp" }}' };
      """
    Then the last command error contains
      """
      SYSLOG LISTENER ingestor 'intake'
      """
    And the last command error contains
      """
      missing client config key 'max_connections' in INGESTOR
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT syslog_main;
      """
    Then the last command output contains
      """
      'protocol' = 'udp'
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLIENT syslog_main SET CONFIG { 'protocol' = '{{ "tcp" }}' }
        INGESTOR { 'max_connections' = '8' } EMITTER { 'timeout_ms' = '1000' };
      CREATE SYSLOG COLLECTOR EMITTER publishing FROM events TO syslog_main
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT RESEND
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      SHOW CREATE CLIENT syslog_main;
      """
    Then the last command output contains
      """
      'max_connections' = '8'
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario Outline: A client setting can fit a collector and fail when a listener binds on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (host STRING, message STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (host string, message string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT syslog_main CONFIG {
        'protocol' = 'tcp', 'addr' = '127.0.0.1:5514', 'connect_timeout_ms' = '1000'
      } INGESTOR { 'max_connections' = '8' };
      CREATE SYSLOG COLLECTOR EMITTER publishing FROM events TO syslog_main
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT RESEND
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    When these Plexus commands fail
      """
      CREATE SYSLOG LISTENER INGESTOR intake
        FROM syslog_main MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    Then the last command error contains
      """
      SYSLOG LISTENER ingestor 'intake'
      """
    And the last command error contains
      """
      client config key 'connect_timeout_ms' in CONFIG
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |
