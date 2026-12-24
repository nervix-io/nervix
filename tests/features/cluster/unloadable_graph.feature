Feature: A server that cannot load the committed graphs

  A server may start from graph definitions its own version refuses, as after an upgrade that made
  a rule stricter. One domain that does not build keeps every graph of that server from loading.
  The server then reports itself not ready, so a rolling update stops at it, and its cluster status
  names the domain and the reason. The other servers run and change their graphs without it, and it
  becomes ready once every graph builds.

  Scenario Outline: Server <refusing> of <nodes> that refuses a committed graph is not ready until every graph builds
    Given the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And the active domain is saved as placeholder "base"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{base}};
      CREATE UNPACED DOMAIN {{base}}_logs;
      """
    Given the active domain is "{{base}}_logs"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA syslog_event (
        facility U8,
        severity U8,
        timestamp DATETIME OPTIONAL,
        hostname STRING OPTIONAL,
        app_name STRING OPTIONAL,
        proc_id STRING OPTIONAL,
        msg_id STRING OPTIONAL,
        structured_data STRING OPTIONAL,
        message STRING
      );
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_event;
      CREATE RELAY syslog_events SCHEMA syslog_event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' }
        INGESTOR { 'max_connections' = '16' };
      CREATE SYSLOG LISTENER INGESTOR forwarded_logs
        FROM forwarders MODE NO ACK
        ON QUIESCE SUSPEND
        DECODE USING syslog_codec
        TO syslog_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """
    Given the active domain is "{{base}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA order_event ( sequence U64 );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA order_event;
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      CREATE VHOST shop http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT order_intake ON shop PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR order_ingestor
        FROM order_intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO orders INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      START;
      """
    Then node "<refusing>" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/orders"
      """
      {"sequence":1}
      """
    And node "<refusing>" observability path "/readyz" eventually responds with 200 and "ready"
    When node "<refusing>" is stopped
    And the data of stopped node "<refusing>" defines these in domain "{{base}}_logs" instead
      """
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' };
      """
    And node "<refusing>" is started
    Then within "60s" the cluster status of node "<refusing>" names no loaded graph and refuses domain "{{base}}_logs" because
      """
      missing client config key 'max_connections' in INGESTOR, required by SYSLOG LISTENER ingestor
      """
    And node "<refusing>" observability path "/livez" eventually responds with 200 and "live"
    And node "<refusing>" observability path "/readyz" eventually responds with 503 and contains "SHOW CLUSTER STATUS"
    When node "<refusing>" is stopped
    And the data of stopped node "<refusing>" defines these in domain "{{base}}_logs" instead
      """
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' }
        INGESTOR { 'max_connections' = '16' };
      """
    And node "<refusing>" is started
    Then node "<refusing>" observability path "/readyz" eventually responds with 200 and "ready"
    And within "60s" the cluster status of node "<refusing>" names loaded graphs and no refused domain
    And node "<refusing>" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/orders"
      """
      {"sequence":2}
      """

    Examples:
      | nodes | refusing |
      | 1     | node-1   |
      | 3     | node-3   |

  Scenario: The other servers change and run their graphs beside a server that loads none, until a later change repairs it
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is saved as placeholder "base"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{base}};
      CREATE UNPACED DOMAIN {{base}}_logs;
      """
    When leadership is transferred to node "node-1"
    Given the active domain is "{{base}}_logs"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA syslog_event (
        facility U8,
        severity U8,
        timestamp DATETIME OPTIONAL,
        hostname STRING OPTIONAL,
        app_name STRING OPTIONAL,
        proc_id STRING OPTIONAL,
        msg_id STRING OPTIONAL,
        structured_data STRING OPTIONAL,
        message STRING
      );
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_event;
      CREATE RELAY syslog_events SCHEMA syslog_event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' }
        INGESTOR { 'max_connections' = '16' };
      CREATE SYSLOG LISTENER INGESTOR forwarded_logs
        FROM forwarders MODE NO ACK
        ON QUIESCE SUSPEND
        DECODE USING syslog_codec
        TO syslog_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """
    Given the active domain is "{{base}}"
    # The healthy graph runs on node-3 alone, the server that comes back unable to load it.
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA order_event ( sequence U64 );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA order_event;
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      CREATE VHOST shop http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT order_intake ON shop PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR order_ingestor
        FROM order_intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO orders INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      UNCORDON NODE node-1;
      START;
      CREATE SUBSCRIPTION orders_seen TO orders;
      """
    Then within "30s" node "node-1" eventually reports scheduled "relay" "orders" owner "node-3"
    And node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/orders"
      """
      {"sequence":1}
      """
    And within "30s" the relay subscription receives a payload
      """
      "sequence":1
      """
    Given client "operator" is connected to node "node-1"
    When node "node-3" is stopped
    And the data of stopped node "node-3" defines these in domain "{{base}}_logs" instead
      """
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' };
      """
    And node "node-3" is started
    Then within "60s" the cluster status of node "node-3" names no loaded graph and refuses domain "{{base}}_logs" because
      """
      missing client config key 'max_connections' in INGESTOR, required by SYSLOG LISTENER ingestor
      """
    # Its work goes to the one other server that may take it, though it answers and votes.
    And within "60s" node "node-1" eventually reports scheduled "relay" "orders" owner "node-1"
    When http payload is accepted within "60s" by node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"sequence":2}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "sequence":2
      """
    # A cluster that waited for the server that loads no graph would answer none of these within
    # the bound: that wait ends after more than 30 seconds, and a stopped domain never starts again.
    When within "30s" client "operator" executes these Plexus commands
      """
      CREATE RELAY audited SCHEMA order_event UNPARAMETRIZED;
      """
    And within "30s" client "operator" executes these Plexus commands
      """
      CREATE SUBSCRIPTION audited_seen TO audited;
      """
    And within "30s" client "operator" executes these Plexus commands
      """
      STOP;
      """
    And within "30s" client "operator" executes these Plexus commands
      """
      START;
      """
    And within "30s" client "operator" executes these Plexus commands
      """
      CREATE UNPACED DOMAIN {{base}}_new;
      """
    And http payload is accepted within "60s" by node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"sequence":3}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "sequence":3
      """
    # Work can move while a backup without a pause runs, so it asks every server that runs graphs.
    When the CLI backs up "domain {{base}} --without-pause" from node "node-1" into "live.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{base}}"
    And node "node-3" observability path "/readyz" eventually responds with 503 and contains "SHOW CLUSTER STATUS"
    # A change of the refused domain replaces its stored definitions on every server.
    When within "30s" client "operator" executes these Plexus commands
      """
      USE {{base}}_logs;
      SET LABELS ON RELAY syslog_events { 'step' = 'repaired' };
      """
    Then node "node-3" observability path "/readyz" eventually responds with 200 and "ready"
    And within "60s" the cluster status of node "node-3" names loaded graphs and no refused domain
    And node "node-3" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/orders"
      """
      {"sequence":4}
      """

  Scenario Outline: Records of a known and of a new branch arrive beside a server that loads no graph and <role>
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is saved as placeholder "base"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{base}};
      CREATE UNPACED DOMAIN {{base}}_logs;
      """
    When leadership is transferred to node "node-1"
    Given the active domain is "{{base}}_logs"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA syslog_event (
        facility U8,
        severity U8,
        timestamp DATETIME OPTIONAL,
        hostname STRING OPTIONAL,
        app_name STRING OPTIONAL,
        proc_id STRING OPTIONAL,
        msg_id STRING OPTIONAL,
        structured_data STRING OPTIONAL,
        message STRING
      );
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_event;
      CREATE RELAY syslog_events SCHEMA syslog_event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' }
        INGESTOR { 'max_connections' = '16' };
      CREATE SYSLOG LISTENER INGESTOR forwarded_logs
        FROM forwarders MODE NO ACK
        ON QUIESCE SUSPEND
        DECODE USING syslog_codec
        TO syslog_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """
    Given the active domain is "{{base}}"
    # The parametrized graph starts on <owner>. Beside node-3, node-1 alone may run it.
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE <other>;
      CORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA order_event ( tenant STRING, sequence U64 );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA order_event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY orders SCHEMA order_event PARAMETRIZED BY by_tenant;
      CREATE VHOST shop http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT order_intake ON shop PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR order_ingestor
        FROM order_intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      UNCORDON NODE <other>;
      START;
      CREATE SUBSCRIPTION orders_seen TO orders;
      """
    Then within "30s" node "node-1" eventually reports scheduled "relay" "orders" owner "<owner>"
    # node-3 takes this record in, so its server follows which branches there are.
    And node "node-3" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","sequence":1}
      """
    And within "30s" the relay subscription receives a payload
      """
      "sequence":1
      """
    When node "node-3" is stopped
    And the data of stopped node "node-3" defines these in domain "{{base}}_logs" instead
      """
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' };
      """
    And node "node-3" is started
    Then within "60s" the cluster status of node "node-3" names no loaded graph and refuses domain "{{base}}_logs" because
      """
      missing client config key 'max_connections' in INGESTOR, required by SYSLOG LISTENER ingestor
      """
    When http payload is accepted within "60s" by node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","sequence":2}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "sequence":2
      """
    When http payload is accepted within "60s" by node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"globex","sequence":3}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "sequence":3
      """
    And node "node-3" observability path "/readyz" eventually responds with 503 and contains "SHOW CLUSTER STATUS"
    # A change of the refused domain replaces its stored definitions on every server.
    When client "operator" connects to node "node-1"
    And within "30s" client "operator" executes these Plexus commands
      """
      USE {{base}}_logs;
      SET LABELS ON RELAY syslog_events { 'step' = 'repaired' };
      """
    Then node "node-3" observability path "/readyz" eventually responds with 200 and "ready"
    # That branch began while node-3 ran no graph.
    And node "node-3" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"globex","sequence":4}
      """
    And within "30s" the relay subscription receives a payload
      """
      "sequence":4
      """

    Examples:
      | role                        | owner  | other  |
      | only took records in before | node-1 | node-3 |
      | ran the whole graph before  | node-3 | node-1 |

  Scenario: A dropped ingestor ends while its record waits for a server that loads no graph to place its branch
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is saved as placeholder "base"
    # node-3 is back well inside this time, so its work moves because of what node-3 reports.
    And the leader node is configured with these Plexus commands
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 2m;
      CREATE UNPACED DOMAIN {{base}};
      CREATE UNPACED DOMAIN {{base}}_logs;
      """
    When leadership is transferred to node "node-1"
    Given the active domain is "{{base}}_logs"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA syslog_event (
        facility U8,
        severity U8,
        timestamp DATETIME OPTIONAL,
        hostname STRING OPTIONAL,
        app_name STRING OPTIONAL,
        proc_id STRING OPTIONAL,
        msg_id STRING OPTIONAL,
        structured_data STRING OPTIONAL,
        message STRING
      );
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_event;
      CREATE RELAY syslog_events SCHEMA syslog_event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' }
        INGESTOR { 'max_connections' = '16' };
      CREATE SYSLOG LISTENER INGESTOR forwarded_logs
        FROM forwarders MODE NO ACK
        ON QUIESCE SUSPEND
        DECODE USING syslog_codec
        TO syslog_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """
    Given the active domain is "{{base}}"
    # node-3 runs the parametrized graph, so it decides which branches there are. Beside it, node-1
    # alone may.
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA order_event ( tenant STRING, sequence U64 );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA order_event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY orders SCHEMA order_event PARAMETRIZED BY by_tenant;
      CREATE VHOST shop http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT order_intake ON shop PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR order_ingestor
        FROM order_intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      UNCORDON NODE node-1;
      START;
      CREATE SUBSCRIPTION orders_seen TO orders;
      """
    Then within "30s" node "node-1" eventually reports scheduled "relay" "orders" owner "node-3"
    And node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","sequence":1}
      """
    And within "30s" the relay subscription receives a payload
      """
      "sequence":1
      """
    Given client "operator" is connected to node "node-1"
    When node "node-3" is stopped
    And the data of stopped node "node-3" defines these in domain "{{base}}_logs" instead
      """
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' };
      """
    Given application progress reports from node "node-3" pause before sending
    When node "node-3" is started
    Then within "60s" the cluster status of node "node-3" names no loaded graph and refuses domain "{{base}}_logs" because
      """
      missing client config key 'max_connections' in INGESTOR, required by SYSLOG LISTENER ingestor
      """
    # Nobody else has heard of that yet, so node-1 asks node-3 to place the branch of this record.
    When http payload is accepted within "60s" by node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"globex","sequence":2}
      """
    And client "operator" begins executing these Plexus commands in the background
      """
      DROP INGESTOR order_ingestor;
      """
    # node-1 cannot learn who places branches after node-3 before it has ended the ingestor, so the
    # record may not wait for node-3.
    Then within "60s" the background Plexus execution reaches a successful outcome
    When application progress reports from node "node-3" are released
    And within "60s" client "operator" executes these Plexus commands
      """
      CREATE HTTP ENDPOINT INGESTOR order_ingestor
        FROM order_intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      """
    And http payload is accepted within "60s" by node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"initech","sequence":3}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "sequence":3
      """
    And node "node-3" observability path "/readyz" eventually responds with 503 and contains "SHOW CLUSTER STATUS"

  Scenario: A record held by a server that loads no graph goes once to the server that takes its work over
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is saved as placeholder "base"
    # node-3 is back well inside this time, so its work moves because of what node-3 reports.
    And the leader node is configured with these Plexus commands
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 2m;
      CREATE UNPACED DOMAIN {{base}};
      CREATE UNPACED DOMAIN {{base}}_logs;
      """
    When leadership is transferred to node "node-1"
    Given the active domain is "{{base}}_logs"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA syslog_event (
        facility U8,
        severity U8,
        timestamp DATETIME OPTIONAL,
        hostname STRING OPTIONAL,
        app_name STRING OPTIONAL,
        proc_id STRING OPTIONAL,
        msg_id STRING OPTIONAL,
        structured_data STRING OPTIONAL,
        message STRING
      );
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_event;
      CREATE RELAY syslog_events SCHEMA syslog_event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' }
        INGESTOR { 'max_connections' = '16' };
      CREATE SYSLOG LISTENER INGESTOR forwarded_logs
        FROM forwarders MODE NO ACK
        ON QUIESCE SUSPEND
        DECODE USING syslog_codec
        TO syslog_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """
    Given the active domain is "{{base}}"
    # node-3 owns the relay, node-2 alone may take it over, and node-1 only forwards records to it.
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA order_event ( sequence U64 );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA order_event;
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      CREATE VHOST shop http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT order_intake ON shop PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR order_ingestor
        FROM order_intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO orders INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      UNCORDON NODE node-2;
      START;
      CREATE SUBSCRIPTION orders_seen TO orders;
      """
    Then within "30s" node "node-1" eventually reports scheduled "relay" "orders" owner "node-3"
    And node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/orders"
      """
      {"sequence":1}
      """
    And within "30s" the relay subscription receives a payload
      """
      "sequence":1
      """
    When node "node-3" is stopped
    And the data of stopped node "node-3" defines these in domain "{{base}}_logs" instead
      """
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' };
      """
    Given application progress reports from node "node-3" pause before sending
    When node "node-3" is started
    Then within "60s" the cluster status of node "node-3" names no loaded graph and refuses domain "{{base}}_logs" because
      """
      missing client config key 'max_connections' in INGESTOR, required by SYSLOG LISTENER ingestor
      """
    # Nobody else has heard of that yet, so node-1 still forwards to node-3. Nothing reads the record
    # there, and its source awaits no acknowledgement, so nobody would send it again.
    When http payload is accepted within "60s" by node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"sequence":2}
      """
    Then within "60s" node "node-3" observability metric "nervix_interconnect_relay_attempts" with labels eventually equals 1
      """
      """
    # node-1 learns the new route first. node-2 is given the record before it has taken the work over.
    When runtime installation on node "node-2" is paused
    And application progress reports from node "node-3" are released
    Then node "node-2" reaches its runtime installation pause
    And within "60s" node "node-2" observability metric "nervix_interconnect_relay_attempts" with labels eventually equals 1
      """
      """
    When runtime installation on node "node-2" is released
    And http payload is accepted within "60s" by node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"sequence":3}
      """
    Then within "60s" the relay subscription receives payloads in order
      """
      "sequence":2
      "sequence":3
      """
    And within "30s" node "node-1" eventually reports scheduled "relay" "orders" owner "node-2"

  Scenario: A server that loads no graph hands leadership to a server that runs graphs
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is saved as placeholder "base"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{base}};
      CREATE UNPACED DOMAIN {{base}}_logs;
      """
    When leadership is transferred to node "node-1"
    Given the active domain is "{{base}}_logs"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA syslog_event (
        facility U8,
        severity U8,
        timestamp DATETIME OPTIONAL,
        hostname STRING OPTIONAL,
        app_name STRING OPTIONAL,
        proc_id STRING OPTIONAL,
        msg_id STRING OPTIONAL,
        structured_data STRING OPTIONAL,
        message STRING
      );
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_event;
      CREATE RELAY syslog_events SCHEMA syslog_event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' }
        INGESTOR { 'max_connections' = '16' };
      CREATE SYSLOG LISTENER INGESTOR forwarded_logs
        FROM forwarders MODE NO ACK
        ON QUIESCE SUSPEND
        DECODE USING syslog_codec
        TO syslog_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """
    Given the active domain is "{{base}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA order_event ( sequence U64 );
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      START;
      """
    And client "operator" is connected to node "node-1"
    When node "node-3" is stopped
    And the data of stopped node "node-3" defines these in domain "{{base}}_logs" instead
      """
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' };
      """
    Given application progress reports from node "node-1" pause before sending
    And application progress reports from node "node-2" pause before sending
    When node "node-3" is started
    Then within "60s" the cluster status of node "node-3" names no loaded graph and refuses domain "{{base}}_logs" because
      """
      missing client config key 'max_connections' in INGESTOR, required by SYSLOG LISTENER ingestor
      """
    When leadership is transferred to node "node-3"
    Then within "30s" the application progress report pause on node "node-1" is reached
    And within "30s" the application progress report pause on node "node-2" is reached
    And node "node-3" eventually reports leader "node-3"
    When application progress reports from node "node-1" are released
    Then node "node-3" eventually reports a leader other than "node-3"
    When application progress reports from node "node-2" are released
    And within "30s" client "operator" executes these Plexus commands
      """
      CREATE RELAY audited SCHEMA order_event UNPARAMETRIZED;
      """
    And within "30s" client "operator" executes these Plexus commands
      """
      STOP;
      """
    And within "30s" client "operator" executes these Plexus commands
      """
      START;
      """
    Then node "node-3" observability path "/readyz" eventually responds with 503 and contains "SHOW CLUSTER STATUS"

  Scenario: The clock of a healthy domain ticks, stops and starts beside a server that loads no graph
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is saved as placeholder "base"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{base}};
      """
    When leadership is transferred to node "node-1"
    Given the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA syslog_event (
        facility U8,
        severity U8,
        timestamp DATETIME OPTIONAL,
        hostname STRING OPTIONAL,
        app_name STRING OPTIONAL,
        proc_id STRING OPTIONAL,
        msg_id STRING OPTIONAL,
        structured_data STRING OPTIONAL,
        message STRING
      );
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_event;
      CREATE RELAY syslog_events SCHEMA syslog_event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' }
        INGESTOR { 'max_connections' = '16' };
      CREATE SYSLOG LISTENER INGESTOR forwarded_logs
        FROM forwarders MODE NO ACK
        ON QUIESCE SUSPEND
        DECODE USING syslog_codec
        TO syslog_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """
    # With all three servers up, the clock of a domain with this name is kept by node-3.
    Given the active domain is "sales"
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN sales WITH PERIOD 100ms SKEW 10ms;
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    And client "operator" is connected to node "node-1"
    And a clock session is opened on node "node-1"
    When the clock session attaches to the clock of domain "sales"
    Then within "10s" the clock session receives 2 increasing ticks for generation 1 with period "100ms" and time rate "1"
    When node "node-3" is stopped
    And the data of stopped node "node-3" defines these in domain "{{base}}" instead
      """
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' };
      """
    And node "node-3" is started
    Then within "60s" the cluster status of node "node-3" names no loaded graph and refuses domain "{{base}}" because
      """
      missing client config key 'max_connections' in INGESTOR, required by SYSLOG LISTENER ingestor
      """
    And node "node-1" eventually reports interconnect to "node-3" as "connected"
    And within "60s" node "node-1" eventually describes the current run of node "node-3" as recorded
    And within "30s" the clock session receives a fresh tick for generation 1
    And within "30s" the clock session receives 50 increasing ticks for generation 1 with period "100ms" and time rate "1"
    When within "30s" client "operator" executes these Plexus commands
      """
      USE sales;
      STOP;
      """
    And within "30s" client "operator" executes these Plexus commands
      """
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    Then within "30s" the clock session receives a fresh tick for generation 2
    And node "node-3" observability path "/readyz" eventually responds with 503 and contains "SHOW CLUSTER STATUS"

  Scenario: A server that refuses a committed graph logs the cause once, however many changes commit meanwhile
    Given a 3 node nervix-server process cluster is started
    And the active domain is saved as placeholder "base"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{base}};
      CREATE UNPACED DOMAIN {{base}}_logs;
      """
    Given the active domain is "{{base}}"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE SCHEMA order_event ( value U32 );
      CREATE RELAY order_events SCHEMA order_event UNPARAMETRIZED LABELS { 'step' = 'before' };
      """
    Given the active domain is "{{base}}_logs"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE SCHEMA syslog_event (
        facility U8,
        severity U8,
        timestamp DATETIME OPTIONAL,
        hostname STRING OPTIONAL,
        app_name STRING OPTIONAL,
        proc_id STRING OPTIONAL,
        msg_id STRING OPTIONAL,
        structured_data STRING OPTIONAL,
        message STRING
      );
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_event;
      CREATE RELAY syslog_events SCHEMA syslog_event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' }
        INGESTOR { 'max_connections' = '16' };
      CREATE SYSLOG LISTENER INGESTOR forwarded_logs
        FROM forwarders MODE NO ACK
        ON QUIESCE SUSPEND
        DECODE USING syslog_codec
        TO syslog_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """
    And the server process cluster leader is saved as placeholder "leader"
    And a server process cluster node other than placeholder "leader" is saved as placeholder "refusing"
    When server process node "{{refusing}}" receives SIGKILL
    Then server process node "{{refusing}}" is terminated by SIGKILL
    When the data of exited server process node "{{refusing}}" defines these in domain "{{base}}_logs" instead
      """
      CREATE SYSLOG CLIENT forwarders
        CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5514' };
      """
    And server process node "{{refusing}}" restarts from its existing database
    Then the log of server process node "{{refusing}}" eventually contains "missing client config key 'max_connections' in INGESTOR" 1 times
    Given the active domain is "{{base}}"
    When these Plexus commands are executed on the server process cluster
      """
      SET LABELS ON RELAY order_events { 'step' = 'after' };
      """
    Given the active domain is "{{base}}_logs"
    When these Plexus commands are executed on the server process cluster
      """
      SET LABELS ON RELAY syslog_events { 'step' = 'after' };
      """
    Given client "reader" is connected to server process node "{{refusing}}"
    When client "reader" executes these Plexus commands
      """
      USE {{base}};
      SHOW CREATE RELAY order_events;
      """
    Then the last command output contains
      """
      'step' = 'after'
      """
    And the log of server process node "{{refusing}}" eventually contains "missing client config key 'max_connections' in INGESTOR" 1 times

  Scenario Outline: A healthy cluster of <nodes> becomes ready, new and restarted as a whole, empty and with a domain
    Given a <nodes> node nervix cluster is started
    Then node "node-1" observability path "/readyz" eventually responds with 200 and "ready"
    And node "node-<nodes>" observability path "/readyz" eventually responds with 200 and "ready"
    When the cluster is restarted
    Then node "node-1" observability path "/readyz" eventually responds with 200 and "ready"
    And node "node-<nodes>" observability path "/readyz" eventually responds with 200 and "ready"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event ( sequence U64 );
      CREATE RELAY orders SCHEMA order_event UNPARAMETRIZED;
      """
    And the cluster is restarted
    Then node "node-1" observability path "/readyz" eventually responds with 200 and "ready"
    And node "node-<nodes>" observability path "/readyz" eventually responds with 200 and "ready"
    And within "60s" the cluster status of node "node-<nodes>" names loaded graphs and no refused domain

    Examples:
      | nodes |
      | 1     |
      | 3     |
