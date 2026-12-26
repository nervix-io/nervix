Feature: Sealed state inspection continuations
  A read whose rows do not fit in one reply ends with a continuation. The cluster seals it with a
  secret only the cluster keeps, so a client can hand it back but can neither read nor change it.
  It continues the read through any node and after restarts, and only the read it was made for.
  Replacing the secret refuses every continuation sealed before.

  @state_inspection_continuations
  Scenario Outline: A client can neither read nor change a continuation, which continues its own read through any node of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge sealed-continuations-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "sealed-continuations-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","seq":1}
      """
    And http payload is posted to node "node-1" with host "sealed-continuations-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "sealed-continuations-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":3}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","seq":1}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","seq":2}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","seq":3}}
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;
      """
    Then the last typed inspection has 1 returned rows and 3 complete rows
    And the inspection continuation is saved with its complete counts and rows
    And the inspection continuation is saved as placeholder "continuation"
    And the saved continuation reveals no position to a client
    And every one-character change of the saved continuation is refused as stale by client "reader" reading relay "events"
    When inspection client "reader" resumes relay "events" with the saved continuation missing its last 1 characters
    Then the typed inspection refuses the read with "stale_continuation"
    When client "reader" submits this Plexus command request
      """
      SHOW RELAY events MATERIALIZED STATE record WHERE branch.tenant = 'alpha' LIMIT 1 AFTER '{{continuation}}' FORMAT JSON;
      """
    Then the typed inspection refuses the read with "stale_continuation"
    When a node other than "node-1", when the cluster has one, is saved as placeholder "elsewhere"
    And client "elsewhere" connects to node "{{elsewhere}}"
    And inspection client "elsewhere" resumes relay "events" with the saved continuation
    Then the last typed inspection has 1 returned rows and 3 complete rows
    And the inspection continuation is saved with its complete counts and rows
    When inspection client "reader" resumes relay "events" with the saved continuation
    Then the last typed inspection has 1 returned rows and 3 complete rows
    And the last typed inspection carries no continuation

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @state_inspection_continuations
  Scenario: A continuation continues its read after the node that issued it restarts
    Given a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge sealed-restart-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "sealed-restart-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","seq":1}
      """
    And http payload is posted to node "node-1" with host "sealed-restart-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "sealed-restart-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":3}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","seq":1}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","seq":2}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","seq":3}}
      """
    Given client "issuer" is connected to node "node-2"
    When client "issuer" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;
      """
    Then the last typed inspection has 1 returned rows and 3 complete rows
    And the inspection continuation is saved with its complete counts and rows
    When node "node-2" is stopped
    And node "node-2" is started
    # The restarted node reads the relay through its owner, so it has to know that owner again first.
    Then within "30s" a client of every node sees relay "events" hold 3 materialized rows
    When client "restarted" connects to node "node-2"
    And inspection client "restarted" resumes relay "events" with the saved continuation
    Then the last typed inspection has 1 returned rows and 3 complete rows
    When client "witness" connects to node "node-3"
    And inspection client "witness" resumes relay "events" with the saved continuation
    Then the last typed inspection has 1 returned rows and 3 complete rows

  @state_inspection_continuations
  Scenario Outline: Rotating the continuation secret refuses earlier continuations while new reads page through any node of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge sealed-rotation-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "sealed-rotation-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","seq":1}
      """
    And http payload is posted to node "node-1" with host "sealed-rotation-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","seq":1}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","seq":2}}
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;
      """
    Then the last typed inspection has 1 returned rows and 2 complete rows
    And the inspection continuation is saved with its complete counts and rows
    When these Plexus commands are executed on the leader node
      """
      ROTATE CONTINUATION SECRET;
      """
    Then the last command output contains
      """
      continuation secret rotated
      """
    When inspection client "reader" resumes relay "events" with the saved continuation
    Then the typed inspection refuses the read with "stale_continuation"
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;
      """
    Then the last typed inspection has 1 returned rows and 2 complete rows
    And the inspection continuation is saved with its complete counts and rows
    When a node other than "node-1", when the cluster has one, is saved as placeholder "elsewhere"
    And client "elsewhere" connects to node "{{elsewhere}}"
    And inspection client "elsewhere" resumes relay "events" with the saved continuation
    Then the last typed inspection has 1 returned rows and 2 complete rows
    And the last typed inspection carries no continuation

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @state_inspection_continuations
  Scenario Outline: The continuation secret appears in no command output, metric or archive of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE RELAY events SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      """
    Then every node eventually applies the same continuation secret under generation 1
    When these Plexus commands are executed on the leader node
      """
      ROTATE CONTINUATION SECRET;
      """
    Then the last command output contains
      """
      continuation secret rotated
      """
    And every node eventually applies the same continuation secret under generation 2
    And the last command output shows no continuation secret
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output shows no continuation secret
    And no node's metrics show a continuation secret
    And the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "secret.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And backup archive "secret.nvxb" shows no continuation secret

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
