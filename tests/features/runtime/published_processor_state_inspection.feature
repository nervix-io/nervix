Feature: Typed inspection of published deduplicator keys and window state
  @published_processor_state_inspection
  Scenario Outline: A deduplicator exposes typed redacted keys per branch with bounded pages and complete counts
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, event_id I64, secret STRING SENSITIVE);
      CREATE SCHEMA remembered_event (event_id I64, secret STRING SENSITIVE);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, event_id integer, secret string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge published-dedup-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR remembered FROM incoming
        DEDUPLICATE ON SCHEMA remembered_event INHERIT event_id, secret
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION unique_evidence TO unique_events;
      START;
      """
    And http payload is posted to node "node-1" with host "published-dedup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","event_id":1,"secret":"east-one"}
      """
    And http payload is posted to node "node-1" with host "published-dedup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"west","event_id":1,"secret":"west-one"}
      """
    And http payload is posted to node "node-1" with host "published-dedup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","event_id":2,"secret":"east-two"}
      """
    And http payload is posted to node "node-1" with host "published-dedup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"west","event_id":2,"secret":"west-two"}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"east"} | "event_id":1
      key={"tenant":"west"} | "event_id":1
      key={"tenant":"east"} | "event_id":2
      key={"tenant":"west"} | "event_id":2
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees deduplicator "remembered" hold 4 rows
    Then the last processor state counts 4 rows in 2 branches
    And the last processor state section "keys" rows match
      """
      {"branch":{"tenant":"east"},"fields":{"event_id":1,"secret":"\u003cmasked\u003e"}}
      {"branch":{"tenant":"east"},"fields":{"event_id":2,"secret":"\u003cmasked\u003e"}}
      {"branch":{"tenant":"west"},"fields":{"event_id":1,"secret":"\u003cmasked\u003e"}}
      {"branch":{"tenant":"west"},"fields":{"event_id":2,"secret":"\u003cmasked\u003e"}}
      """
    And the last deduplicator state dates every visible key
    And the last processor state redacts "secret" in section "keys"
    And the last processor state never carries the bytes of "east-one", "east-two", "west-one" or "west-two"
    And the last inspection JSON is the complete typed envelope
    And client "reader" reads deduplicator "remembered" state one row per page with unchanged complete counts
    When inspection client "reader" connects away from the last relay owner when possible
    And client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR remembered STATE keys WHERE branch.tenant = 'west' LIMIT 1 FORMAT JSON;
      """
    Then the last processor state counts 1 rows in 1 branches
    And the typed inspection used its unit owner and a remote page when the cluster permits it
    When client "reader" executes these Plexus commands
      """
      SHOW DEDUPLICATOR remembered STATE keys FORMAT JSON;
      """
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE DEDUPLICATOR remembered;
      """
    Then the last command output contains
      """
      branches: 2
      keys: 4
      state bytes:
      """
    And the last command output contains
      """
      private state bytes:
      """
    And the last processor description matches the last inspected counts
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "state" between 0 and 0 bytes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @published_processor_state_inspection
  Scenario Outline: A window exposes retained columns and branch metadata across a step
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, value I64, secret STRING SENSITIVE);
      CREATE SCHEMA summary (samples I64, total I64, tag STRING SENSITIVE);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, value integer, secret string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge published-window-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR retained FROM incoming
        WIDTH 3 MESSAGES 1h DURATION STEP 3 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        TO summaries SET samples = COUNT(input.value), total = SUM(input.value), tag = FIRST(input.secret);
      START;
      """
    And http payload is posted to node "node-1" with host "published-window-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","value":10,"secret":"east-ten"}
      """
    And http payload is posted to node "node-1" with host "published-window-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"west","value":100,"secret":"west-hundred"}
      """
    And http payload is posted to node "node-1" with host "published-window-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","value":20,"secret":"east-twenty"}
      """
    And http payload is posted to node "node-1" with host "published-window-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"west","value":200,"secret":"west-two-hundred"}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees window "retained" hold 4 rows
    Then the last processor state counts 4 rows in 2 branches
    And the last processor state section "rows" rows match
      """
      {"branch":{"tenant":"east"},"fields":{"tenant":"east","value":10,"secret":"\u003cmasked\u003e","sequence":0,"argument_0":10,"argument_1":10,"argument_2":"\u003cmasked\u003e"}}
      {"branch":{"tenant":"east"},"fields":{"tenant":"east","value":20,"secret":"\u003cmasked\u003e","sequence":1,"argument_0":20,"argument_1":20,"argument_2":"\u003cmasked\u003e"}}
      {"branch":{"tenant":"west"},"fields":{"tenant":"west","value":100,"secret":"\u003cmasked\u003e","sequence":0,"argument_0":100,"argument_1":100,"argument_2":"\u003cmasked\u003e"}}
      {"branch":{"tenant":"west"},"fields":{"tenant":"west","value":200,"secret":"\u003cmasked\u003e","sequence":1,"argument_0":200,"argument_1":200,"argument_2":"\u003cmasked\u003e"}}
      """
    And the last window state has 2 branch headers for 2 retained rows each
    And the last state page reports private bytes and shared input
    And the last processor state redacts "secret" in section "rows"
    And the last processor state redacts "argument_2" in section "rows"
    And the last processor state never carries the bytes of "east-ten", "east-twenty", "west-hundred" or "west-two-hundred"
    And the last inspection JSON is the complete typed envelope
    And client "reader" reads window "retained" state one row per page with unchanged complete counts
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE WINDOW PROCESSOR retained;
      """
    Then the last command output contains
      """
      branches: 2
      rows: 4
      state bytes:
      """
    And the last command output contains
      """
      shared memory held by node:
      """
    And the last processor description matches the last inspected counts

    When http payload is posted to node "node-1" with host "published-window-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","value":30,"secret":"east-thirty"}
      """
    Then within "30s" client "reader" sees window "retained" hold 2 rows
    And the last state page reports less shared input
    And the last processor state counts 2 rows in 2 branches
    And the last processor state section "rows" rows match
      """
      {"branch":{"tenant":"west"},"fields":{"tenant":"west","value":100,"secret":"\u003cmasked\u003e","sequence":0,"argument_0":100,"argument_1":100,"argument_2":"\u003cmasked\u003e"}}
      {"branch":{"tenant":"west"},"fields":{"tenant":"west","value":200,"secret":"\u003cmasked\u003e","sequence":1,"argument_0":200,"argument_1":200,"argument_2":"\u003cmasked\u003e"}}
      """
    When inspection client "reader" connects away from the last relay owner when possible
    And client "reader" executes these Plexus commands
      """
      SHOW WINDOW PROCESSOR retained STATE rows WHERE branch.tenant = 'west' LIMIT 1 FORMAT JSON;
      """
    Then the last processor state counts 1 rows in 1 branches
    And the typed inspection used its unit owner and a remote page when the cluster permits it

    When client "reader" executes these Plexus commands
      """
      SHOW WINDOW PROCESSOR retained STATE rows WHERE branch.tenant = 'east' LIMIT 1 FORMAT JSON;
      """
    Then the last processor state has no "rows" rows
    When client "reader" executes these Plexus commands
      """
      SHOW WINDOW PROCESSOR retained STATE header WHERE branch.tenant = 'east' FORMAT JSON;
      """
    Then the last processor state counts 1 rows in 1 branches
    And the last window state keeps an empty branch header after sequence 3
    And the last inspection JSON is the complete typed envelope
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "state" between 0 and 0 bytes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @published_processor_state_inspection
  Scenario Outline: A published deduplicator key expires from inspection without another input
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, event_id I64, secret STRING SENSITIVE);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, event_id integer, secret string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge published-dedup-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA remembered_key (event_id I64, secret STRING SENSITIVE);
      CREATE DEDUPLICATOR remembered FROM incoming
        DEDUPLICATE ON SCHEMA remembered_key INHERIT event_id, secret MAX TIME 5s PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION unique_evidence TO unique_events;
      START;
      """
    When http payload is posted to node "node-1" with host "published-dedup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","event_id":1,"secret":"expiry-evidence"}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees deduplicator "remembered" hold 1 rows
    And the last deduplicator state dates every visible key
    And within "30s" client "reader" sees deduplicator "remembered" hold 0 rows
    And the last processor state has no "keys" rows
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DEDUPLICATOR remembered;
      """
    Then the last command output contains
      """
      keys: 0
      state bytes: 0
      """
    And the last processor description matches the last inspected counts

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @published_processor_state_inspection
  Scenario Outline: A window read the bulk memory cannot hold in one page pages through every retained row
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, message STRING);
      CREATE SCHEMA summary (samples I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, message string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge paged-window-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 4MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR retained FROM incoming
        WIDTH 100 MESSAGES 1h DURATION STEP 100 MESSAGES MAX STATE SIZE 64MiB PARAMETRIZED BY by_tenant
        TO summaries SET samples = COUNT(input.message);
      START;
      """
    And http payload for tenant "east" with a 524288 byte message is posted to host "paged-window-{{test_id}}.example.com" path "/events"
    And http payload for tenant "west" with a 524288 byte message is posted to host "paged-window-{{test_id}}.example.com" path "/events"
    And http payload for tenant "east" with a 524288 byte message is posted to host "paged-window-{{test_id}}.example.com" path "/events"
    And http payload for tenant "west" with a 524288 byte message is posted to host "paged-window-{{test_id}}.example.com" path "/events"
    And http payload for tenant "east" with a 524288 byte message is posted to host "paged-window-{{test_id}}.example.com" path "/events"
    And http payload for tenant "west" with a 524288 byte message is posted to host "paged-window-{{test_id}}.example.com" path "/events"
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees window "retained" hold 6 rows
    And the last processor state counts 6 rows in 2 branches
    # Each retained row carries its 512 KiB message as input and as the COUNT argument, 1 MiB.
    # Gathering also needs selection indices, metadata columns and run records. A page for another
    # node also sets aside the body that carries the row. With 5 MiB left on every node, a page for a
    # reader on the owner's own node holds four rows, and one for another node fewer. The read goes on
    # with the owner's next page until it has every row.
    When bulk memory on every node keeps only "5242880" bytes free
    Then a client of every node reads window "retained" state at the default limit with every row once from more than one page of its owner
    When bulk memory on every node is released
    Then within "30s" every node reserves only the bulk memory the scenario holds

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @published_processor_state_inspection
  Scenario Outline: Every node reads a window holding more rows than one snapshot section carries
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, message STRING);
      CREATE SCHEMA summary (samples I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, message string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge sectioned-window-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 4MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR retained FROM incoming
        WIDTH 100 MESSAGES 1h DURATION STEP 100 MESSAGES MAX STATE SIZE 64MiB PARAMETRIZED BY by_tenant
        TO summaries SET samples = COUNT(input.message);
      START;
      """
    And http payload for tenant "east" with a 1048576 byte message is posted to host "sectioned-window-{{test_id}}.example.com" path "/events"
    And http payload for tenant "west" with a 1048576 byte message is posted to host "sectioned-window-{{test_id}}.example.com" path "/events"
    And http payload for tenant "east" with a 1048576 byte message is posted to host "sectioned-window-{{test_id}}.example.com" path "/events"
    And http payload for tenant "west" with a 1048576 byte message is posted to host "sectioned-window-{{test_id}}.example.com" path "/events"
    And http payload for tenant "east" with a 1048576 byte message is posted to host "sectioned-window-{{test_id}}.example.com" path "/events"
    And http payload for tenant "west" with a 1048576 byte message is posted to host "sectioned-window-{{test_id}}.example.com" path "/events"
    And http payload for tenant "east" with a 1048576 byte message is posted to host "sectioned-window-{{test_id}}.example.com" path "/events"
    And http payload for tenant "west" with a 1048576 byte message is posted to host "sectioned-window-{{test_id}}.example.com" path "/events"
    # Each retained row carries its 1 MiB message as input and as the COUNT argument, so the rows
    # section holds about 16 MiB, twice what one snapshot section carries between nodes. Every node
    # asks the window's owner, so on three nodes at least two of the reads cross the interconnect.
    Then within "30s" a client of every node sees window "retained" hold 8 rows
    And a client of every node reads window "retained" state at the default limit with every row once

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @published_processor_state_inspection
  Scenario Outline: A window read after a restart returns every window of a unit before their next batch
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge sealed-windows-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR retained FROM incoming
        WIDTH 10 MESSAGES 1h DURATION STEP 10 MESSAGES MAX STATE SIZE 1MiB
        PARAMETRIZED BY by_tenant
        TO outgoing SET tenant = FIRST(input.tenant), seq = SUM(input.seq);
      START;
      """
    And http payload is posted to node "node-1" with host "sealed-windows-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to node "node-1" with host "sealed-windows-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "sealed-windows-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":3}
      """
    Given client "writer" is connected to node "node-1"
    Then within "30s" client "writer" sees window "retained" hold 3 rows
    # A restarted owner publishes each window's checkpoint, sealed as it was stored, until the
    # branch's next batch. A read opens every one of them, and each takes restore metadata of its own
    # while the read keeps the ones before it open.
    When the cluster is restarted
    Then within "60s" a client of every node sees window "retained" hold 3 rows
    And the last processor state counts 3 rows in 2 branches

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
