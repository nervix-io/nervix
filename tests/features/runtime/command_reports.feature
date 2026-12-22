@command_reports
Feature: A client reads what a DROP discarded and what a STOP cut as typed data

  The answer of a DROP says what each dropped entity discarded, and the answer of a STOP how the
  stop ended and what it cut. The command's outcome carries the same facts as typed tables beside
  that text, so a program reacts to them without reading it. The outcome of a command that is asked
  for again keeps them.

  @command_reports_drop
  Scenario Outline: The outcome of a DROP lists what the dropped entity discarded by kind and count on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA unused ( id STRING );
      CREATE SCHEMA reading ( tenant STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE VHOST edge drop-report-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA counted_key ( value I64 );
      CREATE REORDERER counted FROM readings BY SCHEMA counted_key INHERIT value MAX TIME 1h
        PARAMETRIZED BY by_tenant TO summaries INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      """
    When http payload is posted to node "node-1" with host "drop-report-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":1}
      """
    And http payload is posted to node "node-1" with host "drop-report-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","value":2}
      """
    And http payload is posted to node "node-1" with host "drop-report-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":3}
      """
    And http payload is posted to node "node-1" with host "drop-report-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","value":4}
      """
    # The reorderer holds every row until its hour-long release time.
    Then within "60s" DESCRIBE DOMAIN section "processed" metric "messages_total" "received" relay "readings" across physical nodes totals 4
    When this Plexus command request with execution reference "drop-reorderer" is executed on the leader node
      """
      DROP REORDERER counted;
      """
    Then the last command output contains
      """
      reorderer 'counted' discarded held rows (4), state removed
      """
    And the typed drop report is
      """
      reorderer counted: held_rows 4
      """
    And the last command carries no stop report
    # The same command again answers from its record, which keeps the report.
    When this Plexus command request with execution reference "drop-reorderer" is executed on the leader node
      """
      DROP REORDERER counted;
      """
    Then the last command outcome is recovered from its earlier attempt
    And the typed drop report is
      """
      reorderer counted: held_rows 4
      """
    # An entity that held nothing is listed with nothing discarded, so a program can confirm it.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And client "operator" executes these Plexus commands
      """
      DROP RELAY summaries;
      """
    Then the last command output contains
      """
      relay 'summaries' discarded nothing, state removed
      """
    And the typed drop report is
      """
      relay summaries: nothing
      """
    # A schema runs on no node, so dropping it discards nothing anywhere and reports nothing.
    When client "operator" executes these Plexus commands
      """
      DROP SCHEMA unused;
      """
    Then the last command carries no drop report

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @command_reports_drop_recovery
  Scenario: A new leader reports a DROP that was already applied before the leadership move
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When leadership is transferred to node "node-1"
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY unique_events SCHEMA event UNPARAMETRIZED;
      CREATE DEDUPLICATOR dedup_events FROM incoming
        DEDUPLICATE ON SCHEMA event INHERIT ALL MAX TIME 10m UNPARAMETRIZED
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    Given leadership moves from node "node-1" to node "node-3" before its next command outcome is recorded
    When within "60s" client "operator" executes these Plexus commands
      """
      DROP DEDUPLICATOR dedup_events;
      """
    Then the leadership move before the command outcome record completed
    And the typed drop report is
      """
      deduplicator dedup_events: nothing
      """
    And the last command output contains
      """
      deduplicator 'dedup_events' discarded nothing, state removed
      """
    And the last cluster operation completes within "25s"

  @command_reports_drop_recovery
  Scenario: A new leader reports every entity dropped by a COMMIT that was already applied
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When leadership is transferred to node "node-1"
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY copied SCHEMA event UNPARAMETRIZED;
      CREATE JUNCTION copy FROM incoming UNPARAMETRIZED
        TO copied INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    # Creating a resource runs in its own step, so the two drops publish different revisions.
    And client "operator" executes these Plexus commands
      """
      BEGIN;
      DROP JUNCTION copy;
      CREATE RESOURCE report_boundary;
      DROP RELAY copied;
      """
    Given leadership moves from node "node-1" to node "node-3" before its next command outcome is recorded
    When within "60s" client "operator" executes these Plexus commands
      """
      COMMIT;
      """
    Then the leadership move before the command outcome record completed
    And the typed drop report is
      """
      junction copy: nothing
      relay copied: nothing
      """
    And the last command output contains
      """
      junction 'copy' discarded nothing, state removed
      """
    And the last command output contains
      """
      relay 'copied' discarded nothing, state removed
      """
    And the last cluster operation completes within "25s"

  @command_reports_commit
  Scenario Outline: The outcome of a COMMIT, and of the request that holds it, lists every entity the transaction dropped on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA unused ( id STRING );
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY copied SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY kept SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE JUNCTION copy FROM incoming PARAMETRIZED BY by_tenant
        TO copied INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION keep FROM incoming PARAMETRIZED BY by_tenant
        TO kept INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And client "operator" executes these Plexus commands
      """
      BEGIN;
      DROP JUNCTION copy;
      DROP RELAY copied;
      DROP SCHEMA unused;
      COMMIT;
      """
    Then the last command output contains
      """
      junction 'copy' discarded nothing, state removed
      """
    And the last command output contains
      """
      relay 'copied' discarded nothing, state removed
      """
    And the typed drop report is
      """
      junction copy: nothing
      relay copied: nothing
      """
    # One request that holds the whole transaction answers with one outcome, which carries what the
    # statements inside it dropped.
    When client "operator" submits this Plexus command request
      """
      BEGIN;
      DROP JUNCTION keep;
      DROP RELAY kept;
      COMMIT;
      """
    Then the last command output contains
      """
      junction 'keep' discarded nothing, state removed
      """
    And the typed drop report is
      """
      junction keep: nothing
      relay kept: nothing
      """
    And the last command carries no stop report

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @command_reports_stop_completed
  Scenario Outline: The outcome of a STOP says that it completed and lists what each node cut on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( tenant STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE VHOST edge stop-report-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA order_rows_key ( value I64 );
      CREATE REORDERER order_rows FROM readings BY SCHEMA order_rows_key INHERIT value MAX TIME 1h
        PARAMETRIZED BY by_tenant TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      """
    When http payload is posted to node "node-1" with host "stop-report-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":1}
      """
    And http payload is posted to node "node-1" with host "stop-report-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","value":2}
      """
    And http payload is posted to node "node-1" with host "stop-report-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":3}
      """
    And http payload is posted to node "node-1" with host "stop-report-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","value":4}
      """
    # The reorderer holds the four rows until its hour-long release time. They cannot be saved yet,
    # so the stop cuts them.
    When this Plexus command request with execution reference "plain-stop" is executed on the leader node
      """
      STOP;
      """
    Then the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    And the typed stop report is
      """
      domain: {{domain}}
      completed
      reorderer order_rows: reorderer_rows 4
      """
    And the typed stop report has a report of every node
    And the last command carries no drop report
    # The same command again answers from its record, which keeps the report.
    When this Plexus command request with execution reference "plain-stop" is executed on the leader node
      """
      STOP;
      """
    Then the last command outcome is recovered from its earlier attempt
    And the typed stop report is
      """
      domain: {{domain}}
      completed
      reorderer order_rows: reorderer_rows 4
      """
    # A STOP that stops nothing has no stop to report.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And client "operator" submits this Plexus command request
      """
      STOP;
      """
    Then the last command error contains
      """
      domain '{{domain}}' is already stopped
      """
    And the last command carries no stop report

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @command_reports_stop_enforced
  Scenario Outline: The outcome of a STOP names the request that enforced it and what that cut on <cluster_size> nodes
    Given HTTP receiver "stuck" is running
    And HTTP receiver "stuck" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge enforced-report-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT stuck_api CONFIG {
        'endpoint' = '{{http_receiver.stuck}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO stuck_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to node "node-1" with host "enforced-report-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"1"}
      """
    Then HTTP receiver "stuck" eventually receives at least 1 request
    # The publish on the wire never completes, so the first stop waits for it.
    When this Plexus command request begins executing in the background on the leader node
      """
      STOP;
      """
    Then the background command request has not completed within "3s"
    When this Plexus command request with execution reference "enforcing-stop" is executed on the leader node
      """
      STOP ENFORCE AFTER 0s;
      """
    # The one record is in three states of the emitter at once: the step that publishes it, the
    # record still to publish and the publish on the wire. Each state has a name and a count of its
    # own, and the answer lists the entity once.
    Then the typed stop report is
      """
      domain: {{domain}}
      enforced by this command
      emitter published: emitter_records_in_motion 1
      emitter published: node_work_in_motion 1
      emitter published: publish_on_the_wire 1
      """
    And the last command output contains
      """
      emitter 'published': steps and batches in hand (1), records still to publish (1), publishes on the wire (1)
      """
    And the typed stop report has a report of every node
    # The first stop was plain: its outcome reports the same stop and names the other request.
    And the background command request succeeds
    And the typed stop report is
      """
      domain: {{domain}}
      enforced by another command
      emitter published: emitter_records_in_motion 1
      emitter published: node_work_in_motion 1
      emitter published: publish_on_the_wire 1
      """
    And HTTP receiver "stuck" eventually sees the client abandon at least 1 unfinished response

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @command_reports_stop_partly_published_enforced
  Scenario Outline: The report of an enforced STOP leaves out a record the destination took from a batch still on the wire on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "hold response until released"
    And HTTP receiver "api" answers requests whose body contains '"id": "1"' with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge partly-enforced-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to node "node-1" with host "partly-enforced-{{test_id}}.example.com" path "/events"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"acme","id":"2"},{"tenant":"acme","id":"3"}]
      """
    # The destination took the first record, and the second one's publish is on the wire.
    Then HTTP receiver "api" eventually receives at least 2 requests
    When this Plexus command request with execution reference "enforcing-stop" is executed on the leader node
      """
      STOP ENFORCE AFTER 0s;
      """
    Then the typed stop report is
      """
      domain: {{domain}}
      enforced by this command
      emitter published: emitter_records_in_motion 2
      emitter published: node_work_in_motion 1
      emitter published: publish_on_the_wire 1
      """
    And the last command output contains
      """
      emitter 'published': steps and batches in hand (1), records still to publish (2), publishes on the wire (1)
      """
    And the typed stop report has a report of every node
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @command_reports_stop_partly_published_completed
  Scenario Outline: The report of a completed STOP leaves out a record the destination took from a batch its emitter retries on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "respond 503"
    And HTTP receiver "api" answers requests whose body contains '"id": "1"' with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge partly-completed-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to node "node-1" with host "partly-completed-{{test_id}}.example.com" path "/events"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"acme","id":"2"},{"tenant":"acme","id":"3"}]
      """
    # The destination took the first record and refuses the second one, which the emitter retries
    # with the third behind it.
    Then HTTP receiver "api" eventually receives at least 3 requests
    When this Plexus command request with execution reference "plain-stop" is executed on the leader node
      """
      STOP;
      """
    Then the typed stop report is
      """
      domain: {{domain}}
      completed
      emitter published: emitter_undelivered 2
      """
    And the last command output contains
      """
      emitter 'published': an emitter's undelivered records (2)
      """
    And the typed stop report has a report of every node

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
