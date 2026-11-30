Feature: Processor output routing
  Scenario Outline: Each output route owns its message error policy
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA routed_event (
        id STRING,
        divisor I64,
        result I64 OPTIONAL
      );
      CREATE SCHEMA error_record (
        error_reference STRING,
        error_code STRING,
        error_message STRING,
        source_id STRING,
        divisor I64,
        attempted_result I64 OPTIONAL
      );
      CREATE WIRE JSON SCHEMA routed_event_wire MODE STRICT (
        id string,
        divisor integer,
        result integer OPTIONAL
      );
      CREATE WIRE JSON CODEC routed_event_codec
        FROM WIRE SCHEMA routed_event_wire
        TO SCHEMA routed_event;
      CREATE RELAY source_events SCHEMA routed_event UNPARAMETRIZED;
      CREATE RELAY successful_events SCHEMA routed_event UNPARAMETRIZED;
      CREATE RELAY failing_events SCHEMA routed_event UNPARAMETRIZED;
      CREATE RELAY route_errors SCHEMA error_record UNPARAMETRIZED;
      CREATE VHOST edge output-error-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING routed_event_codec
        TO source_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE JUNCTION project_events
        FROM source_events
        UNPARAMETRIZED
        TO successful_events
          INHERIT ALL
          SET result = 10
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        TO failing_events
          INHERIT ALL
          SET result = 10 / input.divisor
          FLUSH IMMEDIATE
          ON MESSAGE ERROR SEND TO route_errors
            SET error_reference = error.reference,
                error_code = error.class,
                error_message = error.message,
                source_id = input.id,
                divisor = input.divisor,
                attempted_result = partial_output.result;
      CREATE SUBSCRIPTION successful_events_subscription TO successful_events;
      CREATE SUBSCRIPTION failing_events_subscription TO failing_events;
      CREATE SUBSCRIPTION route_errors_subscription TO route_errors;
      START;
      """
    And http payload is posted to node "node-1" with host "output-error-{{test_id}}.example.com" path "/events"
      """
      {"id":"event-1","divisor":0,"result":0}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "divisor":0 | "id":"event-1" | "result":10
      "attempted_result":0 | "divisor":0 | "error_code":"evaluation" | "error_message":"junction 'project_events' FILTER-MAP side error division_by_zero | "error_reference":" | "source_id":"event-1"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Each processor output owns its flush policy
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA routed_event (
        id STRING,
        route STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA routed_event_wire MODE STRICT (
        id string,
        route string OPTIONAL
      );
      CREATE WIRE JSON CODEC routed_event_codec
        FROM WIRE SCHEMA routed_event_wire
        TO SCHEMA routed_event;
      CREATE RELAY incoming_events SCHEMA routed_event UNPARAMETRIZED;
      CREATE RELAY immediate_events SCHEMA routed_event UNPARAMETRIZED;
      CREATE RELAY delayed_events SCHEMA routed_event UNPARAMETRIZED;
      CREATE VHOST edge output-flush-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING routed_event_codec
        TO incoming_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE JUNCTION route_events
        FROM incoming_events
        UNPARAMETRIZED
        TO immediate_events
          INHERIT ALL
          SET route = "immediate"
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        TO delayed_events
          INHERIT ALL
          SET route = "delayed"
          FLUSH EACH 40s MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION immediate_events_subscription TO immediate_events;
      CREATE SUBSCRIPTION delayed_events_subscription TO delayed_events;
      START;
      """
    # A route's flush bounds its hold from above only. A node that applies a newer runtime revision
    # during the hold, as every node does after the failover a loaded host can cause, flushes the
    # domain and sends the delayed row early, which is correct. What each node applied before the
    # post tells that apart from a route that did not hold its row.
    And the runtime revision each node applied is recorded
    And http payload is posted to node "node-1" with host "output-flush-{{test_id}}.example.com" path "/events"
      """
      {"id":"event-1"}
      """
    # Both bounds count from the post. An immediate route that waited for the delayed route's 40 s
    # flush would miss the 30 s budget, which leaves relay delivery between three nodes room on a
    # loaded runner. A forced flush can send the delayed row first, so a row one step reads past is
    # judged by the other step from when it was read.
    Then the relay subscription receives a payload within "30s" after it was published
      """
      "id":"event-1","route":"immediate"
      """
    And the relay subscription receives a payload no sooner than "40s" after it was published, unless a node applied a newer runtime revision
      """
      "id":"event-1","route":"delayed"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: A forced recovery during the hold sends the delayed output's row early, which its lower bound accepts, when <failure>
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    # The junction, its input relay and its delayed output's relay run on node-1, which stays live.
    # Its immediate output's relay runs on node-3, and node-1 is cordoned, so the recovery that moves
    # that relay off node-3 places it on node-2: node-1 only applies a change to a unit it does not
    # run, and still flushes the domain when it applies it.
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA routed_event (
        id STRING,
        route STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA routed_event_wire MODE STRICT (
        id string,
        route string OPTIONAL
      );
      CREATE WIRE JSON CODEC routed_event_codec
        FROM WIRE SCHEMA routed_event_wire
        TO SCHEMA routed_event;
      CREATE RELAY incoming_events SCHEMA routed_event UNPARAMETRIZED;
      CREATE RELAY immediate_events SCHEMA routed_event UNPARAMETRIZED;
      CREATE RELAY delayed_events SCHEMA routed_event UNPARAMETRIZED;
      CREATE VHOST edge output-recovery-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING routed_event_codec
        TO incoming_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE JUNCTION route_events
        FROM incoming_events
        UNPARAMETRIZED
        TO immediate_events
          INHERIT ALL
          SET route = "immediate"
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        TO delayed_events
          INHERIT ALL
          SET route = "delayed"
          FLUSH EACH 40s MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION immediate_events_subscription TO immediate_events;
      CREATE SUBSCRIPTION delayed_events_subscription TO delayed_events;
      START;
      RELOCATE RELAY incoming_events ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION route_events ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY delayed_events ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY immediate_events ONTO NODE node-3 IGNORE PREFERENCES;
      CORDON NODE node-1;
      """
    Then node "node-1" eventually reports status containing "kind=relay name=immediate_events owner=node-3"
    And node "node-1" eventually reports status containing "kind=junction name=route_events owner=node-1"
    And node "node-1" eventually reports status containing "kind=relay name=delayed_events owner=node-1"
    When the runtime revision each node applied is recorded
    And http payload is posted to node "node-1" with host "output-recovery-{{test_id}}.example.com" path "/events"
      """
      {"id":"event-1"}
      """
    Then the relay subscription receives a payload within "30s" after it was published
      """
      "id":"event-1","route":"immediate"
      """
    When <fault>
    # Node-1 applies the recovery as a newer runtime revision and flushes the delayed row then, long
    # before its route's 40 s cadence. The step reads the row as it arrives, so it measures how soon
    # the row came.
    Then the relay subscription receives a payload no sooner than "40s" after it was published, unless a node applied a newer runtime revision
      """
      "id":"event-1","route":"delayed"
      """
    And within "30s" node "node-1" eventually reports status containing "kind=relay name=immediate_events owner=node-2"

    Examples:
      | failure                          | fault                                                              |
      | its owner stops answering node-1 | application health probes from node "node-1" to node "node-3" fail |
      | its owner stops                  | node "node-3" is stopped                                           |

  Scenario Outline: Ingestor output routes filter input before fan-out
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event_in (
        id STRING,
        active BOOL,
        level STRING,
        raw STRING
      );

      CREATE SCHEMA event_projection (
      id STRING,
      route STRING,
      normalized STRING
      );

      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (
        id string,
        active boolean,
        level string,
        raw string
      );

      CREATE WIRE JSON CODEC event_codec
        FROM WIRE SCHEMA event_wire
        TO SCHEMA event_in;

      CREATE RELAY error_events SCHEMA event_projection UNPARAMETRIZED;
      CREATE RELAY audit_events SCHEMA event_projection UNPARAMETRIZED;

      CREATE VHOST edge http-ingestor-output-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/ingestor-output';

      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        FILTER WHERE input.active
        TO error_events
          INHERIT id
          SET route = "error",
              normalized = lower(trim(input.raw))
          WHERE input.level = "ERROR"
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG
        TO audit_events
          INHERIT id
          SET route = "audit",
              normalized = lower(trim(input.raw))
          UNPARAMETRIZED
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE SUBSCRIPTION error_events_subscription TO error_events;
      CREATE SUBSCRIPTION audit_events_subscription TO audit_events;

      START;
      """
    When http payload is posted to node "node-1" with host "http-ingestor-output-{{test_id}}.example.com" path "/ingestor-output"
      """
      {"id":"err-1","active":true,"level":"ERROR","raw":"  FAIL  "}
      """
    And http payload is posted to node "node-1" with host "http-ingestor-output-{{test_id}}.example.com" path "/ingestor-output"
      """
      {"id":"info-1","active":true,"level":"INFO","raw":"  OK  "}
      """
    And http payload is posted to node "node-1" with host "http-ingestor-output-{{test_id}}.example.com" path "/ingestor-output"
      """
      {"id":"drop-1","active":false,"level":"ERROR","raw":"  DROP  "}
      """
    Then within "30s" the relay subscription receives payloads
      """
      "id":"err-1","normalized":"fail","route":"error"
      "id":"err-1","normalized":"fail","route":"audit"
      "id":"info-1","normalized":"ok","route":"audit"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: SET assignments observe earlier assignments to the same destination field
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA source_event (
        id STRING
      );
      CREATE SCHEMA projected_event (
        id STRING,
        amount I64
      );
      CREATE WIRE JSON SCHEMA source_event_wire MODE STRICT (
        id string
      );
      CREATE WIRE JSON CODEC source_event_codec
        FROM WIRE SCHEMA source_event_wire
        TO SCHEMA source_event;
      CREATE RELAY projected_events SCHEMA projected_event UNPARAMETRIZED;
      CREATE VHOST edge sequential-set-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING source_event_codec
        TO projected_events
        INHERIT ALL
        SET amount = 1, amount = amount + 1
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION projected_events_subscription TO projected_events;
      START;
      """
    When http payload is posted to host "sequential-set-{{test_id}}.example.com" path "/events"
      """
      {"id":"event-1"}
      """
    Then the relay subscription receives a payload
      """
      "amount":2,"id":"event-1"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Validation rejects required output fields that are neither inherited nor assigned
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "required output field 'amount' remains uninitialized"
      """
      CREATE SCHEMA source_event (
        note STRING OPTIONAL
      );
      CREATE SCHEMA projected_event (
        amount I64,
        note STRING OPTIONAL
      );
      CREATE RELAY source_events
        SCHEMA source_event
        UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY projected_events SCHEMA projected_event UNPARAMETRIZED;
      CREATE GENERATOR project_events
        USING MATERIALIZED STATE source_events
        EACH 100ms
        UNPARAMETRIZED
        TO projected_events
        SET note = relay_state.source_events.note
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG;
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Processor output routes fan out to conditional and unconditional destinations
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        id STRING,
        active BOOL,
        level STRING,
        urgent BOOL
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        id string,
        active boolean,
        level string,
        urgent boolean
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA id_branch ( id STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_source_logs_a SCHEMA id_branch TTL 5m;
        CREATE RELAY incoming_logs_a SCHEMA notification PARAMETRIZED BY by_source_logs_a;
        CREATE RELAY incoming_logs_b SCHEMA notification PARAMETRIZED BY by_source_logs_a;
        CREATE RELAY errors_ss SCHEMA notification PARAMETRIZED BY by_source_logs_a;
        CREATE RELAY warnings_ss SCHEMA notification PARAMETRIZED BY by_source_logs_a;
        CREATE RELAY info_ss SCHEMA notification PARAMETRIZED BY by_source_logs_a;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress_a
        ON edge
        PATH '/route-a';
        CREATE HTTP ENDPOINT ingress_b
        ON edge
        PATH '/route-b';
        CREATE HTTP ENDPOINT INGESTOR ingestor_logs_a
        FROM ingress_a MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming_logs_a
        INHERIT ALL
        PARAMETRIZED BY by_source_logs_a
        SET id = message.id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE HTTP ENDPOINT INGESTOR ingestor_logs_b
        FROM ingress_b MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming_logs_b
        INHERIT ALL
        PARAMETRIZED BY by_source_logs_a
        SET id = message.id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE DEDUPLICATOR log_splitter FROM incoming_logs_a WHERE input.level != "skip", incoming_logs_b WHERE input.level != "hold" FILTER WHERE input.active
        DEDUPLICATE ON input.id
        MAX TIME 10m
        PARAMETRIZED BY by_source_logs_a
        TO errors_ss
        INHERIT ALL
        WHERE level = "error"
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        TO warnings_ss
        INHERIT ALL
        WHERE urgent
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        TO info_ss
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG;
        CREATE SUBSCRIPTION errors_ss_subscription TO errors_ss;
        CREATE SUBSCRIPTION warnings_ss_subscription TO warnings_ss;
        CREATE SUBSCRIPTION info_ss_subscription TO info_ss;
        START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/route-a"
      """
      {"id":"err-1","active":true,"level":"error","urgent":true}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/route-a"
      """
      {"id":"info-1","active":true,"level":"info","urgent":false}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/route-a"
      """
      {"id":"source-drop","active":true,"level":"skip","urgent":true}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/route-a"
      """
      {"id":"ignored","active":false,"level":"error","urgent":true}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/route-b"
      """
      {"id":"warn-b","active":true,"level":"warn","urgent":true}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/route-b"
      """
      {"id":"source-drop-b","active":true,"level":"hold","urgent":true}
      """
    Then within "30s" the relay subscription receives payloads
      """
      "id":"err-1"
      "id":"err-1"
      "id":"err-1"
      "id":"info-1"
      "id":"warn-b"
      "id":"warn-b"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Single processor output route preserves parametrization and applies destination rewrites
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification_in (
        tenant STRING,
        user_id I64,
        active BOOL,
        amount I64,
        raw STRING
      );
        CREATE SCHEMA notification_out (
        tenant STRING,
        user_id I64,
        amount I64,
        normalized STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer,
        active boolean,
        amount integer,
        raw string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification_in;
        CREATE IF NOT EXISTS SCHEMA tenant_user_id_branch ( tenant STRING, user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA tenant_user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification_in PARAMETRIZED BY by_http_notifications;
        CREATE RELAY projected_notifications SCHEMA notification_out PARAMETRIZED BY by_http_notifications;
        CREATE VHOST edge http-output-route-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/output-route';
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_http_notifications
          SET tenant = message.tenant,
              user_id = message.user_id
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE DEDUPLICATOR project_notifications
        FROM notifications
        FILTER WHERE input.active
        DEDUPLICATE ON input.tenant, input.user_id
        MAX TIME 10m
        PARAMETRIZED BY by_http_notifications
        TO projected_notifications
          INHERIT ALL EXCEPT raw, active
          SET normalized = lower(trim(input.raw)),
              amount = input.amount + 1
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG;
        CREATE SUBSCRIPTION projected_notifications_subscription TO projected_notifications;
        START;
      """
    When http payload is posted to node "node-1" with host "http-output-route-{{test_id}}.example.com" path "/output-route"
      """
      {"tenant":"acme","user_id":42,"active":true,"amount":9,"raw":"  HELLO  "}
      """
    Then the relay subscription receives a payload
      """
      "normalized":"hello"
      """
    And the last relay subscription payload contains
      """
      "tenant":"acme"
      "user_id":42
      "amount":10
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme","user_id":42}'
    And the last relay subscription payload does not contain "raw\""
    And the last relay subscription payload does not contain "active\""
    When http payload is posted to node "node-1" with host "http-output-route-{{test_id}}.example.com" path "/output-route"
      """
      {"tenant":"acme","user_id":43,"active":false,"amount":99,"raw":"should drop"}
      """
    Then the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Processor output routes project each destination independently
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification_in (
        id STRING,
        active BOOL,
        level STRING,
        legacy STRING
      );
        CREATE SCHEMA notification_out (
        id STRING,
        active BOOL,
        severity STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        id string,
        active boolean,
        level string,
        legacy string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification_in;
        CREATE IF NOT EXISTS SCHEMA id_branch ( id STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_source_logs SCHEMA id_branch TTL 5m;
        CREATE RELAY incoming_logs SCHEMA notification_in PARAMETRIZED BY by_source_logs;
        CREATE RELAY errors_ss SCHEMA notification_out PARAMETRIZED BY by_source_logs;
        CREATE RELAY warnings_ss SCHEMA notification_out PARAMETRIZED BY by_source_logs;
        CREATE RELAY info_ss SCHEMA notification_out PARAMETRIZED BY by_source_logs;
        CREATE VHOST edge http-project-output-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/project-output';
        CREATE HTTP ENDPOINT INGESTOR ingestor_logs
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming_logs
          INHERIT ALL
          PARAMETRIZED BY by_source_logs
          SET id = message.id
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE DEDUPLICATOR project_by_destination
        FROM incoming_logs
        FILTER WHERE input.active
        DEDUPLICATE ON input.id
        MAX TIME 10m
        PARAMETRIZED BY by_source_logs
        TO errors_ss
          INHERIT ALL EXCEPT level, legacy
          SET severity = lower(input.level)
          WHERE input.level = "ERROR"
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG
        TO warnings_ss
          INHERIT ALL EXCEPT level, legacy
          SET severity = lower(input.level)
          WHERE input.level = "WARN"
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG
        TO info_ss
          INHERIT ALL EXCEPT level, legacy
          SET severity = lower(input.level)
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG;
        CREATE SUBSCRIPTION errors_ss_subscription TO errors_ss;
        CREATE SUBSCRIPTION warnings_ss_subscription TO warnings_ss;
        CREATE SUBSCRIPTION info_ss_subscription TO info_ss;
        START;
      """
    When http payload is posted to node "node-1" with host "http-project-output-{{test_id}}.example.com" path "/project-output"
      """
      {"id":"err-2","active":true,"level":"ERROR","legacy":"old-error"}
      """
    Then the relay subscription receives a payload
      """
      "severity":"error"
      """
    And the last relay subscription payload does not contain "level\""
    And the last relay subscription payload does not contain "legacy\""
    When http payload is posted to node "node-1" with host "http-project-output-{{test_id}}.example.com" path "/project-output"
      """
      {"id":"warn-2","active":true,"level":"WARN","legacy":"old-warn"}
      """
    Then the relay subscription receives a payload
      """
      "severity":"warn"
      """
    And the last relay subscription payload does not contain "level\""
    And the last relay subscription payload does not contain "legacy\""
    When http payload is posted to node "node-1" with host "http-project-output-{{test_id}}.example.com" path "/project-output"
      """
      {"id":"info-2","active":true,"level":"INFO","legacy":"old-info"}
      """
    Then the relay subscription receives a payload
      """
      "severity":"info"
      """
    And the last relay subscription payload does not contain "level\""
    And the last relay subscription payload does not contain "legacy\""
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Processor output routes isolate materialized state across interleaved branches
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        id STRING,
        source STRING,
        note STRING OPTIONAL
      );
        CREATE SCHEMA preference (
        tenant STRING,
        theme STRING,
        hint STRING OPTIONAL
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        id string,
        source string,
        note string OPTIONAL
      );
        CREATE WIRE JSON SCHEMA preference_wire MODE STRICT (
        tenant string,
        theme string,
        hint string OPTIONAL
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE WIRE JSON CODEC preference_codec
        FROM WIRE SCHEMA preference_wire
        TO SCHEMA preference;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_branch_state SCHEMA tenant_branch TTL 5m;
        CREATE RELAY tenant_preferences
        SCHEMA preference PARAMETRIZED BY by_branch_state
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_branch_state;
        CREATE RELAY primary_out SCHEMA notification PARAMETRIZED BY by_branch_state;
        CREATE RELAY audit_out SCHEMA notification PARAMETRIZED BY by_branch_state;
        CREATE VHOST edge http-branch-state-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT state_ingress ON edge PATH '/branch-state';
        CREATE HTTP ENDPOINT ingress ON edge PATH '/branch-input';
        CREATE HTTP ENDPOINT INGESTOR preference_ingestor
        FROM state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING preference_codec
        TO tenant_preferences
        INHERIT ALL
        PARAMETRIZED BY by_branch_state
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE HTTP ENDPOINT INGESTOR notification_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming
        INHERIT ALL
        PARAMETRIZED BY by_branch_state
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE DEDUPLICATOR branch_state_fanout FROM incoming
        DEDUPLICATE ON input.id
        MAX TIME 10m
        PARAMETRIZED BY by_branch_state
        USING MATERIALIZED STATE tenant_preferences REQUIRED WAIT
        TO primary_out
          INHERIT ALL
          SET source = relay_state.tenant_preferences.theme,
              note = relay_state.tenant_preferences.hint
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG
        TO audit_out
          INHERIT ALL
          SET source = relay_state.tenant_preferences.theme,
              note = relay_state.tenant_preferences.hint
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG;
        CREATE SUBSCRIPTION primary_subscription TO primary_out;
        CREATE SUBSCRIPTION audit_subscription TO audit_out;
        START;
      """
    When http payload is posted to node "node-1" with host "http-branch-state-{{test_id}}.example.com" path "/branch-state"
      """
      {"tenant":"acme","theme":"acme-theme","hint":"acme-hint"}
      """
    And http payload is posted to node "node-1" with host "http-branch-state-{{test_id}}.example.com" path "/branch-state"
      """
      {"tenant":"globex","theme":"globex-theme","hint":"globex-hint"}
      """
    Then within "10s" node "node-1" eventually reports materialized state for relay "tenant_preferences" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"hint":"acme-hint","tenant":"acme","theme":"acme-theme"}}
      """
    And within "10s" node "node-1" eventually reports materialized state for relay "tenant_preferences" containing
      """
      {"branch":{"tenant":"globex"},"fields":{"hint":"globex-hint","tenant":"globex","theme":"globex-theme"}}
      """
    When http payload is posted to node "node-1" with host "http-branch-state-{{test_id}}.example.com" path "/branch-input"
      """
      {"tenant":"acme","id":"a-1","source":"input","note":"incoming"}
      """
    And http payload is posted to node "node-1" with host "http-branch-state-{{test_id}}.example.com" path "/branch-input"
      """
      {"tenant":"globex","id":"g-1","source":"input","note":"incoming"}
      """
    And http payload is posted to node "node-1" with host "http-branch-state-{{test_id}}.example.com" path "/branch-input"
      """
      {"tenant":"acme","id":"a-2","source":"input","note":"incoming"}
      """
    And http payload is posted to node "node-1" with host "http-branch-state-{{test_id}}.example.com" path "/branch-input"
      """
      {"tenant":"globex","id":"g-2","source":"input","note":"incoming"}
      """
    Then within "10s" the relay subscription receives payloads
      """
      {"id":"a-1","note":"acme-hint","source":"acme-theme","tenant":"acme"}
      {"id":"a-1","note":"acme-hint","source":"acme-theme","tenant":"acme"}
      {"id":"g-1","note":"globex-hint","source":"globex-theme","tenant":"globex"}
      {"id":"g-1","note":"globex-hint","source":"globex-theme","tenant":"globex"}
      {"id":"a-2","note":"acme-hint","source":"acme-theme","tenant":"acme"}
      {"id":"a-2","note":"acme-hint","source":"acme-theme","tenant":"acme"}
      {"id":"g-2","note":"globex-hint","source":"globex-theme","tenant":"globex"}
      {"id":"g-2","note":"globex-hint","source":"globex-theme","tenant":"globex"}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
