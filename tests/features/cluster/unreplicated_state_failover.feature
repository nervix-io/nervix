@unreplicated_state_failover
Feature: A failover names every state no replica keeps
  Some state a graph node keeps lives only in its owner's memory: a message waits there for the
  materialized record it requires, for example, and no snapshot saves it and no replica copies it.
  When the owner is lost, the node that takes the graph node over starts it without them. SHOW
  CLUSTER STATUS names each such state among the failover's resets, with the cause no_replica, also
  when every replicated state of the graph node continued from its replica. A graph node that keeps
  only replicated state, as a reorderer keeps the rows it holds and a correlator the records that
  wait for their partners, names none.

  Scenario: Losing the owner of a reorderer, a correlator and a junction that hold rows of two branches names only the messages that waited in the junction
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    # The reorderer, the correlator and the junction run on node-3, which the scenario loses. The
    # leader stays on node-1, which serves every read.
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( tenant STRING, sequence I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA sequence_key ( sequence I64 );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY settlements SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY settled SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY routed SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY rates SCHEMA notification PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY rated SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge unreplicated-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE CORRELATOR settle_notifications
        LEFT FROM incoming
        RIGHT FROM settlements
        CORRELATE BY SCHEMA sequence_key LEFT INHERIT sequence RIGHT INHERIT sequence
        MATCH EARLIEST
        MAX TIME 1h
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO settled
          SET tenant = left.tenant,
            sequence = left.sequence
          FLUSH IMMEDIATE;
      CREATE JUNCTION route_notifications
        FROM incoming
        PARAMETRIZED BY by_tenant
        TO routed INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION await_rate
        FROM incoming
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE rates REQUIRED WAIT
        TO rated
          SET tenant = input.tenant,
            sequence = relay_state.rates.sequence
          FLUSH IMMEDIATE;
      START;
      RELOCATE REORDERER held_notifications ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE CORRELATOR settle_notifications ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE JUNCTION route_notifications ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE JUNCTION await_rate ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "kind=reorderer name=held_notifications owner=node-3"
    And node "node-1" eventually reports status containing "kind=correlator name=settle_notifications owner=node-3"
    And node "node-1" eventually reports status containing "kind=junction name=route_notifications owner=node-3"
    And node "node-1" eventually reports status containing "kind=junction name=await_rate owner=node-3"
    Given client "reader" is connected to node "node-1" with cluster seeds
    When http payload is posted to node "node-1" with host "unreplicated-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":1}
      """
    And http payload is posted to node "node-1" with host "unreplicated-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":1}
      """
    And http payload is posted to node "node-1" with host "unreplicated-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"acme","sequence":2}
      """
    And http payload is posted to node "node-1" with host "unreplicated-{{test_id}}.example.com" path "/notifications"
      """
      {"tenant":"beta","sequence":2}
      """
    # The reorderer holds every row until its route's hourly flush, and the correlator every record
    # until a settlement arrives, which none does. The rows also wait in the junction for a rate that
    # never comes.
    Then within "30s" client "reader" sees reorderer "held_notifications" hold 4 rows
    And within "30s" client "reader" sees correlator "settle_notifications" hold 4 rows
    # The replicas hold a copy of the reorderer's rows and the correlator's records before the owner
    # is lost.
    When physical time passes for "5s"
    And runtime state replicas stop following their owners
    And node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    And within "60s" node "node-1" eventually reports scheduled "reorderer" "held_notifications" taken over from "node-3" with no reset caused by "no_replica"
    And within "60s" node "node-1" eventually reports scheduled "correlator" "settle_notifications" taken over from "node-3" with no reset caused by "no_replica"
    And within "60s" node "node-1" eventually reports scheduled "junction" "route_notifications" taken over from "node-3" with no reset caused by "no_replica"
    And within "60s" node "node-1" eventually reports scheduled "junction" "await_rate" taken over from "node-3" resetting "required_wait_messages:no_replica"
    # The report is true: the nodes that took them over hold every row of the reorderer and every
    # record of the correlator.
    And within "30s" client "reader" sees reorderer "held_notifications" hold 4 rows
    And within "30s" client "reader" sees correlator "settle_notifications" hold 4 rows
