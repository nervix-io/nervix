@graceful_swap_stops
Feature: A change stops the parts it replaces without cutting what they hold
  A change replaces the parts it alters: it stops the previous ones and starts new ones. A part
  that holds rows when it stops delivers them before it ends, however long that takes, and a change
  stops the parts it replaces upstream first, so a part whose reader the same change replaces still
  delivers what it holds before that reader's input is held. The swap scenarios make rows rest in a
  part that a retried swap stops: a fault fails the change's swap on the part's node after it
  stopped the part, so the node keeps applying the change again on its own and putting the part
  back, with no drain before any of those swaps, and rows of two branches rest in the part's
  one-hour flush meanwhile. Once the fault clears, a retry replaces the part. The subscription reads
  the part's own output relay or, behind a processor, what the reader of that relay passes on, so it
  sees every row the part delivered and any it repeated.

  @graceful_swap_stops_ingestor
  Scenario Outline: A retried change that replaces a parametrized ingestor route with its reader delivers what the route held
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA swap_event ( event_id STRING, tenant STRING, content STRING );
      CREATE WIRE JSON SCHEMA swap_event_wire MODE STRICT (
        event_id string,
        tenant string,
        content string
      );
      CREATE WIRE JSON CODEC swap_event_codec FROM WIRE SCHEMA swap_event_wire TO SCHEMA swap_event;
      CREATE SCHEMA swap_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_swap_tenant SCHEMA swap_tenant TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY swap_incoming SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE RELAY swap_delivered SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE VHOST edge http-{{test_id}}-swap-stops.example.com;
      CREATE HTTP ENDPOINT swap_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR swap_in
        FROM swap_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING swap_event_codec
        TO swap_incoming
          INHERIT ALL
          PARAMETRIZED BY by_swap_tenant
          SET tenant = message.tenant
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE JUNCTION swap_reader FROM swap_incoming
        PARAMETRIZED BY by_swap_tenant
        TO swap_delivered INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "swap_reader" is saved as placeholder "reader_owner"
    # The ingestor runs on every node; its route and its reader run on the junction's node.
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY swap_incoming, RELAY swap_delivered ONTO NODE {{reader_owner}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION swap_observed TO swap_incoming;
      """
    # An ingestor's step cannot fail once its change commits, so the fault fails the swap at the
    # reader. The reader is a junction, which the swap replaces after it stopped the ingestor.
    Given every entity swap in domain "{{domain}}" on node "{{reader_owner}}" fails while replacing junction "swap_reader"
    When these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER HTTP ENDPOINT INGESTOR swap_in SET FILTER WHERE input.event_id != 'none';
      ALTER JUNCTION swap_reader SET DETACHED;
      COMMIT;
      """
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    # Until the fault clears, the node retries the change and puts the ingestor back each time, so
    # its endpoint is briefly unavailable now and then: a post waits until it is accepted.
    When http payload is accepted within "30s" by node "{{reader_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"i-1","tenant":"acme","content":"c-i-1"}
      """
    And http payload is accepted within "30s" by node "{{reader_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"i-2","tenant":"beta","content":"c-i-2"}
      """
    And http payload is accepted within "30s" by node "{{reader_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"i-3","tenant":"acme","content":"c-i-3"}
      """
    And http payload is accepted within "30s" by node "{{reader_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"i-4","tenant":"beta","content":"c-i-4"}
      """
    # Let one request borrow the running ingestor before the next retry can stop it. Keep the
    # replacement paused at the reader once it gets there, so it cannot take over the held request.
    When runtime installation on node "{{reader_owner}}" is paused
    Then node "{{reader_owner}}" reaches its runtime installation pause
    Given ingestor "swap_in" pauses inside dispatch
    When endpoint request "in flight" is posted on node "{{reader_owner}}" host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"i-5","tenant":"acme","content":"c-i-5"}
      """
    Then ingestor "swap_in" reaches the dispatch pause
    Given the entity swap in domain "{{domain}}" on node "{{reader_owner}}" pauses while replacing junction "swap_reader"
    When runtime installation on node "{{reader_owner}}" is released
    Then within "10s" node "{{reader_owner}}" eventually reports describe ingestor "swap_in" as "status: stopped"
    And the entity swap in domain "{{domain}}" on node "{{reader_owner}}" stays before its replacement pause for "1s"
    When ingestor "swap_in" leaves the dispatch pause
    Then endpoint request "in flight" answers HTTP 202
    And the entity swap in domain "{{domain}}" on node "{{reader_owner}}" reaches its replacement pause
    When entity swaps in domain "{{domain}}" on node "{{reader_owner}}" stop failing
    And the entity swap in domain "{{domain}}" on node "{{reader_owner}}" is released from its replacement pause
    Then within "60s" the relay subscription receives payloads
      """
      "event_id":"i-1"
      "event_id":"i-2"
      "event_id":"i-3"
      "event_id":"i-4"
      "event_id":"i-5"
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @endpoint_interrupted_delivery
  Scenario Outline: An enforced stop reports an interrupted HTTP handoff as uncertain
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( branch STRING, value I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( branch string, value integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA branch_key ( branch STRING );
      CREATE PARAMETRIZER by_branch SCHEMA branch_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_branch;
      CREATE VHOST edge interrupted-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source
        FROM intake MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_branch
        SET branch = message.branch FLUSH IMMEDIATE;
      START;
      """
    Given ingestor "source" pauses inside dispatch
    When endpoint request "cut request" is posted on node "node-1" host "interrupted-{{test_id}}.example.com" path "/events"
      """
      {"branch":"acme","value":42}
      """
    Then ingestor "source" reaches the dispatch pause
    And within "30s" these Plexus commands complete on the leader node
      """
      STOP ENFORCE AFTER 2s;
      """
    When ingestor "source" leaves the dispatch pause
    Then endpoint request "cut request" answers HTTP 503 with "outcome_unknown" cause "interrupted"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @graceful_swap_stops_reingestor
  Scenario Outline: A retried change that replaces a reingestor with its reader delivers what the reingestor held
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA swap_event ( event_id STRING, tenant STRING, content STRING );
      CREATE WIRE JSON SCHEMA swap_event_wire MODE STRICT (
        event_id string,
        tenant string,
        content string
      );
      CREATE WIRE JSON CODEC swap_event_codec FROM WIRE SCHEMA swap_event_wire TO SCHEMA swap_event;
      CREATE SCHEMA swap_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_swap_tenant SCHEMA swap_tenant TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY swap_incoming SCHEMA swap_event UNPARAMETRIZED;
      CREATE RELAY swap_regrouped SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE RELAY swap_delivered SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE VHOST edge http-{{test_id}}-swap-stops.example.com;
      CREATE HTTP ENDPOINT swap_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR swap_in
        FROM swap_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING swap_event_codec
        TO swap_incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE REINGESTOR swap_regroup FROM swap_incoming
        TO swap_regrouped
          INHERIT ALL
          PARAMETRIZED BY by_swap_tenant
          SET tenant = input.tenant
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE IF NOT EXISTS SCHEMA swap_dedup_key (event_id STRING);
      CREATE DEDUPLICATOR swap_dedup FROM swap_regrouped
        DEDUPLICATE ON SCHEMA swap_dedup_key INHERIT event_id
        MAX TIME 10m
        PARAMETRIZED BY by_swap_tenant
        TO swap_delivered INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "deduplicator" "swap_dedup" is saved as placeholder "dedup_owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE REINGESTOR swap_regroup, RELAY swap_incoming, RELAY swap_regrouped, RELAY swap_delivered ONTO NODE {{dedup_owner}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION swap_observed TO swap_regrouped;
      """
    Given every entity swap in domain "{{domain}}" on node "{{dedup_owner}}" fails while replacing reingestor "swap_regroup"
    When these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER REINGESTOR swap_regroup SET FILTER WHERE input.event_id != 'none';
      ALTER DEDUPLICATOR swap_dedup SET DEDUPLICATE ON SCHEMA swap_dedup_key SET event_id = input.content;
      COMMIT;
      """
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    When http payload is posted to node "{{dedup_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"r-1","tenant":"acme","content":"c-r-1"}
      """
    And http payload is posted to node "{{dedup_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"r-2","tenant":"beta","content":"c-r-2"}
      """
    And http payload is posted to node "{{dedup_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"r-3","tenant":"acme","content":"c-r-3"}
      """
    # A retry holds the reingestor's input from before it stops the reingestor until its swap ends,
    # so a row posted while this failing retry waits at its pause stays upstream, and once the retry
    # fails it reaches the reingestor the retry put back.
    Given the entity swap in domain "{{domain}}" on node "{{dedup_owner}}" pauses while replacing reingestor "swap_regroup"
    Then the entity swap in domain "{{domain}}" on node "{{dedup_owner}}" reaches its replacement pause
    When http payload is posted to node "{{dedup_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"r-4","tenant":"beta","content":"c-r-4"}
      """
    And the entity swap in domain "{{domain}}" on node "{{dedup_owner}}" is released from its replacement pause
    # The endpoint answers a post before its row reaches the reingestor. A row still upstream when
    # the retry that replaces the reingestor takes that hold goes to the replacement and rests in
    # the replacement's own one-hour flush, so the fault clears only once the reingestor has
    # received every row.
    Then node "{{dedup_owner}}" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      target_kind="REINGESTOR"
      target="swap_regroup"
      direction="received"
      relay="swap_incoming"
      """
    When entity swaps in domain "{{domain}}" on node "{{dedup_owner}}" stop failing
    Then within "60s" the relay subscription receives payloads
      """
      "event_id":"r-1"
      "event_id":"r-2"
      "event_id":"r-3"
      "event_id":"r-4"
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @graceful_swap_stops_generator
  Scenario Outline: A retried change that replaces a generator with its reader delivers the rows the generator held
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA swap_event ( event_id STRING, tenant STRING, content STRING );
      CREATE WIRE JSON SCHEMA swap_event_wire MODE STRICT (
        event_id string,
        tenant string,
        content string
      );
      CREATE WIRE JSON CODEC swap_event_codec FROM WIRE SCHEMA swap_event_wire TO SCHEMA swap_event;
      CREATE SCHEMA swap_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_swap_tenant SCHEMA swap_tenant TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY swap_state SCHEMA swap_event PARAMETRIZED BY by_swap_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY swap_generated SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE RELAY swap_delivered SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE VHOST edge http-{{test_id}}-swap-stops.example.com;
      CREATE HTTP ENDPOINT swap_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR swap_in
        FROM swap_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING swap_event_codec
        TO swap_state
          INHERIT ALL
          PARAMETRIZED BY by_swap_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE GENERATOR swap_synth
        USING MATERIALIZED STATE swap_state
        EACH 1h
        PARAMETRIZED BY by_swap_tenant
        TO swap_generated
          SET event_id = relay_state.swap_state.event_id,
              tenant = relay_state.swap_state.tenant,
              content = relay_state.swap_state.content
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE IF NOT EXISTS SCHEMA swap_dedup_key (event_id STRING);
      CREATE DEDUPLICATOR swap_dedup FROM swap_generated
        DEDUPLICATE ON SCHEMA swap_dedup_key INHERIT event_id
        MAX TIME 10m
        PARAMETRIZED BY by_swap_tenant
        TO swap_delivered INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "deduplicator" "swap_dedup" is saved as placeholder "dedup_owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE GENERATOR swap_synth, RELAY swap_state, RELAY swap_generated, RELAY swap_delivered ONTO NODE {{dedup_owner}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION swap_observed TO swap_generated;
      """
    # The generator samples this state on its hourly cadence, and at once whenever its task starts.
    When http payload is posted to node "{{dedup_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"g-1","tenant":"acme","content":"c-g-1"}
      """
    And http payload is posted to node "{{dedup_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"g-2","tenant":"beta","content":"c-g-2"}
      """
    # The endpoint answers a post before its row reaches the state, so the change starts only once
    # the state holds both rows: every generator a failed swap puts back then samples both.
    Then within "30s" node "{{dedup_owner}}" eventually reports materialized state for relay "swap_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"event_id":"g-1","tenant":"acme","content":"c-g-1"}}
      {"branch":{"tenant":"beta"},"fields":{"event_id":"g-2","tenant":"beta","content":"c-g-2"}}
      """
    # Each failed swap puts the previous generator back; its task starts again and samples both
    # branches at once, and the rows rest in its one-hour flush until the next swap stops it. The
    # replacement marks the rows it generates and sends them at once, so they stay apart from the
    # previous generator's rows and show when the change has replaced it.
    Given every entity swap in domain "{{domain}}" on node "{{dedup_owner}}" fails while replacing generator "swap_synth"
    When these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER GENERATOR swap_synth
        SET EACH 2h,
        REPLACE ROUTE TO swap_generated
          SET event_id = relay_state.swap_state.event_id,
              tenant = relay_state.swap_state.tenant,
              content = 'replaced'
          FLUSH IMMEDIATE;
      ALTER DEDUPLICATOR swap_dedup SET DEDUPLICATE ON SCHEMA swap_dedup_key SET event_id = input.content;
      COMMIT;
      """
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    # A failed swap stops the generator the previous failed swap put back, before it holds any
    # relay, and the generator delivers the rows it sampled as it ends. The fault clears only once
    # those rows have come out, however late a put-back generator's task got to sample them.
    And within "60s" the relay subscription receives payloads
      """
      "content":"c-g-1"
      "content":"c-g-2"
      """
    When entity swaps in domain "{{domain}}" on node "{{dedup_owner}}" stop failing
    Then within "60s" the relay subscription receives payloads
      """
      "content":"replaced","event_id":"g-1"
      "content":"replaced","event_id":"g-2"
      """
    # Every previous generator ended before the replacement started, after its rows left once: none
    # of them arrives again.
    And the relay subscription does not receive a payload containing fragments within "2s"
      """
      "content":"c-g-
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @graceful_swap_stops_processor
  Scenario Outline: A retried change that replaces junction <first> and its reader <second> delivers what <first> held, on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA swap_event ( event_id STRING, tenant STRING, content STRING );
      CREATE WIRE JSON SCHEMA swap_event_wire MODE STRICT (
        event_id string,
        tenant string,
        content string
      );
      CREATE WIRE JSON CODEC swap_event_codec FROM WIRE SCHEMA swap_event_wire TO SCHEMA swap_event;
      CREATE SCHEMA swap_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_swap_tenant SCHEMA swap_tenant TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY swap_incoming SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE RELAY swap_between SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE RELAY swap_delivered SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE VHOST edge http-{{test_id}}-swap-stops.example.com;
      CREATE HTTP ENDPOINT swap_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR swap_in
        FROM swap_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING swap_event_codec
        TO swap_incoming
          INHERIT ALL
          PARAMETRIZED BY by_swap_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE JUNCTION <first> FROM swap_incoming
        PARAMETRIZED BY by_swap_tenant
        TO swap_between INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE JUNCTION <second> FROM swap_between
        PARAMETRIZED BY by_swap_tenant
        TO swap_delivered INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "<second>" is saved as placeholder "swap_owner"
    # One node's swap replaces both junctions, so both run there with every relay between them.
    When these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION <first>, RELAY swap_incoming, RELAY swap_between, RELAY swap_delivered ONTO NODE {{swap_owner}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION swap_observed TO swap_delivered;
      """
    Given every entity swap in domain "{{domain}}" on node "{{swap_owner}}" fails while replacing junction "<second>"
    When these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER JUNCTION <first>
        SET DETACHED,
        REPLACE ROUTE TO swap_between INHERIT ALL FLUSH IMMEDIATE;
      ALTER JUNCTION <second> SET DETACHED;
      COMMIT;
      """
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    # The change is committed, so the node goes on applying it. Its next try waits here while rows
    # arrive at the junction the last failed try put back, and rest in its one-hour flush.
    When runtime installation on node "{{swap_owner}}" is paused
    Then node "{{swap_owner}}" reaches its runtime installation pause
    When http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"p-1","tenant":"acme","content":"c-p-1"}
      """
    And http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"p-2","tenant":"beta","content":"c-p-2"}
      """
    And http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"p-3","tenant":"acme","content":"c-p-3"}
      """
    And http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"p-4","tenant":"beta","content":"c-p-4"}
      """
    # The endpoint answers a post before its row reaches the junction, so the next try starts only
    # once the junction holds every row.
    Then node "{{swap_owner}}" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      target_kind="JUNCTION"
      target="<first>"
      direction="received"
      relay="swap_incoming"
      """
    When entity swaps in domain "{{domain}}" on node "{{swap_owner}}" stop failing
    And runtime installation on node "{{swap_owner}}" is released
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "event_id":"p-1"
      key={"tenant":"beta"} | "event_id":"p-2"
      key={"tenant":"acme"} | "event_id":"p-3"
      key={"tenant":"beta"} | "event_id":"p-4"
      """
    # The replacement passes a row on at once, so the change is in place and the domain goes on.
    When http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"p-5","tenant":"acme","content":"c-p-5"}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "event_id":"p-5"
      """
    And the relay subscription does not receive a payload within "2s"
    And within "60s" these Plexus commands complete on the leader node
      """
      STOP;
      """

    Examples:
      | cluster_size | first   | second  |
      | 1            | a_first | z_later |
      | 1            | z_first | a_later |
      | 3            | a_first | z_later |
      | 3            | z_first | a_later |

  @graceful_swap_stops_deduplicator
  Scenario Outline: A retried change that replaces deduplicator <first> and its reader <second> delivers what <first> held and keeps its keys, on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA swap_event ( event_id STRING, tenant STRING, content STRING );
      CREATE WIRE JSON SCHEMA swap_event_wire MODE STRICT (
        event_id string,
        tenant string,
        content string
      );
      CREATE WIRE JSON CODEC swap_event_codec FROM WIRE SCHEMA swap_event_wire TO SCHEMA swap_event;
      CREATE SCHEMA swap_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_swap_tenant SCHEMA swap_tenant TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY swap_incoming SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE RELAY swap_between SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE RELAY swap_delivered SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE VHOST edge http-{{test_id}}-swap-stops.example.com;
      CREATE HTTP ENDPOINT swap_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR swap_in
        FROM swap_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING swap_event_codec
        TO swap_incoming
          INHERIT ALL
          PARAMETRIZED BY by_swap_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE SCHEMA swap_dedup_key ( event_id STRING );
      CREATE DEDUPLICATOR <first> FROM swap_incoming
        DEDUPLICATE ON SCHEMA swap_dedup_key INHERIT event_id
        MAX TIME 10m
        PARAMETRIZED BY by_swap_tenant
        TO swap_between INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE JUNCTION <second> FROM swap_between
        PARAMETRIZED BY by_swap_tenant
        TO swap_delivered INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "<second>" is saved as placeholder "swap_owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE DEDUPLICATOR <first>, RELAY swap_incoming, RELAY swap_between, RELAY swap_delivered ONTO NODE {{swap_owner}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION swap_observed TO swap_delivered;
      """
    Given every entity swap in domain "{{domain}}" on node "{{swap_owner}}" fails while replacing junction "<second>"
    When these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER DEDUPLICATOR <first>
        SET DETACHED,
        REPLACE ROUTE TO swap_between INHERIT ALL FLUSH IMMEDIATE;
      ALTER JUNCTION <second> SET DETACHED;
      COMMIT;
      """
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    When runtime installation on node "{{swap_owner}}" is paused
    Then node "{{swap_owner}}" reaches its runtime installation pause
    # Two branches use the same key. The repeat in the first branch is dropped.
    When http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"d-1","tenant":"acme","content":"held"}
      """
    And http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"d-1","tenant":"beta","content":"held"}
      """
    And http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"d-1","tenant":"acme","content":"repeated before"}
      """
    And http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"d-2","tenant":"beta","content":"held"}
      """
    Then node "{{swap_owner}}" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      target_kind="DEDUPLICATOR"
      target="<first>"
      direction="received"
      relay="swap_incoming"
      """
    When entity swaps in domain "{{domain}}" on node "{{swap_owner}}" stop failing
    And runtime installation on node "{{swap_owner}}" is released
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "content":"held" | "event_id":"d-1"
      key={"tenant":"beta"} | "content":"held" | "event_id":"d-1"
      key={"tenant":"beta"} | "content":"held" | "event_id":"d-2"
      """
    # The replacement remembers the keys of the rows its predecessor handed on, in each branch, and
    # passes a new key on at once.
    When http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"d-1","tenant":"beta","content":"repeated after"}
      """
    And http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"d-2","tenant":"acme","content":"new after"}
      """
    And http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"d-1","tenant":"acme","content":"repeated after"}
      """
    And http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-swap-stops.example.com" path "/events"
      """
      {"event_id":"d-3","tenant":"beta","content":"new after"}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "content":"new after" | "event_id":"d-2"
      key={"tenant":"beta"} | "content":"new after" | "event_id":"d-3"
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size | first   | second  |
      | 1            | a_first | z_later |
      | 1            | z_first | a_later |
      | 3            | a_first | z_later |
      | 3            | z_first | a_later |
