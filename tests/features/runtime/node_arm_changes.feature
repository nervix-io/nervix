@node_arm_changes
Feature: A change finishes when a node's own error arm writes into a relay the change touches
  A node writes its own error arms once, before its first route, and they send a record about a row
  that fails before the routes into a relay of their own. A change that replaces the node together
  with the reader of that relay treats it like a relay a route writes into: the node delivers what
  it holds through its arm before the relay is held, so the change finishes and every failed row
  arrives exactly once. That holds too when a node the change leaves alone writes into the relay:
  the change holds that node's rows back only once the changed node has delivered its own. In each
  scenario the upstream node holds its rows for an hour unless the change makes it deliver them, and
  every row fails a filter that divides by zero or, in an emitter, cannot be encoded.

  @node_arm_changes_alteration
  Scenario Outline: An alteration of a junction and of the reader of its <case> delivers what the junction holds on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-node-arm.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION upstream FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        <body>;
      CREATE JUNCTION reader FROM aside UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO result;
      START;
      """
    When http payload is posted to host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"r-1","v":0}
      """
    And http payload is posted to host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"r-2","v":0}
      """
    And these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER JUNCTION upstream SET DETACHED;
      ALTER JUNCTION reader SET DETACHED;
      COMMIT;
      """
    Then within "90s" the relay subscription receives payloads
      """
      "k":"r-1"
      "k":"r-2"
      """
    And the background Plexus execution succeeds
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size | case              | body                                                                                                                                             |
      | 1            | ordinary route    | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              |
      | 1            | route's error arm | UNPARAMETRIZED TO other SET k = input.k, v = 10 / input.v FLUSH IMMEDIATE ON ANY ERROR SEND TO aside SET k = input.k, v = input.v                |
      | 1            | own error arm     | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE |
      | 3            | ordinary route    | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              |
      | 3            | route's error arm | UNPARAMETRIZED TO other SET k = input.k, v = 10 / input.v FLUSH IMMEDIATE ON ANY ERROR SEND TO aside SET k = input.k, v = input.v                |
      | 3            | own error arm     | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE |

  @node_arm_changes_shared_relay
  Scenario Outline: An alteration delivers what a junction holds for its <way> into a relay another node's <outside_way> writes into too on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY outside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-node-arm.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT outside_ingress ON edge PATH '/outside';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR outside_source FROM outside_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO outside INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION upstream FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        <body>;
      CREATE JUNCTION outsider FROM outside
        <outside_body>;
      CREATE JUNCTION reader FROM aside UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO result;
      START;
      """
    When http payload is posted to host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"r-1","v":0}
      """
    And http payload is posted to host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"r-2","v":0}
      """
    And these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER JUNCTION upstream SET DETACHED;
      COMMIT;
      """
    Then within "90s" the relay subscription receives payloads
      """
      "k":"r-1"
      "k":"r-2"
      """
    And the background Plexus execution succeeds
    # The relay is open again for the node the change left alone.
    When http payload is posted to host "http-{{test_id}}-node-arm.example.com" path "/outside"
      """
      {"k":"o-1","v":0}
      """
    Then within "90s" the relay subscription receives payloads
      """
      "k":"o-1"
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size | way            | outside_way    | body                                                                                                                                             | outside_body                                                                                                                                     |
      | 1            | ordinary route | ordinary route | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              |
      | 1            | ordinary route | own error arm  | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE |
      | 1            | own error arm  | ordinary route | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              |
      | 1            | own error arm  | own error arm  | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE |
      | 3            | ordinary route | ordinary route | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              |
      | 3            | ordinary route | own error arm  | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE |
      | 3            | own error arm  | ordinary route | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE | UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE                                                                                              |
      | 3            | own error arm  | own error arm  | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE | FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE |

  # The change closes the relays in three steps: the one the first junction reads, the one between the
  # two junctions once the first has delivered, and the last one once the second has. The names sort
  # against the direction the rows flow in.
  @node_arm_changes_shared_relay
  Scenario Outline: An alteration delivers what two junctions in a row hold into relays other nodes write into too on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY outside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY further_outside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY further SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-node-arm.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT outside_ingress ON edge PATH '/outside';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR outside_source FROM outside_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO further_outside INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION z_first FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v TO other INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION a_second FROM aside COLLECT FOR 1h MAX BATCH SIZE 1MiB
        UNPARAMETRIZED TO further INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION outsider FROM outside UNPARAMETRIZED TO aside INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION further_outsider FROM further_outside
        UNPARAMETRIZED TO further INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION reader FROM further UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO result;
      START;
      """
    And client "alter owner" is connected to the leader node
    When http payload is posted to host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"r-1","v":0}
      """
    And http payload is posted to host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"r-2","v":0}
      """
    And client "alter owner" executes these Plexus commands
      """
      BEGIN;
      ALTER JUNCTION z_first SET DETACHED;
      """
    Then client "alter owner" transaction id is saved as placeholder "alter_transaction"
    When client "alter owner" begins executing these Plexus commands in the background
      """
      COMMIT;
      """
    Then within "90s" the relay subscription receives payloads
      """
      "k":"r-1"
      "k":"r-2"
      """
    And the background Plexus execution succeeds
    And transaction "{{alter_transaction}}" report step 1 eventually records planned quiesce "ENTITY_PAUSE", actual quiesce "ENTITY_PAUSE", execution "APPLIED", and outcomes "REQUESTED,CONFIRMED,RELEASED|REQUESTED,CONFIRMED,RELEASED|REQUESTED,CONFIRMED,RELEASED"
    When http payload is posted to host "http-{{test_id}}-node-arm.example.com" path "/outside"
      """
      {"k":"o-1","v":0}
      """
    Then within "90s" the relay subscription receives payloads
      """
      "k":"o-1"
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @node_arm_changes_retried_swap
  Scenario Outline: A retried swap of reingestor <up> and of <down>, which reads its own error arm, delivers what it holds on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-node-arm.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE REINGESTOR <up> FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        FILTER WHERE 10 / input.v > 0
        ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v
        TO other INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE REINGESTOR <down> FROM aside TO result INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "reingestor" "<down>" is saved as placeholder "swap_owner"
    # One node's swap replaces both reingestors, so both run there with every relay between them.
    When these Plexus commands are executed on the leader node
      """
      RELOCATE REINGESTOR <up>, RELAY incoming, RELAY aside, RELAY other, RELAY result ONTO NODE {{swap_owner}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given every entity swap in domain "{{domain}}" on node "{{swap_owner}}" fails while replacing reingestor "<down>"
    When these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER REINGESTOR <up> SET DETACHED;
      ALTER REINGESTOR <down> SET DETACHED;
      COMMIT;
      """
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    When http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"r-1","v":0}
      """
    # A retry holds relay incoming from before it stops the upstream reingestor until its swap ends,
    # so a row posted while this failing retry waits at its pause stays upstream, and once the retry
    # fails it reaches the reingestor the retry put back.
    Given the entity swap in domain "{{domain}}" on node "{{swap_owner}}" pauses while replacing reingestor "<down>"
    Then the entity swap in domain "{{domain}}" on node "{{swap_owner}}" reaches its replacement pause
    When http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"r-2","v":0}
      """
    And the entity swap in domain "{{domain}}" on node "{{swap_owner}}" is released from its replacement pause
    # The endpoint answers a post before its row reaches the reingestor. A row still upstream when
    # the retry that replaces the reingestor takes that hold goes to the replacement and rests in
    # the replacement's own one-hour collection. A reingestor counts a row as received when the row
    # leaves its collection, so the fault clears only once the old one has handed over both rows.
    Then node "{{swap_owner}}" observability metric "nervix_messages_total" with labels eventually equals 2
      """
      target_kind="REINGESTOR"
      target="<up>"
      direction="received"
      relay="incoming"
      """
    When entity swaps in domain "{{domain}}" on node "{{swap_owner}}" stop failing
    Then within "90s" the relay subscription receives payloads
      """
      "k":"r-1"
      "k":"r-2"
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size | up      | down    |
      | 1            | a_first | z_later |
      | 1            | z_first | a_later |
      | 3            | a_first | z_later |
      | 3            | z_first | a_later |

  @node_arm_changes_retried_processor_swap
  Scenario Outline: A retried swap of junction <up> and of <down>, which reads its own error arm, delivers what it holds on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-node-arm.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION <up> FROM incoming COLLECT FOR 1h MAX BATCH SIZE 1MiB
        FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED
        ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v
        TO other INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION <down> FROM aside UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "<down>" is saved as placeholder "swap_owner"
    # One node's swap replaces both junctions, so both run there with every relay between them.
    When these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION <up>, RELAY incoming, RELAY aside, RELAY other, RELAY result ONTO NODE {{swap_owner}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given every entity swap in domain "{{domain}}" on node "{{swap_owner}}" fails while replacing junction "<down>"
    When these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER JUNCTION <up> SET DETACHED, DROP COLLECT;
      ALTER JUNCTION <down> SET DETACHED;
      COMMIT;
      """
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    # The change is committed, so the node goes on applying it. Its next try waits here while rows
    # arrive at the junction the last failed try put back, which collects them for an hour.
    When runtime installation on node "{{swap_owner}}" is paused
    Then node "{{swap_owner}}" reaches its runtime installation pause
    When http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"r-1","v":0}
      """
    And http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"r-2","v":0}
      """
    # The endpoint answers a post before its row reaches the relay the junction reads. The junction
    # itself counts a row only once the row leaves its collection.
    Then node "{{swap_owner}}" observability metric "nervix_messages_total" with labels eventually equals 2
      """
      target_kind="RELAY"
      target="incoming"
      direction="received"
      relay="incoming"
      """
    When entity swaps in domain "{{domain}}" on node "{{swap_owner}}" stop failing
    And runtime installation on node "{{swap_owner}}" is released
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-1"
      "k":"r-2"
      """
    # The replacement collects nothing, so the row passes at once and the domain goes on.
    When http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"r-3","v":0}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"r-3"
      """
    And the relay subscription does not receive a payload within "2s"
    And within "60s" these Plexus commands complete on the leader node
      """
      STOP;
      """

    Examples:
      | cluster_size | up      | down    |
      | 1            | a_first | z_later |
      | 1            | z_first | a_later |
      | 3            | a_first | z_later |
      | 3            | z_first | a_later |

  # No row fits a Syslog message, whose facility is 23 at most, so the emitter hands every row to its
  # error arm once it flushes it. The arm keeps its records for the emitter's own FLUSH, but each is
  # larger than one batch, so it sends them one by one, at once. Between the record it sends and the
  # row the emitter hands over there is room for one more, so a relay that takes no record holds the
  # third row back in the emitter. A stopping emitter has five minutes to finish what it holds, far
  # longer than any step here waits.
  @node_arm_changes_retried_emitter_swap
  Scenario Outline: A retried swap of an emitter and of the reader of its error arm delivers what the emitter holds on <cluster_size> nodes
    Given schema change drain timeout is configured as "5m"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE SCHEMA log_line ( facility U8, severity U8, message STRING );
      CREATE SYSLOG CODEC log_codec TO SCHEMA log_line;
      CREATE SCHEMA refused ( k STRING, detail STRING );
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY aside SCHEMA refused UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-node-arm.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SYSLOG CLIENT collector CONFIG {
        'protocol' = 'udp', 'addr' = '{{syslog_ingest_addr}}'
      };
      CREATE SYSLOG COLLECTOR EMITTER writer FROM incoming
        TO collector MODE NO ACK RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING log_codec
        SET facility = CAST::< U8 >(input.v), severity = CAST::< U8 >(3), message = input.k
        FLUSH EACH 1h MAX BATCH SIZE 32KiB
        ON ANY ERROR SEND TO aside SET k = input.k, detail = repeat('x', 40000);
      CREATE JUNCTION reader FROM aside UNPARAMETRIZED
        TO result SET k = input.k, v = 0 FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "reader" is saved as placeholder "swap_owner"
    # One node's swap replaces both the emitter and the junction, so both run there with every relay
    # between them.
    When these Plexus commands are executed on the leader node
      """
      RELOCATE EMITTER writer, RELAY incoming, RELAY aside, RELAY result ONTO NODE {{swap_owner}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given every entity swap in domain "{{domain}}" on node "{{swap_owner}}" fails while replacing junction "reader"
    When these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER SYSLOG COLLECTOR EMITTER writer SET DETACHED, SET FLUSH IMMEDIATE;
      ALTER JUNCTION reader SET DETACHED;
      COMMIT;
      """
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    When runtime installation on node "{{swap_owner}}" is paused
    Then node "{{swap_owner}}" reaches its runtime installation pause
    When http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"e-1","v":99}
      """
    And http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"e-2","v":99}
      """
    And http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"e-3","v":99}
      """
    Then node "{{swap_owner}}" observability metric "nervix_messages_total" with labels eventually equals 3
      """
      target_kind="RELAY"
      target="incoming"
      direction="received"
      relay="incoming"
      """
    When entity swaps in domain "{{domain}}" on node "{{swap_owner}}" stop failing
    And runtime installation on node "{{swap_owner}}" is released
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"e-1"
      "k":"e-2"
      "k":"e-3"
      """
    # The replacement holds nothing back, so the row leaves at once and the domain goes on.
    When http payload is accepted within "30s" by node "{{swap_owner}}" with host "http-{{test_id}}-node-arm.example.com" path "/in"
      """
      {"k":"e-4","v":99}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "k":"e-4"
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
