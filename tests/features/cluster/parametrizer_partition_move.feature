Feature: A branch that begins while its parametrizer partition moves

  # One node owns the parametrizer's only partition and alone decides which customers have a branch.
  # Draining that node copies what the partition knows to another node, commits the move, and only
  # then lets the other node decide. Every scenario holds the move between the copy and the commit,
  # so what a step sends there arrives when the copy is already made.
  #
  # Everything else of the graph runs on a third node, so the drain moves the partition alone. The
  # deduplicator keeps the payments a customer's branch has seen, so a repeated payment that passes
  # shows that the branch was lost.
  Background:
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA payment ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA seen_key ( seq I64 );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY by_tenant;
      CREATE VHOST edge moving-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR distinct_payments FROM payments
        DEDUPLICATE ON SCHEMA seen_key INHERIT seq MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    When these Plexus commands are executed on node "{{leader}}"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "relay" "payments" is saved as placeholder "before"
    And a node other than placeholder "before" is saved as placeholder "kept"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY payments ONTO NODE {{kept}} IGNORE PREFERENCES;
      RELOCATE RELAY unique_payments ONTO NODE {{kept}} IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR distinct_payments ONTO NODE {{kept}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION seen TO unique_payments;
      """
    And http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"warm","seq":1}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"warm" | "seq":1
      """
    And node "{{before}}" observability metric "nervix_branches" with labels eventually equals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """

  # The new owner counts its branches on from the copy. A second new customer therefore takes the
  # number the first one would have, had its branch begun at the old owner after the copy, and the
  # nodes no longer mistake one lifetime of the first customer's branch for the other.
  @ownership-state-handoff
  Scenario: A customer who first pays while the partition moves is remembered by its new owner
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE {{before}};
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","seq":1}
      """
    And the ownership handoff commit pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "seq":1
      """
    And node "{{before}}" observability metric "nervix_branches" with labels eventually equals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    When http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"globex","seq":1}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"globex" | "seq":1
      """
    When http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","seq":1}
      """
    Then the relay subscription does not receive a payload within "20s"
    And cluster observability metric "nervix_branches" with labels eventually totals 3
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """

  # The same steps with one difference: the customer's first payment arrives before the move.
  @ownership-state-handoff
  Scenario: A customer who first paid before the partition moved is remembered by its new owner
    When http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "seq":1
      """
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE {{before}};
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And node "{{before}}" observability metric "nervix_branches" with labels eventually equals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    When http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"globex","seq":1}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"globex" | "seq":1
      """
    When http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","seq":1}
      """
    Then the relay subscription does not receive a payload within "20s"
    And cluster observability metric "nervix_branches" with labels eventually totals 3
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """

  # Nobody decides about the partition's customers between the copy and the commit: what the old
  # owner decided there would be unknown to the new one. The payments wait at their entry point and
  # pass once the move ends, each of them once.
  @ownership-state-handoff
  Scenario: Payments of new and known customers wait while the partition moves and then pass once
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE {{before}};
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"warm","seq":2}
      """
    And http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","seq":1}
      """
    Then the relay subscription does not receive a payload within "5s"
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"warm" | "seq":2
      "tenant":"acme" | "seq":1
      """
    And the relay subscription does not receive a payload within "5s"
    And node "{{before}}" observability metric "nervix_branches" with labels eventually equals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """

  # Every node the partition could move to stops taking new units while the move is held, so its
  # commit is refused and the move is given up. The old owner decides again, and it has forgotten
  # nothing.
  @ownership-state-handoff
  Scenario: A customer who first pays during a move that is given up is remembered by the owner that stays
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE {{before}};
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","seq":1}
      """
    Then the relay subscription does not receive a payload within "5s"
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And the ownership handoff commit pause for domain "{{domain}}" is released
    Then the background Plexus execution fails with "schedule commit failed"
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "seq":1
      """
    When http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"globex","seq":1}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"globex" | "seq":1
      """
    When http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"warm","seq":1}
      """
    Then the relay subscription does not receive a payload within "20s"
    And node "{{before}}" observability metric "nervix_branches" with labels eventually equals 3
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """

  # The node that gives the partition away is told to stop while the move is held, and a payment
  # that came in through it waits for the move. The node saves what it holds before it ends, so its
  # save waits for that payment, and the payment waits until the node installed the partition's new
  # owner. A node that installs nothing any more once it saves never ends, and the step that waits
  # for its end fails.
  @ownership-state-handoff
  Scenario: A node that stops while its partition moves away passes on the payment that waits for the move
    When leadership is transferred to node "{{kept}}"
    And these Plexus commands are executed on node "{{kept}}"
      """
      CREATE SUBSCRIPTION seen_on_a_staying_node TO unique_payments;
      """
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE {{before}};
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When http payload is posted to node "{{before}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","seq":1}
      """
    Then the relay subscription does not receive a payload within "5s"
    When node "{{before}}" begins stopping
    Then node "{{before}}" is still saving or moving its units after "2s"
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "seq":1
      """
    When node "{{before}}" is stopped
    # The drain waits until every live node runs the new placement, and this one may have ended first.
    Then within "90s" the background Plexus execution reaches a terminal outcome
    When http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"globex","seq":1}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"globex" | "seq":1
      """
    When http payload is posted to node "{{kept}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","seq":1}
      """
    Then the relay subscription does not receive a payload within "20s"

  # The leader that moves the partition is told to stop while the move is held, and a payment waits
  # on the leader itself. The leader gives the move up, because its work for the cluster has ended,
  # and only the next leader can take the drain up again. The old owner decides again only once this
  # leader lifted its hold, and this leader's save waits for the payment, so it has to lift the hold
  # before it ends.
  #
  # The node that runs none of the domain's units leads. The cluster commits no other move of the
  # domain while the drain runs, so a leader with units of its own could not hand them over.
  @ownership-state-handoff
  Scenario: A leader that stops while it moves a partition gives the move up and passes on the payment that waits
    Then a node other than placeholders "before" and "kept" is saved as placeholder "leading"
    When leadership is transferred to node "{{leading}}"
    And these Plexus commands are executed on node "{{before}}"
      """
      CREATE SUBSCRIPTION seen_on_a_staying_node TO unique_payments;
      """
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE {{before}};
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When http payload is posted to node "{{leading}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","seq":1}
      """
    Then the relay subscription does not receive a payload within "5s"
    When node "{{leading}}" begins stopping
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "seq":1
      """
    When node "{{leading}}" is stopped
    Then node "{{leading}}" reports that its last shutdown finished cleanly
    And the background Plexus execution is discarded
    When http payload is posted to node "{{before}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"globex","seq":1}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"globex" | "seq":1
      """
    When http payload is posted to node "{{before}}" with host "moving-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"acme","seq":1}
      """
    Then the relay subscription does not receive a payload within "20s"
