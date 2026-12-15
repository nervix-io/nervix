Feature: A request that failed on the way is sent again when its link returns

  # A request one node sends another fails on the way when the connection under it breaks. The
  # node that sent it sends it again as soon as its connection to that member can carry the
  # request, instead of waiting out a pause that another setting paces. Each scenario breaks the
  # link under one request and sets that setting long, so only a resend on the link's return
  # completes the operation within the bound. These requests travel only between nodes, so each
  # scenario runs on three.

  Scenario: A subscription interest check whose link broke is asked again when the link returns
    Given the production sticky scheduler is configured
    And node-3 starts with control-plane-membership-interval = 30s
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id I64 );
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      START;
      """
    Then node "node-3" eventually reports interconnect to "node-2" as "connected"
    When the link to node "node-2" breaks under the next "subscription interest visibility check" sent to it
    And these Plexus commands are executed on node "node-3" while timing them
      """
      CREATE SUBSCRIPTION remote_events TO events;
      """
    Then the link to node "node-2" broke under a "subscription interest visibility check"
    And the last cluster operation completes within "10s"

  # The clock's authority sends its progress, so the pause is set long on node-2, which holds the
  # authority of this domain on three nodes; the last step proves the link to node-3 broke under
  # that progress. A receiver sends its attachment on the same setting, so it stays short there.
  Scenario: Clock progress whose link broke is delivered again when the link returns
    Given the production sticky scheduler is configured
    And node-2 starts with control-plane-domain-clock-progress-retry-interval = 30s
    And a 3 node nervix cluster is started
    And the active domain is "authority_domain"
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 1h SKEW 10ms;
      """
    And a clock session is opened on node "node-3"
    When the link to node "node-3" breaks under the next "domain clock progress" sent to it
    And these Plexus commands are executed on the leader node
      """
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    And the clock session attaches to the clock of domain "{{domain}}"
    Then the clock session is attached at generation 1 to a paced clock with period "1h", skew "10ms", logical origin "2000-01-01T00:00:00Z" and time rate "1"
    And within "10s" the clock session receives 1 increasing ticks for generation 1 with period "1h" and time rate "1"
    And the link to node "node-3" broke under a "domain clock progress"

  # A node reports its progress to the leader whenever its record advances. Both followers hold
  # their reports until each has applied everything the leader applied, and their revision replies
  # stay held, so the leader learns their progress from those reports alone. The link breaks under
  # node-3's report: only that report, sent again once the link returns, completes the statement
  # within the bound.
  @command_completion
  Scenario: A progress report whose link broke is sent again when the link returns
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And client "reports" is connected to node "node-1"
    And application progress reports from node "node-2" pause before sending
    And application progress reports from node "node-3" pause before sending
    And application revision responses from node "node-2" pause before responding
    And application revision responses from node "node-3" pause before responding
    When client "reports" begins executing these Plexus commands in the background
      """
      CREATE USER owed_report_admin WITH PASSWORD 'created-password';
      """
    Then within "30s" the application progress report pause on node "node-2" is reached
    And within "30s" the application progress report pause on node "node-3" is reached
    And within "20s" node "node-2" applied the authoritative revision node "node-1" applied
    And within "20s" node "node-3" applied the authoritative revision node "node-1" applied
    When the link to node "node-1" breaks under the next "application progress report" sent to it
    And application progress reports from node "node-3" are released
    Then within "10s" the link to node "node-1" broke under a "application progress report"
    When application progress reports from node "node-2" are released
    Then within "10s" the background Plexus execution succeeds after the release
    When application revision responses from node "node-2" are released
    And application revision responses from node "node-3" are released
    Then node "node-1" eventually observes a stable leader
