Feature: Clock moves after a refused write

  Scenario Outline: A refused clock move recovers and clients read new ticks
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "refused_clock"
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 10ms;
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    And the next domain clock authority proposal of node "node-1" is rejected for lost leadership
    When node "node-1" records a departed clock owner for domain "{{domain}}"
    Then within "8s" node "node-1" records a live clock owner for domain "{{domain}}" after its refused proposal
    Given a clock session is opened on node "node-1"
    When the clock session attaches to the clock of domain "{{domain}}"
    Then within "8s" the clock session receives 2 increasing ticks for generation 1 with period "100ms" and time rate "1"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
