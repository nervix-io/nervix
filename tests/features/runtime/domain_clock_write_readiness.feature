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

  @domain_clock_takeover
  @deloxide_stress_restore
  Scenario: A surviving node takes over the clock after a backup releases its domain
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "authority_domain"
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 10ms;
      START AT '2000-01-01T00:00:00Z' TIME RATE 4.0;
      """
    And domain clock progress for domain "{{domain}}" on node "node-2" is paused before delivery
    Then domain clock progress for domain "{{domain}}" on node "node-2" reaches the delivery pause within the authority observation budget
    When domain clock progress for domain "{{domain}}" on node "node-2" resumes
    Given the backup cut for domain "{{domain}}" will pause before its capture
    When the CLI begins backing up "domain {{domain}} --timeout 90s" from node "node-1" into "clock-after-release.nvxb" in the background
    Then the backup cut for domain "{{domain}}" has reached its pause
    When application health probes from node "node-1" to node "node-2" fail
    And application health probes from node "node-3" to node "node-2" fail
    Then node "node-1" eventually reports interconnect to "node-2" as "unavailable"
    When consensus connectivity for node "node-2" is blocked
    And gossip exchanges involving node "node-2" are blocked with a "5s" send delay
    And backup cut "{{domain}}" is held for 2 seconds and then released
    Then the background CLI backup finishes
    And the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    Given a clock session is opened on node "node-1"
    When the clock session attaches to the clock of domain "{{domain}}"
    Then within "8s" the clock session receives 2 increasing ticks for generation 1 with period "100ms" and time rate "4"
