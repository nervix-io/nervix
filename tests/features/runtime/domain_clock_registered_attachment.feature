Feature: A receiver attaches once to a clock authority that has not installed its clock yet

  # Every node that runs part of a paced domain attaches to the node producing the domain's ticks,
  # its clock authority. A receiver can apply the committed clock before the authority does. The
  # authority then remembers the receiver's request and accepts it when it installs the clock, so
  # the receiver asks once and its first tick follows the installation. Each scenario holds the
  # authority just before it installs the clock and counts the progress requests the receiver
  # completes meanwhile: one asked again on a timer would count five times a second.

  @domain_clock_registered_attachment
  Scenario Outline: A receiver asks once and receives its first tick when the authority installs the clock on a cluster of <cluster_size>
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    # On three nodes node-2 holds the clock authority of this domain, so node-3 receives its ticks.
    And the active domain is "authority_domain"
    And the clock authority of domain "{{domain}}" holds its installation of the domain's clock
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 10ms;
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    Then within "30s" the clock authority of domain "{{domain}}" reaches its held installation
    Given a clock session is opened on node "<receiver>"
    When the clock session attaches to the clock of domain "{{domain}}"
    Then the clock session is attached at generation 1 to a paced clock with period "100ms", skew "10ms", logical origin "2000-01-01T00:00:00Z" and time rate "1"
    And node "<receiver>" completes at most 2 progress requests in the next "3s"
    When the clock authority of domain "{{domain}}" installs the domain's clock
    Then within "5s" the clock session receives 1 increasing ticks for generation 1 with period "100ms" and time rate "1"
    And the first tick followed the clock authority's installation within "5s"

    Examples:
      | cluster_size | receiver |
      | 1            | node-1   |
      | 3            | node-3   |
