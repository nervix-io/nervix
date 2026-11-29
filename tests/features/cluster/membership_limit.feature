Feature: Membership limit

  A cluster has at most as many members as one gossip digest describes when each has the longest
  name and the largest gossip address, 316 of them. These scenarios lower that limit, so a few nodes
  reach it. A node that would be one too many is refused as it joins, naming the limit, and the
  cluster keeps running with the members it has.

  Scenario: A node beyond the largest membership is refused naming it, and the cluster keeps running
    Given the largest membership is 3 members
    And a 3 node nervix cluster is started
    When node "node-4" attempts to join
    Then node "node-4" refused to join because "the cluster already has its largest membership of 3 members"
    And node "node-1" eventually reports raft voters "node-1,node-2,node-3"
    And node "node-1" eventually observes a stable leader

  Scenario: Nodes join until the membership is full, and the next one is refused
    Given the largest membership is 3 members
    And a 2 node nervix cluster is started
    And node "node-3" has joined the cluster
    When node "node-4" attempts to join
    Then node "node-4" refused to join because "the cluster already has its largest membership of 3 members"
    And node "node-1" eventually reports raft voters "node-1,node-2,node-3"
    And node "node-1" eventually observes a stable leader
