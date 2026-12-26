Feature: A planned move's gate and handoff requests are sent again when their link returns

  # A planned move needs its coordinator, the leader, to send a few requests to the nodes the move
  # involves: close your gate for this move, confirm the state you hold for it, and open your gate
  # again. When one of them fails on the way because the connection under it broke, the leader
  # sends it again as soon as its connection to that node can carry it. Each scenario breaks the
  # link under one of these requests to the move's former owner, so only a resend on the link's
  # return completes the move well within the bound. These requests travel only between nodes, so
  # each scenario runs on three.

  Scenario Outline: A planned move whose <request> broke on the way completes when the link returns
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA moved_event ( seq I64 );
      CREATE RELAY moved_input SCHEMA moved_event UNPARAMETRIZED;
      CREATE RELAY moved_output SCHEMA moved_event UNPARAMETRIZED;
      CREATE JUNCTION moved_route FROM moved_input UNPARAMETRIZED
        TO moved_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-1;
      UNCORDON NODE node-3;
      """
    Then within "30s" node "node-1" eventually reports scheduled "junction" "moved_route" owner "node-2"
    And node "node-1" eventually reports interconnect to "node-2" as "connected"
    When the link to node "node-2" breaks under the next "<request>" sent to it
    And these Plexus commands are executed on node "node-1" while timing them
      """
      RELOCATE JUNCTION moved_route ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then the link to node "node-2" broke under a "<request>"
    And the last cluster operation completes within "20s"
    And within "30s" node "node-1" eventually reports scheduled "junction" "moved_route" owner "node-3"

    Examples:
      | request                        |
      | entity gate engagement         |
      | ownership handoff confirmation |
      | entity gate release            |
