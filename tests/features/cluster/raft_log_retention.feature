Feature: Raft log retention acts when the log changes

  A node keeps its Raft log inside its byte bounds as soon as the log changes. A snapshot follows the
  appended bytes crossing the snapshot byte threshold, and a purge follows the snapshot, with no
  periodic check between them. A command that finds the retained log above its cap waits only until
  a purge makes room, and is refused once its admission timeout passes without room.

  Scenario Outline: A snapshot and a purge follow the log crossing its byte threshold on a cluster of <cluster_size>
    Given node-1 starts with raft-snapshot-byte-threshold = 16KiB
    And node-1 starts with raft-covered-log-bytes-retained = 4KiB
    And a <cluster_size> node nervix cluster is started
    And node "node-1" raft log retention is saved
    When 120 domains named "byte_threshold" are created on the leader node
    Then within "30s" node "node-1" has snapshotted and purged its raft log beyond its saved retention
    And node "node-1" wakes its raft log retention no more over "6s" of idle

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Commands are answered promptly while a small retained-log cap is reclaimed on a cluster of <cluster_size>
    Given node-1 starts with raft-snapshot-byte-threshold = 16KiB
    And node-2 starts with raft-snapshot-byte-threshold = 16KiB
    And node-3 starts with raft-snapshot-byte-threshold = 16KiB
    And node-1 starts with raft-covered-log-bytes-retained = 4KiB
    And node-2 starts with raft-covered-log-bytes-retained = 4KiB
    And node-3 starts with raft-covered-log-bytes-retained = 4KiB
    And node-1 starts with raft-retained-log-cap = 48KiB
    And node-2 starts with raft-retained-log-cap = 48KiB
    And node-3 starts with raft-retained-log-cap = 48KiB
    And a <cluster_size> node nervix cluster is started
    When 300 domains named "capped_log" are created on the leader node, each within "10s"
    Then within "60s" every node has applied 300 domains named "capped_log"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A command is refused when a retained log that cannot be reclaimed stays above its cap for the admission timeout on a cluster of <cluster_size>
    Given node-1 starts with raft-snapshot-byte-threshold = 1GiB
    And node-2 starts with raft-snapshot-byte-threshold = 1GiB
    And node-3 starts with raft-snapshot-byte-threshold = 1GiB
    And node-1 starts with raft-snapshot-entry-threshold = 100000
    And node-2 starts with raft-snapshot-entry-threshold = 100000
    And node-3 starts with raft-snapshot-entry-threshold = 100000
    And node-1 starts with raft-retained-log-cap = 32KiB
    And node-2 starts with raft-retained-log-cap = 32KiB
    And node-3 starts with raft-retained-log-cap = 32KiB
    And node-1 starts with raft-retention-admission-timeout = 2s
    And node-2 starts with raft-retention-admission-timeout = 2s
    And node-3 starts with raft-retention-admission-timeout = 2s
    And a <cluster_size> node nervix cluster is started
    When at most 200 domains named "saturated_log" are created on the leader node until one is refused
    Then the refused domain creation found the retained raft log above its 32768-byte cap for "2s"
    And the refused domain creation was answered after at least "2s" and within "30s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
