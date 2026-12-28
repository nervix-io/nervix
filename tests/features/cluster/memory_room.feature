@memory_room
Feature: Every server names its memory and shows how much room it has
  A server names its RAM once and says how much there is. It also shows how much of it is room now,
  and which limit leaves the least: Data, the RAM Linux reports as available, or a container's limit.
  Each reading says which run of the server took it and when. A graphics card has a name of its own
  that stays when the driver lists the cards in another order, and a chip that uses the server's RAM
  adds no second memory.

  Scenario Outline: Every server shows its RAM and its room on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    When this Plexus command is sent without a domain to a follower or the only node
      """
      SHOW NODES FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /nodes/0/name = "node-1"
      /nodes/0/record/physical_memory/0/id = "host"
      /nodes/<last_index>/name = "node-<cluster_size>"
      /nodes/<last_index>/record/physical_memory/0/id = "host"
      """
    And every node shows the memory of every node as its current run reads it when asked

    Examples:
      | cluster_size | last_index |
      | 1            | 0          |
      | 3            | 2          |

  Scenario Outline: The tightest limit that is known sets the room on a cluster of <cluster_size>
    Given every node starts with execution-data-memory-bytes = 4GiB
    And the server of node "node-<cluster_size>" has 64GiB of RAM with 40GiB available
    And node "node-<cluster_size>" runs in control group "/orders/server" with these figures
      | group          | limit | used | file cache |
      | /orders/server | 8GiB  | 2GiB | 1GiB       |
      | /orders        | 16GiB | 9GiB | 1GiB       |
    And a <cluster_size> node nervix cluster is started
    # Data leaves 4 GiB. The server's group leaves 7 GiB, the group around it 8 GiB, and its RAM 40.
    Then every node eventually describes node "node-<cluster_size>" with "memory room: 4294967296 limited by data"
    And every node eventually describes node "node-<cluster_size>" with "host: 68719476736"
    And node "node-<cluster_size>" observability metric "nervix_physical_memory_room_bytes" with labels eventually equals 4294967296
      """
      physical_node_id="node-<cluster_size>"
      memory="host"
      bound="data"
      coverage="complete"
      """
    And node "node-<cluster_size>" observability metric "nervix_physical_memory_capacity_bytes" with labels eventually equals 68719476736
      """
      physical_node_id="node-<cluster_size>"
      memory_class="host"
      """
    # The server's group now leaves 2 GiB, and the group around it 1.5 GiB.
    When node "node-<cluster_size>" runs in control group "/orders/server" with these figures
      | group          | limit | used  | file cache |
      | /orders/server | 8GiB  | 7GiB  | 1GiB       |
      | /orders        | 16GiB | 15GiB | 512MiB     |
    Then every node eventually describes node "node-<cluster_size>" with 'memory room: 1610612736 limited by control group "/orders"'
    And every node eventually describes node "node-<cluster_size>" with 'control group "/orders": room=1610612736 limit=17179869184 used=16106127360 file-cache=536870912 (reported by cgroup v2)'
    When this Plexus command is sent without a domain to a follower or the only node
      """
      SHOW NODES FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /nodes/<last_index>/name = "node-<cluster_size>"
      /nodes/<last_index>/record/physical_memory = [{"id": "host", "class": "host", "total_bytes": 68719476736}]
      /nodes/<last_index>/memory/Reported/room = {"bytes": 1610612736, "bound": {"ControlGroup": {"hierarchy": "Unified", "path": "/orders"}}, "missing": []}
      /nodes/<last_index>/memory/Reported/available_ram_bytes = {"Value": 42949672960}
      /nodes/<last_index>/memory/Reported/control_groups/Value/0/group/path = "/orders/server"
      /nodes/<last_index>/memory/Reported/control_groups/Value/0/room_bytes = 2147483648
      /nodes/<last_index>/memory/Reported/control_groups/Value/1/file_cache_bytes = {"Value": 536870912}
      """
    And node "node-<cluster_size>" observability metric "nervix_physical_memory_room_bytes" with labels eventually equals 1610612736
      """
      bound="control_group"
      coverage="complete"
      """
    And node "node-<cluster_size>" observability metric "nervix_physical_memory_file_cache_bytes" with labels eventually equals 536870912
      """
      memory="host"
      """
    # Nothing tells what the outer group leaves, so the room is what the known limits leave.
    When node "node-<cluster_size>" runs in control group "/orders/server" with these figures
      | group          | limit | used       | file cache |
      | /orders/server | 8GiB  | 7GiB       | 1GiB       |
      | /orders        | 16GiB | unreadable | 512MiB     |
    Then every node eventually describes node "node-<cluster_size>" with 'memory room: 2147483648 limited by control group "/orders/server" (incomplete)'
    And every node eventually describes node "node-<cluster_size>" with 'not read: usage of control group "/orders": the operating system refused the read'
    And node "node-<cluster_size>" observability metric "nervix_physical_memory_room_bytes" with labels eventually equals 2147483648
      """
      bound="control_group"
      coverage="partial"
      """
    And node "node-<cluster_size>" observability metric "nervix_physical_memory_room_bytes" with labels is eventually absent
      """
      coverage="complete"
      """
    And node "node-<cluster_size>" observability metric "nervix_physical_memory_measurement_state" with labels eventually equals 1
      """
      bound="control_group"
      state="unknown"
      """

    Examples:
      | cluster_size | last_index |
      | 1            | 0          |
      | 3            | 2          |

  Scenario Outline: The available RAM sets the room when it is the least on a cluster of <cluster_size>
    Given every node starts with execution-data-memory-bytes = 4GiB
    And the server of node "node-<cluster_size>" has 64GiB of RAM with 1GiB available
    And a <cluster_size> node nervix cluster is started
    Then every node eventually describes node "node-<cluster_size>" with "memory room: 1073741824 limited by available RAM"
    And every node eventually describes node "node-<cluster_size>" with "control groups: no limit (reported by the operating system)"
    And node "node-<cluster_size>" observability metric "nervix_physical_memory_room_bytes" with labels eventually equals 1073741824
      """
      bound="available_ram"
      coverage="complete"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A server whose system reports no memory still shows what Data leaves on a cluster of <cluster_size>
    Given every node starts with execution-data-memory-bytes = 4GiB
    And node "node-<cluster_size>" reports no memory
    And node-<cluster_size> starts with node-memory-limit = 8GiB
    And a <cluster_size> node nervix cluster is started
    Then every node eventually describes node "node-<cluster_size>" with "host: size not reported by the operating system"
    And every node eventually describes node "node-<cluster_size>" with "memory room: 4294967296 limited by data (incomplete)"
    And every node eventually describes node "node-<cluster_size>" with "not read: available RAM: the operating system does not report it"
    And every node eventually describes node "node-<cluster_size>" with "not read: control-group limits: the operating system does not report it"
    And node "node-<cluster_size>" observability metric "nervix_physical_memory_room_bytes" with labels eventually equals 4294967296
      """
      bound="data"
      coverage="partial"
      """
    And node "node-<cluster_size>" observability metric "nervix_physical_memory_measurement_state" with labels eventually equals 1
      """
      bound="available_ram"
      state="unknown"
      """
    And node "node-<cluster_size>" observability metric "nervix_physical_memory_capacity_bytes" with labels is eventually absent
      """
      memory="host"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Each server's figures are its own
    Given every node starts with execution-data-memory-bytes = 4GiB
    And the server of node "node-1" has 32GiB of RAM with 1GiB available
    And the server of node "node-2" has 64GiB of RAM with 2GiB available
    And the server of node "node-3" has 128GiB of RAM with 3GiB available
    And a 3 node nervix cluster is started
    Then every node eventually describes node "node-1" with "memory room: 1073741824 limited by available RAM"
    And every node eventually describes node "node-2" with "memory room: 2147483648 limited by available RAM"
    And every node eventually describes node "node-3" with "memory room: 3221225472 limited by available RAM"
    And node "node-1" observability metric "nervix_physical_memory_capacity_bytes" with labels eventually equals 34359738368
      """
      physical_node_id="node-1"
      """
    And node "node-2" observability metric "nervix_physical_memory_capacity_bytes" with labels eventually equals 68719476736
      """
      physical_node_id="node-2"
      """
    And node "node-3" observability metric "nervix_physical_memory_capacity_bytes" with labels eventually equals 137438953472
      """
      physical_node_id="node-3"
      """
    And every node shows the memory of every node as its current run reads it when asked

  Scenario Outline: A card keeps its name when the driver lists the cards in another order on a cluster of <cluster_size>
    Given the server of node "node-<cluster_size>" has 64GiB of RAM with 40GiB available
    And node "node-<cluster_size>" has these GPUs
      | identifier                               | model         | memory           |
      | GPU-00000000-0000-0000-0000-00000000000a | Scenario GPU  | 24GiB            |
      | GPU-00000000-0000-0000-0000-00000000000b | Scenario GPU  | 24GiB            |
      | GPU-00000000-0000-0000-0000-00000000000c | Scenario Chip | the server's RAM |
      | GPU-00000000-0000-0000-0000-00000000000d | Scenario GPU  | 40GiB            |
    And GPU "GPU-00000000-0000-0000-0000-00000000000d" of node "node-<cluster_size>" is divided into these partitions
      | identifier                               | GPU instance | memory |
      | MIG-00000000-0000-0000-0000-000000000001 | 1            | 20GiB  |
      | MIG-00000000-0000-0000-0000-000000000002 | 1            | 20GiB  |
      | MIG-00000000-0000-0000-0000-000000000003 | 9            | 5GiB   |
    And a <cluster_size> node nervix cluster is started
    When this Plexus command is sent without a domain to a follower or the only node
      """
      SHOW NODES FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /nodes/<last_index>/name = "node-<cluster_size>"
      /nodes/<last_index>/record/physical_memory/0 = {"id": "host", "class": "host", "total_bytes": 68719476736}
      /nodes/<last_index>/record/physical_memory/1 = {"id": "GPU-00000000-0000-0000-0000-00000000000a", "class": "gpu", "total_bytes": 25769803776}
      /nodes/<last_index>/record/physical_memory/2 = {"id": "GPU-00000000-0000-0000-0000-00000000000b", "class": "gpu", "total_bytes": 25769803776}
      /nodes/<last_index>/record/physical_memory/3 = {"id": "GPU-00000000-0000-0000-0000-00000000000d/gi1", "class": "gpu", "total_bytes": 21474836480}
      /nodes/<last_index>/record/physical_memory/4 = {"id": "GPU-00000000-0000-0000-0000-00000000000d/gi9", "class": "gpu", "total_bytes": 5368709120}
      """
    And every node eventually describes node "node-<cluster_size>" with "GPU-00000000-0000-0000-0000-00000000000a (Scenario GPU): 25769803776, room not measured"
    And every node eventually describes node "node-<cluster_size>" with "GPU-00000000-0000-0000-0000-00000000000c (Scenario Chip): uses host"
    And node "node-<cluster_size>" observability metric "nervix_physical_memory_capacity_bytes" with labels eventually equals 21474836480
      """
      memory_class="gpu"
      memory="GPU-00000000-0000-0000-0000-00000000000d/gi1"
      """
    When node "node-<cluster_size>" is stopped
    Given node "node-<cluster_size>" has these GPUs
      | identifier                               | model         | memory           |
      | GPU-00000000-0000-0000-0000-00000000000e | Scenario GPU  | 12GiB            |
      | GPU-00000000-0000-0000-0000-00000000000c | Scenario Chip | the server's RAM |
      | GPU-00000000-0000-0000-0000-00000000000b | Scenario GPU  | 24GiB            |
      | GPU-00000000-0000-0000-0000-00000000000a | Scenario GPU  | 24GiB            |
    When node "node-<cluster_size>" is started
    Then every node eventually describes node "node-<cluster_size>" with "GPU-00000000-0000-0000-0000-00000000000e (Scenario GPU): 12884901888, room not measured"
    And every node eventually describes node "node-<cluster_size>" with "GPU-00000000-0000-0000-0000-00000000000a (Scenario GPU): 25769803776, room not measured"
    And every node shows the memory of every node as its current run reads it when asked
    When this Plexus command is sent without a domain to a follower or the only node
      """
      SHOW NODES FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /nodes/<last_index>/record/physical_memory = [{"id": "host", "class": "host", "total_bytes": 68719476736}, {"id": "GPU-00000000-0000-0000-0000-00000000000e", "class": "gpu", "total_bytes": 12884901888}, {"id": "GPU-00000000-0000-0000-0000-00000000000b", "class": "gpu", "total_bytes": 25769803776}, {"id": "GPU-00000000-0000-0000-0000-00000000000a", "class": "gpu", "total_bytes": 25769803776}]
      """
    # A container that is given one card sees that card alone, first in its list.
    When node "node-<cluster_size>" is stopped
    Given node "node-<cluster_size>" has these GPUs
      | identifier                               | model        | memory |
      | GPU-00000000-0000-0000-0000-00000000000b | Scenario GPU | 24GiB  |
    When node "node-<cluster_size>" is started
    Then every node eventually describes node "node-<cluster_size>" with "gpu.count: 1"
    When this Plexus command is sent without a domain to a follower or the only node
      """
      SHOW NODES FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /nodes/<last_index>/record/physical_memory = [{"id": "host", "class": "host", "total_bytes": 68719476736}, {"id": "GPU-00000000-0000-0000-0000-00000000000b", "class": "gpu", "total_bytes": 25769803776}]
      """

    Examples:
      | cluster_size | last_index |
      | 1            | 0          |
      | 3            | 2          |
