Feature: Storage keys
  Every node reads the operator's key document: single keys, dictionary entries and derivation
  roots with immutable generations and an active one, and a separate metadata secret. Nodes given
  the same document derive the same keys and lookup tokens. A malformed replacement keeps the
  adopted keys, a missing source drops them once the next check confirms it, a valid document
  replaces an unavailable one, and no secret appears in what a node reports.

  Scenario Outline: Every node of a cluster of <cluster_size> derives the same keys and tokens from one document
    Given a storage key document "keys" with scope "acme-prod"
    And every node reads storage keys from document "keys"
    And a <cluster_size> node nervix cluster is started
    Then node "node-<cluster_size>" observability metric "nervix_storage_keys_state" with labels eventually equals 1
      """
      state="adopted"
      """
    And node "node-1" observability metric "nervix_storage_keys_entries" with labels eventually equals 1
      """
      kind="dictionary"
      """
    And every node derives the same wrapping key and lookup token for root "customers" and customer 42
    And no node derives customer 42's wrapping key or lookup token for customer 43
    And a data key node "node-1" wraps under dictionary entry "billing-default" unwraps on every node
    And no secret of storage key document "keys" appears in any node's metrics

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A cluster of <cluster_size> keeps its keys through a malformed replacement and drops them when the source goes away
    Given a storage key document "keys" with scope "acme-prod"
    And every node reads storage keys from document "keys"
    And a <cluster_size> node nervix cluster is started
    Then node "node-<cluster_size>" observability metric "nervix_storage_keys_state" with labels eventually equals 1
      """
      state="adopted"
      """
    When storage key document "keys" is half written
    Then node "node-<cluster_size>" observability metric "nervix_storage_keys_state" with labels eventually equals 1
      """
      state="kept"
      """
    And node "node-<cluster_size>" observability metric "nervix_storage_keys_reload_failures_total" with labels eventually reaches at least 1
      """
      class="invalid_material"
      """
    And node "node-<cluster_size>" can use dictionary entry "billing-default"
    When storage key document "keys" is written whole again
    Then node "node-<cluster_size>" observability metric "nervix_storage_keys_state" with labels eventually equals 1
      """
      state="adopted"
      """
    When the secret of dictionary entry "billing-default" in storage key document "keys" is removed
    Then within "60s" node "node-<cluster_size>" cannot use dictionary entry "billing-default" because it is "source_unreachable"
    And node "node-<cluster_size>" can use root "customers"
    When the secret of dictionary entry "billing-default" in storage key document "keys" is restored
    Then within "60s" node "node-<cluster_size>" can use dictionary entry "billing-default"
    When storage key document "keys" is written without dictionary entry "billing-default"
    Then within "60s" node "node-<cluster_size>" cannot use dictionary entry "billing-default" because it is "not_configured"
    And node "node-<cluster_size>" can use root "customers"
    And node "node-<cluster_size>" observability metric "nervix_storage_keys_entries" with labels eventually equals 0
      """
      kind="dictionary"
      """
    When storage key document "keys" is written whole again
    Then within "60s" node "node-<cluster_size>" can use dictionary entry "billing-default"
    When storage key document "keys" is removed
    Then node "node-<cluster_size>" observability metric "nervix_storage_keys_state" with labels eventually equals 1
      """
      state="unavailable"
      """
    And node "node-<cluster_size>" cannot use root "customers" because it is "source_unreachable"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A cluster of <cluster_size> starts without its key document and adopts it once it appears
    Given storage key document "keys" will be written later with scope "acme-prod"
    And every node reads storage keys from document "keys"
    And a <cluster_size> node nervix cluster is started
    Then node "node-<cluster_size>" observability metric "nervix_storage_keys_state" with labels eventually equals 1
      """
      state="unavailable"
      """
    And node "node-<cluster_size>" cannot use root "customers" because it is "source_unreachable"
    When storage key document "keys" is written whole again
    Then node "node-<cluster_size>" observability metric "nervix_storage_keys_state" with labels eventually equals 1
      """
      state="adopted"
      """
    And every node derives the same wrapping key and lookup token for root "customers" and customer 7

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
