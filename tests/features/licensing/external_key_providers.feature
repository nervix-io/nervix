Feature: Each external key provider is licensed on its own
  Storage encryption can keep its wrapping keys in an outside key service instead of the node's own
  local keys: HashiCorp Vault, AWS KMS, Google Cloud KMS or Azure Key Vault. A license grants each
  of these four providers on its own, as an add-on beside storage.encryption, so a customer can
  have Vault without Azure Key Vault. Every provider is disabled unless a license enables it.
  DESCRIBE LICENSE shows every provider on every node: enabled, disabled, or permitted until the
  end of its removal grace. Taking one provider away starts a grace for that provider alone: the
  others keep their own state, and a later removal never moves a deadline that is already running.
  A restart, a leader change or a lost licensing service changes no grant, a release or a transfer
  of the activation keeps every enabled provider for its grace, and the expiry of an ephemeral
  activation ends every provider at once.

  Scenario Outline: A license grants each external key provider on its own, and an unreachable licensing service never takes one away on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "storage.encryption"
    And the licensing service enables the capability "storage.encryption.vault"
    And the licensing service enables the capability "storage.encryption.azure_key_vault"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      capability storage.encryption: enabled
      capability storage.encryption.vault: enabled
      capability storage.encryption.aws_kms: disabled
      capability storage.encryption.google_kms: disabled
      capability storage.encryption.azure_key_vault: enabled
      transitions active: 0
      """
    And the current leader node is saved as placeholder "licensing_leader"
    When the licensing service becomes unreachable
    And the licensing service disables the capability "storage.encryption.vault"
    And the cluster licensing clock passes the "overdue" deadline
    Then every node eventually describes this license without a selected domain
      """
      policy: licensed_overdue
      capability storage.encryption: enabled
      capability storage.encryption.vault: enabled
      capability storage.encryption.azure_key_vault: enabled
      transitions active: 0
      """
    And the cluster licensing time is saved as placeholder "during_outage"
    When the licensing service becomes reachable
    And the licensing service clock catches up with the cluster
    And these Plexus commands are executed through the client on node "{{licensing_leader}}"
      """
      REFRESH LICENSE;
      """
    Then every node permits the capability "storage.encryption.vault" for a full grace that began after placeholder "during_outage", saved as placeholder "grace"
    And every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      capability storage.encryption.azure_key_vault: enabled
      transitions active: 1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A removed provider keeps its own deadline while later removals start theirs on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "licensing.dummy"
    And the licensing service enables the capability "storage.encryption"
    And the licensing service enables the capability "storage.encryption.vault"
    And the licensing service enables the capability "storage.encryption.aws_kms"
    And the licensing service enables the capability "storage.encryption.google_kms"
    And the licensing service enables the capability "storage.encryption.azure_key_vault"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability licensing.dummy: enabled
      capability storage.encryption: enabled
      capability storage.encryption.vault: enabled
      capability storage.encryption.aws_kms: enabled
      capability storage.encryption.google_kms: enabled
      capability storage.encryption.azure_key_vault: enabled
      """
    And the cluster licensing time is saved as placeholder "before_vault"
    When the licensing service disables the capability "storage.encryption.vault"
    Then every node permits the capability "storage.encryption.vault" for a full grace that began after placeholder "before_vault", saved as placeholder "vault_grace"
    And every node eventually describes this license without a selected domain
      """
      capability licensing.dummy: enabled
      capability storage.encryption: enabled
      capability storage.encryption.aws_kms: enabled
      capability storage.encryption.google_kms: enabled
      capability storage.encryption.azure_key_vault: enabled
      transitions active: 1
      """
    When the cluster licensing clock moves 60 seconds ahead
    And the licensing service clock catches up with the cluster
    And the cluster licensing time is saved as placeholder "before_cloud_providers"
    And the licensing service disables these capabilities in one change
      | capability                         |
      | storage.encryption.google_kms      |
      | storage.encryption.azure_key_vault |
    Then every node permits these capabilities under one transition for a full grace that began after placeholder "before_cloud_providers", saved as placeholder "cloud_grace"
      | capability                         |
      | storage.encryption.google_kms      |
      | storage.encryption.azure_key_vault |
    And every node permits the capability "storage.encryption.vault" until the committed deadline of placeholder "vault_grace"
    And every node eventually describes this license without a selected domain
      """
      capability licensing.dummy: enabled
      capability storage.encryption: enabled
      capability storage.encryption.aws_kms: enabled
      transitions active: 2
      """
    When the cluster licensing clock passes the deadline of placeholder "vault_grace"
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      capability storage.encryption.vault: disabled
      capability storage.encryption.aws_kms: enabled
      transitions active: 1
      """
    And every node permits the capability "storage.encryption.google_kms" until the committed deadline of placeholder "cloud_grace"
    And every node permits the capability "storage.encryption.azure_key_vault" until the committed deadline of placeholder "cloud_grace"
    When the cluster licensing clock passes the deadline of placeholder "cloud_grace"
    Then every node eventually describes this license without a selected domain
      """
      capability licensing.dummy: enabled
      capability storage.encryption: enabled
      capability storage.encryption.vault: disabled
      capability storage.encryption.aws_kms: enabled
      capability storage.encryption.google_kms: disabled
      capability storage.encryption.azure_key_vault: disabled
      transitions active: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Enabling a removed provider again ends only its grace, and a removal without grace takes a provider away at once on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "storage.encryption"
    And the licensing service enables the capability "storage.encryption.aws_kms"
    And the licensing service enables the capability "storage.encryption.google_kms"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      capability storage.encryption.aws_kms: enabled
      capability storage.encryption.google_kms: enabled
      """
    And the cluster licensing time is saved as placeholder "before_removal"
    When the licensing service disables the capability "storage.encryption.aws_kms"
    Then every node permits the capability "storage.encryption.aws_kms" for a full grace that began after placeholder "before_removal", saved as placeholder "grace"
    When the licensing service enables the capability "storage.encryption.aws_kms"
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      capability storage.encryption.aws_kms: enabled
      capability storage.encryption.google_kms: enabled
      transitions active: 0
      """
    And every node holds no transition of the capability "storage.encryption.aws_kms"
    When the licensing service grants 0 seconds of grace when a capability is removed
    And the licensing service disables the capability "storage.encryption.google_kms"
    Then every node records the removal of the capability "storage.encryption.google_kms" without grace
    And every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      capability storage.encryption.aws_kms: enabled
      capability storage.encryption.google_kms: disabled
      transitions active: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A restart and a release keep each provider's own deadline on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "storage.encryption"
    And the licensing service enables the capability "storage.encryption.vault"
    And the licensing service enables the capability "storage.encryption.google_kms"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      capability storage.encryption.vault: enabled
      capability storage.encryption.google_kms: enabled
      """
    And the cluster licensing time is saved as placeholder "before_removal"
    When the licensing service disables the capability "storage.encryption.vault"
    Then every node permits the capability "storage.encryption.vault" for a full grace that began after placeholder "before_removal", saved as placeholder "vault_grace"
    When the cluster is restarted
    Then every node permits the capability "storage.encryption.vault" until the committed deadline of placeholder "vault_grace"
    And every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      capability storage.encryption.google_kms: enabled
      transitions active: 1
      """
    When the cluster licensing clock moves 60 seconds ahead
    And the licensing service clock catches up with the cluster
    And these Plexus commands are executed on the leader node
      """
      RELEASE LICENSE;
      """
    Then every node permits the capability "storage.encryption" until the grace of the release ends
    And every node permits the capability "storage.encryption.google_kms" until the grace of the release ends
    And every node permits the capability "storage.encryption.vault" until the committed deadline of placeholder "vault_grace"
    When both licensing clocks pass the "grants_until" deadline
    Then every node eventually describes this license without a selected domain
      """
      mode: free
      capability storage.encryption: disabled
      capability storage.encryption.vault: disabled
      capability storage.encryption.google_kms: disabled
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A leader change keeps the deadline of a removed provider on every node
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "storage.encryption"
    And the licensing service enables the capability "storage.encryption.azure_key_vault"
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      capability storage.encryption.azure_key_vault: enabled
      """
    And the cluster licensing time is saved as placeholder "before_removal"
    When the licensing service disables the capability "storage.encryption.azure_key_vault"
    Then every node permits the capability "storage.encryption.azure_key_vault" for a full grace that began after placeholder "before_removal", saved as placeholder "grace"
    And the current leader node is saved as placeholder "grace_leader"
    And a node other than placeholder "grace_leader" is saved as placeholder "grace_successor"
    When leadership is transferred from node "{{grace_leader}}" to node "{{grace_successor}}"
    Then every node permits the capability "storage.encryption.azure_key_vault" until the committed deadline of placeholder "grace"
    And every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      transitions active: 1
      """

  Scenario Outline: A transferred activation keeps every enabled provider for one grace on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "storage.encryption"
    And the licensing service enables the capability "storage.encryption.vault"
    And the licensing service enables the capability "storage.encryption.aws_kms"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      capability storage.encryption.vault: enabled
      capability storage.encryption.aws_kms: enabled
      capability storage.encryption.google_kms: disabled
      """
    And the cluster licensing time is saved as placeholder "before_transfer"
    When the licensing administrator transfers the activation
    And these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then every node permits these capabilities under one transition for a full grace that began after placeholder "before_transfer", saved as placeholder "transfer_grace"
      | capability                 |
      | storage.encryption         |
      | storage.encryption.vault   |
      | storage.encryption.aws_kms |
    And every node eventually describes this license without a selected domain
      """
      status: transferred
      capability storage.encryption.google_kms: disabled
      transitions active: 1
      """
    When the cluster licensing clock passes the deadline of placeholder "transfer_grace"
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: disabled
      capability storage.encryption.vault: disabled
      capability storage.encryption.aws_kms: disabled
      transitions active: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: The expiry of an ephemeral activation ends a provider's grace and every grant at once on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service grants 172800 seconds of grace when a capability is removed
    And the licensing service enables the capability "storage.encryption"
    And the licensing service enables the capability "storage.encryption.google_kms"
    And the licensing service enables the capability "storage.encryption.azure_key_vault"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE EPHEMERAL WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      capability storage.encryption.google_kms: enabled
      capability storage.encryption.azure_key_vault: enabled
      """
    And the committed license decision is saved as placeholder "ephemeral"
    And the ephemeral expiry of license placeholder "ephemeral" is saved as placeholder "expired_at"
    And the cluster licensing time is saved as placeholder "before_removal"
    When the licensing service disables the capability "storage.encryption.google_kms"
    Then every node permits the capability "storage.encryption.google_kms" for a full grace that began after placeholder "before_removal", saved as placeholder "grace"
    And every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      capability storage.encryption.google_kms: permitted until {{expired_at}}
      capability storage.encryption.azure_key_vault: enabled
      """
    When the cluster licensing clock passes the "ephemeral" deadline
    Then every node eventually describes this license without a selected domain
      """
      policy: stopped
      capability storage.encryption: disabled
      capability storage.encryption.google_kms: disabled
      capability storage.encryption.azure_key_vault: disabled
      transitions active: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
