Feature: License capabilities
  A capability is a feature a license switches on. The catalog's capability licensing.dummy changes
  nothing: it shows that a verified license reached the cluster. storage.encryption lets Nervix
  protect the state it stores, and storage.encryption.vault, storage.encryption.aws_kms,
  storage.encryption.google_kms and storage.encryption.azure_key_vault each let it keep the wrapping
  keys in one external key provider. audit.log lets Nervix collect audit events and read retained
  audit history directly, and audit.log.streaming lets it send audit copies externally beside
  audit.log. DESCRIBE LICENSE lists every catalog capability as enabled, disabled or permitted until
  the end of a removal grace. A capability a decision does not list is disabled, and a capability
  the cluster does not know is ignored and counted as not understood, so a cluster and a licensing
  service built from different catalogs keep working together.

  Scenario Outline: A free cluster shows every capability disabled on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    Then every node eventually describes this license without a selected domain
      """
      mode: free
      capability licensing.dummy: disabled
      capability storage.encryption: disabled
      capability storage.encryption.vault: disabled
      capability storage.encryption.aws_kms: disabled
      capability storage.encryption.google_kms: disabled
      capability storage.encryption.azure_key_vault: disabled
      capability audit.log: disabled
      capability audit.log.streaming: disabled
      """
    And the last license inspection has typed cluster scope

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A license that enables licensing.dummy shows it until the cluster releases the license on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "licensing.dummy"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      capability licensing.dummy: enabled
      """
    When these Plexus commands are executed on the leader node
      """
      RELEASE LICENSE;
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: free
      capability licensing.dummy: disabled
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A decision from a service that does not know <capability> leaves it disabled on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "<capability>"
    And the licensing service does not know the capability "<capability>"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      capability <capability>: disabled
      conditions not understood: 0
      transitions active: 0
      """

    Examples:
      | capability                         | cluster_size |
      | licensing.dummy                    | 1            |
      | licensing.dummy                    | 3            |
      | storage.encryption                 | 1            |
      | storage.encryption                 | 3            |
      | storage.encryption.azure_key_vault | 1            |
      | storage.encryption.azure_key_vault | 3            |
      | audit.log                          | 1            |
      | audit.log                          | 3            |
      | audit.log.streaming                | 1            |
      | audit.log.streaming                | 3            |

  Scenario Outline: A decision with a capability the cluster does not know applies, and the capability counts as not understood on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "licensing.unreleased", which the cluster does not know
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      capability licensing.dummy: disabled
      conditions not understood: 1
      """
    And the last command output does not contain
      """
      licensing.unreleased
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
