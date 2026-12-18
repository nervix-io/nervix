Feature: Preparing and moving the metadata secret offline
  The metadata secret lets every node find saved records and open their private headers. An
  operator prepares it before any cluster exists with `nervix-cli storage-keys metadata`:
  `generate` makes a fresh secret, `wrap` protects an existing one read from a file, and `rewrap`
  moves the exact same secret under another wrapping key. Each command needs no node, session or
  license. It writes one wrapped document that only its owner can read, bound to the deployment's
  scope, the wrapping key and that key's algorithm. It never shows the secret, refuses an existing
  output unless told to replace it, and leaves that output as it was when it fails or is cancelled.

  The outlines run once for each kind of wrapping key a build supports. The task that adds a key
  service adds its row and the fixture that provisions its keys.

  Background:
    Given a metadata provisioning directory for scope "acme-prod"

  Scenario Outline: A fresh metadata secret is generated under a <kind> wrapping key
    Given a <kind> wrapping key "primary" in provider "site"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    And wrapped document "metadata.json" names scope "acme-prod" and key "primary" of <kind> provider "site"
    And wrapped document "metadata.json" is readable only by its owner
    And wrapped document "metadata.json" opens under key "primary" of provider "site"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "second.json"
    Then the CLI metadata command succeeds
    And wrapped document "second.json" opens under key "primary" of provider "site"
    And wrapped documents "metadata.json" and "second.json" hold different secrets
    And no metadata secret appears in the CLI's output or in a wrapped document
    And the provisioning directory holds exactly "<files>"

    Examples:
      | kind             | files                                                        |
      | local            | metadata.json, providers.json, second.json, site-primary.key |
      | google_cloud_kms | metadata.json, providers.json, second.json                   |
      | azure_key_vault  | metadata.json, providers.json, second.json                   |

  Scenario Outline: An existing metadata secret is wrapped under a <kind> wrapping key and keeps its lookup tokens
    Given a <kind> wrapping key "primary" in provider "site"
    And a metadata secret file "metadata.secret"
    When the CLI wraps metadata secret file "metadata.secret" under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    And wrapped document "metadata.json" names scope "acme-prod" and key "primary" of <kind> provider "site"
    And wrapped document "metadata.json" is readable only by its owner
    And wrapped document "metadata.json" opens under key "primary" of provider "site" to the secret of "metadata.secret"
    And wrapped document "metadata.json" derives the same lookup tokens as metadata secret file "metadata.secret"
    And no metadata secret appears in the CLI's output or in a wrapped document

    Examples:
      | kind             |
      | local            |
      | google_cloud_kms |
      | azure_key_vault  |

  Scenario Outline: A metadata secret moves from a <from> to a <to> wrapping key unchanged
    Given a <from> wrapping key "old" in provider "before"
    And a <to> wrapping key "new" in provider "after"
    And a metadata secret file "metadata.secret"
    When the CLI wraps metadata secret file "metadata.secret" under key "old" of provider "before" into "before.json"
    Then the CLI metadata command succeeds
    When the CLI rewraps "before.json" under key "new" of provider "after" into "after.json"
    Then the CLI metadata command succeeds
    And wrapped document "after.json" names scope "acme-prod" and key "new" of <to> provider "after"
    And wrapped document "after.json" opens under key "new" of provider "after" to the secret of "metadata.secret"
    And wrapped document "before.json" opens under key "old" of provider "before" to the secret of "metadata.secret"
    And wrapped document "after.json" derives the same lookup tokens as metadata secret file "metadata.secret"
    And no metadata secret appears in the CLI's output or in a wrapped document

    Examples:
      | from             | to               |
      | local            | local            |
      | local            | google_cloud_kms |
      | google_cloud_kms | local            |
      | google_cloud_kms | google_cloud_kms |
      | local            | azure_key_vault  |
      | azure_key_vault  | local            |
      | azure_key_vault  | azure_key_vault  |
      | google_cloud_kms | azure_key_vault  |
      | azure_key_vault  | google_cloud_kms |

  Scenario Outline: A wrapped document does not open under another <kind> key that took its key's name
    Given a <kind> wrapping key "primary" in provider "site"
    And a <kind> wrapping key "secondary" in provider "site"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    When <kind> wrapping key "primary" of provider "site" is replaced by a different key
    And the CLI rewraps "metadata.json" under key "secondary" of provider "site" into "next.json"
    Then the CLI metadata command fails with '<refusal>'
    And file "next.json" does not exist

    Examples:
      | kind             | refusal                                                                                                                              |
      | local            | the wrapped metadata secret did not open through key "primary" of                                                                    |
      | google_cloud_kms | the wrapped metadata secret did not open through key "projects/acme-prod/locations/europe-west3/keyRings/site/cryptoKeys/primary" of |
      | azure_key_vault  | wrapping authority does not match the configured provider and key                                                                    |

  Scenario Outline: A wrapped document changed to name another scope is refused when its <kind> key opens it
    Given a <kind> wrapping key "primary" in provider "site"
    And a <kind> wrapping key "secondary" in provider "site"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    When wrapped document "metadata.json" is changed to name scope "acme-staging"
    And the providers configuration changes to scope "acme-staging"
    And the CLI rewraps "metadata.json" under key "secondary" of provider "site" into "next.json"
    Then the CLI metadata command fails with '<refusal>'
    And file "next.json" does not exist

    # A local or Azure Key Vault key binds nothing to what it wraps, so the document's binding
    # refuses the change. Cloud KMS binds the scope as additional authenticated data and refuses to
    # open it first.
    Examples:
      | kind             | refusal                                                  |
      | local            | the document was changed or its wrapped secret exchanged |
      | google_cloud_kms | the wrapped metadata secret did not open through key     |
      | azure_key_vault  | the document was changed or its wrapped secret exchanged |

  Scenario: Azure rotation keeps historical secrets accessible to a caller with only unwrap access
    Given a azure_key_vault wrapping key "remote" in provider "site"
    And a local wrapping key "local" in provider "recovery"
    And a metadata secret file "metadata.secret"
    When the CLI wraps metadata secret file "metadata.secret" under key "remote" of provider "site" into "first.json"
    Then the CLI metadata command succeeds
    When Azure Key Vault rotates key "remote" of provider "site"
    And the CLI wraps metadata secret file "metadata.secret" under key "remote" of provider "site" into "second.json"
    Then the CLI metadata command succeeds
    And Azure documents "first.json" and "second.json" use different key versions
    Given the Azure identity can only unwrap keys
    When the CLI rewraps "first.json" under key "local" of provider "recovery" into "recovered.json"
    Then the CLI metadata command succeeds
    And wrapped document "recovered.json" opens under key "local" of provider "recovery" to the secret of "metadata.secret"
    And wrapped document "recovered.json" derives the same lookup tokens as metadata secret file "metadata.secret"
    And no metadata secret appears in the CLI's output or in a wrapped document

  Scenario: A permission to open Azure keys does not let a caller discover a version for writing
    Given a azure_key_vault wrapping key "primary" in provider "site"
    And file "metadata.json" holds "an earlier document"
    And the Azure identity can only unwrap keys
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json", replacing it
    Then the CLI metadata command fails with 'access denied'
    And file "metadata.json" still holds "an earlier document"

  Scenario: A wrapped document of another deployment is refused
    Given a local wrapping key "primary" in provider "site"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    When the providers configuration changes to scope "acme-staging"
    And the CLI rewraps "metadata.json" under key "primary" of provider "site" into "next.json"
    Then the CLI metadata command fails with 'the wrapped document is for scope "acme-prod", but the providers configuration is for scope "acme-staging"'
    And file "next.json" does not exist

  Scenario Outline: A metadata secret file holding <length> bytes is refused, and nothing is written
    Given a local wrapping key "primary" in provider "site"
    And a metadata secret file "metadata.secret" holding <length> bytes
    When the CLI wraps metadata secret file "metadata.secret" under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'cannot be used: invalid material'
    And file "metadata.json" does not exist
    And no metadata secret appears in the CLI's output or in a wrapped document

    Examples:
      | length |
      | 31     |
      | 33     |

  Scenario: A metadata secret file that is not base64 is refused without showing its text
    Given a local wrapping key "primary" in provider "site"
    And a metadata secret file "metadata.secret" that is not base64
    When the CLI wraps metadata secret file "metadata.secret" under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'cannot be used: invalid material'
    And the CLI's output shows no text of metadata secret file "metadata.secret"
    And file "metadata.json" does not exist

  Scenario Outline: A local wrapping key holding <length> bytes is refused before anything is written
    Given a local wrapping key "primary" in provider "site" holding <length> bytes
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'key "primary" of provider "site" cannot be used: invalid material'
    And file "metadata.json" does not exist

    Examples:
      | length |
      | 31     |
      | 33     |

  Scenario: A local wrapping key the CLI may not read is refused as denied
    Given a local wrapping key "primary" in provider "site"
    And local wrapping key "primary" of provider "site" may not be read
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'key "primary" of provider "site" cannot be used: access denied'
    And file "metadata.json" does not exist

  Scenario: A provider of a kind this build does not support is refused by name
    Given a local wrapping key "primary" in provider "site"
    And provider "vault-site" is declared with the unsupported kind "vault"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'provider "vault-site" is of kind "vault", which this build does not support'
    And file "metadata.json" does not exist

  Scenario Outline: An existing output is refused unless the command is told to replace it, under a <kind> wrapping key
    Given a <kind> wrapping key "primary" in provider "site"
    And file "metadata.json" holds "an earlier document"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'already exists'
    And the CLI metadata command fails with 'pass --replace to replace an existing output'
    And file "metadata.json" still holds "an earlier document"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json", replacing it
    Then the CLI metadata command succeeds
    And wrapped document "metadata.json" opens under key "primary" of provider "site"
    And wrapped document "metadata.json" is readable only by its owner
    And the provisioning directory holds exactly "<files>"

    Examples:
      | kind             | files                                           |
      | local            | metadata.json, providers.json, site-primary.key |
      | google_cloud_kms | metadata.json, providers.json                   |
      | azure_key_vault  | metadata.json, providers.json                   |

  Scenario: An output whose directory does not exist is refused before any key is read
    Given a local wrapping key "primary" in provider "site"
    And local wrapping key "primary" of provider "site" may not be read
    When the CLI generates a metadata secret under key "primary" of provider "site" into "absent/metadata.json"
    Then the CLI metadata command fails with 'does not exist'
    And the provisioning directory holds exactly "providers.json, site-primary.key"

  Scenario Outline: A write failure using a <kind> wrapping key leaves the earlier file and no staged copy
    Given a <kind> wrapping key "primary" in provider "site"
    And file "metadata.json" holds "an earlier document"
    And the provisioning directory may not be written
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json", replacing it
    Then the CLI metadata command fails with 'could not be staged'
    And file "metadata.json" still holds "an earlier document"
    And the provisioning directory holds exactly "<files>"

    Examples:
      | kind            | files                                           |
      | local           | metadata.json, providers.json, site-primary.key |
      | azure_key_vault | metadata.json, providers.json                   |

  Scenario Outline: Ctrl-C while waiting for an input to wrap with <kind> preserves the earlier file
    Given a <kind> wrapping key "primary" in provider "site"
    And file "metadata.json" holds "an earlier document"
    And a metadata secret file "metadata.secret" that the CLI waits on
    When the CLI starts wrapping metadata secret file "metadata.secret" under key "primary" of provider "site" into "metadata.json", replacing it
    And the CLI is interrupted while it waits for metadata secret file "metadata.secret"
    Then the CLI metadata command is cancelled
    And file "metadata.json" still holds "an earlier document"
    And the provisioning directory holds exactly "<files>"

    Examples:
      | kind             | files                                                            |
      | local            | metadata.json, metadata.secret, providers.json, site-primary.key |
      | google_cloud_kms | metadata.json, metadata.secret, providers.json                   |
      | azure_key_vault  | metadata.json, metadata.secret, providers.json                   |

  Rule: A Google Cloud KMS key wraps under its primary version and opens what any version wrapped

    Scenario: A Cloud KMS document names the version that wrapped it, and still opens after the primary version changes
      Given a google_cloud_kms wrapping key "primary" in provider "site"
      When the CLI generates a metadata secret under key "primary" of provider "site" into "first.json"
      Then the CLI metadata command succeeds
      And wrapped document "first.json" names version 1 of key "primary" of provider "site"
      When the primary version of google_cloud_kms key "primary" of provider "site" changes
      And the CLI generates a metadata secret under key "primary" of provider "site" into "second.json"
      Then the CLI metadata command succeeds
      And wrapped document "second.json" names version 2 of key "primary" of provider "site"
      And wrapped document "first.json" opens under key "primary" of provider "site"
      And wrapped document "second.json" opens under key "primary" of provider "site"
      And no access token appears in the CLI's output or in a wrapped document

    Scenario: A Cloud KMS key passes the wrapping authority conformance suite
      Given a google_cloud_kms wrapping key "primary" in provider "site"
      And a google_cloud_kms wrapping key "secondary" in provider "site"
      Then the google_cloud_kms keys "primary" and "secondary" of provider "site" pass the wrapping authority conformance suite

    Scenario: The workload's own token from the metadata server wraps and opens
      Given a google_cloud_kms wrapping key "primary" in provider "site"
      And google_cloud_kms provider "site" obtains its tokens from a metadata server
      When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
      Then the CLI metadata command succeeds
      And the metadata server issued the token the CLI used
      And wrapped document "metadata.json" opens under key "primary" of provider "site"

  Rule: Only a full CryptoKey resource name of the provider's project is used

    Scenario: A key of another project is refused before any request
      Given a google_cloud_kms wrapping key "primary" in provider "site"
      When the CLI generates a metadata secret under key "projects/other-project/locations/europe-west3/keyRings/site/cryptoKeys/primary" of provider "site" into "metadata.json"
      Then the CLI metadata command fails with 'belongs to project other-project, but provider "site" reaches only project acme-prod'
      And the Cloud KMS front received 0 encrypt requests
      And file "metadata.json" does not exist

    Scenario: A key named by anything but its full resource name is refused before any request
      Given a google_cloud_kms wrapping key "primary" in provider "site"
      When the CLI generates a metadata secret under key "ledger-b9" of provider "site" into "metadata.json"
      Then the CLI metadata command fails with "is not a Cloud KMS CryptoKey's full resource name"
      And the Cloud KMS front received 0 encrypt requests
      And file "metadata.json" does not exist

  Rule: Cloud KMS's refusals are typed, and only transient failures are tried again within the attempts

    Scenario: A token that may not use the key is refused as access denied
      Given a google_cloud_kms wrapping key "primary" in provider "site"
      And a google_cloud_kms wrapping key "secondary" in provider "site"
      And the scenario's Cloud KMS token may use only key "secondary" of provider "site"
      When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
      Then the CLI metadata command fails with 'the wrapping key is unavailable: access denied'
      And the Cloud KMS front received 1 encrypt request
      And file "metadata.json" does not exist

    Scenario: An expired token is refused as access denied
      Given a google_cloud_kms wrapping key "primary" in provider "site"
      And the scenario's Cloud KMS token has expired
      When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
      Then the CLI metadata command fails with 'the wrapping key is unavailable: access denied'
      And file "metadata.json" does not exist

    Scenario Outline: An answer damaged on its way is tried again, and a damage that lasts is refused
      Given a google_cloud_kms wrapping key "primary" in provider "site"
      And the Cloud KMS front answers the next <damaged> encrypt requests with damage
      When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
      Then <outcome>
      And the Cloud KMS front received <requests> encrypt requests

      Examples:
        | damaged | requests | outcome                                                                  |
        | 1       | 2        | the CLI metadata command succeeds                                        |
        | 3       | 3        | the CLI metadata command fails with 'answer failed its integrity checks' |

    Scenario Outline: An answer whose <check> is missing is refused at once
      Given a google_cloud_kms wrapping key "primary" in provider "site"
      And the Cloud KMS front answers the next 1 encrypt request with <fault>
      When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
      Then the CLI metadata command fails with '<refusal>'
      And the Cloud KMS front received 1 encrypt request
      And file "metadata.json" does not exist

      Examples:
        | check                         | fault               | refusal                                           |
        | verification of the checksums | no-verification     | answer failed its integrity checks                |
        | software or HSM protection    | external-protection | the wrapping key is unavailable: invalid material |

    Scenario Outline: A <failure> that passes within the attempts is tried again, and one that lasts is unreachable
      Given a google_cloud_kms wrapping key "primary" in provider "site"
      And the Cloud KMS front answers the next <failing> encrypt requests with <failure>
      When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
      Then <outcome>
      And the Cloud KMS front received <requests> encrypt requests

      Examples:
        | failure          | failing | requests | outcome                                                                                   |
        | unavailability   | 2       | 3        | the CLI metadata command succeeds                                                         |
        | quota-exhaustion | 1       | 2        | the CLI metadata command succeeds                                                         |
        | unavailability   | 3       | 3        | the CLI metadata command fails with 'the wrapping key is unavailable: source unreachable' |
        | quota-exhaustion | 3       | 3        | the CLI metadata command fails with 'the wrapping key is unavailable: source unreachable' |
