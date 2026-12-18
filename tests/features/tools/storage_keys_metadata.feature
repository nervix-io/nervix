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
      | kind            | files                                                        |
      | local           | metadata.json, providers.json, second.json, site-primary.key |
      | vault           | metadata.json, providers.json, second.json, site.token       |
      | azure_key_vault | metadata.json, providers.json, second.json                   |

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
      | kind            |
      | local           |
      | vault           |
      | azure_key_vault |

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
      | from            | to              |
      | local           | local           |
      | local           | vault           |
      | vault           | local           |
      | vault           | vault           |
      | local           | azure_key_vault |
      | azure_key_vault | local           |
      | azure_key_vault | azure_key_vault |
      | vault           | azure_key_vault |
      | azure_key_vault | vault           |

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
      | kind            | refusal                                                           |
      | local           | the wrapped metadata secret did not open through key "primary" of |
      | vault           | the wrapped metadata secret did not open through key "primary" of |
      | azure_key_vault | wrapping authority does not match the configured provider and key |

  Scenario Outline: A wrapped document changed to name another scope is refused when its <kind> key opens it
    Given a <kind> wrapping key "primary" in provider "site"
    And a <kind> wrapping key "secondary" in provider "site"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    When wrapped document "metadata.json" is changed to name scope "acme-staging"
    And the providers configuration changes to scope "acme-staging"
    And the CLI rewraps "metadata.json" under key "secondary" of provider "site" into "next.json"
    Then the CLI metadata command fails with 'the document was changed or its wrapped secret exchanged'
    And file "next.json" does not exist

    Examples:
      | kind            |
      | local           |
      | vault           |
      | azure_key_vault |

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

  Scenario: The Vault wrapping keys pass the shared conformance suite
    Given a vault wrapping key "primary" in provider "site"
    And a vault wrapping key "secondary" in provider "site"
    Then vault keys "primary" and "secondary" of provider "site" pass the wrapping-authority conformance suite

  Scenario: A Vault token that Vault Agent replaced is read again by the next command
    Given a vault wrapping key "primary" in provider "site"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    When Vault Agent replaces the token of vault provider "site" and the old token is revoked
    And the CLI generates a metadata secret under key "primary" of provider "site" into "second.json"
    Then the CLI metadata command succeeds
    And wrapped document "metadata.json" opens under key "primary" of provider "site"
    And wrapped document "second.json" opens under key "primary" of provider "site"
    And no metadata secret appears in the CLI's output or in a wrapped document

  Scenario: A revoked Vault token is refused as denied, and nothing is written
    Given a vault wrapping key "primary" in provider "site"
    When the token of vault provider "site" is revoked
    And the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'could not generate a metadata secret'
    And the CLI metadata command fails with 'the wrapping key is unavailable: access denied'
    And file "metadata.json" does not exist
    And no metadata secret appears in the CLI's output or in a wrapped document

  Scenario: A Vault token reaches only the keys its policy grants
    Given a vault wrapping key "primary" in provider "site"
    And vault key "secondary" is in provider "site" but not granted to its token
    And a metadata secret file "metadata.secret"
    When the CLI wraps metadata secret file "metadata.secret" under key "secondary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'the wrapping key is unavailable: access denied'
    And file "metadata.json" does not exist
    When the CLI wraps metadata secret file "metadata.secret" under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    And wrapped document "metadata.json" opens under key "primary" of provider "site" to the secret of "metadata.secret"

  Scenario: A Transit key Vault does not hold is refused, and Vault still holds no such key
    Given a vault wrapping key "primary" in provider "site"
    And the token of vault provider "site" is granted key "absent", which Vault does not hold
    And a metadata secret file "metadata.secret"
    When the CLI generates a metadata secret under key "absent" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'the wrapping key is unavailable: not configured'
    And the CLI metadata command fails with 'encryption key not found'
    When the CLI wraps metadata secret file "metadata.secret" under key "absent" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'the wrapping key is unavailable: access denied'
    And file "metadata.json" does not exist
    And Vault holds no key "absent" in the mount of provider "site"

  Scenario: A Vault that does not answer is refused as unreachable
    Given a vault wrapping key "primary" in provider "site"
    And vault provider "site" is declared at an address where nothing answers
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'the wrapping key is unavailable: source unreachable'
    And file "metadata.json" does not exist

  Scenario: A Vault whose certificate the declared certificate authority did not sign is refused
    Given a vault wrapping key "primary" in provider "site"
    And vault provider "site" trusts only another certificate authority
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'the wrapping key is unavailable: source unreachable'
    And file "metadata.json" does not exist

  Scenario: A secret wrapped before its Transit key rotated rewraps under the newest version unchanged
    Given a vault wrapping key "primary" in provider "site"
    And a metadata secret file "metadata.secret"
    When the CLI wraps metadata secret file "metadata.secret" under key "primary" of provider "site" into "before.json"
    Then the CLI metadata command succeeds
    And wrapped document "before.json" holds the whole Vault ciphertext of key version 1
    When Vault rotates key "primary" of provider "site"
    And the CLI rewraps "before.json" under key "primary" of provider "site" into "after.json"
    Then the CLI metadata command succeeds
    And wrapped document "after.json" holds the whole Vault ciphertext of key version 2
    And wrapped document "after.json" opens under key "primary" of provider "site" to the secret of "metadata.secret"
    And wrapped document "before.json" opens under key "primary" of provider "site" to the secret of "metadata.secret"
    And wrapped document "after.json" derives the same lookup tokens as metadata secret file "metadata.secret"

  Scenario: A secret whose key version Vault no longer opens is refused until the minimum version is lowered
    Given a vault wrapping key "primary" in provider "site"
    And a local wrapping key "recovery" in provider "offline"
    And a metadata secret file "metadata.secret"
    When the CLI wraps metadata secret file "metadata.secret" under key "primary" of provider "site" into "before.json"
    Then the CLI metadata command succeeds
    When Vault rotates key "primary" of provider "site"
    And Vault opens with key "primary" of provider "site" only what version 2 or later wrapped
    And the CLI rewraps "before.json" under key "recovery" of provider "offline" into "recovered.json"
    Then the CLI metadata command fails with 'the wrapped metadata secret did not open through key "primary" of vault provider "site"'
    And the CLI metadata command fails with 'disallowed by policy'
    And file "recovered.json" does not exist
    When Vault opens with key "primary" of provider "site" only what version 1 or later wrapped
    And the CLI rewraps "before.json" under key "recovery" of provider "offline" into "recovered.json"
    Then the CLI metadata command succeeds
    And wrapped document "recovered.json" opens under key "recovery" of provider "offline" to the secret of "metadata.secret"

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
    And provider "hsm-site" is declared with the unsupported kind "pkcs11"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'provider "hsm-site" is of kind "pkcs11", which this build does not support'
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
      | kind            | files                                           |
      | local           | metadata.json, providers.json, site-primary.key |
      | vault           | metadata.json, providers.json, site.token       |
      | azure_key_vault | metadata.json, providers.json                   |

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
      | vault           | metadata.json, providers.json, site.token       |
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
      | kind            | files                                                            |
      | local           | metadata.json, metadata.secret, providers.json, site-primary.key |
      | vault           | metadata.json, metadata.secret, providers.json, site.token       |
      | azure_key_vault | metadata.json, metadata.secret, providers.json                   |
