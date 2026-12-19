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

  An AWS KMS key is a customer-managed symmetric key of the AWS KMS emulator, reached over TLS that
  the dev CA terminates. The CLI takes its AWS credentials from the AWS SDK's default chain, here
  temporary credentials in its environment unless a scenario says otherwise, and never from the
  machine's own AWS configuration.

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
      | vault            | metadata.json, providers.json, second.json, site.token       |
      | aws_kms          | metadata.json, providers.json, second.json                   |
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
      | vault            |
      | aws_kms          |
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
      | local            | vault            |
      | vault            | local            |
      | vault            | vault            |
      | local            | aws_kms          |
      | aws_kms          | local            |
      | aws_kms          | aws_kms          |
      | vault            | aws_kms          |
      | aws_kms          | vault            |
      | local            | google_cloud_kms |
      | google_cloud_kms | local            |
      | google_cloud_kms | google_cloud_kms |
      | vault            | google_cloud_kms |
      | google_cloud_kms | vault            |
      | local            | azure_key_vault  |
      | azure_key_vault  | local            |
      | azure_key_vault  | azure_key_vault  |
      | vault            | azure_key_vault  |
      | azure_key_vault  | vault            |
      | google_cloud_kms | azure_key_vault  |
      | azure_key_vault  | google_cloud_kms |
      | google_cloud_kms | aws_kms          |
      | aws_kms          | google_cloud_kms |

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
      | vault            | the wrapped metadata secret did not open through key "primary" of                                                                    |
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
      | kind             | refusal                                                                                   |
      | local            | the document was changed or its wrapped secret exchanged                                  |
      | vault            | the document was changed or its wrapped secret exchanged                                  |
      | aws_kms          | the wrapped metadata secret did not open through key "primary" of aws_kms provider "site" |
      | google_cloud_kms | the wrapped metadata secret did not open through key                                      |
      | azure_key_vault  | the document was changed or its wrapped secret exchanged                                  |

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
      | kind             | files                                           |
      | local            | metadata.json, providers.json, site-primary.key |
      | vault            | metadata.json, providers.json, site.token       |
      | aws_kms          | metadata.json, providers.json                   |
      | google_cloud_kms | metadata.json, providers.json                   |
      | azure_key_vault  | metadata.json, providers.json                   |

  Scenario Outline: An output whose directory does not exist is refused before any <kind> key is used
    Given a <kind> wrapping key "primary" in provider "site"
    And <kind> wrapping key "primary" of provider "site" may not be used
    When the CLI generates a metadata secret under key "primary" of provider "site" into "absent/metadata.json"
    Then the CLI metadata command fails with 'does not exist'
    And the provisioning directory holds exactly "<files>"

    Examples:
      | kind             | files                            |
      | local            | providers.json, site-primary.key |
      | vault            | providers.json, site.token       |
      | aws_kms          | providers.json                   |
      | google_cloud_kms | providers.json                   |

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
      | aws_kms         | metadata.json, providers.json                   |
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
      | vault            | metadata.json, metadata.secret, providers.json, site.token       |
      | aws_kms          | metadata.json, metadata.secret, providers.json                   |
      | google_cloud_kms | metadata.json, metadata.secret, providers.json                   |
      | azure_key_vault  | metadata.json, metadata.secret, providers.json                   |

  Scenario: An AWS KMS document records the key ARN and opens through it after its alias moves to another key
    Given an aws_kms wrapping key "primary" in provider "site" that alias "metadata" names
    When the CLI generates a metadata secret under key "primary" of provider "site" into "first.json"
    Then the CLI metadata command succeeds
    And wrapped document "first.json" records the key ARN alias "metadata" names
    When alias "metadata" moves to another AWS KMS key
    And the CLI generates a metadata secret under key "primary" of provider "site" into "second.json"
    Then the CLI metadata command succeeds
    And wrapped document "second.json" records the key ARN alias "metadata" names
    And wrapped documents "first.json" and "second.json" record different key ARNs
    And wrapped document "first.json" opens under key "primary" of provider "site"
    When the CLI rewraps "first.json" under key "primary" of provider "site" into "moved.json"
    Then the CLI metadata command succeeds
    And wrapped document "moved.json" records the key ARN alias "metadata" names
    And wrapped document "moved.json" opens under key "primary" of provider "site" to the secret of "first.json"

  Scenario: An AWS KMS document opens through the key ARN it records after its key name points at another key
    Given an aws_kms wrapping key "primary" in provider "site"
    And an aws_kms wrapping key "secondary" in provider "site"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    And wrapped document "metadata.json" opens under key "primary" of provider "site"
    When aws_kms wrapping key "primary" of provider "site" is replaced by a different key
    And the CLI rewraps "metadata.json" under key "secondary" of provider "site" into "next.json"
    Then the CLI metadata command succeeds
    And wrapped document "next.json" opens under key "secondary" of provider "site" to the secret of "metadata.json"

  Scenario: An AWS KMS document whose key ARN was changed to another key does not open
    Given an aws_kms wrapping key "primary" in provider "site"
    And an aws_kms wrapping key "secondary" in provider "site"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    When wrapped document "metadata.json" is changed to record the key ARN of key "secondary" of provider "site"
    And the CLI rewraps "metadata.json" under key "secondary" of provider "site" into "next.json"
    Then the CLI metadata command fails with 'the wrapped metadata secret did not open through key "primary" of aws_kms provider "site"'
    And the CLI metadata command fails with 'another key wrapped it, or it was altered'
    And file "next.json" does not exist

  Scenario: An AWS KMS document whose wrapped secret was altered does not open
    Given an aws_kms wrapping key "primary" in provider "site"
    And an aws_kms wrapping key "secondary" in provider "site"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    When the wrapped secret of wrapped document "metadata.json" is altered
    And the CLI rewraps "metadata.json" under key "secondary" of provider "site" into "next.json"
    Then the CLI metadata command fails with 'the wrapped metadata secret did not open through key "primary" of aws_kms provider "site"'
    And file "next.json" does not exist

  Scenario: Every AWS KMS request is signed for the provider's region with the CLI's temporary credentials
    Given an aws_kms wrapping key "primary" in provider "site"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    And every AWS KMS request the CLI made for key "primary" of provider "site" was signed for region "us-east-1" with its environment's temporary credentials
    And no AWS credential appears in the CLI's output or in a wrapped document

  Scenario: The CLI takes its AWS credentials from the profile the provider names
    Given an aws_kms wrapping key "primary" in provider "site"
    And the CLI's AWS credentials are temporary credentials of profile "provisioning", which provider "site" names
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    And every AWS KMS request the CLI made for key "primary" of provider "site" was signed for region "us-east-1" with profile "provisioning"'s temporary credentials
    And wrapped document "metadata.json" opens under key "primary" of provider "site"
    And no AWS credential appears in the CLI's output or in a wrapped document

  Scenario: The CLI assumes an IAM role with a web identity token and uses that role's temporary credentials
    Given an aws_kms wrapping key "primary" in provider "site"
    And the CLI's AWS credentials come from a web identity token for role "arn:aws:iam::123456789012:role/nervix-provisioning"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    And the CLI asked AWS STS for role "arn:aws:iam::123456789012:role/nervix-provisioning" with its web identity token
    And every AWS KMS request the CLI made for key "primary" of provider "site" was signed for region "us-east-1" with the temporary credentials AWS STS issued
    And wrapped document "metadata.json" opens under key "primary" of provider "site"

  Scenario: An AWS KMS key of another account than the provider declares is refused before anything is wrapped
    Given an aws_kms wrapping key "primary" in provider "site"
    And provider "site" declares account "210987654321"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'belongs to account "123456789012", not the configured "210987654321"'
    And file "metadata.json" does not exist

  Scenario: An AWS KMS key outside the provider's region is not found there
    Given an aws_kms wrapping key "primary" in provider "site"
    And provider "site" declares region "eu-west-1"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'key "primary" of provider "site" cannot be used: not configured'
    And the CLI metadata command fails with 'the key was not found in region "eu-west-1"'
    And every AWS KMS request the CLI made for key "primary" of provider "site" was signed for region "eu-west-1" with its environment's temporary credentials
    And file "metadata.json" does not exist

  Scenario: An AWS KMS key whose key policy refuses the CLI is refused as denied
    Given an aws_kms wrapping key "primary" in provider "site"
    And the key policy of aws_kms key "primary" of provider "site" denies describing it
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'key "primary" of provider "site" cannot be used: access denied'
    And the CLI metadata command fails with 'AWS KMS DescribeKey was refused: AccessDeniedException'
    And file "metadata.json" does not exist

  Scenario: A disabled AWS KMS key neither wraps nor opens
    Given an aws_kms wrapping key "primary" in provider "site"
    And an aws_kms wrapping key "secondary" in provider "site"
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command succeeds
    When aws_kms wrapping key "primary" of provider "site" is disabled
    And the CLI generates a metadata secret under key "primary" of provider "site" into "second.json"
    Then the CLI metadata command fails with 'key "primary" of provider "site" cannot be used: access denied'
    And the CLI metadata command fails with 'the key cannot be used in its state Disabled'
    And file "second.json" does not exist
    When the CLI rewraps "metadata.json" under key "secondary" of provider "site" into "next.json"
    Then the CLI metadata command fails with 'the key cannot be used in its state Disabled'
    And file "next.json" does not exist

  Scenario: An AWS KMS endpoint nothing answers on is refused as unreachable
    Given an aws_kms wrapping key "primary" in provider "site"
    And provider "site" declares an endpoint nothing listens on
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'key "primary" of provider "site" cannot be used: source unreachable'
    And the CLI metadata command fails with 'AWS KMS DescribeKey got no answer: its connection failed'
    And file "metadata.json" does not exist

  Scenario: An AWS KMS request no answer reaches within the provider's timeout is refused as unreachable
    Given an aws_kms wrapping key "primary" in provider "site"
    And provider "site" declares an endpoint that never answers and a timeout of 500 milliseconds
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with 'key "primary" of provider "site" cannot be used: source unreachable'
    And the CLI metadata command fails with 'AWS KMS DescribeKey got no answer: it ran out of time'
    And file "metadata.json" does not exist

  Scenario Outline: An AWS KMS provider declaration with <problem> is refused before any key is used
    Given an aws_kms wrapping key "primary" in provider "site"
    And provider "site" declares <member> as <value>
    When the CLI generates a metadata secret under key "primary" of provider "site" into "metadata.json"
    Then the CLI metadata command fails with '<refusal>'
    And file "metadata.json" does not exist

    Examples:
      | problem                 | member     | value                      | refusal                                             |
      | an endpoint without TLS | "endpoint" | "http://127.0.0.1:4566"    | the aws_kms provider "site" has an invalid endpoint |
      | an account of 11 digits | "account"  | "12345678901"              | the aws_kms provider "site" has an invalid account  |
      | an empty region         | "region"   | ""                         | the aws_kms provider "site" has an invalid region   |
      | an unknown member       | "address"  | "https://kms.example.test" | is not valid JSON of its shape (shape)              |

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
