Feature: Resource lifecycle

  Scenario Outline: Idle nodes stop inspecting resources on a timer
    Given a <cluster_size> node nervix cluster is started
    Then within "10s" node "node-<cluster_size>" resource replication makes no new pass for "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An uploaded resource reaches every node without waiting for a replication tick
    Given a <cluster_size> node nervix cluster is started
    Given the active domain is "{{domain}}"
    And node "node-1" has resource directory "quick_resource" containing
      """
      {
        "content.txt": "ready"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE quick_resource;
      """
    Given client "uploader" is connected to the leader node
    When client "uploader" selects domain "{{domain}}"
    And client "uploader" begins uploading resource "quick_resource" from "{{quick_resource}}" with identity "event-wait" in the background
    Then within "5s" the background Plexus execution reaches a successful outcome
    And within "5s" node "node-<cluster_size>" eventually reports describe resource as "state=ready"
      """
      DESCRIBE RESOURCE quick_resource VERSION 1;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A burst of uploads wakes resource replication only while files are changing
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "burst_first" containing
      """
      {
        "content.txt": "first"
      }
      """
    And node "node-1" has resource directory "burst_second" containing
      """
      {
        "content.txt": "second"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE burst_first;
      CREATE RESOURCE burst_second;
      """
    Given client "uploader" is connected to the leader node
    When client "uploader" selects domain "{{domain}}"
    Then within "10s" node "node-3" resource replication makes no new pass for "2s"
    Given node "node-3" resource replication pass count is saved
    When client "uploader" uploads resource "burst_first" from "{{burst_first}}" with identity "burst-first"
    And client "uploader" uploads resource "burst_second" from "{{burst_second}}" with identity "burst-second"
    Then node "node-3" resource replication pass rate is reported for the upload burst
    And within "10s" node "node-3" resource replication makes no new pass for "2s"

  Scenario: A failed copy does not write its unchanged status again
    Given node-3 starts with control-plane-resource-replication-retry-interval = 1s
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    Given the active domain is "{{domain}}"
    And node "node-1" has resource directory "failed_once" containing
      """
      {
        "content.txt": "ready"
      }
      """
    Then the current leader node is saved as placeholder "upload_leader"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE failed_once;
      """
    Given client "uploader" is connected to the leader node
    When client "uploader" selects domain "{{domain}}"
    Given resource fetches on node "node-3" fail until released
    When client "uploader" upload of resource "failed_once" from "{{failed_once}}" with identity "failure-once" fails with "for version 1 failed"
    Then within "5s" node "node-3" eventually reports describe resource as "- node-3 topology=alive state=failed"
      """
      DESCRIBE RESOURCE failed_once VERSION 1;
      """
    And within "5s" node "node-2" eventually reports describe resource as "- node-2 topology=alive state=ready"
      """
      DESCRIBE RESOURCE failed_once VERSION 1;
      """
    Then within "3s" node "node-3" has at least 2 failed resource fetches
    When physical time passes for "2s"
    Given node "{{upload_leader}}" resource revision is saved
    Then node "{{upload_leader}}" resource revision remains unchanged for "3s"
    When resource fetches on node "node-3" resume
    Then within "3s" node "node-3" eventually reports describe resource as "- node-3 topology=alive state=ready"
      """
      DESCRIBE RESOURCE failed_once VERSION 1;
      """

  Scenario: A locally failed copy recovers on its retry without retrying healthy copies
    Given node-3 starts with control-plane-resource-replication-retry-interval = 2s
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    Given the active domain is "{{domain}}"
    And node "node-1" has resource directory "retry_copy" containing
      """
      {
        "content.txt": "ready"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE retry_copy;
      """
    Given client "uploader" is connected to the leader node
    When client "uploader" selects domain "{{domain}}"
    Given resource installation on node "node-3" fails before promotion
    When client "uploader" upload of resource "retry_copy" from "{{retry_copy}}" with identity "retry-once" fails with "for version 1 failed"
    # One 2s retry interval, with 500ms for the scenario runner to observe the committed status.
    Then within "2500ms" node "node-3" eventually reports describe resource as "- node-3 topology=alive state=ready"
      """
      DESCRIBE RESOURCE retry_copy VERSION 1;
      """
    And node "node-2" resource fetch attempt count is 1
    # The first fetch left a verified local archive; the retry can report it ready without fetching again.
    And node "node-3" resource fetch attempt count is 1

  Scenario Outline: A malformed resource archive retains its storage decoding cause
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE malformed;
      """
    When a malformed archive upload of resource "malformed" is sent to the leader node
    Then the last command error contains
      """
      failed to read entire block
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A malformed resource archive whose upload start a lapsed lease refused is sent again and judged on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE malformed;
      """
    Then the current leader node is saved as placeholder "leader"
    Given node "{{leader}}" refuses its next resource upload start as a leader that could not confirm its lease
    When a malformed archive upload of resource "malformed" is sent to the leader node
    Then node "{{leader}}" refused a resource upload start
    And the last command error contains
      """
      failed to read entire block
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Describing a missing resource version reports a clear error
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      """
    When these Plexus commands fail with "resource 'fraud_model@1' does not exist"
      """
      DESCRIBE RESOURCE fraud_model VERSION 1;
      """

  Scenario: Created resource is visible before upload
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE fraud_model;
      DESCRIBE RESOURCE fraud_model;
      """
    Then the last command output contains
      """
      resource: fraud_model
      latest: (none)
      versions: (none)
      """

  Scenario: Rust client can upload local resource directories
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\";",
        "schema/types/common.proto": "message Common {}"
      }
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      UPLOAD RESOURCE proto VERSION '{{proto_dir}}';
      """
    Then the last command output contains
      """
      uploaded resource version 1
      """

  Scenario: Uploading an unknown resource fails
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema.proto": "syntax = \"proto3\";"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      """
    When these Plexus commands fail with "resource 'proto' does not exist"
      """
      UPLOAD RESOURCE proto VERSION '{{proto_dir}}';
      """

  @command_completion
  Scenario: An incomplete upload does not admit content or consume its identity
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema.proto": "syntax = \"proto3\";"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      """
    And an incomplete upload of resource "proto" with identity "partial-body" is sent to the leader node
    Then the last command error contains
      """
      upload size mismatch: expected 2, received 1
      """
    Given client "uploader" is connected to the leader node
    When client "uploader" selects domain "{{domain}}"
    And client "uploader" uploads resource "proto" from "{{proto_dir}}" with identity "partial-body"
    Then the last command output contains
      """
      uploaded resource version 1
      """
    When client "uploader" executes these Plexus commands
      """
      DESCRIBE RESOURCE proto;
      """
    Then the last command output contains
      """
      versions: 1
      """

  Scenario: An incomplete upload sent to a follower is refused by the leader its redirect names
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "follower"
    When an incomplete upload of resource "proto" with identity "partial-body" is sent to node "{{follower}}"
    Then the last command error contains
      """
      upload size mismatch: expected 2, received 1
      """

  Scenario Outline: Uploaded resource is describable after replication
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\";",
        "schema/types/common.proto": "message Common {}",
        "assets/lookup.csv": "id,name\n1,Alice\n2,Bob\n"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      UPLOAD RESOURCE proto VERSION '{{proto_dir}}';
      """
    Then the last command output contains
      """
      uploaded resource version 1
      """
    When these Plexus commands are executed on node "node-1"
      """
      DESCRIBE RESOURCE proto;
      """
    Then the last command output contains
      """
      versions: 1
      """
    When these Plexus commands are executed on node "node-1"
      """
      DESCRIBE RESOURCE proto VERSION 1;
      """
    Then the last command output contains
      """
      state=ready
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Uploaded resource is replicated to every node in a 3 node cluster
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\";",
        "schema/types/common.proto": "message Common {}",
        "assets/lookup.csv": "id,name\n1,Alice\n2,Bob\n"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      UPLOAD RESOURCE proto VERSION '{{proto_dir}}';
      """
    When these Plexus commands are executed on node "node-2"
      """
      DESCRIBE RESOURCE proto VERSION 1;
      """
    Then the last command output contains
      """
      - node-2 topology=alive state=ready
      """
    And the last command output contains
      """
      - node-3 topology=alive state=ready
      """
    And the last command output contains
      """
      - node-1 topology=alive state=ready
      """

  @command_completion @client_wire15
  Scenario: An uncertain upload completes once across installation and leader change
    Given a 3 node nervix cluster is started
    And resource installation on node "node-3" pauses before promotion
    And node "node-1" has resource directory "lookup_dir" containing
      """
      {
        "lookup.jsonl": "{\"zip\":\"60601\",\"city\":\"Chicago\"}\n"
      }
      """
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "upload_leader"
    And a node other than placeholder "upload_leader" is saved as placeholder "successor"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE zip_codes;
      CREATE SCHEMA zip_entry (zip STRING, city STRING);
      CREATE WIRE JSON SCHEMA zip_wire MODE STRICT (zip string, city string);
      CREATE WIRE JSON CODEC zip_codec FROM WIRE SCHEMA zip_wire TO SCHEMA zip_entry;
      """
    Given client "uploader" is connected to the leader node
    When client "uploader" selects domain "{{domain}}"
    And client "uploader" begins uploading resource "zip_codes" from "{{lookup_dir}}" with identity "delayed-install" in the background
    Then the resource installation pause on node "node-3" is reached
    When these Plexus commands are executed on node "node-2"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      current_leader:
      """
    When the background resource upload connection is dropped
    And the resource installation pause on node "node-3" is released
    And leadership is transferred from node "{{upload_leader}}" to node "{{successor}}"
    Then node "{{successor}}" eventually reports leader "{{successor}}"
    Given client "retrying-uploader" is connected to the leader node
    When client "retrying-uploader" selects domain "{{domain}}"
    And client "retrying-uploader" uploads resource "zip_codes" from "{{lookup_dir}}" with identity "delayed-install"
    Then the last command output contains
      """
      uploaded resource version 1
      """
    When these Plexus commands are executed through the client on node "node-2"
      """
      CREATE HASH MAP zip_by_code
        KEY zip
        FROM RESOURCE zip_codes VERSION 1
        PATH 'lookup.jsonl'
        DECODE USING zip_codec;
      """
    And these Plexus commands are executed on node "node-1"
      """
      LOOKUP zip_by_code KEY '60601';
      """
    Then the last command output contains
      """
      "city":"Chicago"
      """
    When these Plexus commands are executed on node "node-2"
      """
      LOOKUP zip_by_code KEY '60601';
      """
    Then the last command output contains
      """
      "city":"Chicago"
      """
    When these Plexus commands are executed on node "node-3"
      """
      LOOKUP zip_by_code KEY '60601';
      """
    Then the last command output contains
      """
      "city":"Chicago"
      """

  @command_completion
  Scenario Outline: Resource bindings use only completed versions
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has TLS resource directory "tls_v1" for hosts "api.example.com"
    And node "node-1" has TLS resource directory "tls_v2" for hosts "api.example.com"
    And node "node-1" has TLS resource directory "tls_v3" for hosts "api.example.com"
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE tls_bundle;
      UPLOAD RESOURCE tls_bundle VERSION '{{tls_v1}}';
      DESCRIBE RESOURCE tls_bundle;
      """
    Then the last command output contains
      """
      resource: tls_bundle
      latest: 1
      versions: 1
      """
    Given resource installation on node "<held_node>" pauses before promotion
    And client "uploader" is connected to the leader node
    When client "uploader" selects domain "{{domain}}"
    And client "uploader" begins uploading resource "tls_bundle" from "{{tls_v2}}" with identity "applying-version" in the background
    Then the resource installation pause on node "<held_node>" is reached
    When these Plexus commands fail with "resource 'tls_bundle@2' is not a completed version in domain '{{domain}}'"
      """
      CREATE VHOST applying_edge api.example.com WITH TLS tls_bundle VERSION 2;
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE RESOURCE tls_bundle;
      """
    Then the last command output contains
      """
      resource: tls_bundle
      latest: 1
      """
    When the resource installation pause on node "<held_node>" is released
    Then the background Plexus execution succeeds
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE RESOURCE tls_bundle;
      """
    Then the last command output contains
      """
      resource: tls_bundle
      latest: 2
      versions: 1,2
      """
    Then the current leader node is saved as placeholder "upload_leader"
    Given resource installation on node "{{upload_leader}}" fails before promotion
    When client "uploader" upload of resource "tls_bundle" from "{{tls_v3}}" with identity "failed-version" fails with "for version 3 failed"
    Then the last command output contains
      """
      injected resource installation failure
      """
    When these Plexus commands fail with "resource 'tls_bundle@3' is not a completed version in domain '{{domain}}'"
      """
      CREATE VHOST failed_edge failed.example.com WITH TLS tls_bundle VERSION 3;
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE RESOURCE tls_bundle;
      """
    Then the last command output contains
      """
      resource: tls_bundle
      latest: 2
      versions: 1,2,3
      """

    Examples:
      | cluster_size | held_node |
      | 1            | node-1    |
      | 3            | node-3    |

  @resource_upload_idempotency
  Scenario Outline: Upload retry reports one assigned version
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\";",
        "schema/types/common.proto": "message Common {}"
      }
      """
    And node "node-1" has resource directory "different_proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\"; message Different {}"
      }
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      """
    Given client "uploader" is connected to the leader node
    When client "uploader" selects domain "{{domain}}"
    And client "uploader" uploads resource "proto" from "{{proto_dir}}" with identity "retry-one"
    Then the last command output contains
      """
      uploaded resource version 1
      """
    And the last client upload installed version 1
    When client "uploader" uploads resource "proto" from "{{proto_dir}}" with identity "retry-one"
    Then the last command output contains
      """
      uploaded resource version 1
      """
    And the last client upload recovered version 1 from an earlier upload
    When client "uploader" upload of resource "proto" from "{{different_proto_dir}}" with identity "retry-one" fails with "already assigned version 1 with digest"
    Then the last client upload refused version 1 with typed failure "IdentityConflict"
    When client "uploader" executes these Plexus commands
      """
      DESCRIBE RESOURCE proto;
      """
    Then the last command output contains
      """
      versions: 1
      """
    And the last command output does not contain
      """
      versions: 1,2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @resource_upload_idempotency
  Scenario Outline: An upload whose installing call loses its reply reports its one assigned version
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\";",
        "schema/types/common.proto": "message Common {}"
      }
      """
    And node "node-1" has resource directory "different_proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\"; message Different {}"
      }
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      """
    Then the current leader node is saved as placeholder "upload_leader"
    Given node "{{upload_leader}}" loses the reply to its next installed resource upload
    And client "uploader" is connected to the leader node
    When client "uploader" selects domain "{{domain}}"
    And client "uploader" uploads resource "proto" from "{{proto_dir}}" with identity "lost-reply"
    Then the last command output contains
      """
      uploaded resource version 1
      """
    And node "{{upload_leader}}" lost the reply to the resource upload it installed
    And the last client upload installed version 1
    And the last client upload repeated its call and recovered version 1
    When client "uploader" uploads resource "proto" from "{{proto_dir}}" with identity "lost-reply"
    Then the last command output contains
      """
      uploaded resource version 1
      """
    And the last client upload recovered version 1 from an earlier upload
    When client "uploader" upload of resource "proto" from "{{different_proto_dir}}" with identity "lost-reply" fails with "already assigned version 1 with digest"
    Then the last client upload refused version 1 with typed failure "IdentityConflict"
    When client "uploader" executes these Plexus commands
      """
      DESCRIBE RESOURCE proto;
      """
    Then the last command output contains
      """
      versions: 1
      """
    And the last command output does not contain
      """
      versions: 1,2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @resource_upload_idempotency
  Scenario: Upload retry after leader change reports the assigned version
    Given a 3 node nervix cluster is started
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\";",
        "schema/types/common.proto": "message Common {}"
      }
      """
    And the active domain is "{{domain}}"
    And node "node-1" eventually reports leader "node-1"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      """
    Given client "uploader" is connected to the leader node
    When client "uploader" selects domain "{{domain}}"
    And client "uploader" uploads resource "proto" from "{{proto_dir}}" with identity "leader-retry"
    Then the last command output contains
      """
      uploaded resource version 1
      """
    When node "node-1" is stopped
    Then node "node-2" eventually reports a leader other than "node-1"
    Given client "retrying-uploader" is connected to node "node-2"
    When client "retrying-uploader" selects domain "{{domain}}"
    And client "retrying-uploader" uploads resource "proto" from "{{proto_dir}}" with identity "leader-retry"
    Then the last command output contains
      """
      uploaded resource version 1
      """
    When client "retrying-uploader" executes these Plexus commands
      """
      DESCRIBE RESOURCE proto;
      """
    Then the last command output contains
      """
      versions: 1
      """

  @resource_upload_idempotency @resource_upload_publication @deloxide_stress
  Scenario Outline: A leader resumes an upload whose publication it refused from its own installed copy
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\";",
        "schema/types/common.proto": "message Common {}"
      }
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      """
    Then the current leader node is saved as placeholder "upload_leader"
    Given node "{{upload_leader}}" refuses its next uploaded resource version publication as a lost leadership
    And client "uploader" is connected to the leader node
    When client "uploader" selects domain "{{domain}}"
    And client "uploader" uploads resource "proto" from "{{proto_dir}}" with identity "refused-publication"
    Then the last command output contains
      """
      uploaded resource version 1
      """
    And the last client upload repeated its call and recovered version 1
    And node "{{upload_leader}}" refused the publication until its reconciliation took the upload up
    When client "uploader" executes these Plexus commands
      """
      DESCRIBE RESOURCE proto;
      """
    Then the last command output contains
      """
      resource: proto
      latest: 1
      versions: 1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Uploading a second resource version appends to the version list
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "proto_v1" containing
      """
      {
        "schema.proto": "syntax = \"proto3\";",
        "data.csv": "id,name\n1,Alice\n"
      }
      """
    And node "node-1" has resource directory "proto_v2" containing
      """
      {
        "schema.proto": "syntax = \"proto3\";",
        "data.csv": "id,name\n1,Alice\n2,Bob\n"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      UPLOAD RESOURCE proto VERSION '{{proto_v1}}';
      UPLOAD RESOURCE proto VERSION '{{proto_v2}}';
      DESCRIBE RESOURCE proto;
      """
    Then the last command output contains
      """
      resource: proto
      latest: 2
      versions: 1,2
      """

  Scenario: Uploading a resource through a follower client redirects to the leader
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\";",
        "schema/types/common.proto": "message Common {}"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      """
    And these Plexus commands are executed through the client on a follower node
      """
      UPLOAD RESOURCE proto VERSION '{{proto_dir}}';
      """
    Then the last command output contains
      """
      uploaded resource version 1
      """

  Scenario Outline: Uploaded resources survive a full cluster restart
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\";",
        "schema/types/common.proto": "message Common {}",
        "assets/lookup.csv": "id,name\n1,Alice\n2,Bob\n"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      UPLOAD RESOURCE proto VERSION '{{proto_dir}}';
      """
    And the cluster is restarted
    Then within "15s" node "node-1" eventually reports describe resource as "versions: 1"
      """
      DESCRIBE RESOURCE proto;
      """
    And within "15s" node "node-1" eventually reports describe resource as "state=ready"
      """
      DESCRIBE RESOURCE proto VERSION 1;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Uploaded resources converge after a node rejoins the cluster
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\";",
        "schema/types/common.proto": "message Common {}",
        "assets/lookup.csv": "id,name\n1,Alice\n2,Bob\n"
      }
      """
    And node "node-1" eventually reports leader "node-1"
    And node "node-3" is stopped
    Then node "node-1" eventually reports status containing "raft member 'node-3' is marked unavailable"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      UPLOAD RESOURCE proto VERSION '{{proto_dir}}';
      """
    Then within "10s" node "node-1" eventually reports describe resource as "- node-1 topology=alive state=ready"
      """
      DESCRIBE RESOURCE proto VERSION 1;
      """
    When node "node-3" is started
    Then within "20s" node "node-1" eventually reports describe resource as "- node-3 topology=alive state=ready"
      """
      DESCRIBE RESOURCE proto VERSION 1;
      """
    And within "20s" node "node-3" eventually reports describe resource as "- node-3 topology=alive state=ready"
      """
      DESCRIBE RESOURCE proto VERSION 1;
      """

  @resource_streaming
  Scenario: Large resource replication preserves control responsiveness
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "large_resource" with file "model.bin" of 48 MiB
    And node "node-1" eventually reports leader "node-1"
    And node "node-3" is stopped
    When these Plexus commands are executed on node "node-1"
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE large_model;
      UPLOAD RESOURCE large_model VERSION '{{large_resource}}';
      """
    Then the last command output contains
      """
      uploaded resource version 1
      """
    When node "node-3" is started
    And client "control_probe" connects to node "node-3"
    Then within "300s" node "node-3" observability metric "nervix_interconnect_bulk_bytes_total" with labels eventually reaches at least 1
      """
      class="bulk"
      direction="received"
      """
    And within "1s" client "control_probe" completes these Plexus statements
      """
      SHOW CLUSTER STATUS;
      """
    And the last command output contains
      """
      raft.id: node-3
      """
    And within "300s" node "node-1" eventually reports describe resource as "- node-3 topology=alive state=ready"
      """
      DESCRIBE RESOURCE large_model VERSION 1;
      """
    And the last command output contains
      """
      file_count: 1
      total_bytes: 50331648
      """
    And the last command output contains
      """
      type=file path=model.bin size=50331648
      """
