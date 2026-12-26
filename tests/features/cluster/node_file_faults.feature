@shutdown_qualification
Feature: A storage fault in a file the node owns ends the Nervix process at once

  A node owns the files of its resource store and of its snapshot staging area. When the disk
  under one of them fails a read, write or sync, the node ends its process with status 1 and
  saves nothing further on that disk. A restart on healthy storage recovers. Refusals that say
  nothing about the disk, such as a malformed upload, an absent copy or a configured quota, keep
  their ordinary answers and the node keeps running.

  Scenario Outline: A failed manifest read ends the <nodes> node cluster's <role> and a restart lists the version again
    Given a <nodes> node process cluster uses the fatal shutdown default
    And the process cluster holds resource "disk_bundle" with file "readme.txt"
    And the <role> process node is saved as placeholder "faulted"
    And process node "{{faulted}}" lists file "readme.txt" of resource "disk_bundle"
    When the next "resource-manifest" "read" of process node "{{faulted}}" fails with an I/O error
    And resource "disk_bundle" is described on process node "{{faulted}}" whatever the answer
    Then process node "{{faulted}}" exits with failure between "0s" and "8s" after the service trigger
    And the fatal shutdown log of process node "{{faulted}}" contains "fatal failure requires immediate process exit: cause=node-owned file failed: read of resource manifest: Input/output error (os error 5)"
    When server process node "{{faulted}}" restarts from its existing database
    Then process node "{{faulted}}" lists file "readme.txt" of resource "disk_bundle"

    Examples:
      | nodes | role     |
      | 1     | leader   |
      | 3     | follower |

  Scenario Outline: A failed lookup read ends a node and a restart loads the lookup
    Given a <nodes> node process cluster uses the fatal shutdown default
    And the process cluster holds resource "lookup_bundle" with file "entries.jsonl" containing
      """
      {"id":"one","label":"first"}
      """
    And the <role> process node is saved as placeholder "faulted"
    And process node "{{faulted}}" lists file "entries.jsonl" of resource "lookup_bundle"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE SCHEMA entry (id STRING, label STRING);
      CREATE WIRE JSON SCHEMA entry_wire MODE STRICT (id string, label string);
      CREATE WIRE JSON CODEC entry_codec FROM WIRE SCHEMA entry_wire TO SCHEMA entry;
      """
    When this Plexus command is executed on the process cluster
      """
      CREATE HASH MAP entries KEY id FROM RESOURCE lookup_bundle VERSION 1
        PATH 'missing.jsonl' DECODE USING entry_codec;
      """
    Then the last command error contains
      """
      resource file 'missing.jsonl' in 'lookup_bundle@1' for HASH MAP 'entries'
      """
    And every process node is running
    When the next "resource-content" "read" of process node "{{faulted}}" fails with an I/O error
    And this Plexus command is sent to the process cluster whatever the answer
      """
      CREATE HASH MAP entries KEY id FROM RESOURCE lookup_bundle VERSION 1
        PATH 'entries.jsonl' DECODE USING entry_codec;
      """
    Then process node "{{faulted}}" exits with failure between "0s" and "8s" after the service trigger
    And the fatal shutdown log of process node "{{faulted}}" contains "fatal failure requires immediate process exit: cause=node-owned file failed: read of resource content: Input/output error (os error 5)"
    When server process node "{{faulted}}" restarts from its existing database
    And this Plexus command is executed on process node "{{faulted}}"
      """
      LOOKUP entries KEY 'one';
      """
    Then the last command output contains
      """
      "label":"first"
      """
    And every process node is running

    Examples:
      | nodes | role     |
      | 1     | leader   |
      | 3     | follower |

  Scenario Outline: A failed sync of a staged resource copy ends the <nodes> node cluster's <role> and a restart installs the copy
    Given a <nodes> node process cluster uses the fatal shutdown default
    And the process cluster has created resource "staged_bundle"
    And the <role> process node is saved as placeholder "faulted"
    When the next "resource-archive" "sync" of process node "{{faulted}}" fails with an I/O error
    And resource "staged_bundle" is uploaded to the process cluster with file "readme.txt" whatever the answer
    Then process node "{{faulted}}" exits with failure between "0s" and "30s" after the service trigger
    And the fatal shutdown log of process node "{{faulted}}" contains "fatal failure requires immediate process exit: cause=node-owned file failed: sync of resource archive: Input/output error (os error 5)"
    When server process node "{{faulted}}" restarts from its existing database
    And the process cluster holds resource "staged_bundle" with file "readme.txt"
    Then process node "{{faulted}}" lists file "readme.txt" of resource "staged_bundle"

    Examples:
      | nodes | role     |
      | 1     | leader   |
      | 3     | follower |

  Scenario Outline: Refusals on healthy storage keep every node of a <nodes> node cluster running
    Given a <nodes> node process cluster limits resource archives to 64KiB
    And the process cluster holds resource "kept_bundle" with file "readme.txt"
    And the process cluster has created resource "refused_bundle"
    When a malformed archive upload of resource "refused_bundle" is sent to the process cluster
    Then the process cluster refuses the upload
    When resource "refused_bundle" is uploaded to the process cluster with 128 KiB of content
    Then the process cluster refuses the upload with "staging quota"
    When the installed copy of resource "kept_bundle" is removed from process node "node-1"
    Then process node "node-1" reports resource "kept_bundle" as not installed
    And every process node is running

    Examples:
      | nodes |
      | 1     |
      | 3     |
