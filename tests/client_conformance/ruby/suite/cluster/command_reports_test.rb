# frozen_string_literal: true

module RubySuite
  # The typed reports of a DROP, a STOP and a SYNC: what a dropped entity discarded, how a stop ended
  # and what it cut, and how far each partition of a domain came. Each test creates the graph it
  # drops, stops or saves.
  class CommandReportsTest < ClusterTest
    def test_a_drop_report_says_what_the_dropped_entity_discarded
      rows_held_by_a_reorderer(session, cluster.domain) do |reorderer, ordered|
        # ANCHOR: drop_report
        outcome = execute("DROP REORDERER #{reorderer};")
        assert_instance_of NX::Outcome, outcome
        report = outcome.drop_report
        outcome = nil
        GC.start
        assert_instance_of NX::DropReport, report
        assert_equal 1, report.entities.length
        entity = report.entities.fetch(0)
        assert_instance_of NX::DroppedEntity, entity
        assert_equal ['REORDERER', reorderer], [entity.kind, entity.name]
        assert_equal({ NX::DiscardedWorkKind::HELD_ROWS => 2 }, entity.discarded)
        assert_empty report.unreported
        # ANCHOR_END: drop_report
        empty = execute("DROP RELAY #{ordered};").drop_report
        assert_equal({}, empty.entities.fetch(0).discarded)
      end
      assert_nil execute('SHOW NODES;').drop_report
      assert_nil execute('SHOW NODES;').stop_report
      assert_nil execute('SHOW NODES;').sync_report
    end

    def test_a_stop_report_says_how_the_stop_ended_and_what_it_cut
      domain = "#{cluster.domain}_#{unique('stop')}"
      completed("CREATE UNPACED DOMAIN #{domain};")
      owner = cluster.connect(domain: domain)
      begin
        completed('START;', owner)
        rows_held_by_a_reorderer(owner, domain) do |reorderer, _ordered|
          # ANCHOR: stop_report
          outcome = execute('STOP;', owner)
          assert_instance_of NX::Outcome, outcome
          report = outcome.stop_report
          assert_instance_of NX::StopReport, report
          assert_equal domain, report.domain
          assert_equal NX::StopEnding::COMPLETED, report.ending
          assert_nil report.enforcing_request
          cuts = report.nodes.flat_map do |node|
            assert_instance_of NX::StopNode, node
            # A node that left or restarted before it reported has no cuts to show.
            refute_nil node.cuts, node.node
            node.cuts
          end
          assert_equal 1, cuts.length
          cut = cuts.fetch(0)
          assert_instance_of NX::StopCut, cut
          assert_equal ['REORDERER', reorderer], [cut.entity_kind, cut.entity]
          assert_equal NX::StopCutKind::REORDERER_ROWS, cut.kind
          assert_equal NX::StopCutReason::NOT_SAVED_YET, cut.reason
          assert_equal 2, cut.items
          # ANCHOR_END: stop_report
          assert_nil outcome.drop_report
        end
        completed('START;', owner)
        enforced = execute('STOP ENFORCE AFTER 0s;', owner)
        assert_equal NX::StopEnding::ENFORCED_BY_OPERATOR, enforced.stop_report.ending
        assert_equal enforced.execution_reference, enforced.stop_report.enforcing_request
      ensure
        owner.close
      end
    end

    def test_a_sync_report_says_how_far_each_partition_came
      domain = "#{cluster.domain}_#{unique('sync')}"
      emitter = unique('receipts')
      completed("CREATE UNPACED DOMAIN #{domain};")
      owner = cluster.connect(domain: domain)
      begin
        completed('START;', owner)
        [
          "CREATE SCHEMA row_#{emitter} ( id U32 );",
          "CREATE RELAY rows_#{emitter} SCHEMA row_#{emitter} UNPARAMETRIZED;",
          "CREATE CLIENT CONSUMER EMITTER #{emitter} FROM rows_#{emitter} TO SCHEMA row_#{emitter} " \
          'MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ' \
          'INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;'
        ].each { |statement| completed(statement, owner) }
        rows_held_by_a_reorderer(owner, domain) do |reorderer, _ordered|
          # ANCHOR: sync_report
          outcome = execute('SYNC DURABLE TO OWNER;', owner)
          assert_instance_of NX::Outcome, outcome
          assert_equal NX::Disposition::COMPLETED, outcome.disposition, outcome.message
          report = outcome.sync_report
          assert_instance_of NX::SyncReport, report
          assert_equal domain, report.domain
          assert_equal NX::SyncLevel::DURABLE_TO_OWNER, report.level
          assert_equal NX::SyncEnding::REACHED, report.ending
          report.partitions.each do |partition|
            assert_instance_of NX::PartitionSync, partition
            assert_equal NX::PartitionSyncOutcome::REACHED, partition.outcome
            refute_nil partition.owner
          end
          # What an emitter has not sent yet has no saved form, so no SYNC covers it.
          assert_equal 1, report.unsaved.length
          kept = report.unsaved.fetch(0)
          assert_instance_of NX::UnsavedStates, kept
          assert_equal ['EMITTER', emitter], [kept.entity_kind, kept.entity]
          assert_equal [NX::OwnershipStateComponent::EMITTER_UNCOMMITTED_RECORDS], kept.states
          # ANCHOR_END: sync_report
          assert_nil report.level_replicas
          assert_nil report.cancel_after_nanos
          entities = report.partitions.map do |partition|
            assert_instance_of NX::PartitionSync, partition
            assert_equal NX::InspectionUnitKind::SINGLE, partition.unit_kind
            assert_nil partition.unit_index
            assert_equal 0, partition.asked
            assert_nil partition.waiting_for
            assert_nil partition.failure
            [partition.entity_kind, partition.entity]
          end
          assert_equal [['EMITTER', emitter], ['INGESTOR', "readings_in_#{reorderer}"], ['REORDERER', reorderer]], entities
          RubySuite.wait_until('no partition waited for more servers') do
            every_partition_waits_for_more_servers?(owner)
          end
          assert_nil completed('STOP;', owner).sync_report
        end
      ensure
        owner.close
      end
    end

    private

    # Asks for more replicas than the cluster has servers, which only the statement's own limit ends.
    # A partition that was still saving then waited for that, so the caller asks again.
    def every_partition_waits_for_more_servers?(owner)
      # ANCHOR: sync_report_cancelled
      outcome = execute('SYNC IN MEMORY TO 8 REPLICAS CANCEL AFTER 1s;', owner)
      assert_equal NX::Disposition::FAILED, outcome.disposition
      report = outcome.sync_report
      assert_instance_of NX::SyncReport, report
      assert_equal NX::SyncEnding::CANCELLED_BY_LIMIT, report.ending
      waits = report.partitions.map do |partition|
        assert_instance_of NX::PartitionSync, partition
        assert_equal NX::PartitionSyncOutcome::CANCELLED, partition.outcome
        assert_operator partition.confirmed, :<, partition.asked
        partition.waiting_for
      end
      # ANCHOR_END: sync_report_cancelled
      assert_equal NX::SyncLevel::IN_MEMORY_TO_REPLICAS, report.level
      assert_equal 8, report.level_replicas
      assert_equal 1_000_000_000, report.cancel_after_nanos
      assert_equal 3, waits.length
      waits.all? do |wait|
        assert_instance_of NX::SyncWait, wait
        next false unless wait.kind == NX::SyncWaitKind::SERVERS

        # A server beside the owner keeps each copy, and the cluster has at most three.
        assert_operator wait.assigned, :<, 3
        assert_nil wait.states
        assert_nil wait.nodes
        true
      end
    end

    # Two rows a reorderer holds back until its route's hourly flush, published through a client
    # ingestor whose producer stays open with their submission pending. Yields the reorderer's name and
    # the name of the relay it writes to.
    def rows_held_by_a_reorderer(owner, domain)
      reorderer = unique('held')
      ordered = "ordered_#{reorderer}"
      [
        "CREATE SCHEMA reading_#{reorderer} ( id U32 );",
        "CREATE RELAY readings_#{reorderer} SCHEMA reading_#{reorderer} UNPARAMETRIZED;",
        "CREATE RELAY #{ordered} SCHEMA reading_#{reorderer} UNPARAMETRIZED;",
        "CREATE CLIENT PRODUCER INGESTOR readings_in_#{reorderer} FROM SCHEMA reading_#{reorderer} " \
        'MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND ' \
        "TIMESTAMP NOW TO readings_#{reorderer} INHERIT ALL UNPARAMETRIZED " \
        'FLUSH IMMEDIATE;',
        "CREATE REORDERER #{reorderer} FROM readings_#{reorderer} BY SCHEMA reading_#{reorderer} " \
        'INHERIT id MAX TIME 1h ' \
        "UNPARAMETRIZED TO #{ordered} INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;"
      ].each { |statement| completed(statement, owner) }
      fields = NX::Fields.new
      fields.add('id', NX::FieldType::U32)
      writing = owner.open_ingestor(domain, "readings_in_#{reorderer}", fields,
                                    batches: 1, bytes: 1 << 20, cancel: RubySuite.deadline)
      begin
        builder = NX::BatchBuilder.new(writing.schema, 2)
        builder.fixed(0, 0, [1, 2].pack('L2'))
        writing.submit(builder.finish, cancel: RubySuite.deadline)
        RubySuite.wait_until('the reorderer did not hold both rows') do
          state = execute("SHOW REORDERER #{reorderer} STATE pending FORMAT JSON;", owner)
          table = state.state_inspection&.table
          !table.nil? && table.rows == 2
        end
        yield reorderer, ordered
      ensure
        writing.close(cancel: RubySuite.deadline)
      end
    end
  end
end
