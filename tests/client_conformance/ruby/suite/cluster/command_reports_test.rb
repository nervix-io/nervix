# frozen_string_literal: true

module RubySuite
  # The typed reports of a DROP and a STOP: what a dropped entity discarded, and how a stop ended and
  # what it cut. Each test creates the graph it drops or stops.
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

    private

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
