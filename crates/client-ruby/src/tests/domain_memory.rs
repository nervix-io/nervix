//! The Ruby projection of a domain's memory report.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** Generated reports that hold every kind of fact between them, and the Ruby code that
//!   reads every fact of them.
//! - **Depends on.** The production report classes, the host view and the vocabulary's generators.
//! - **Must not know.** How a figure is measured or planned, or how the report travels.

use magnus::{Error, Ruby, function, prelude::*};
use meticulous::OptionExt as _;
use nervix_arbitrary::{Arbitrary, Domain, domain_memory_facts};
use nervix_client_host as host;
use nervix_models::DomainMemory;

/// How many reports the Ruby code reads. [`check`] holds them to every kind of fact.
const REPORTS: u32 = 96;

/// What a line of a report's facts begins with, or ends with, once for each kind of fact.
const BEGINNINGS: [&str; 28] = [
    "total 1 ",
    "total 2 ",
    "server ",
    "reading ",
    "unavailable ",
    "room ",
    "memory 1 none none ",
    "memory 2 GPU-",
    "graph node ",
    "no plan",
    "plan none ",
    "graph node total 2 ",
    "holds 1 none none ",
    "holds 2 GPU-",
    "limit 1 ",
    "limit 2 ",
    "limit 3 ",
    "limit 4 ",
    "buffer holds ",
    "buffer bounded by ",
    "buffer accounting ",
    "buffer declaration ",
    "buffer owner ",
    "buffer limit ",
    "uncounted 1 ",
    "uncounted 2 ",
    "uncounted 3 ",
    "crowded ",
];
const ENDINGS: [&str; 2] = ["holdings none", "holdings 0"];

/// The report of one number. The bytes its generator reads its choices from differ from one number
/// to the next and are the same in every run.
fn generated(number: u32) -> DomainMemory {
    let mut state = number.wrapping_mul(0x9E37_79B9) | 1;
    let mut input = Vec::with_capacity(4096);
    while input.len() < 4096 {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        input.extend(state.to_le_bytes());
    }
    Arbitrary::new(&input, Domain::Vocabulary).domain_memory()
}

fn report(number: u32) -> crate::domain_memory::DomainMemory {
    let mut outcome = super::command_reports::reported_nothing();
    outcome.domain_memory = Some(Box::new(generated(number)));
    let memory = host::Outcome::new(outcome)
        .domain_memory()
        .assured("the fixture's outcome carries the report");
    crate::domain_memory::DomainMemory::new(memory)
}

fn facts(number: u32) -> String {
    domain_memory_facts(&generated(number))
}

pub(super) fn check(ruby: &Ruby) -> Result<(), Error> {
    let everything: String = (0..REPORTS).map(facts).collect();
    for beginning in BEGINNINGS {
        assert!(
            everything.lines().any(|fact| fact.starts_with(beginning)),
            "no report holds a fact {beginning:?}"
        );
    }
    for ending in ENDINGS {
        assert!(
            everything.lines().any(|fact| fact == ending),
            "no report holds the fact {ending:?}"
        );
    }
    let fixture = ruby.define_module("RubyDomainMemoryFixture")?;
    fixture.const_set("REPORTS", REPORTS)?;
    fixture.define_singleton_method("report", function!(report, 1))?;
    fixture.define_singleton_method("facts", function!(facts, 1))?;
    ruby.eval::<magnus::Value>(
        r##"
nx = Nervix::Client
fixture = RubyDomainMemoryFixture
figure = ->(amount) { "#{amount.bytes} #{amount.at_least}" }
place = ->(memory) { "#{memory.memory_class} #{memory.gpu || 'none'} #{memory.gpu_instance || 'none'}" }
read = lambda do |memory|
  lines = []
  fact = ->(*values) { lines << values.map { |value| value.nil? ? 'none' : value }.join(' ') }
  totals = ->(about, entries) { entries.each { |total| fact.(about, total.memory_class, figure.(total.held)) } }
  totals.('total', memory.totals)
  memory.servers.each do |server|
    fact.('server', server.server)
    reading = server.reading
    raise 'a server answers or does not' if reading.nil? == server.unavailable.nil?
    if reading.nil?
      fact.('unavailable', server.unavailable)
      next
    end
    fact.('reading', reading.held_bytes, reading.data_limit_bytes)
    room = reading.room
    fact.('room', room.bytes, room.bound, room.complete, room.control_group)
    reading.memories.each { |held| fact.('memory', place.(held.memory), figure.(held.held)) }
  end
  memory.graph_nodes.each do |node|
    fact.('graph node', node.entity_kind, node.entity)
    plan = node.plan
    if plan.nil?
      fact.('no plan')
    else
      fact.('plan', plan.request_bytes, figure.(plan.planned), plan.basis, figure.(plan.maximum))
    end
    totals.('graph node total', node.totals)
    node.servers.each do |on_server|
      fact.('on', on_server.server, on_server.planned && figure.(on_server.planned))
      holdings = on_server.holdings
      fact.('holdings', holdings && holdings.length)
      (holdings || []).each do |held|
        fact.('holds', place.(held.memory), figure.(held.held), held.own_bytes, held.shared_bytes)
        held.limits.each do |limited|
          fact.('limit', limited.resource, limited.limit_bytes, limited.copies, limited.used_bytes, limited.fullest_bytes)
        end
        held.buffers.each do |buffer|
          fact.('buffer', buffer.connector, buffer.entity, buffer.buffer)
          unless buffer.held_bytes.nil?
            fact.('buffer holds', buffer.held_bytes)
          else
            fact.('buffer bounded by', buffer.bounded_by) unless buffer.bounded_by.nil?
          end
          fact.('buffer accounting', buffer.accounting)
          fact.('buffer declaration', buffer.declared_bound)
          fact.('buffer owner', buffer.owner, buffer.owner_count, buffer.shared_client)
          buffer.limits.each do |limit|
            raise 'expected a connector buffer limit' unless limit.is_a?(Nervix::Client::ConnectorBufferLimit)
            fact.('buffer limit', limit.amount, limit.unit, limit.scope)
          end
        end
      end
    end
  end
  memory.branches.each do |branches|
    fact.('branches', branches.parametrizer, branches.max_branches, branches.counted)
    branches.uncounted.each do |uncounted|
      fact.('uncounted', uncounted.reason, uncounted.partitions, uncounted.server, uncounted.detail)
    end
  end
  memory.crowded.each { |crowded| fact.('crowded', crowded.parametrizer, crowded.partitions, crowded.max_branches) }
  lines.map { |line| "#{line}\n" }.join
end
fixture::REPORTS.times do |number|
  text = read.(fixture.report(number))
  expected = fixture.facts(number)
  raise "report #{number}: #{text.inspect} is not #{expected.inspect}" unless text == expected
end
classes = nx::PhysicalMemoryClass
raise 'the classes of memory' unless [classes::HOST, classes::GPU] == [1, 2]
limited = nx::LimitedResource
raise 'the limited resources' unless [
  limited::WINDOW_STATE, limited::CARRIED_STATE, limited::GUEST_MEMORY, limited::GUEST_TABLES
] == [1, 2, 3, 4]
reasons = nx::UncountedReason
raise 'the reasons' unless [reasons::WITHOUT_SERVER, reasons::UNANSWERED, reasons::NOT_INSTALLED] == [1, 2, 3]
servers = fixture::REPORTS.times.flat_map { |number| fixture.report(number).servers }
GC.start
raise 'a server outlives its report' unless servers.all? { |server| server.server.length.positive? }
"##,
    )?;
    Ok(())
}
