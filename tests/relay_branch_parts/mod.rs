//! Steps that show what one branch's part of a relay holds back, and what it leaves alone.
//!
//! Layer: test harness.
//! - **Owns.** The numbered records of a scenario's named senders: how a record carries its sender
//!   and its place in that sender's order, how many each sender sent, and the order and the turns
//!   in which they reached an HTTP receiver, the active session or the observed broker. The
//!   records a scenario publishes to a Kafka topic, at once or as a stream until it ends the
//!   stream. Also the wait for an HTTP receiver that gets nothing more, and a cluster-wide metric
//!   that stays at or below a bound for a while.
//! - **Depends on.** The scenario's HTTP receivers, active session, Kafka publisher and broker
//!   observer, and the metrics its nodes expose.
//! - **Must not know.** How a relay stores a batch, lets a sender in or hands a batch on.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the public scenario boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    ops::RangeInclusive,
    time::Duration,
};

use cucumber::{gherkin::Step, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_connector_kafka::testing_rdkafka::producer::{FutureProducer, FutureRecord};
use nervix_models::{SubscriptionName, parse_duration_text};
use nervix_primitives::{
    sync::CancellationToken,
    task::AbortOnDropHandle,
    time::{Instant, sleep},
};

use super::{
    ScenarioWorld, append_cucumber_log_line, docstring, expand_placeholders, http_receiver,
};

/// How long a step waits for records that are on their way. A wait ends as soon as they arrived.
const ARRIVAL_WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(100);

/// The pause between two rounds of a stream, each of which has one record of every tenant. It
/// keeps the backlog a debug build builds up during a planned change small enough to drain.
const STREAM_PACE: Duration = Duration::from_millis(15);

/// How long the broker observer goes on listening once every streamed record arrived, so that a
/// record that arrives a second time is seen.
const REPEAT_WAIT: Duration = Duration::from_secs(3);

/// How many record numbers a failure names; the rest are counted.
const NUMBERS_SHOWN: usize = 12;

/// How many turns another sender may have between two turns of one that waits: the one its place in
/// line allows, and one more for the time the waiting sender needs to bring its next batch.
const TURNS_BETWEEN: usize = 2;

/// One record of a named sender, and its place in that sender's order, from 1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NumberedRecord {
    sender: String,
    number: usize,
}

impl NumberedRecord {
    pub(crate) fn new(sender: &str, number: usize) -> Self {
        assert!(
            !sender.is_empty() && !sender.contains(['#', '"']),
            "a sender's name separates its records from others, so '{sender}' cannot be one"
        );
        Self {
            sender: sender.to_owned(),
            number,
        }
    }

    /// The `id` the record carries, filled up to `bytes` bytes where its own text is shorter.
    pub(crate) fn id(&self, bytes: usize) -> String {
        let mut id = format!("{}#{}#", self.sender, self.number);
        if let Some(filler) = bytes.checked_sub(id.len()) {
            id.push_str(&"x".repeat(filler));
        }
        id
    }

    /// The name of the producer batch that carries this record alone.
    pub(crate) fn batch(&self) -> String {
        format!("{} {}", self.sender, self.number)
    }

    /// The record's `amount`, its number.
    pub(crate) fn amount(&self) -> i64 {
        i64::try_from(self.number).assured("a scenario sends far fewer than i64::MAX records")
    }

    /// Every numbered record whose `id` stands, quoted, in `text`, in the order it stands there.
    fn all_in(text: &str) -> Vec<Self> {
        let mut records = Vec::new();
        for quoted in text.split('"') {
            let Some((sender, rest)) = quoted.split_once('#') else {
                continue;
            };
            let Some((number, _filler)) = rest.split_once('#') else {
                continue;
            };
            let Ok(number) = number.parse::<usize>() else {
                continue;
            };
            if sender.is_empty() {
                continue;
            }
            records.push(Self::new(sender, number));
        }
        records
    }
}

/// The numbered records of a scenario: how many each sender sent, and the streams still running.
#[derive(Default)]
pub(crate) struct NumberedRecords {
    sent: BTreeMap<String, usize>,
    streams: Vec<RecordStream>,
}

impl NumberedRecords {
    /// Gives `sender` the numbers of its next `count` records.
    pub(crate) fn next_of(&mut self, sender: &str, count: usize) -> RangeInclusive<usize> {
        let sent = self.sent.entry(sender.to_owned()).or_default();
        let first = sent
            .checked_add(1)
            .assured("a scenario sends far fewer than usize::MAX records");
        *sent = sent
            .checked_add(count)
            .assured("a scenario sends far fewer than usize::MAX records");
        first..=*sent
    }

    /// How many records `sender` sent.
    pub(crate) fn sent_by(&self, sender: &str) -> usize {
        match self.sent.get(sender) {
            Some(sent) => *sent,
            None => panic!("no earlier step sends records of '{sender}'"),
        }
    }
}

/// The numbers of one sender's records, in the order they arrived.
#[derive(Debug, Default)]
struct Arrivals {
    numbers: Vec<usize>,
}

impl Arrivals {
    fn of(sender: &str, records: &[NumberedRecord]) -> Self {
        let mut numbers = Vec::new();
        for record in records {
            if record.sender == sender {
                numbers.push(record.number);
            }
        }
        Self { numbers }
    }

    /// The first arrival that is not the next record of an unbroken order from 1.
    fn disorder(&self) -> Option<String> {
        let mut due = 1_usize;
        for number in &self.numbers {
            if *number != due {
                return Some(format!(
                    "record {number} arrived where record {due} was due"
                ));
            }
            due = due
                .checked_add(1)
                .assured("a scenario sends far fewer than usize::MAX records");
        }
        None
    }

    /// The first arrival of a record before every record ahead of it arrived.
    fn overtaking(&self) -> Option<String> {
        let mut due = 1_usize;
        for number in &self.numbers {
            if *number > due {
                return Some(format!("record {number} arrived before record {due}"));
            }
            if *number == due {
                due = due
                    .checked_add(1)
                    .assured("a scenario sends far fewer than usize::MAX records");
            }
        }
        None
    }

    /// The first arrival that does not come after every earlier one.
    fn step_back(&self) -> Option<String> {
        let mut latest = 0_usize;
        for number in &self.numbers {
            if *number <= latest {
                return Some(format!("record {number} arrived after record {latest}"));
            }
            latest = *number;
        }
        None
    }

    /// The first arrival that repeats a record already seen.
    fn repeated(&self) -> Option<String> {
        let mut seen = BTreeSet::new();
        for number in &self.numbers {
            if !seen.insert(*number) {
                return Some(format!("record {number} arrived more than once"));
            }
        }
        None
    }

    fn distinct(&self) -> BTreeSet<usize> {
        self.numbers.iter().copied().collect()
    }

    /// The records 1 to `sent` that did not arrive.
    fn missing(&self, sent: usize) -> Vec<usize> {
        let distinct = self.distinct();
        (1..=sent)
            .filter(|number| !distinct.contains(number))
            .collect()
    }

    /// Everything that keeps these arrivals from being the records 1 to `sent`, each once and in
    /// order, or `None` when they are.
    fn flaws(&self, sent: usize) -> Option<String> {
        let missing = self.missing(sent);
        let mut repeated = Vec::new();
        let mut late = Vec::new();
        let mut seen = BTreeSet::new();
        let mut latest = 0_usize;
        for number in &self.numbers {
            if !seen.insert(*number) {
                repeated.push(*number);
            } else if *number < latest {
                late.push(*number);
            }
            latest = latest.max(*number);
        }
        if missing.is_empty() && repeated.is_empty() && late.is_empty() {
            return None;
        }
        Some(format!(
            "of {sent} sent, missing {}, repeated {}, out of order {}",
            numbers_shown(&missing),
            numbers_shown(&repeated),
            numbers_shown(&late),
        ))
    }
}

/// How many `numbers` there are, and the first of them.
fn numbers_shown(numbers: &[usize]) -> String {
    if numbers.is_empty() {
        return "none".to_owned();
    }
    let shown = numbers.iter().take(NUMBERS_SHOWN).collect::<Vec<_>>();
    if numbers.len() > NUMBERS_SHOWN {
        return format!("{} including {shown:?}", numbers.len());
    }
    format!("{} {shown:?}", numbers.len())
}

/// Every numbered record the HTTP receiver `receiver` got, in the order it got them.
fn received_by(world: &ScenarioWorld, receiver: &str) -> Vec<NumberedRecord> {
    let mut records = Vec::new();
    for request in http_receiver(world, receiver).captured() {
        records.extend(NumberedRecord::all_in(&String::from_utf8_lossy(
            &request.body,
        )));
    }
    records
}

fn step_duration(text: &str) -> Duration {
    parse_duration_text(text).assured("a scenario writes a literal duration")
}

fn deadline_after(wait: Duration) -> Instant {
    Instant::now()
        .checked_add(wait)
        .assured("a scenario step waits at most minutes, far inside the clock's range")
}

fn sender_names(world: &ScenarioWorld, senders: &str) -> Vec<String> {
    let mut names = Vec::new();
    for sender in expand_placeholders(world, senders).split(',') {
        names.push(sender.trim().to_owned());
    }
    names
}

/// Waits until the HTTP receiver `receiver` has every record of `sender`, none of which may ever
/// show the `flaw` a step looks for in what arrived so far.
async fn wait_for_every_record_of(
    world: &ScenarioWorld,
    receiver: &str,
    sender: &str,
    flaw: fn(&Arrivals) -> Option<String>,
) {
    let sender = expand_placeholders(world, sender);
    let count = world.numbered_records.sent_by(&sender);
    let deadline = deadline_after(ARRIVAL_WAIT);
    loop {
        nervix_primitives::task::consume_budget().await;
        let arrivals = Arrivals::of(&sender, &received_by(world, receiver));
        if let Some(flaw) = flaw(&arrivals) {
            panic!("HTTP receiver '{receiver}' got the records of '{sender}' wrong: {flaw}");
        }
        let arrived = arrivals.distinct().len();
        if arrived == count {
            append_cucumber_log_line(&format!(
                "HTTP receiver '{receiver}' has the {count} records of '{sender}' in {} arrivals",
                arrivals.numbers.len()
            ));
            return;
        }
        assert!(
            Instant::now() < deadline,
            "HTTP receiver '{receiver}' has {arrived} of the {count} records of '{sender}' after \
             {ARRIVAL_WAIT:?}, without {}",
            numbers_shown(&arrivals.missing(count))
        );
        sleep(POLL).await;
    }
}

#[then(expr = "HTTP receiver {string} eventually has every record of {string} once and in order")]
async fn then_http_receiver_has_every_record_in_order(
    world: &mut ScenarioWorld,
    receiver: String,
    sender: String,
) {
    wait_for_every_record_of(world, &receiver, &sender, Arrivals::disorder).await;
}

/// For a sender whose parallel ingestor lets records in out of order, where every record must still
/// arrive exactly once.
#[then(expr = "HTTP receiver {string} eventually has every record of {string} once")]
async fn then_http_receiver_has_every_record_once(
    world: &mut ScenarioWorld,
    receiver: String,
    sender: String,
) {
    wait_for_every_record_of(world, &receiver, &sender, Arrivals::repeated).await;
}

/// For a sender whose source brings a record again when a node ended before it acknowledged it.
#[then(
    expr = "HTTP receiver {string} eventually has every record of {string} in order, leaving out \
            repeats"
)]
async fn then_http_receiver_has_every_record_leaving_out_repeats(
    world: &mut ScenarioWorld,
    receiver: String,
    sender: String,
) {
    wait_for_every_record_of(world, &receiver, &sender, Arrivals::overtaking).await;
}

/// Waits until the receiver gets nothing more for `quiet`. A scenario uses it where the receiver
/// holds its answers, so whoever sends to it has nothing further to send, and what stands behind
/// that sender comes to rest meanwhile.
#[then(expr = "HTTP receiver {string} eventually receives no further request for {string}")]
async fn then_http_receiver_eventually_receives_no_further_request(
    world: &mut ScenarioWorld,
    receiver: String,
    quiet: String,
) {
    let window = step_duration(&quiet);
    let deadline = deadline_after(ARRIVAL_WAIT);
    let receiver_state = http_receiver(world, &receiver);
    let mut captured = receiver_state.captured().len();
    loop {
        nervix_primitives::task::consume_budget().await;
        let further = captured
            .checked_add(1)
            .assured("a scenario sends far fewer than usize::MAX requests");
        match receiver_state.wait_for_requests(further, window).await {
            Ok(requests) => captured = requests.len(),
            Err(_) => return,
        }
        assert!(
            Instant::now() < deadline,
            "HTTP receiver '{receiver}' still received requests after {ARRIVAL_WAIT:?}, \
             {captured} in all, and never none for {quiet}"
        );
    }
}

/// The most turns another sender had while one of `senders` waited, and whose they were.
struct PassedOver<'a> {
    waiting: &'a str,
    ahead: &'a str,
    turns: usize,
}

/// The worst wait among `senders` in `turns`. A sender waits from the start, because every sender
/// is in line before the reader goes on, until its own last turn.
fn worst_wait<'a>(senders: &'a [String], turns: &'a [String]) -> Option<PassedOver<'a>> {
    let mut worst: Option<PassedOver<'a>> = None;
    for waiting in senders {
        let Some(last) = turns.iter().rposition(|turn| turn == waiting) else {
            continue;
        };
        let mut since: BTreeMap<&str, usize> = BTreeMap::new();
        for turn in turns.iter().take(last) {
            if turn == waiting {
                since.clear();
                continue;
            }
            let had = since.entry(turn.as_str()).or_default();
            *had = had
                .checked_add(1)
                .assured("a scenario sends far fewer than usize::MAX records");
            let had = *had;
            let is_worse = match &worst {
                Some(worst) => worst.turns < had,
                None => true,
            };
            if is_worse {
                worst = Some(PassedOver {
                    waiting,
                    ahead: turn,
                    turns: had,
                });
            }
        }
    }
    worst
}

#[then(
    expr = "HTTP receiver {string} shows that none of the senders {string} was passed over in line"
)]
async fn then_no_sender_was_passed_over(
    world: &mut ScenarioWorld,
    receiver: String,
    senders: String,
) {
    let senders = sender_names(world, &senders);
    let mut turns = Vec::new();
    for record in received_by(world, &receiver) {
        if senders.contains(&record.sender) {
            turns.push(record.sender);
        }
    }
    append_cucumber_log_line(&format!(
        "turns at HTTP receiver '{receiver}': {}",
        turns.join(" ")
    ));
    for sender in &senders {
        assert!(
            turns.contains(sender),
            "'{sender}' never had a turn at HTTP receiver '{receiver}': {}",
            turns.join(" ")
        );
    }
    if let Some(worst) = worst_wait(&senders, &turns) {
        assert!(
            worst.turns <= TURNS_BETWEEN,
            "'{}' waited while '{}' had {} turns, where its place in line allows {TURNS_BETWEEN} \
             at most: {}",
            worst.waiting,
            worst.ahead,
            worst.turns,
            turns.join(" ")
        );
    }
}

/// The metric's total over the nodes that expose it. A node without the family counts nothing.
async fn cluster_total(world: &ScenarioWorld, metric: &str, labels: &[String]) -> f64 {
    let mut total = 0.0;
    for node in world.cluster().node_ids() {
        nervix_primitives::task::consume_budget().await;
        let counted = match world
            .cluster()
            .sum_declared_observability_metric(&node, metric, labels)
            .await
        {
            Ok(counted) => counted,
            Err(error) => panic!("node '{node}' did not report '{metric}': {error}"),
        };
        if let Some(counted) = counted {
            total += counted;
        }
    }
    total
}

#[then(expr = "cluster observability metric {string} with labels stays at most {int} for {string}")]
async fn then_cluster_metric_stays_at_most(
    world: &mut ScenarioWorld,
    metric: String,
    most: i64,
    duration: String,
    #[step] step: &Step,
) {
    let mut labels = Vec::new();
    for line in expand_placeholders(world, docstring(step)).lines() {
        let line = line.trim();
        if !line.is_empty() {
            labels.push(line.to_owned());
        }
    }
    let most: f64 = most.approx_into();
    let deadline = deadline_after(step_duration(&duration));
    let mut latest;
    loop {
        nervix_primitives::task::consume_budget().await;
        latest = cluster_total(world, &metric, &labels).await;
        assert!(
            latest <= most,
            "metric '{metric}' with labels {labels:?} totals {latest}, above {most}"
        );
        if deadline <= Instant::now() {
            break;
        }
        sleep(POLL).await;
    }
    append_cucumber_log_line(&format!(
        "metric '{metric}' with labels {labels:?} stayed at most {most} for {duration} and ended \
         at {latest}"
    ));
}

/// Waits until `relay`'s `partition` has either received 2 messages (when a remote reader's
/// forwarder took the first batch out of the owner's 1-batch place so the second entered too) or
/// received 1 message while a sender waits for room (when the reader is on the owner's node so the
/// first batch still holds that place). Either proves the second record has left its ingestor.
#[then(
    expr = "within {string} relay {string} partition {int} has received 2 messages or has \
            received 1 with a sender waiting for room"
)]
async fn then_relay_partition_received_two_or_one_waiting_for_room(
    world: &mut ScenarioWorld,
    duration: String,
    relay: String,
    partition: u32,
) {
    let deadline = deadline_after(step_duration(&duration));
    let received_labels = vec![
        format!("domain=\"{}\"", world.domain),
        "target_kind=\"RELAY\"".to_owned(),
        format!("target=\"{relay}\""),
        "direction=\"received\"".to_owned(),
        format!("partition=\"{partition}\""),
    ];
    let waiting_labels = vec!["holder=\"waiting_for_room\"".to_owned()];
    loop {
        nervix_primitives::task::consume_budget().await;
        let received = cluster_total(world, "nervix_messages_total", &received_labels).await;
        let waiting =
            cluster_total(world, "nervix_held_memory_by_holder_bytes", &waiting_labels).await;
        if received >= 2.0 || (received >= 1.0 && waiting >= 1.0) {
            append_cucumber_log_line(&format!(
                "relay '{relay}' partition {partition} left ingestor: received={received}, \
                 waiting_for_room_bytes={waiting}"
            ));
            return;
        }
        assert!(
            deadline > Instant::now(),
            "relay '{relay}' partition {partition} neither received 2 messages nor received 1 \
             with a sender waiting for room within {duration}: received={received}, \
             waiting_for_room_bytes={waiting}"
        );
        sleep(POLL).await;
    }
}

/// What the active session knows of the records of `sender` that `subscription` had to deliver.
struct SubscriptionAccount {
    delivered: Arrivals,
    lost: u64,
}

impl SubscriptionAccount {
    fn read(world: &ScenarioWorld, subscription: &SubscriptionName, sender: &str) -> Self {
        let session = world
            .active_session
            .as_ref()
            .assured("an earlier step opens the active session with its subscription");
        let mut records = Vec::new();
        for payload in session.delivered_payloads() {
            records.extend(NumberedRecord::all_in(payload));
        }
        Self {
            delivered: Arrivals::of(sender, &records),
            lost: session.lost_rows(subscription),
        }
    }

    /// The records the session received and the ones it was told it lost.
    fn accounted(&self) -> usize {
        let lost = usize::try_from(self.lost)
            .assured("supported targets have a pointer width no smaller than a scenario's rows");
        self.delivered
            .numbers
            .len()
            .checked_add(lost)
            .assured("a scenario sends far fewer than usize::MAX records")
    }
}

fn subscription_name(world: &ScenarioWorld, name: &str) -> SubscriptionName {
    SubscriptionName::parse(&expand_placeholders(world, name))
        .assured("scenario subscription names are valid")
}

/// Reads the active session's frames until `subscription` accounts for `count` records of `sender`.
async fn read_until_accounted(
    world: &mut ScenarioWorld,
    wait: &str,
    subscription: &SubscriptionName,
    sender: &str,
    count: usize,
) -> SubscriptionAccount {
    let deadline = deadline_after(step_duration(wait));
    loop {
        nervix_primitives::task::consume_budget().await;
        let read = world
            .active_session
            .as_mut()
            .assured("an earlier step opens the active session with its subscription")
            .read_for(POLL)
            .await;
        if let Err(error) = read {
            panic!("failed to read the active session's frames: {error}");
        }
        let account = SubscriptionAccount::read(world, subscription, sender);
        if let Some(step_back) = account.delivered.step_back() {
            panic!(
                "subscription '{subscription}' got the records of '{sender}' wrong: {step_back}"
            );
        }
        assert!(
            account.accounted() <= count,
            "subscription '{subscription}' delivered {} records of '{sender}' and reported {} \
             lost, more than the {count} sent",
            account.delivered.numbers.len(),
            account.lost
        );
        if account.accounted() == count {
            append_cucumber_log_line(&format!(
                "subscription '{subscription}' delivered {} of {count} records of '{sender}' and \
                 reported {} lost",
                account.delivered.numbers.len(),
                account.lost
            ));
            return account;
        }
        assert!(
            Instant::now() < deadline,
            "subscription '{subscription}' delivered {} of {count} records of '{sender}' and \
             reported {} lost within {wait}",
            account.delivered.numbers.len(),
            account.lost
        );
    }
}

#[then(
    expr = "within {string} subscription {string} of the active session delivers every record of \
            {string} in order"
)]
async fn then_subscription_delivers_every_record(
    world: &mut ScenarioWorld,
    wait: String,
    subscription: String,
    sender: String,
) {
    let subscription = subscription_name(world, &subscription);
    let sender = expand_placeholders(world, &sender);
    let count = world.numbered_records.sent_by(&sender);
    let account = read_until_accounted(world, &wait, &subscription, &sender, count).await;
    assert_eq!(
        account.lost, 0,
        "subscription '{subscription}' reported lost records of '{sender}'"
    );
}

#[then(
    expr = "within {string} subscription {string} of the active session delivers in order or \
            reports lost every record of {string}, and loses some"
)]
async fn then_subscription_accounts_for_every_record(
    world: &mut ScenarioWorld,
    wait: String,
    subscription: String,
    sender: String,
) {
    let subscription = subscription_name(world, &subscription);
    let sender = expand_placeholders(world, &sender);
    let count = world.numbered_records.sent_by(&sender);
    let account = read_until_accounted(world, &wait, &subscription, &sender, count).await;
    assert!(
        account.lost > 0,
        "subscription '{subscription}' delivered every record of '{sender}' and lost none"
    );
}

/// Records on their way to one Kafka topic until the scenario ends its streams.
pub(crate) struct RecordStream {
    topic: String,
    /// The sender of each tenant's records, `<stream>.<tenant>`.
    senders: Vec<String>,
    stop: CancellationToken,
    /// Ends with how many records each sender got into the topic.
    task: AbortOnDropHandle<io::Result<usize>>,
}

/// One tenant's part in what a step publishes, and the sender its records name.
struct PublishedTenant {
    tenant: String,
    sender: String,
}

/// The tenants of a comma-separated list, each with its sender `<source>.<tenant>`.
fn published_tenants(world: &ScenarioWorld, tenants: &str, source: &str) -> Vec<PublishedTenant> {
    let mut published = Vec::new();
    for tenant in sender_names(world, tenants) {
        let sender = format!("{source}.{tenant}");
        published.push(PublishedTenant { tenant, sender });
    }
    published
}

/// Publishes one record of each tenant, numbered `round`, each once the broker confirmed the one
/// before, so the topic holds every sender's records once and in order.
async fn publish_round(
    producer: &FutureProducer,
    topic: &str,
    tenants: &[PublishedTenant],
    round: usize,
) -> io::Result<()> {
    for tenant in tenants {
        nervix_primitives::task::consume_budget().await;
        let record = serde_json::json!({
            "id": NumberedRecord::new(&tenant.sender, round).id(0),
            "amount": round,
            "tenant": tenant.tenant,
        })
        .to_string();
        let delivery = producer
            .send(
                FutureRecord::<(), str>::to(topic).payload(&record),
                ARRIVAL_WAIT,
            )
            .await;
        if let Err((error, _)) = delivery {
            return Err(io::Error::other(error));
        }
    }
    Ok(())
}

fn record_producer(world: &ScenarioWorld, topic: &str) -> FutureProducer {
    match world.cluster().ordered_kafka_producer() {
        Ok(producer) => producer,
        Err(error) => panic!("no Kafka producer for topic '{topic}': {error}"),
    }
}

#[when(
    expr = "{int} interleaved records of each of the tenants {string} are published to Kafka \
            topic {string} as {string}"
)]
async fn when_interleaved_records_are_published(
    world: &mut ScenarioWorld,
    count: usize,
    tenants: String,
    topic: String,
    source: String,
) {
    let topic = expand_placeholders(world, &topic);
    let tenants = published_tenants(world, &tenants, &source);
    publish_rounds(world, &topic, &tenants, count).await;
}

/// Publishes the next `count` records of each of `tenants` to `topic`, in turn.
async fn publish_rounds(
    world: &mut ScenarioWorld,
    topic: &str,
    tenants: &[PublishedTenant],
    count: usize,
) {
    let producer = record_producer(world, topic);
    let mut rounds = 1..=count;
    for tenant in tenants {
        rounds = world.numbered_records.next_of(&tenant.sender, count);
    }
    for round in rounds {
        nervix_primitives::task::consume_budget().await;
        if let Err(error) = publish_round(&producer, topic, tenants, round).await {
            panic!("record {round} did not reach Kafka topic '{topic}': {error}");
        }
    }
}

/// Publishes one round of records after another to `topic` until `stop`, and ends with how many.
async fn stream_records(
    producer: FutureProducer,
    topic: String,
    tenants: Vec<PublishedTenant>,
    stop: CancellationToken,
) -> io::Result<usize> {
    let mut rounds = 0_usize;
    while !stop.is_cancelled() {
        nervix_primitives::task::consume_budget().await;
        rounds = rounds
            .checked_add(1)
            .assured("a scenario streams far fewer than usize::MAX rounds");
        publish_round(&producer, &topic, &tenants, rounds).await?;
        sleep(STREAM_PACE).await;
    }
    Ok(rounds)
}

#[when(
    expr = "interleaved records of tenants {string} begin streaming to Kafka topic {string} as \
            {string}"
)]
async fn when_records_begin_streaming(
    world: &mut ScenarioWorld,
    tenants: String,
    topic: String,
    source: String,
) {
    let topic = expand_placeholders(world, &topic);
    let tenants = published_tenants(world, &tenants, &source);
    let mut senders = Vec::new();
    for tenant in &tenants {
        senders.push(tenant.sender.clone());
    }
    let producer = record_producer(world, &topic);
    let stop = CancellationToken::new();
    let task = nervix_primitives::task::spawn(stream_records(
        producer,
        topic.clone(),
        tenants,
        stop.clone(),
    ));
    append_cucumber_log_line(&format!("kafka stream: topic={topic} senders={senders:?}"));
    world.numbered_records.streams.push(RecordStream {
        topic,
        senders,
        stop,
        task: AbortOnDropHandle::new(task),
    });
}

#[when("the record streams end")]
async fn when_the_record_streams_end(world: &mut ScenarioWorld) {
    let running = std::mem::take(&mut world.numbered_records.streams);
    assert!(
        !running.is_empty(),
        "an earlier step begins the record streams"
    );
    for stream in &running {
        stream.stop.cancel();
    }
    for stream in running {
        nervix_primitives::task::consume_budget().await;
        let topic = stream.topic;
        let joined = match nervix_primitives::time::timeout(ARRIVAL_WAIT, stream.task).await {
            Ok(joined) => joined,
            Err(_) => panic!("the record stream to topic '{topic}' did not end"),
        };
        let sent = match joined {
            Ok(Ok(sent)) => sent,
            Ok(Err(error)) => panic!("the record stream to topic '{topic}' failed: {error}"),
            Err(error) => panic!("the record stream to topic '{topic}' did not finish: {error}"),
        };
        append_cucumber_log_line(&format!(
            "kafka stream ended: topic={topic} senders={:?} records of each={sent}",
            stream.senders
        ));
        for sender in stream.senders {
            world.numbered_records.next_of(&sender, sent);
        }
    }
}

/// Every numbered record of the scenario arrives at the observed broker once, and each sender's in
/// the order it was sent. A record is missing once nothing arrived for `silence`, however long all
/// of them take together. The observer goes on listening for a while once everything arrived, so a
/// record that arrives again is seen, and a failure names what is wrong with every sender.
#[then(
    expr = "the observed broker has every numbered record exactly once and in order, with at most \
            {string} between two of them"
)]
async fn then_the_broker_has_every_numbered_record(world: &mut ScenarioWorld, silence: String) {
    let silence = step_duration(&silence);
    let sent = world.numbered_records.sent.clone();
    assert!(!sent.is_empty(), "an earlier step sends numbered records");
    let mut arrivals = BTreeMap::new();
    let mut missing = BTreeSet::new();
    for (sender, count) in &sent {
        arrivals.insert(sender.clone(), Arrivals::default());
        for number in 1..=*count {
            missing.insert((sender.clone(), number));
        }
    }
    let mut strangers = Vec::new();
    let mut listens_until = None;
    loop {
        nervix_primitives::task::consume_budget().await;
        let wait = if missing.is_empty() {
            let until = *listens_until.get_or_insert_with(|| deadline_after(REPEAT_WAIT));
            until.saturating_duration_since(Instant::now())
        } else {
            silence
        };
        let read = world
            .broker_observer
            .as_mut()
            .assured("an earlier step observes the output topic")
            .try_next_message(wait)
            .await;
        let message = match read {
            Ok(Some(message)) => message,
            Ok(None) => break,
            Err(error) => panic!("failed while reading the numbered records: {error}"),
        };
        let records = NumberedRecord::all_in(&message.payload);
        if records.is_empty() {
            strangers.push(message.payload);
            continue;
        }
        for record in records {
            let Some(arrivals) = arrivals.get_mut(&record.sender) else {
                strangers.push(message.payload.clone());
                continue;
            };
            arrivals.numbers.push(record.number);
            missing.remove(&(record.sender, record.number));
        }
    }
    let mut flaws = Vec::new();
    for (sender, count) in &sent {
        let arrived = arrivals
            .get(sender)
            .verified("the loop above gave every sender its arrivals");
        match arrived.flaws(*count) {
            Some(flaw) => flaws.push(format!("{sender}: {flaw}")),
            None => append_cucumber_log_line(&format!(
                "every record of '{sender}' arrived once and in order: {count}"
            )),
        }
    }
    if !strangers.is_empty() {
        strangers.truncate(NUMBERS_SHOWN);
        flaws.push(format!("records no step sent: {strangers:?}"));
    }
    assert!(
        flaws.is_empty(),
        "the observed broker did not get every numbered record exactly once and in order: {}",
        flaws.join("; ")
    );
}
