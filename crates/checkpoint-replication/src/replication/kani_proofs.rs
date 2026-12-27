//! Proofs of which of a replica's answers its owner goes by, for the orders in which they arrive.
//!
//! Layer: test harness.
//!
//! - **Owns.** The claims of the owner's record of one replica: within one run of the replica's
//!   node the newest answer that arrived stands, and once the owner is told that the node runs
//!   anew, the replica counts as refusing offers only if the new run refused them.
//! - **Depends on.** The production record of what a replica said and was offered.
//! - **Must not know.** How an answer travels, how the owner learns of a run, or the lock around
//!   the record.
//!
//! Each proof takes one step. It starts from every record the events so far can leave, lets one
//! more event happen, and finds such a record again. The record of a replica that said nothing is
//! one of them, so the claims hold after any number of events.

use nervix_models::ClusterNodeIncarnation;

use super::{ReadinessSwitch, ReplicaOffers, SaidReadiness};

/// One answer of a run, with the number the run gave it.
#[derive(Clone, Copy, PartialEq, Eq, kani::Arbitrary)]
struct Answer {
    number: u64,
    ready: bool,
}

impl Answer {
    /// The answer as the owner receives it from `run`.
    fn switch(self, run: ClusterNodeIncarnation) -> ReadinessSwitch {
        ReadinessSwitch {
            incarnation: run,
            counter: self.number,
        }
    }

    /// Whether this answer is newer than `newest`, the newest one of its run that arrived before.
    ///
    /// A run draws the number of an answer while it notes the answer. So a later answer has a
    /// higher number, and a number that arrives again brings the same answer.
    fn follows(self, newest: Option<Self>) -> bool {
        let Some(newest) = newest else {
            return true;
        };
        kani::assume(self.number != newest.number || self == newest);
        self.number > newest.number
    }
}

fn any_run() -> ClusterNodeIncarnation {
    ClusterNodeIncarnation::new(kani::any())
}

/// The record an owner has of a replica whose `answer` in `run` it goes by.
fn going_by(run: ClusterNodeIncarnation, answer: Option<Answer>) -> ReplicaOffers {
    ReplicaOffers {
        said: answer.map(|answer| SaidReadiness {
            switch: answer.switch(run),
            ready: answer.ready,
        }),
        offered: kani::any(),
    }
}

/// The answer the owner goes by and the run that gave it.
fn on_record(owner: &ReplicaOffers) -> Option<(ClusterNodeIncarnation, Answer)> {
    owner.said.map(|said| {
        let answer = Answer {
            number: said.switch.counter,
            ready: said.ready,
        };
        (said.switch.incarnation, answer)
    })
}

/// The answers of a run arrive in any order, and any of them more than once, while the member list
/// names the run. The owner goes by the newest that arrived so far. It counts a "ready" exactly when
/// that is newer than every answer before it, and then forgets what it offered, so the replica is
/// offered the newest copy again.
#[kani::proof]
fn the_newest_answer_of_a_run_stands() {
    let silent = ReplicaOffers::default();
    assert!(on_record(&silent).is_none() && silent.is_ready());

    let run = any_run();
    let newest: Option<Answer> = kani::any();
    let mut owner = going_by(run, newest);
    let offered = owner.offered;
    let arriving: Answer = kani::any();
    let newer = arriving.follows(newest);

    let mut counted = false;
    if arriving.ready {
        counted = owner.hears_ready(arriving.switch(run));
    } else {
        owner.hears_not_ready(arriving.switch(run), Some(run));
    }

    let stands = match newest {
        Some(newest) if !newer => newest,
        Some(_) | None => arriving,
    };
    assert!(on_record(&owner) == Some((run, stands)));
    assert_eq!(owner.is_ready(), stands.ready);
    assert_eq!(counted, arriving.ready && newer);
    assert_eq!(owner.offered, if counted { None } else { offered });

    let overtaken_by = newest.filter(|newest| arriving.number < newest.number);
    let following = newest.filter(|newest| arriving.number > newest.number);
    kani::cover!(
        !arriving.ready && overtaken_by.is_some_and(|newest| newest.ready),
        "a refusal arrives after the answer that took it back"
    );
    kani::cover!(
        arriving.ready && overtaken_by.is_some_and(|newest| !newest.ready),
        "a ready arrives after the refusal that followed it"
    );
    kani::cover!(newest == Some(arriving), "the newest answer arrives twice");
    kani::cover!(
        arriving.ready && following.is_some_and(|newest| !newest.ready),
        "a ready takes a refusal back"
    );
    kani::cover!(
        !arriving.ready && following.is_some_and(|newest| newest.ready),
        "a refusal follows a ready"
    );
    kani::cover!(
        arriving.number == u64::MAX && following.is_some_and(|newest| newest.number == 0),
        "the numbers span the whole range"
    );
}

/// What reached the owner of a replica whose node ended and runs anew.
struct Restart {
    /// The run that follows the ones that ended.
    next: ClusterNodeIncarnation,
    owner: ReplicaOffers,
    /// The newest answer of the next run that arrived.
    newest: Option<Answer>,
    /// Whether the member list names the next run from now on.
    named: bool,
    /// Whether the owner was told of the next run since then.
    told: bool,
}

impl Restart {
    /// Before the first event.
    fn unseen(next: ClusterNodeIncarnation) -> Self {
        Self {
            next,
            owner: ReplicaOffers::default(),
            newest: None,
            named: false,
            told: false,
        }
    }

    /// Everything the events before can leave.
    fn any() -> Self {
        let seen = Self {
            next: any_run(),
            owner: going_by(any_run(), kani::any()),
            newest: kani::any(),
            named: kani::any(),
            told: kani::any(),
        };
        kani::assume(seen.holds());
        seen
    }

    /// What every event leaves true.
    ///
    /// The owner goes by a "ready" of the next run until a newer answer of that run arrives. A
    /// refusal it doesn't go by came before the member list named the next run, or word of another
    /// run made the owner forget it. Once the owner was told of the next run, it goes by no refusal
    /// of another one.
    fn holds(&self) -> bool {
        if self.told && !self.named {
            return false;
        }
        let takes_offers = self.newest.is_some_and(|newest| newest.ready);
        match (on_record(&self.owner), self.newest) {
            (None, _) => !takes_offers,
            (Some((run, said)), _) if run != self.next => {
                !takes_offers && (said.ready || !self.told)
            }
            (Some((_, said)), Some(newest)) => {
                said == newest || (said.number < newest.number && !newest.ready)
            }
            (Some(_), None) => false,
        }
    }
}

/// The replica's node ends and runs anew. From some moment on the member list names the next run.
/// Before that it names any run or none, as often as it likes. The interconnect admits a connection
/// of the next run only once that of the run before is gone, so the answers of the runs that ended
/// arrive before the first one of the next. Apart from that, answers arrive in any order, and any of
/// them more than once. The owner may be told of any run at any moment.
///
/// Once the owner was told of the next run after the member list settled on it, the replica counts
/// as refusing offers only while the newest answer of that run is a refusal, whatever the runs before
/// left or still say. A "ready" newer than every other answer of the next run always counts. Word of
/// a run has the owner offer its newest copy again exactly when it ended a refusal.
#[kani::proof]
fn a_run_that_ended_refuses_nothing_for_the_next_one() {
    assert!(Restart::unseen(any_run()).holds());

    let mut seen = Restart::any();
    let told = seen.told;
    let newest = seen.newest;
    let before = on_record(&seen.owner);
    let took_offers = seen.owner.is_ready();
    let live = if seen.named {
        Some(seen.next)
    } else if kani::any() {
        Some(any_run())
    } else {
        None
    };
    let mut late_refusal = false;
    let mut unnamed_refusal = false;
    let mut overtaken_refusal = false;
    let mut refuses = false;
    let mut takes_back = false;
    let mut word_of: Option<ClusterNodeIncarnation> = None;
    let mut ended = false;

    let event: u8 = kani::any_where(|event| *event < 4);
    match event {
        0 => {
            let earlier = any_run();
            kani::assume(earlier != seen.next && newest.is_none());
            let answer: Answer = kani::any();
            if answer.ready {
                let _counts_or_not: bool = seen.owner.hears_ready(answer.switch(earlier));
            } else {
                seen.owner.hears_not_ready(answer.switch(earlier), live);
                late_refusal = seen.named;
            }
        }
        1 => {
            let answer: Answer = kani::any();
            let newer = answer.follows(newest);
            if answer.ready {
                let counted = seen.owner.hears_ready(answer.switch(seen.next));
                assert!(counted || !newer);
                takes_back = told && !took_offers;
            } else {
                seen.owner.hears_not_ready(answer.switch(seen.next), live);
                unnamed_refusal = newer && live != Some(seen.next);
                overtaken_refusal = told && newest.is_some_and(|newest| newest.ready) && !newer;
                refuses = told && took_offers && !seen.owner.is_ready();
            }
            if newer {
                seen.newest = Some(answer);
            }
        }
        2 => seen.named = true,
        _ => {
            let run = any_run();
            ended = seen.owner.runs(run);
            assert_eq!(ended, !took_offers && seen.owner.is_ready());
            seen.told |= seen.named && run == seen.next;
            word_of = Some(run);
        }
    }

    assert!(seen.holds());
    if seen.told && !seen.owner.is_ready() {
        assert!(seen.newest.is_some_and(|newest| !newest.ready));
    }

    kani::cover!(
        ended && word_of == Some(seen.next),
        "word of the next run ends a refusal"
    );
    kani::cover!(
        ended
            && word_of == Some(seen.next)
            && before.is_some_and(|(refused_in, _)| refused_in > seen.next),
        "the clock stepped back between the run that refused and the next one"
    );
    kani::cover!(
        late_refusal,
        "the refusal of a run that ended arrives once the member list names the next one"
    );
    kani::cover!(
        word_of.is_some_and(|run| run != seen.next)
            && before.is_some_and(|(run, said)| run == seen.next && said.ready),
        "word of an earlier run comes after a ready of the next one"
    );
    kani::cover!(
        overtaken_refusal,
        "a refusal of the next run arrives after the answer that took it back"
    );
    kani::cover!(
        unnamed_refusal,
        "the next run refuses before the member list names it"
    );
    kani::cover!(refuses, "the next run refuses offers");
    kani::cover!(takes_back, "the next run takes its refusal back");
}
