//! Nodes that other nodes ask what they did that can end a wait for a planned move.
//!
//! Layer: test harness.
//!
//! - **Owns.** Answering that question for a node's runtime over its loopback transport, a run of a
//!   node that answers nothing else and can crash, and the count of the questions asked and of those
//!   still open.
//! - **Depends on.** The production answer, authenticated loopback transports and the runtime's test
//!   fixtures.
//! - **Must not know.** What a hold keeps from working, or why anyone waits for its end.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::Transport;
use nervix_primitives::{sync::watch, time::timeout};

use super::*;
use crate::{
    application::test_fixtures::TestCertificateAuthority,
    runtime::test_fixtures::{attach_loopback_cluster_over, connect_transports, named},
};

/// How often other nodes asked a node what it did that can end a wait for a planned move, and how
/// many of those questions it has yet to answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(in crate::runtime) struct ReleaseQuestions {
    pub(in crate::runtime) asked: u64,
    pub(in crate::runtime) open: u64,
}

/// A question that counts as open until it is answered or withdrawn.
struct OpenQuestion {
    questions: watch::Sender<ReleaseQuestions>,
}

impl OpenQuestion {
    fn begin(questions: &watch::Sender<ReleaseQuestions>) -> Self {
        questions.send_modify(|seen| {
            seen.asked += 1;
            seen.open += 1;
        });
        Self {
            questions: questions.clone(),
        }
    }
}

impl Drop for OpenQuestion {
    fn drop(&mut self) {
        self.questions.send_modify(|seen| seen.open -= 1);
    }
}

/// Answers over `transport` how often `runtime` did, in the node's run `run`, what can end a wait
/// for a planned move, as the application of that node does. Returns what it was asked.
pub(in crate::runtime) fn serve_handoff_releases(
    runtime: &Runtime,
    transport: &Transport,
    run: ClusterNodeIncarnation,
) -> watch::Receiver<ReleaseQuestions> {
    let (questions, asked) = watch::channel(ReleaseQuestions::default());
    let runtime = runtime.clone();
    transport
        .register_handler::<HandoffReleasesRequest, _, _>(move |_context, request| {
            let runtime = runtime.clone();
            let question = OpenQuestion::begin(&questions);
            async move {
                let count = runtime.answer_handoff_releases(run, request).await;
                drop(question);
                count
            }
        })
        .expect("the handler registers once");
    asked
}

/// One run of a node that other nodes follow. It answers what it did that can end a wait for a
/// planned move, or what a node that it reaches did, and nothing else.
pub(in crate::runtime) struct FollowedRun {
    pub(in crate::runtime) runtime: Runtime,
    pub(in crate::runtime) transport: Transport,
    /// What this run was asked so far.
    pub(in crate::runtime) questions: watch::Receiver<ReleaseQuestions>,
}

impl FollowedRun {
    /// Starts the run `run` of `node`, which the node of `asker` reaches.
    pub(in crate::runtime) async fn start(
        authority: &TestCertificateAuthority,
        asker: &Transport,
        node: &str,
        run: ClusterNodeIncarnation,
    ) -> Self {
        let runtime = Runtime::default();
        let node = named::<ClusterNodeName>(node);
        let transport = authority.interconnect("test", &node).await;
        attach_loopback_cluster_over(&runtime, &node, transport.clone()).await;
        let questions = serve_handoff_releases(&runtime, &transport, run);
        connect_transports(asker, &transport);
        Self {
            runtime,
            transport,
            questions,
        }
    }

    /// Ends this run as a crash does: nothing it holds is answered.
    pub(in crate::runtime) async fn crash(&self) {
        let at_once = nervix_interconnect::ExchangeDeadline::OperationCeiling(
            nervix_primitives::time::Instant::now(),
        );
        self.transport.shutdown(Some(at_once)).await;
    }

    /// Waits until this run has yet to answer `open` questions, however many it was asked. A node
    /// that follows this one for another may leave and begin anew between two questions of that
    /// one, so how often it asks depends on their timing.
    pub(in crate::runtime) async fn until_open(&self, open: u64) {
        let mut questions = self.questions.clone();
        timeout(
            Duration::from_secs(30),
            questions.wait_for(|seen| seen.open == open),
        )
        .await
        .expect("the nodes that follow this run come and go as the test expects")
        .expect("the run keeps its handler");
    }

    /// Waits until this run was asked `asked` times and has yet to answer `open` of the questions.
    pub(in crate::runtime) async fn until_asked(&self, asked: u64, open: u64) {
        let expected = ReleaseQuestions { asked, open };
        let mut questions = self.questions.clone();
        let reached = timeout(
            Duration::from_secs(30),
            questions.wait_for(|seen| *seen == expected),
        )
        .await
        .map(|seen| seen.is_ok());
        assert_eq!(
            reached.ok(),
            Some(true),
            "{} was asked {:?} instead of {expected:?}",
            self.transport.node_id(),
            *self.questions.borrow()
        );
    }
}
