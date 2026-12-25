//! What a [`SilentOwner`] is asked, and what it answers after all.
//!
//! Layer: test harness.
//!
//! - **Owns.** Which kinds of questions such an owner was asked, the answers a test can have it give
//!   late, and what a test sees and says of the owner's table.
//! - **Depends on.** The handler of the owner's transport, which hands every question over.
//! - **Must not know.** Which unit asks, or what it does with the answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::{
    BranchExchangeRefusal, BranchOwnershipAnswer, BranchOwnershipRequest, BranchOwnershipResponse,
};

use super::*;

/// What a [`SilentOwner`] was asked so far.
#[derive(Debug, Default)]
pub(super) struct OwnerQuestions {
    /// About one of its branches.
    pub(super) about_branches: bool,
    /// How many times whether the table another node holds is still its own.
    about_table: u64,
}

impl OwnerQuestions {
    /// Takes note of `request`.
    pub(super) fn note(&mut self, request: &BranchOwnershipRequest) {
        if let BranchOwnershipRequest::ConfirmTable { .. } = request {
            self.about_table = self
                .about_table
                .checked_add(1)
                .assured("a test asks an owner a handful of times");
        } else {
            self.about_branches = true;
        }
    }
}

/// What a [`SilentOwner`] answers after all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LateAnswer {
    /// That the table is its own, to whoever asks about its table.
    TableConfirmed,
    /// That it took the activity of a branch, to whoever reports any.
    ActivityTaken,
    /// That its node runs no graph, to everybody.
    RunsNoGraph,
}

impl LateAnswer {
    /// The answer to `request`, once the test has the owner give one.
    pub(super) async fn to(
        request: BranchOwnershipRequest,
        mut answers: watch::Receiver<Option<Self>>,
    ) -> BranchOwnershipResponse {
        loop {
            nervix_primitives::task::consume_budget().await;
            let answer = *answers.borrow_and_update();
            match (answer, &request) {
                (Some(Self::RunsNoGraph), _) => {
                    return BranchOwnershipResponse {
                        result: Err(BranchExchangeRefusal::RunsNoGraph),
                    };
                }
                (Some(Self::TableConfirmed), BranchOwnershipRequest::ConfirmTable { .. }) => {
                    return BranchOwnershipResponse {
                        result: Ok(BranchOwnershipAnswer::TableConfirmed),
                    };
                }
                (Some(Self::ActivityTaken), BranchOwnershipRequest::Report { .. }) => {
                    return BranchOwnershipResponse {
                        result: Ok(BranchOwnershipAnswer::Reported),
                    };
                }
                (Some(Self::TableConfirmed | Self::ActivityTaken) | None, _) => {}
            }
            answers
                .changed()
                .await
                .assured("the owner lives as long as the test asks it");
        }
    }
}

impl SilentOwner {
    /// From now on the owner confirms its table to everybody who asks or has asked about it. The
    /// test has put the table in place by then, as an owner does before it confirms one.
    pub(in crate::runtime) fn confirm_table(&self) {
        self.late_answer
            .send_replace(Some(LateAnswer::TableConfirmed));
    }

    /// From now on the owner takes the activity of its branches, so that units take their input in,
    /// and says nothing about its table.
    pub(in crate::runtime) fn take_activity(&self) {
        self.late_answer
            .send_replace(Some(LateAnswer::ActivityTaken));
    }

    /// From now on the owner answers nothing again. Whatever it answered so far stays answered.
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    pub(in crate::runtime) fn fall_silent(&self) {
        self.late_answer.send_replace(None);
    }

    /// Waits until this owner was asked whether the table of the node beside it is still its own.
    pub(in crate::runtime) async fn until_asked_about_its_table(&mut self) {
        self.until_asked_about_its_table_times(1).await;
    }

    /// The same until it was asked `times` times in all.
    pub(in crate::runtime) async fn until_asked_about_its_table_times(&mut self, times: u64) {
        timeout(
            Duration::from_secs(30),
            self.asked.wait_for(|asked| asked.about_table >= times),
        )
        .await
        .expect("the partition's owner is asked about its table")
        .expect("the owner keeps its handler");
    }

    pub(in crate::runtime) fn was_asked_about_its_table(&self) -> bool {
        self.asked.borrow().about_table > 0
    }
}
