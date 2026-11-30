//! The error arms a route or an emitter writes, and the changes an `ALTER` makes to a list of them.

use std::num::{NonZeroU64, NonZeroUsize};

use meticulous::OptionExt as _;
use nervix_models::{
    ErrorArm, ErrorArmAction, ErrorArmBody, ErrorArmPosition, ErrorArms, ErrorArmsAlteration,
    ErrorClassSelector,
};

use crate::Arbitrary;

/// The most arms of a generated list, and actions of a generated arm.
const ITEMS: usize = 3;

/// The highest position a generated alteration names.
const POSITIONS: u64 = 4;

impl Arbitrary<'_> {
    /// The arms a route or an emitter writes, in order, of which there may be none. Plexus spells
    /// any list; the registry is what refuses one that holds an arm no error reaches.
    pub fn error_arms(&mut self) -> ErrorArms {
        let count = self.entropy.count(ITEMS);
        let mut arms = Vec::with_capacity(count);
        for _ in 0..count {
            arms.push(self.error_arm());
        }
        ErrorArms::new(arms)
    }

    /// One arm: any selector, with or without a condition, that acts, rethrows or does both.
    pub fn error_arm(&mut self) -> ErrorArm {
        ErrorArm {
            class: self.entropy.pick(ErrorClassSelector::ALL),
            where_clause: self.optional_expression(),
            body: self.error_arm_body(),
        }
    }

    fn error_arm_body(&mut self) -> ErrorArmBody {
        if self.entropy.flag() {
            let count = self.entropy.count(ITEMS);
            return ErrorArmBody::Rethrow(self.error_arm_actions(count));
        }
        let count = self
            .entropy
            .positive_count(NonZeroUsize::new(ITEMS).assured("an arm that ends normally acts"));
        ErrorArmBody::new(self.error_arm_actions(count), false)
            .assured("the count above is positive")
    }

    fn error_arm_actions(&mut self, count: usize) -> Vec<ErrorArmAction> {
        let mut actions = Vec::with_capacity(count);
        for _ in 0..count {
            actions.push(self.error_arm_action());
        }
        actions
    }

    fn error_arm_action(&mut self) -> ErrorArmAction {
        match self.entropy.byte() % 3 {
            0 => ErrorArmAction::Log,
            1 => ErrorArmAction::Drop,
            _ => ErrorArmAction::SendTo {
                relay: self.name(),
                assignments: self.assignments(1, false),
            },
        }
    }

    /// One change a list of arms takes in place.
    pub fn error_arms_alteration(&mut self) -> ErrorArmsAlteration {
        match self.entropy.byte() % 5 {
            0 => ErrorArmsAlteration::Add {
                arm: self.error_arm(),
                position: if self.entropy.flag() {
                    Some(self.error_arm_position())
                } else {
                    None
                },
            },
            1 => ErrorArmsAlteration::Drop {
                position: self.error_arm_position(),
            },
            2 => ErrorArmsAlteration::Replace {
                position: self.error_arm_position(),
                arm: self.error_arm(),
            },
            3 => {
                let first = self.error_arm();
                ErrorArmsAlteration::Set {
                    first,
                    rest: self.error_arms().iter().cloned().collect(),
                }
            }
            _ => ErrorArmsAlteration::DropAll,
        }
    }

    fn error_arm_position(&mut self) -> ErrorArmPosition {
        let position = self.entropy.boundary_biased(1..=POSITIONS);
        ErrorArmPosition::new(NonZeroU64::new(position).assured("the range above starts at one"))
    }
}
