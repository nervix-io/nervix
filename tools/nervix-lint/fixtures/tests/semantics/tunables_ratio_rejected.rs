//! Durations a numeric literal divides or multiplies: a time limit taken as a ratio of a setting
//! or of another duration.
use std::time::Duration as Wait;

use nervix_lint_fixtures::settings::{Setting, SettingDefinition};

pub struct Drain;
impl SettingDefinition for Drain {
    type Value = Wait;
    fn default_value() -> Wait {
        Wait::from_secs(30)
    }
}

/// A fifteenth of a setting.
pub fn grace(drain: &Setting<Drain>) -> Wait {
    drain.value / 15
}

/// A multiple of another duration, written with the factor on either side.
pub fn lease(renewal: Wait) -> Wait {
    renewal * 2
}

pub fn doubled(renewal: Wait) -> Wait {
    2 * renewal
}

/// One chain is one ratio, written once at its outermost operation.
pub fn rejudge(heartbeat: Wait) -> Wait {
    heartbeat * 4 / 5
}

/// The `Duration` methods that scale a duration by a number.
pub fn fraction(budget: Wait) -> Option<Wait> {
    budget.checked_div(1200)
}

pub fn ceiling(alive: Wait) -> Option<Wait> {
    alive.checked_mul(25)
}

pub fn backoff(delay: Wait) -> Wait {
    delay.saturating_mul(2)
}

pub fn half(remaining: Wait) -> Wait {
    remaining.mul_f64(0.5)
}

pub fn third(remaining: Wait) -> Wait {
    remaining.div_f32(3.0)
}

/// A compound assignment scales the duration it assigns to.
pub fn shrink(mut window: Wait) -> Wait {
    window /= 4;
    window
}

/// A literal anywhere in the factor makes it a ratio, and a ratio inside a larger expression
/// is still one.
pub fn reserve(timeout: Wait, units: u32) -> Wait {
    timeout - timeout / (units + 1)
}
