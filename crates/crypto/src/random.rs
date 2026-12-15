//! Secure random bytes obtained from AWS-LC.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Filling caller-owned storage and producing fixed-size secure random values.
//! - **Depends on.** AWS-LC's operating-system-seeded cryptographic random generator.
//! - **Must not know.** Salts, identities, wire formats, simulation seeds or node cleanup.

use aws_lc_rs::error::Unspecified;
use nervix_primitives::unmodeled::sync::OnceLock;

type FailureHandler = fn() -> !;

static FAILURE_HANDLER: OnceLock<FailureHandler> = OnceLock::new();

/// Installs the process owner for a generator failure returned to Rust. A library or executable
/// without an owner exits with failure at the boundary. AWS-LC's own abort never reaches it.
pub fn install_failure_handler(handler: FailureHandler) -> Result<(), FailureHandler> {
    FAILURE_HANDLER.set(handler)
}

/// Fill the complete destination with secure random bytes.
///
/// AWS-LC's `RAND_bytes` contract returns one on success and aborts if sufficient entropy cannot
/// be obtained. The pinned aws-lc-rs `rand::fill` calls that function directly; its error result
/// is therefore unreachable with the current provider. A surfaced failure still ends the process.
pub fn fill(destination: &mut [u8]) {
    require_complete(aws_lc_rs::rand::fill(destination));
}

fn require_complete(result: Result<(), Unspecified>) {
    if result.is_err() {
        if let Some(handler) = FAILURE_HANDLER.get() {
            handler();
        }
        signal_hook::low_level::exit(libc::EXIT_FAILURE);
    }
}

/// Produce exactly `N` secure random bytes in a fixed-size array.
#[must_use]
pub fn bytes<const N: usize>() -> [u8; N] {
    let mut output = [0; N];
    fill(&mut output);
    output
}

/// Draw an unsigned 64-bit value from the complete secure random bit domain.
#[must_use]
pub fn u64() -> u64 {
    u64::from_le_bytes(bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filling_a_slice_preserves_the_storage_outside_it() {
        let mut storage = [0xa5; 66];
        fill(&mut storage[1..65]);
        assert_eq!(storage[0], 0xa5);
        assert_eq!(storage[65], 0xa5);
        fill(&mut storage[1..1]);
        assert_eq!(storage[0], 0xa5);
        assert_eq!(storage[65], 0xa5);
    }

    #[test]
    fn a_surfaced_generator_failure_terminates_its_process() {
        const CHILD: &str = "NERVIX_RANDOM_FAILURE_TEST_CHILD";
        const HANDLER_STATUS: i32 = 42;
        if let Ok(mode) = std::env::var(CHILD) {
            if mode == "owner" {
                assert!(
                    install_failure_handler(|| signal_hook::low_level::exit(HANDLER_STATUS))
                        .is_ok()
                );
            }
            // The current provider aborts instead. Inject its Rust error here to exercise the
            // process handoff and library fallback with deterministic evidence.
            require_complete(Err(Unspecified));
            panic!("the process returned from a failed cryptographic generator");
        }

        let executable = std::env::current_exe().expect("the test executable is available");
        for (mode, expected) in [("library", libc::EXIT_FAILURE), ("owner", HANDLER_STATUS)] {
            let status = std::process::Command::new(&executable)
                .args([
                    "--exact",
                    "random::tests::a_surfaced_generator_failure_terminates_its_process",
                ])
                .env(CHILD, mode)
                .status()
                .expect("the isolated process runs");
            assert_eq!(status.code(), Some(expected), "generator failure in {mode}");
        }
    }
}
