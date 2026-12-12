//! The linked AWS-LC module's identity and status, independent of TLS algorithm selection.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reporting which AWS-LC module runs and whether it runs in FIPS mode, and, in a FIPS
//!   build, verifying that it is the pinned FIPS module in approved mode with its integrity test
//!   and self-tests passed.
//! - **Depends on.** AWS-LC's runtime module-status, version and self-test queries.
//! - **Must not know.** Service policy, Models, graph state or deployment qualification.

use std::ffi::{CStr, c_char};

#[cfg(feature = "fips")]
use aws_lc_fips_sys as native;
#[cfg(not(feature = "fips"))]
use aws_lc_sys as native;
use error_stack::Report;
use serde::Serialize;

/// The version AWS-LC's FIPS module reports in a FIPS build: the `version_string` of the module
/// `tests/fips-module.toml` pins, which `just validate-fips-module` holds this constant to, so a
/// change of the module's crate changes both together.
pub const FIPS_MODULE_VERSION: &str = "AWS-LC FIPS 4.2.0";

/// Backend mode reported by AWS-LC, not a claim about a deployment's validation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ModuleMode {
    Ordinary,
    Fips,
}

/// Query the linked backend, including when an embedding service enables AWS-LC's FIPS feature.
#[must_use]
pub fn module_mode() -> ModuleMode {
    match aws_lc_rs::try_fips_mode() {
        Ok(()) => ModuleMode::Fips,
        Err(_) => ModuleMode::Ordinary,
    }
}

/// What the linked module reports about itself: its mode and its version, `AWS-LC FIPS 4.2.0` for
/// the FIPS module.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ModuleStatus {
    pub mode: ModuleMode,
    pub version: String,
}

/// Read the linked module's mode and the version it reports.
#[must_use]
pub fn module_status() -> ModuleStatus {
    ModuleStatus {
        mode: module_mode(),
        version: reported_version(),
    }
}

/// The version the module reports, which AWS-LC keeps in static storage: `awslc_version_string` on
/// the FIPS module, the check its security policy names, and `OpenSSL_version`, which returns the
/// same text, on the ordinary module, whose pregenerated bindings lack the former.
fn reported_version() -> String {
    // SAFETY: both functions take no pointer and return a pointer into AWS-LC's static storage.
    #[cfg(feature = "fips")]
    let version: *const c_char = unsafe { native::awslc_version_string() };
    // SAFETY: as above; OPENSSL_VERSION is the selector AWS-LC answers with its version text.
    #[cfg(not(feature = "fips"))]
    let version: *const c_char = unsafe { native::OpenSSL_version(native::OPENSSL_VERSION) };
    // SAFETY: the pointer names a static NUL-terminated string that AWS-LC never frees or changes.
    unsafe { CStr::from_ptr(version) }
        .to_string_lossy()
        .into_owned()
}

/// What an executable reports about its AWS-LC module when asked: the module's mode and version,
/// and whether it runs in approved mode with its integrity test and every self-test passed, which
/// only a FIPS build's verified module does.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ModuleReport {
    #[serde(flatten)]
    pub status: ModuleStatus,
    pub approved_mode: bool,
}

/// An executable's module report, and the check that refused the module when a FIPS build's
/// module fails one: its report is then not approved.
#[derive(Debug)]
pub struct ModuleReading {
    pub report: ModuleReport,
    pub refusal: Option<Report<FipsModuleError>>,
}

/// Read the running module for an executable's report. A FIPS build verifies the module first; an
/// ordinary build's module is reported, never approved.
#[must_use]
pub fn read_module() -> ModuleReading {
    #[cfg(feature = "fips")]
    match verify_fips_module() {
        Ok(status) => ModuleReading {
            report: ModuleReport {
                status,
                approved_mode: true,
            },
            refusal: None,
        },
        Err(refusal) => ModuleReading {
            report: ModuleReport {
                status: module_status(),
                approved_mode: false,
            },
            refusal: Some(refusal),
        },
    }
    #[cfg(not(feature = "fips"))]
    ModuleReading {
        report: ModuleReport {
            status: module_status(),
            approved_mode: false,
        },
        refusal: None,
    }
}

/// The module check that refused the linked module as the FIPS module a FIPS build must run.
#[derive(Debug, thiserror::Error)]
pub enum FipsModuleError {
    #[error("the linked AWS-LC module does not run in approved mode")]
    NotApproved,
    #[error("the linked AWS-LC module failed its integrity test")]
    Integrity,
    #[error("the linked AWS-LC module failed a self-test")]
    SelfTest,
    #[error("the linked AWS-LC module reports version {reported:?}, not {expected:?}")]
    Version {
        reported: String,
        expected: &'static str,
    },
}

/// Verify, in a FIPS build, that the linked module is the pinned FIPS module, runs in approved
/// mode and passes its integrity test and every self-test, the equivalents of the security
/// policy's section 11.1 checks that `tests/fips-module.toml`'s `crate-build` assumption names.
/// The module also runs its power-on tests when the process loads it and aborts the process when
/// one fails; this runs them again on demand, so a start can refuse before it serves.
///
/// # Errors
///
/// Returns the first check the module fails.
#[cfg(feature = "fips")]
pub fn verify_fips_module() -> error_stack::Result<ModuleStatus, FipsModuleError> {
    let answers = FipsModuleAnswers {
        // SAFETY: FIPS_mode takes no argument and reads the module's own state.
        approved_mode: unsafe { native::FIPS_mode() } == 1,
        // SAFETY: the integrity test takes no argument and hashes the module's own linked text.
        integrity: unsafe { native::BORINGSSL_integrity_test() } == 1,
        // SAFETY: the self-test entry point takes no argument and runs the module's known-answer
        // tests.
        self_test: unsafe { native::BORINGSSL_self_test() } == 1,
        status: module_status(),
    };
    answers.judge()
}

/// What the linked module answered to each check a FIPS build makes of it.
#[cfg(any(test, feature = "fips"))]
#[derive(Debug)]
struct FipsModuleAnswers {
    approved_mode: bool,
    integrity: bool,
    self_test: bool,
    status: ModuleStatus,
}

#[cfg(any(test, feature = "fips"))]
impl FipsModuleAnswers {
    /// The module these answers describe, or the first check it failed, in the order the security
    /// policy's checks run: approved mode, the integrity test, the self-tests, then the version.
    fn judge(self) -> error_stack::Result<ModuleStatus, FipsModuleError> {
        if !self.approved_mode {
            return Err(Report::new(FipsModuleError::NotApproved));
        }
        if !self.integrity {
            return Err(Report::new(FipsModuleError::Integrity));
        }
        if !self.self_test {
            return Err(Report::new(FipsModuleError::SelfTest));
        }
        if self.status.version != FIPS_MODULE_VERSION {
            return Err(Report::new(FipsModuleError::Version {
                reported: self.status.version,
                expected: FIPS_MODULE_VERSION,
            }));
        }
        Ok(self.status)
    }
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};

    use super::*;

    fn passing_answers() -> FipsModuleAnswers {
        FipsModuleAnswers {
            approved_mode: true,
            integrity: true,
            self_test: true,
            status: ModuleStatus {
                mode: ModuleMode::Fips,
                version: FIPS_MODULE_VERSION.to_owned(),
            },
        }
    }

    #[test]
    fn a_fips_module_that_answers_every_check_passes() {
        let status = passing_answers()
            .judge()
            .assured("every check of these answers passes");
        assert_eq!(status, passing_answers().status);
    }

    #[test]
    fn the_first_failed_check_refuses_the_module() {
        let refusal = |answers: FipsModuleAnswers| {
            answers.judge().err().assured("these answers fail a check")
        };
        let not_approved = refusal(FipsModuleAnswers {
            approved_mode: false,
            integrity: false,
            ..passing_answers()
        });
        assert!(matches!(
            not_approved.current_context(),
            FipsModuleError::NotApproved
        ));
        let integrity = refusal(FipsModuleAnswers {
            integrity: false,
            self_test: false,
            ..passing_answers()
        });
        assert!(matches!(
            integrity.current_context(),
            FipsModuleError::Integrity
        ));
        let self_test = refusal(FipsModuleAnswers {
            self_test: false,
            ..passing_answers()
        });
        assert!(matches!(
            self_test.current_context(),
            FipsModuleError::SelfTest
        ));
        let another = refusal(FipsModuleAnswers {
            status: ModuleStatus {
                mode: ModuleMode::Fips,
                version: "AWS-LC FIPS 4.0.0".to_owned(),
            },
            ..passing_answers()
        });
        assert_eq!(
            another.current_context().to_string(),
            "the linked AWS-LC module reports version \"AWS-LC FIPS 4.0.0\", not \"AWS-LC FIPS \
             4.2.0\""
        );
    }

    #[test]
    fn the_linked_module_is_the_one_the_build_selects() {
        let selected = if cfg!(feature = "fips") {
            ModuleMode::Fips
        } else {
            ModuleMode::Ordinary
        };
        assert_eq!(module_mode(), selected);
    }

    #[test]
    fn the_module_reports_the_version_of_the_module_the_build_selects() {
        let status = module_status();
        if cfg!(feature = "fips") {
            assert_eq!(status.version, FIPS_MODULE_VERSION);
        } else {
            assert!(status.version.starts_with("AWS-LC "), "{status:?}");
            assert!(!status.version.contains("FIPS"), "{status:?}");
        }
    }

    #[test]
    fn an_executable_reports_its_module_approved_only_in_a_fips_build() {
        let reading = read_module();
        assert!(reading.refusal.is_none(), "{:?}", reading.refusal);
        assert_eq!(reading.report.approved_mode, cfg!(feature = "fips"));
        assert_eq!(reading.report.status, module_status());
    }

    #[cfg(feature = "fips")]
    #[test]
    fn the_fips_module_passes_every_check() {
        let status =
            verify_fips_module().assured("a FIPS build links the pinned module, which passes them");
        assert_eq!(
            status,
            ModuleStatus {
                mode: ModuleMode::Fips,
                version: FIPS_MODULE_VERSION.to_owned(),
            }
        );
    }
}
