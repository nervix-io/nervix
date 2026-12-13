//! Repository tooling, outside the product layer order.
//! Owns: the architecture debt counts, their downward-only baseline gate and the refusal of
//! authored cryptography outside AWS-LC, which no baseline admits.
//! Depends on: source and compiler reports, the pinned analyzer, Cargo's release graph and Git.
//! Must not know: product runtime execution or manually curated source locations.

mod branches;
mod graph;
mod timers;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    process::Command,
};

use anyhow::{Context as _, Result, bail, ensure};
use nervix_lint_report::source::{self, SourceInput};
use serde::{Deserialize, Serialize};

use crate::{crap, matrix};

const BASELINE: &str = "debt-baseline.json";
const LARGE_FILE_LINES: usize = 3000;
const COMPLEXITY_LIMIT: f64 = 30.0;
const BRANCH_INVERSIONS: &str = "branch_inversions";
const TIMER_EXPECTATIONS: &str = "timer_expectations";
const COUNTS: [(&str, &str); 7] = [
    (TIMER_EXPECTATIONS, "retained polling timer expectations"),
    ("files_over_3000_lines", "Rust files longer than 3000 lines"),
    ("as_casts", "Rust cast expressions"),
    (
        BRANCH_INVERSIONS,
        "collections that hold branch identities or branch-owned parts",
    ),
    (
        "testing_feature_struct_fields",
        "struct fields gated on `feature = \"testing\"`",
    ),
    (
        "functions_over_complexity_30",
        "functions whose cyclomatic complexity exceeds 30",
    ),
    (
        "non_aws_lc_crypto",
        "product dependency edges onto cryptography outside AWS-LC",
    ),
];

#[derive(Debug, Eq, PartialEq, Deserialize, Serialize)]
struct Baseline {
    #[serde(flatten)]
    counts: BTreeMap<String, usize>,
    branch_inversion_sites: BTreeSet<String>,
    timer_expectation_sites: BTreeSet<String>,
    /// Pinned declarations a change renamed: each accepted identity and the one that replaces it.
    /// The previous-baseline check applies them; see `branches::renamed`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    branch_inversion_renames: BTreeMap<String, String>,
    /// Existing timer expectations moved with their owning code. Each old site is replaced once.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    timer_expectation_renames: BTreeMap<String, String>,
}

#[derive(Clone, Debug, clap::Args)]
pub struct Options {
    #[arg(long)]
    pub update: bool,
    #[arg(long)]
    pub show: Option<String>,
    #[arg(long)]
    pub root: Option<PathBuf>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Site {
    pub path: String,
    pub line: usize,
    pub detail: String,
}

impl Site {
    fn render(&self) -> String {
        format!("{}:{}: {}", self.path, self.line, self.detail)
    }
}

#[derive(Clone, Debug)]
pub struct RustFile {
    path: String,
    source: String,
    lines: usize,
}

pub fn repository_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(3)
        .expect("ratchet crate is under tools/nervix-lint")
        .to_owned()
}

fn discovered_paths(root: &Path) -> Result<Vec<String>> {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args([
            "ls-files",
            "-z",
            "--cached",
            "--others",
            "--exclude-standard",
            "--",
            "*.rs",
        ])
        .output()
        .context("cannot discover authored Rust sources")?;
    ensure!(
        output.status.success(),
        "cannot discover authored Rust sources: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let paths: BTreeSet<String> = output
        .stdout
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
        .map(|entry| String::from_utf8_lossy(entry).into_owned())
        .filter(|path: &String| root.join(path).is_file())
        .filter(|path: &String| {
            !Path::new(path).components().any(|component| {
                ["tests", "benches", "examples"]
                    .iter()
                    .any(|excluded| component.as_os_str() == *excluded)
            })
        })
        .collect();
    Ok(paths.into_iter().collect())
}

pub fn load_files(root: &Path) -> Result<Vec<RustFile>> {
    discovered_paths(root)?
        .into_iter()
        .map(|path| {
            let source = fs::read_to_string(root.join(&path))
                .with_context(|| format!("cannot read {path}"))?;
            let lines = source.bytes().filter(|byte| *byte == b'\n').count()
                + usize::from(!source.is_empty() && !source.ends_with('\n'));
            Ok(RustFile {
                path,
                source,
                lines,
            })
        })
        .collect()
}

pub fn source_sites(root: &Path, target: &Path) -> Result<BTreeMap<String, Vec<Site>>> {
    let files = load_files(root)?;
    measure_sources(root, target, &files, &graph::product_sites(root)?)
}

pub fn measure_sources(
    root: &Path,
    target: &Path,
    files: &[RustFile],
    graph_sites: &[Site],
) -> Result<BTreeMap<String, Vec<Site>>> {
    let mut sites: BTreeMap<String, Vec<Site>> = COUNTS
        .iter()
        .map(|(name, _)| ((*name).into(), Vec::new()))
        .collect();
    for file in files {
        if file.lines > LARGE_FILE_LINES {
            sites
                .get_mut("files_over_3000_lines")
                .expect("declared count")
                .push(Site {
                    path: file.path.clone(),
                    line: 1,
                    detail: format!("{} lines", file.lines),
                });
        }
    }
    let product: Vec<SourceInput> = files
        .iter()
        .filter(|file| {
            !["/tests.rs", "_tests.rs", "/test_fixtures.rs"]
                .iter()
                .any(|suffix| file.path.ends_with(suffix))
        })
        .map(|file| SourceInput {
            path: file.path.clone(),
            source: file.source.clone(),
        })
        .collect();
    let by_path: BTreeMap<_, _> = files
        .iter()
        .map(|file| (file.path.as_str(), file))
        .collect();
    let mut authored_cryptography = Vec::new();
    for site in source::scan(product)
        .map_err(|error| anyhow::anyhow!("Rust source analysis failed: {error:?}"))?
    {
        if site.rule == source::AUTHORED_NON_AWS_LC_CRYPTO {
            let source = by_path
                .get(site.path.as_str())
                .context("source site has no discovered file")?;
            let line = source
                .source
                .lines()
                .nth(site.line.saturating_sub(1))
                .context("source site has no line")?;
            authored_cryptography.push(Site {
                path: site.path,
                line: site.line,
                detail: line.split_whitespace().collect::<Vec<_>>().join(" "),
            });
            continue;
        }
        let detail = site.rule.clone();
        sites
            .get_mut(&site.rule)
            .with_context(|| format!("unrecognized source rule {}", site.rule))?
            .push(Site {
                path: site.path,
                line: site.line,
                detail,
            });
    }
    refuse_authored_cryptography(&authored_cryptography)?;
    let paths: Vec<_> = files.iter().map(|file| file.path.clone()).collect();
    let unreachable = crap::unreachable_sources(root, &paths)?;
    ensure!(
        unreachable.is_empty(),
        "the complexity analyzer cannot read these discovered Rust files, so the count would miss \
         their functions:\n{}",
        unreachable.join("\n")
    );
    let excludes = ["benches", "examples", "tests"].map(|directory| format!("**/{directory}/**"));
    let functions = crap::analyze(root, target, &excludes).context("complexity analysis failed")?;
    let discovered: BTreeSet<_> = paths.iter().collect();
    let outside: BTreeSet<_> = functions
        .iter()
        .filter(|function| !discovered.contains(&function.path))
        .map(|function| function.path.as_str())
        .collect();
    ensure!(
        outside.is_empty(),
        "the complexity analysis measured Rust files that source discovery does not govern:\n{}",
        outside.into_iter().collect::<Vec<_>>().join("\n")
    );
    let complexity = sites
        .get_mut("functions_over_complexity_30")
        .expect("declared count");
    for function in functions {
        if function.complexity > COMPLEXITY_LIMIT {
            complexity.push(Site {
                path: function.path,
                line: function.line,
                detail: format!(
                    "{} has cyclomatic complexity {}",
                    function.name, function.complexity
                ),
            });
        }
    }
    complexity.sort_by(|left, right| (&left.path, left.line).cmp(&(&right.path, right.line)));
    sites
        .get_mut("non_aws_lc_crypto")
        .expect("declared count")
        .extend(graph_sites.iter().cloned());
    Ok(sites)
}

/// Authored cryptography outside AWS-LC is a defect with no baseline, as a second AWS-LC module
/// is: every site fails the gate, so none can be counted, listed as debt or written into the
/// baseline.
fn refuse_authored_cryptography(sites: &[Site]) -> Result<()> {
    if sites.is_empty() {
        return Ok(());
    }
    let listed = sites
        .iter()
        .map(|site| format!("  {}", site.render()))
        .collect::<Vec<_>>()
        .join("\n");
    bail!(
        "authored cryptography outside AWS-LC is refused: take it from the nervix-crypto \
         boundary, or record a BLAKE3 operation's non-security purpose; docs/src/cryptography.md \
         owns the rule:\n{listed}"
    );
}

#[derive(Default)]
struct CompilerSites {
    branches: BTreeMap<String, Site>,
    timers: BTreeMap<String, Site>,
}

fn read_baseline(path: &Path) -> Result<Baseline> {
    ensure!(
        path.exists(),
        "no baseline at {}. Run `just ratchet --update` to write one.",
        path.display()
    );
    let baseline: Baseline = serde_json::from_slice(&fs::read(path)?)?;
    let expected: BTreeSet<_> = COUNTS.iter().map(|(name, _)| *name).collect();
    let actual: BTreeSet<_> = baseline.counts.keys().map(String::as_str).collect();
    let missing = expected.difference(&actual).copied().collect::<Vec<_>>();
    let unknown = actual.difference(&expected).copied().collect::<Vec<_>>();
    ensure!(
        missing.is_empty() && unknown.is_empty(),
        "{} does not match the counts this script measures{}{}. Run `just ratchet --update` to \
         rewrite it.",
        path.file_name().unwrap_or_default().to_string_lossy(),
        if missing.is_empty() {
            String::new()
        } else {
            format!("; missing {}", missing.join(", "))
        },
        if unknown.is_empty() {
            String::new()
        } else {
            format!("; unknown {}", unknown.join(", "))
        }
    );
    ensure!(
        baseline.counts[BRANCH_INVERSIONS] == baseline.branch_inversion_sites.len(),
        "the branch ownership baseline count must match its pinned declarations"
    );
    ensure!(
        baseline.counts[TIMER_EXPECTATIONS] == baseline.timer_expectation_sites.len(),
        "the timer expectation count must match its pinned sites"
    );
    let mut renamed_to = BTreeSet::new();
    for (old, new) in &baseline.branch_inversion_renames {
        ensure!(old != new, "the debt baseline renames {old} to itself");
        ensure!(
            renamed_to.insert(new),
            "the debt baseline renames two declarations to {new}"
        );
        ensure!(
            !baseline.branch_inversion_sites.contains(old),
            "the debt baseline renames {old}, which it still pins"
        );
    }
    let mut renamed_timers = BTreeSet::new();
    for (old, new) in &baseline.timer_expectation_renames {
        ensure!(
            old != new,
            "the debt baseline renames timer {old} to itself"
        );
        ensure!(
            renamed_timers.insert(new),
            "the debt baseline renames two timer expectations to {new}"
        );
        ensure!(
            !baseline.timer_expectation_sites.contains(old),
            "the debt baseline renames timer {old}, which it still pins"
        );
        ensure!(
            baseline.timer_expectation_sites.contains(new),
            "the debt baseline renames timer {old} to {new}, which it does not pin"
        );
    }
    Ok(baseline)
}

fn report(
    sites: &BTreeMap<String, Vec<Site>>,
    baseline: &Baseline,
    branch_declarations: BTreeSet<String>,
    timer_declarations: BTreeSet<String>,
    update: bool,
    path: &Path,
) -> Result<i32> {
    let previous = &baseline.counts;
    let width = COUNTS.iter().map(|(name, _)| name.len()).max().unwrap_or(0);
    println!("Debt ratchet — every count may fall and none may rise.\n");
    for (name, description) in COUNTS {
        let current = sites[name].len();
        let before = previous[name];
        let change = isize::try_from(current)? - isize::try_from(before)?;
        let marker = if change > 0 {
            "^^"
        } else if change < 0 {
            "vv"
        } else {
            "  "
        };
        println!(
            "  {marker} {name:<width$}  {current:>6}  baseline {before:>6}  {change:+6}   \
             {description}"
        );
    }
    println!();
    let risen: Vec<_> = COUNTS
        .iter()
        .map(|(name, _)| *name)
        .filter(|name| sites[*name].len() > previous[*name])
        .collect();
    let fallen: Vec<_> = COUNTS
        .iter()
        .map(|(name, _)| *name)
        .filter(|name| sites[*name].len() < previous[*name])
        .collect();
    if !fallen.is_empty() {
        println!(
            "These counts fell. Run `just ratchet --update` and commit the baseline with them:"
        );
        for name in &fallen {
            println!("  {name}: {} -> {}", previous[*name], sites[*name].len());
        }
        println!();
    }
    if !risen.is_empty() {
        println!("error: debt rose. These counts are above their baseline:");
        for name in &risen {
            println!(
                "  {name}: {} -> {} (+{}); `just ratchet --show {name}` lists the sites",
                previous[*name],
                sites[*name].len(),
                sites[*name].len() - previous[*name]
            );
        }
        for name in risen {
            println!("\n{name} sites:");
            for site in &sites[name] {
                println!("  {}", site.render());
            }
        }
        return Ok(1);
    }
    ensure!(
        update || branch_declarations == baseline.branch_inversion_sites,
        "branch ownership sites were retired; run `just ratchet --update` and commit their removal"
    );
    ensure!(
        update || timer_declarations == baseline.timer_expectation_sites,
        "remove retired timer expectations from the baseline with `just ratchet --update`"
    );
    ensure!(
        update
            || baseline
                .branch_inversion_renames
                .values()
                .all(|new| branch_declarations.contains(new)),
        "a renamed branch ownership site was retired; run `just ratchet --update` and commit its \
         removal"
    );
    if update {
        let counts: BTreeMap<_, _> = sites
            .iter()
            .map(|(name, values)| (name.clone(), values.len()))
            .collect();
        // A rename stays while its new identity is pinned, and leaves with the site it renamed.
        let branch_inversion_renames = baseline
            .branch_inversion_renames
            .iter()
            .filter(|(_, new)| branch_declarations.contains(*new))
            .map(|(old, new)| (old.clone(), new.clone()))
            .collect();
        let timer_expectation_renames = baseline
            .timer_expectation_renames
            .iter()
            .filter(|(_, new)| timer_declarations.contains(*new))
            .map(|(old, new)| (old.clone(), new.clone()))
            .collect();
        crate::io::atomic_pretty_json(
            path,
            &Baseline {
                counts,
                branch_inversion_sites: branch_declarations,
                timer_expectation_sites: timer_declarations,
                branch_inversion_renames,
                timer_expectation_renames,
            },
        )
        .map_err(|error| anyhow::anyhow!("cannot write the debt baseline: {error:?}"))?;
        println!(
            "Wrote {} from the current counts.",
            path.file_name().unwrap_or_default().to_string_lossy()
        );
    }
    Ok(0)
}

impl Options {
    pub fn run(self) -> Result<i32> {
        let root = self.root.unwrap_or_else(repository_root);
        let target = crap::target(&root, None);
        execute(
            &root,
            self.update,
            self.show,
            || {
                let baseline = read_baseline(&root.join(BASELINE))?;
                if let Some(accepted) = branches::accepted_baseline(&root)? {
                    branches::verify_accepted(
                        &baseline.branch_inversion_sites,
                        &baseline.branch_inversion_renames,
                        &accepted,
                    )?;
                    timers::verify_accepted(
                        &baseline.timer_expectation_sites,
                        &baseline.timer_expectation_renames,
                        &accepted,
                    )?;
                }
                let problems = source::provenance::check(&root)?;
                ensure!(
                    problems.is_empty(),
                    "language import provenance failed\n{}",
                    problems.join("\n")
                );
                Ok(())
            },
            || {
                let compiler = matrix::Analyze {
                    root: Some(root.clone()),
                    target_dir: Some(target.clone()),
                    configuration: Vec::new(),
                    turmoil_child: false,
                    fixture_mode: None,
                    fresh: false,
                    recompile: false,
                    inventory: false,
                    output: Some(target.join("typed-ratchet/gate.json")),
                    show: false,
                    jobs: None,
                };
                let report = compiler.run().map_err(|error| {
                    anyhow::anyhow!("compiler synchronization diagnostics failed: {error:?}")
                })?;
                Ok(CompilerSites {
                    branches: branches::collect(&report)?,
                    timers: timers::collect(&report)?,
                })
            },
            || source_sites(&root, &target),
        )
    }
}

fn execute(
    root: &Path,
    update: bool,
    show: Option<String>,
    provenance: impl FnOnce() -> Result<()>,
    compiler: impl FnOnce() -> Result<CompilerSites>,
    measure: impl FnOnce() -> Result<BTreeMap<String, Vec<Site>>>,
) -> Result<i32> {
    provenance()?;
    let compiled = compiler()?;
    let path = root.join(BASELINE);
    let baseline = read_baseline(&path)?;
    branches::verify(&compiled.branches, &baseline.branch_inversion_sites)?;
    timers::verify(&compiled.timers, &baseline.timer_expectation_sites)?;
    let branch_declarations = compiled.branches.keys().cloned().collect();
    let timer_declarations = compiled.timers.keys().cloned().collect();
    let mut sites = measure()?;
    for (name, locations) in [
        (BRANCH_INVERSIONS, compiled.branches),
        (TIMER_EXPECTATIONS, compiled.timers),
    ] {
        let mut locations: Vec<_> = locations.into_values().collect();
        locations.sort_by(|left, right| (&left.path, left.line).cmp(&(&right.path, right.line)));
        sites.insert(name.into(), locations);
    }
    if let Some(name) = show {
        if let Some(found) = sites.get(&name) {
            for site in found {
                println!("{}", site.render());
            }
            return Ok(0);
        }
        eprintln!(
            "error: unknown count '{}'. Known counts: {}",
            name.replace('\\', "\\\\").replace('\'', "\\'"),
            COUNTS
                .iter()
                .map(|(name, _)| *name)
                .collect::<Vec<_>>()
                .join(", ")
        );
        return Ok(2);
    }
    report(
        &sites,
        &baseline,
        branch_declarations,
        timer_declarations,
        update,
        &path,
    )
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;

    use super::*;

    fn counts(count: usize) -> BTreeMap<String, Vec<Site>> {
        COUNTS
            .iter()
            .map(|(name, _)| {
                (
                    (*name).into(),
                    (0..count)
                        .map(|index| Site {
                            path: "src/lib.rs".into(),
                            line: index + 1,
                            detail: (*name).into(),
                        })
                        .collect(),
                )
            })
            .collect()
    }

    fn timer_fixture_sites(count: usize) -> BTreeMap<String, Site> {
        (0..count)
            .map(|index| {
                (
                    format!("owner::wait_{index}"),
                    Site {
                        path: "src/lib.rs".into(),
                        line: index + 1,
                        detail: "a timer used by the fixture".into(),
                    },
                )
            })
            .collect()
    }

    fn baseline(count: usize) -> Baseline {
        Baseline {
            counts: COUNTS
                .iter()
                .map(|(name, _)| ((*name).into(), count))
                .collect(),
            branch_inversion_sites: (0..count)
                .map(|index| format!("owner::field_{index}"))
                .collect(),
            timer_expectation_sites: (0..count)
                .map(|index| format!("owner::wait_{index}"))
                .collect(),
            branch_inversion_renames: BTreeMap::new(),
            timer_expectation_renames: BTreeMap::new(),
        }
    }

    /// A Git repository whose one discovered source is `src/lib.rs`.
    fn repository(source: &str) -> tempfile::TempDir {
        let directory = tempfile::tempdir().unwrap();
        Command::new("git")
            .args(["init", "-q"])
            .current_dir(directory.path())
            .status()
            .unwrap();
        fs::create_dir(directory.path().join("src")).unwrap();
        fs::write(directory.path().join("src/lib.rs"), source).unwrap();
        directory
    }

    /// The pinned analyzer under `target`, reporting these `src/lib.rs` functions with their
    /// cyclomatic complexity.
    fn analyzer(target: &Path, functions: &[(&str, f64)]) {
        let entries = functions
            .iter()
            .map(|(name, complexity)| {
                format!(
                    r#"{{"file":"./src/lib.rs","function":"{name}","line":1,"cyclomatic":{complexity:.1}}}"#
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let script = format!(
            "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 'cargo-crap 0.6.1'; exit 0; \
             fi\nprintf '%s' '{{\"version\":\"0.6.1\",\"entries\":[{entries}]}}'\n"
        );
        let executable = crap::executable(target);
        fs::create_dir_all(executable.parent().unwrap()).unwrap();
        fs::write(&executable, script).unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn baseline_requires_exactly_the_measured_count_names() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(BASELINE);
        fs::write(&path, r#"{"as_casts":0,"branch_inversion_sites":[]}"#).unwrap();
        assert!(
            read_baseline(&path)
                .unwrap_err()
                .to_string()
                .contains("missing")
        );
        let mut complete = baseline(0);
        complete.counts.insert("other".into(), 1);
        fs::write(&path, serde_json::to_string(&complete).unwrap()).unwrap();
        assert!(
            read_baseline(&path)
                .unwrap_err()
                .to_string()
                .contains("unknown")
        );
    }

    #[test]
    fn increase_refuses_update_and_a_decrease_updates_only_downward() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(BASELINE);
        let original = serde_json::to_string(&baseline(1)).unwrap();
        fs::write(&path, &original).unwrap();
        assert_eq!(
            report(
                &counts(2),
                &read_baseline(&path).unwrap(),
                baseline(2).branch_inversion_sites,
                baseline(2).timer_expectation_sites,
                true,
                &path
            )
            .unwrap(),
            1
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), original);
        assert_eq!(
            report(
                &counts(1),
                &read_baseline(&path).unwrap(),
                baseline(1).branch_inversion_sites,
                baseline(1).timer_expectation_sites,
                false,
                &path
            )
            .unwrap(),
            0
        );
        assert_eq!(
            report(
                &counts(0),
                &read_baseline(&path).unwrap(),
                BTreeSet::new(),
                BTreeSet::new(),
                true,
                &path
            )
            .unwrap(),
            0
        );
        assert_eq!(read_baseline(&path).unwrap(), baseline(0));
    }

    #[test]
    fn site_listing_names_the_source_line_and_detail() {
        assert_eq!(counts(1)["as_casts"][0].render(), "src/lib.rs:1: as_casts");
        assert_eq!(
            Site {
                path: "Cargo.lock".into(),
                line: 42,
                detail: "non_aws_lc_crypto: owner 1 -> sha2 1".into()
            }
            .render(),
            "Cargo.lock:42: non_aws_lc_crypto: owner 1 -> sha2 1"
        );
    }

    #[test]
    fn failed_compiler_analysis_cannot_rewrite_the_baseline() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(BASELINE);
        let original = serde_json::to_string(&baseline(0)).unwrap();
        fs::write(&path, &original).unwrap();
        let result = execute(
            directory.path(),
            true,
            None,
            || Ok(()),
            || anyhow::bail!("compiler diagnostics failed"),
            || Ok(counts(0)),
        );
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("compiler diagnostics failed")
        );
        assert_eq!(fs::read_to_string(path).unwrap(), original);
    }

    #[test]
    fn a_new_branch_expectation_cannot_take_the_place_of_a_retired_one() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let path = root.join(BASELINE);
        let original = serde_json::to_string(&baseline(1)).unwrap();
        fs::write(&path, &original).unwrap();
        let replacement = Site {
            path: "src/processor.rs".into(),
            line: 11,
            detail: "Processor::per_branch".into(),
        };
        let result = execute(
            root,
            true,
            None,
            || Ok(()),
            || {
                Ok(CompilerSites {
                    branches: BTreeMap::from([("Processor::per_branch".into(), replacement)]),
                    timers: timer_fixture_sites(1),
                })
            },
            || Ok(counts(1)),
        );
        let error = result.unwrap_err().to_string();
        assert!(error.contains("new branch ownership expectations are forbidden"));
        assert!(error.contains("src/processor.rs:11: Processor::per_branch"));
        assert_eq!(fs::read_to_string(path).unwrap(), original);
    }

    #[test]
    fn a_declaration_an_earlier_impl_block_renumbers_keeps_its_pin() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let path = root.join(BASELINE);
        let mut pinned = baseline(1);
        pinned.branch_inversion_sites = BTreeSet::from(["owner::{impl#14}::routed".to_string()]);
        fs::write(&path, serde_json::to_string(&pinned).unwrap()).unwrap();
        let renumbered = Site {
            path: "src/owner.rs".into(),
            line: 7,
            detail: "owner::{impl#13}::routed".into(),
        };
        let result = execute(
            root,
            true,
            None,
            || Ok(()),
            || {
                Ok(CompilerSites {
                    branches: BTreeMap::from([("owner::{impl#13}::routed".into(), renumbered)]),
                    timers: timer_fixture_sites(1),
                })
            },
            || Ok(counts(1)),
        );
        assert_eq!(result.unwrap(), 0);
        let written: Baseline = serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
        assert_eq!(
            written.branch_inversion_sites,
            BTreeSet::from(["owner::{impl#13}::routed".to_string()])
        );
    }

    #[test]
    fn a_second_declaration_under_a_pinned_stable_identity_is_still_new() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let path = root.join(BASELINE);
        let mut pinned = baseline(1);
        pinned.branch_inversion_sites = BTreeSet::from(["owner::{impl#3}::routed".to_string()]);
        let original = serde_json::to_string(&pinned).unwrap();
        fs::write(&path, &original).unwrap();
        let site = |line, detail: &str| Site {
            path: "src/owner.rs".into(),
            line,
            detail: detail.into(),
        };
        let result = execute(
            root,
            true,
            None,
            || Ok(()),
            || {
                Ok(CompilerSites {
                    branches: BTreeMap::from([
                        (
                            "owner::{impl#3}::routed".into(),
                            site(7, "owner::{impl#3}::routed"),
                        ),
                        (
                            "owner::{impl#4}::routed".into(),
                            site(19, "owner::{impl#4}::routed"),
                        ),
                    ]),
                    timers: timer_fixture_sites(1),
                })
            },
            || Ok(counts(1)),
        );
        let error = result.unwrap_err().to_string();
        assert!(error.contains("new branch ownership expectations are forbidden"));
        assert!(error.contains("src/owner.rs:19: owner::{impl#4}::routed"));
        assert_eq!(fs::read_to_string(path).unwrap(), original);
    }

    #[test]
    fn a_stable_identity_drops_only_impl_disambiguators() {
        assert_eq!(
            branches::stable_identity("crate::module::{impl#12}::method::{impl#3}::field"),
            "crate::module::{impl}::method::{impl}::field"
        );
        assert_eq!(
            branches::stable_identity("crate::{impl#}::field::{impl#x}"),
            "crate::{impl#}::field::{impl#x}"
        );
        let accepted = BTreeSet::from(["crate::{impl#2}::field".to_string()]);
        let renumbered = ["crate::{impl#1}::field".to_string()];
        assert!(
            branches::added(renumbered.iter(), &accepted)
                .unwrap()
                .is_empty()
        );
        let grown = [
            "crate::{impl#1}::field".to_string(),
            "crate::{impl#5}::field".to_string(),
        ];
        assert_eq!(branches::added(grown.iter(), &accepted).unwrap().len(), 2);
    }

    #[test]
    fn retiring_a_branch_expectation_requires_removing_its_pin() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(BASELINE);
        let previous = baseline(1);
        let error = report(
            &counts(0),
            &previous,
            BTreeSet::new(),
            BTreeSet::new(),
            false,
            &path,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("branch ownership sites were retired")
        );
        assert_eq!(
            report(
                &counts(0),
                &previous,
                BTreeSet::new(),
                BTreeSet::new(),
                true,
                &path
            )
            .unwrap(),
            0
        );
        assert!(
            read_baseline(&path)
                .unwrap()
                .branch_inversion_sites
                .is_empty()
        );
    }

    #[test]
    fn in_crate_test_file_counts_its_final_line_but_test_tree_is_excluded() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        Command::new("git")
            .args(["init", "-q"])
            .current_dir(root)
            .status()
            .unwrap();
        for path in ["src/tests.rs", "tests/suite.rs"] {
            fs::create_dir_all(root.join(path).parent().unwrap()).unwrap();
            fs::write(root.join(path), "x\n".repeat(3000) + "x").unwrap();
        }
        let files = load_files(root).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].lines, 3001);
        assert_eq!(files[0].path, "src/tests.rs");
    }

    #[test]
    fn structural_scanner_and_complexity_threshold_share_discovered_files() {
        let directory = repository("fn lower(x: u64) -> u32 { x as u32 }\n");
        let root = directory.path();
        fs::write(
            root.join("src/tests.rs"),
            "fn test(x: u64) -> u32 { x as u32 }\n",
        )
        .unwrap();
        let target = root.join("target");
        analyzer(&target, &[("at_limit", 30.0), ("over_limit", 31.0)]);
        let files = load_files(root).unwrap();
        let sites = measure_sources(root, &target, &files, &[]).unwrap();
        assert_eq!(
            sites["as_casts"].len(),
            1,
            "in-crate test syntax is excluded"
        );
        assert_eq!(sites["functions_over_complexity_30"].len(), 1);
        assert!(
            sites["functions_over_complexity_30"][0]
                .render()
                .contains("over_limit has cyclomatic complexity 31")
        );
    }

    #[test]
    fn authored_cryptography_fails_the_gate_with_every_site_and_writes_no_baseline() {
        let directory = repository(
            "#[cfg(nervix_lint)]\nuse sha2::Sha256;\nfn fingerprint() { blake3::hash(b\"x\"); }\n",
        );
        let root = directory.path();
        let target = root.join("target");
        let files = load_files(root).unwrap();
        let error = measure_sources(root, &target, &files, &[])
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("authored cryptography outside AWS-LC is refused"),
            "{error}"
        );
        assert!(
            error.contains("\n  src/lib.rs:2: use sha2::Sha256;"),
            "{error}"
        );
        assert!(
            error.contains("\n  src/lib.rs:3: fn fingerprint() { blake3::hash(b\"x\"); }"),
            "{error}"
        );
        let path = root.join(BASELINE);
        let original = serde_json::to_string(&baseline(1)).unwrap();
        fs::write(&path, &original).unwrap();
        let result = execute(
            root,
            true,
            None,
            || Ok(()),
            || Ok(CompilerSites::default()),
            || measure_sources(root, &target, &files, &[]),
        );
        assert!(result.unwrap_err().to_string().contains("is refused"));
        assert_eq!(fs::read_to_string(path).unwrap(), original);
    }

    #[test]
    fn the_cryptography_count_holds_only_product_graph_edges() {
        let directory = repository(
            "/// Non-security BLAKE3: identifies controlled fixture content.\nfn fingerprint() { \
             blake3::hash(b\"x\"); }\n",
        );
        let root = directory.path();
        let target = root.join("target");
        analyzer(&target, &[("fingerprint", 1.0)]);
        let edge = Site {
            path: "Cargo.lock".into(),
            line: 7,
            detail: "non_aws_lc_crypto: nervix-models 1 -> sha2 1".into(),
        };
        let files = load_files(root).unwrap();
        let sites = measure_sources(root, &target, &files, std::slice::from_ref(&edge)).unwrap();
        assert_eq!(sites["non_aws_lc_crypto"], [edge]);
    }

    #[test]
    fn bolero_baseline_file_round_trip_preserves_every_declared_count() {
        bolero::check!().with_type::<[u8; 32]>().for_each(|seed| {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join(BASELINE);
            let mut counts: BTreeMap<String, usize> = COUNTS
                .iter()
                .enumerate()
                .map(|(index, (name, _))| {
                    (
                        (*name).into(),
                        usize::from(seed[index]) * 256 + usize::from(seed[index + 6]),
                    )
                })
                .collect();
            let branch_count = usize::from(seed[20] % 8);
            counts.insert(BRANCH_INVERSIONS.into(), branch_count);
            let timer_count = usize::from(seed[19] % 8);
            counts.insert(TIMER_EXPECTATIONS.into(), timer_count);
            let values = Baseline {
                counts,
                branch_inversion_sites: (0..branch_count)
                    .map(|index| format!("owner::field_{index}_{}", seed[21 + index]))
                    .collect(),
                timer_expectation_sites: (0..timer_count)
                    .map(|index| format!("owner::wait_{index}_{}", seed[16 + index]))
                    .collect(),
                branch_inversion_renames: BTreeMap::new(),
                timer_expectation_renames: BTreeMap::new(),
            };
            fs::write(
                &path,
                format!("{}\n", serde_json::to_string_pretty(&values).unwrap()),
            )
            .unwrap();
            assert_eq!(read_baseline(&path).unwrap(), values);
        });
    }

    fn identities(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    fn renames(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(old, new)| ((*old).to_owned(), (*new).to_owned()))
            .collect()
    }

    #[test]
    fn a_declared_rename_keeps_the_pin_of_a_renamed_declaration() {
        let accepted = identities(&["owner::old_name::keys", "owner::other::keys"]);
        let current = identities(&["owner::new_name::keys", "owner::other::keys"]);
        let declared = renames(&[("owner::old_name::keys", "owner::new_name::keys")]);
        let renamed = branches::renamed(&accepted, &current, &declared).unwrap();
        assert!(branches::added(&current, &renamed).unwrap().is_empty());
        assert_eq!(
            branches::added(&current, &accepted).unwrap(),
            vec![&"owner::new_name::keys".to_owned()]
        );
    }

    #[test]
    fn a_rename_neither_keeps_its_old_site_nor_takes_a_pinned_identity() {
        let accepted = identities(&["owner::old_name::keys", "owner::other::keys"]);
        let declared = renames(&[("owner::old_name::keys", "owner::new_name::keys")]);
        let both = identities(&[
            "owner::old_name::keys",
            "owner::new_name::keys",
            "owner::other::keys",
        ]);
        let error = branches::renamed(&accepted, &both, &declared).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("which the change still declares")
        );
        let onto_pinned = renames(&[("owner::old_name::keys", "owner::other::keys")]);
        let error = branches::renamed(
            &accepted,
            &identities(&["owner::other::keys"]),
            &onto_pinned,
        )
        .unwrap_err();
        assert!(error.to_string().contains("already pins"));
    }

    #[test]
    fn a_settled_rename_applies_to_nothing_and_a_renumbered_one_still_applies() {
        let accepted = identities(&["owner::{impl#3}::new_name::keys"]);
        let current = identities(&["owner::{impl#2}::new_name::keys"]);
        let settled = renames(&[(
            "owner::{impl#3}::old_name::keys",
            "owner::{impl#3}::new_name::keys",
        )]);
        assert_eq!(
            branches::renamed(&accepted, &current, &settled).unwrap(),
            accepted
        );
        let accepted = identities(&["owner::{impl#4}::old_name::keys"]);
        let current = identities(&["owner::{impl#3}::new_name::keys"]);
        let declared = renames(&[(
            "owner::{impl#3}::old_name::keys",
            "owner::{impl#3}::new_name::keys",
        )]);
        let renamed = branches::renamed(&accepted, &current, &declared).unwrap();
        assert!(branches::added(&current, &renamed).unwrap().is_empty());
    }

    #[test]
    fn a_baseline_refuses_inconsistent_renames() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(BASELINE);
        for (pairs, refusal) in [
            (
                vec![("owner::field_0", "owner::moved")],
                "which it still pins",
            ),
            (vec![("owner::gone", "owner::gone")], "to itself"),
            (
                vec![
                    ("owner::gone", "owner::field_0"),
                    ("owner::left", "owner::field_0"),
                ],
                "renames two declarations",
            ),
        ] {
            let mut pinned = baseline(1);
            pinned.branch_inversion_renames = renames(&pairs);
            fs::write(&path, serde_json::to_string(&pinned).unwrap()).unwrap();
            let error = read_baseline(&path).unwrap_err().to_string();
            assert!(error.contains(refusal), "{error}");
        }
    }

    #[test]
    fn an_update_keeps_a_live_rename_and_drops_one_whose_site_retired() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let path = root.join(BASELINE);
        let mut pinned = baseline(2);
        pinned.branch_inversion_renames = renames(&[
            ("owner::old_0", "owner::field_0"),
            ("owner::old_1", "owner::field_1"),
        ]);
        fs::write(&path, serde_json::to_string(&pinned).unwrap()).unwrap();
        let unchanged = report(
            &counts(2),
            &read_baseline(&path).unwrap(),
            pinned.branch_inversion_sites.clone(),
            pinned.timer_expectation_sites.clone(),
            false,
            &path,
        );
        assert_eq!(unchanged.unwrap(), 0);
        let mut retired = counts(2);
        retired.insert(
            BRANCH_INVERSIONS.into(),
            counts(1)[BRANCH_INVERSIONS].clone(),
        );
        let result = report(
            &retired,
            &read_baseline(&path).unwrap(),
            identities(&["owner::field_0"]),
            pinned.timer_expectation_sites.clone(),
            true,
            &path,
        );
        assert_eq!(result.unwrap(), 0);
        let written: Baseline = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(
            written.branch_inversion_renames,
            renames(&[("owner::old_0", "owner::field_0")])
        );
    }
}
