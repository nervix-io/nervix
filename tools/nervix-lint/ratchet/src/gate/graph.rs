//! Repository tooling, outside the product layer order.
//! Owns: the two release-target product dependency trees of the ordinary and the FIPS build, the
//! AWS-LC module each build selects, and cryptography graph sites.
//! Depends on: Cargo's depth-prefixed tree with resolved features, and the repository lockfile.
//! Must not know: authored source syntax or synchronization analysis.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    process::Command,
};

use anyhow::{Context as _, Result, bail, ensure};

use super::Site;

const PACKAGE: &str = "nervix-server";
const TARGETS: [&str; 2] = ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"];
const CRYPTO: &[&str] = &[
    "blake2",
    "blake3",
    "md-5",
    "md4",
    "md5",
    "ripemd",
    "sha1",
    "sha1_smol",
    "sha2",
    "sha3",
    "sm3",
    "argon2",
    "bcrypt",
    "cmac",
    "hkdf",
    "hmac",
    "pbkdf2",
    "scrypt",
    "aes",
    "aes-gcm",
    "aes-gcm-siv",
    "aes-siv",
    "blowfish",
    "cbc",
    "ccm",
    "cfb-mode",
    "chacha20",
    "chacha20poly1305",
    "ctr",
    "des",
    "eax",
    "ghash",
    "ocb3",
    "ofb",
    "poly1305",
    "polyval",
    "rc2",
    "rc4",
    "salsa20",
    "xsalsa20poly1305",
    "curve25519-dalek",
    "dsa",
    "ecdsa",
    "ed25519-dalek",
    "k256",
    "p256",
    "p384",
    "p521",
    "rsa",
    "x25519-dalek",
    "rand_chacha",
    "boring",
    "boring-sys",
    "libsodium-sys",
    "mbedtls",
    "openssl",
    "openssl-sys",
    "ring",
    "wolfssl",
];
const MODULES: [&str; 2] = ["aws-lc-sys", "aws-lc-fips-sys"];
const ORDINARY_MODULE: &str = "aws-lc-sys";
const FIPS_MODULE: &str = "aws-lc-fips-sys";
/// The server feature that builds the FIPS product.
const FIPS_FEATURE: &str = "fips";
/// Every crate of the product that links an AWS-LC module, with the feature that makes it link the
/// FIPS module, aws-lc-fips-sys, in place of aws-lc-sys. Each was read to give that feature
/// precedence: aws-lc-rs declares `extern crate aws_lc_fips_sys` under `fips` and `aws_lc_sys` only
/// without it, and nervix-crypto and the rust-rdkafka fork's rdkafka-sys do the same, so with the
/// feature a crate that Cargo also gives aws-lc-sys (rustls and rustls-webpki ask aws-lc-rs for it
/// in every build) compiles that crate but never links it. A crate that starts linking AWS-LC is
/// refused in the FIPS build until it is read and listed here.
const FIPS_SELECTORS: [(&str, &str); 3] = [
    ("aws-lc-rs", "fips"),
    ("nervix-crypto", "fips"),
    ("rdkafka-sys", "fips"),
];

/// A release build of the product, read as Cargo resolves it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Build {
    /// The server's default features: the ordinary AWS-LC module.
    Ordinary,
    /// The server's `fips` feature: AWS-LC's FIPS module.
    Fips,
}

impl Build {
    fn name(self) -> &'static str {
        match self {
            Self::Ordinary => "ordinary",
            Self::Fips => "FIPS",
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Package {
    name: String,
    version: String,
}

impl Package {
    fn render(&self) -> String {
        format!("{} {}", self.name, self.version)
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Edge {
    dependent: Package,
    dependency: Package,
}

fn read_tree(root: &Path, build: Build) -> Result<String> {
    let output = tree_command(root, build)
        .output()
        .with_context(|| format!("cannot read the {} product dependency graph", build.name()))?;
    ensure!(
        output.status.success(),
        "cannot read the {} product dependency graph\n{}",
        build.name(),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .with_context(|| format!("the {} product dependency graph is not UTF-8", build.name()))
}

/// Cargo's tree of one build, one `<depth><package>|<features>` line per package, so the gate reads
/// the features Cargo resolved for each package beside its edges. The tree is uncolored whatever
/// `CARGO_TERM_COLOR` asks, as CI's `always` would wrap a repeated package's ` (*)` in escapes.
fn tree_command(root: &Path, build: Build) -> Command {
    let mut command = Command::new("cargo");
    command
        .current_dir(root)
        .args(["tree", "--locked", "--color", "never", "--manifest-path"])
        .arg(root.join("Cargo.toml"))
        .args([
            "--package",
            PACKAGE,
            "--edges",
            "normal,build",
            "--prefix",
            "depth",
            "--format",
            "{p}|{f}",
        ]);
    if build == Build::Fips {
        command.args(["--features", FIPS_FEATURE]);
    }
    for target in TARGETS {
        command.args(["--target", target]);
    }
    command
}

/// One build's resolved graph: every package edge, and the features Cargo resolved for each
/// package that its tree names them for.
#[derive(Debug, Default, Eq, PartialEq)]
struct Graph {
    edges: BTreeSet<Edge>,
    /// The features a package has wherever the tree lists it: a package resolved for both release
    /// targets keeps only the features both give it, so a feature missing on one target is missing.
    features: BTreeMap<Package, BTreeSet<String>>,
}

impl Graph {
    fn has_feature(&self, package: &Package, feature: &str) -> bool {
        self.features
            .get(package)
            .is_some_and(|features| features.contains(feature))
    }

    fn depends_on(&self, dependent: &Package, dependency: &str) -> bool {
        self.edges
            .iter()
            .any(|edge| &edge.dependent == dependent && edge.dependency.name == dependency)
    }
}

fn graph(tree: &str) -> Result<Graph> {
    let mut found = Graph::default();
    let mut ancestors: Vec<Package> = Vec::new();
    let mut trees = 0;
    for line in tree.lines().filter(|line| !line.trim().is_empty()) {
        let (depth, package, features) = parse_line(line)?;
        if depth == 0 {
            ensure!(
                package.name == PACKAGE,
                "a product dependency tree starts at {}, not {PACKAGE}",
                package.render()
            );
            trees += 1;
        } else {
            ensure!(
                depth <= ancestors.len(),
                "product dependency graph line skips a level: {line:?}"
            );
        }
        ancestors.truncate(depth);
        if depth > 0 {
            found.edges.insert(Edge {
                dependent: ancestors[depth - 1].clone(),
                dependency: package.clone(),
            });
        }
        if let Some(features) = features {
            match found.features.get_mut(&package) {
                Some(kept) => kept.retain(|feature| features.contains(feature)),
                None => {
                    found.features.insert(package.clone(), features);
                }
            }
        }
        ancestors.push(package);
    }
    ensure!(
        trees == TARGETS.len(),
        "the product dependency graph has {trees} trees, one for each of the {} release targets \
         was expected",
        TARGETS.len()
    );
    Ok(found)
}

/// One tree line: its depth, its package and, after a `|`, the features Cargo resolved for the
/// package, which a repeated package's line ends with ` (*)` after.
fn parse_line(line: &str) -> Result<(usize, Package, Option<BTreeSet<String>>)> {
    let end = line
        .find(|character: char| !character.is_ascii_digit())
        .unwrap_or(line.len());
    ensure!(
        end > 0 && end < line.len(),
        "unrecognized product dependency graph line: {line:?}"
    );
    let depth = line[..end].parse::<usize>()?;
    let rest = &line[end..];
    ensure!(
        !rest.starts_with(char::is_whitespace),
        "unrecognized product dependency graph line: {line:?}"
    );
    let (package, features) = match rest.split_once('|') {
        Some((package, features)) => {
            let features = features.strip_suffix(" (*)").unwrap_or(features);
            ensure!(
                !features.contains(char::is_whitespace),
                "unrecognized product dependency graph line: {line:?}"
            );
            let features = features
                .split(',')
                .filter(|feature| !feature.is_empty())
                .map(str::to_owned)
                .collect();
            (package, Some(features))
        }
        None => (rest, None),
    };
    let words: Vec<_> = package.split_whitespace().collect();
    ensure!(
        words.len() >= 2 && words[1].starts_with('v') && words[1].len() > 1,
        "unrecognized product dependency graph line: {line:?}"
    );
    Ok((
        depth,
        Package {
            name: words[0].into(),
            version: words[1][1..].into(),
        },
        features,
    ))
}

fn lock_entries(lockfile: &str) -> BTreeMap<Package, usize> {
    let mut entries = BTreeMap::new();
    let mut start = None;
    let mut name: Option<String> = None;
    for (offset, line) in lockfile.lines().enumerate() {
        if line == "[[package]]" {
            start = Some(offset + 1);
            name = None;
            continue;
        }
        if start.is_none() {
            continue;
        }
        if let Some(value) = line
            .strip_prefix("name = \"")
            .and_then(|line| line.strip_suffix('"'))
        {
            name = Some(value.into());
        }
        if let Some(version) = line
            .strip_prefix("version = \"")
            .and_then(|line| line.strip_suffix('"'))
            && let (Some(name), Some(start)) = (name.as_ref(), start)
        {
            entries
                .entry(Package {
                    name: name.clone(),
                    version: version.into(),
                })
                .or_insert(start);
        }
    }
    entries
}

fn check_module(edges: &BTreeSet<Edge>) -> Result<()> {
    let mut modules: BTreeMap<Package, BTreeSet<Package>> = BTreeMap::new();
    for edge in edges {
        if MODULES.contains(&edge.dependency.name.as_str()) {
            modules
                .entry(edge.dependency.clone())
                .or_default()
                .insert(edge.dependent.clone());
        }
    }
    if modules.len() == 1 {
        return Ok(());
    }
    if modules.is_empty() {
        bail!(
            "the ordinary product dependency graph links no AWS-LC module, but the product's \
             cryptography comes from AWS-LC; docs/src/cryptography.md owns the rule"
        );
    }
    let details = modules
        .iter()
        .map(|(module, dependents)| {
            format!(
                "  {}, linked by {}",
                module.render(),
                dependents
                    .iter()
                    .map(Package::render)
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    bail!(
        "the ordinary build of the product links {} AWS-LC modules and must link one, as the FIPS \
         build links one; docs/src/cryptography.md owns the rule:\n{details}",
        modules.len()
    );
}

/// The FIPS build selects one module: aws-lc-fips-sys, in one version, which every crate that links
/// AWS-LC links. aws-lc-sys may stay in the graph in one version, compiled for crates whose FIPS
/// feature makes them link the FIPS module instead and linked by none of them.
fn check_fips_selection(graph: &Graph) -> Result<()> {
    let mut versions: BTreeMap<&str, BTreeSet<&Package>> = BTreeMap::new();
    let mut linkers: BTreeMap<&Package, BTreeSet<&Package>> = BTreeMap::new();
    for edge in &graph.edges {
        if MODULES.contains(&edge.dependency.name.as_str()) {
            versions
                .entry(edge.dependency.name.as_str())
                .or_default()
                .insert(&edge.dependency);
            linkers
                .entry(&edge.dependent)
                .or_default()
                .insert(&edge.dependency);
        }
    }
    let mut problems = Vec::new();
    match versions.get(FIPS_MODULE) {
        None => problems.push(format!("it resolves no {FIPS_MODULE}")),
        Some(fips) if fips.len() > 1 => problems.push(format!(
            "it resolves {} versions of {FIPS_MODULE}: {}",
            fips.len(),
            render_packages(fips)
        )),
        Some(_) => {}
    }
    if let Some(ordinary) = versions.get(ORDINARY_MODULE)
        && ordinary.len() > 1
    {
        problems.push(format!(
            "it resolves {} versions of {ORDINARY_MODULE}: {}",
            ordinary.len(),
            render_packages(ordinary)
        ));
    }
    for (linker, modules) in &linkers {
        let selector = FIPS_SELECTORS.iter().find(|(name, _)| *name == linker.name);
        let Some((_, feature)) = selector else {
            problems.push(format!(
                "{} links {}, but it is not a listed AWS-LC module selector, so nothing makes it \
                 link {FIPS_MODULE}",
                linker.render(),
                render_packages(modules)
            ));
            continue;
        };
        if !graph.has_feature(linker, feature) {
            problems.push(format!(
                "{} does not enable its `{feature}` feature, so it links {ORDINARY_MODULE}",
                linker.render()
            ));
        } else if !graph.depends_on(linker, FIPS_MODULE) {
            problems.push(format!(
                "{} enables its `{feature}` feature but does not depend on {FIPS_MODULE}",
                linker.render()
            ));
        }
    }
    if problems.is_empty() {
        return Ok(());
    }
    let details = problems
        .iter()
        .map(|problem| format!("  {problem}"))
        .collect::<Vec<_>>()
        .join("\n");
    bail!(
        "the FIPS build of the product must link one AWS-LC module, {FIPS_MODULE}, through every \
         crate that links AWS-LC; docs/src/cryptography.md owns the rule:\n{details}"
    );
}

fn render_packages(packages: &BTreeSet<&Package>) -> String {
    packages
        .iter()
        .map(|package| package.render())
        .collect::<Vec<_>>()
        .join(", ")
}

/// Each edge onto a crate implementing cryptography outside AWS-LC, at its dependent's lockfile
/// entry.
fn crypto_sites(edges: &BTreeSet<Edge>, lockfile: &str) -> Result<Vec<Site>> {
    let entries = lock_entries(lockfile);
    let mut sites = Vec::new();
    let mut ordered: Vec<_> = edges.iter().collect();
    ordered.sort_by(|left, right| {
        (&left.dependency, &left.dependent).cmp(&(&right.dependency, &right.dependent))
    });
    for edge in ordered {
        if !CRYPTO.contains(&edge.dependency.name.as_str()) {
            continue;
        }
        let line = entries.get(&edge.dependent).with_context(|| {
            format!(
                "Cargo.lock has no entry for {}, which the product dependency graph names",
                edge.dependent.render()
            )
        })?;
        sites.push(Site {
            path: "Cargo.lock".into(),
            line: *line,
            detail: format!(
                "non_aws_lc_crypto: {} -> {}",
                edge.dependent.render(),
                edge.dependency.render()
            ),
        });
    }
    Ok(sites)
}

/// The ordinary build's module rule and its cryptography sites.
#[cfg(test)]
fn sites(tree: &str, lockfile: &str) -> Result<Vec<Site>> {
    let ordinary = graph(tree)?;
    check_module(&ordinary.edges)?;
    crypto_sites(&ordinary.edges, lockfile)
}

/// Both release builds: the ordinary build links one AWS-LC module and the FIPS build selects the
/// FIPS module through every crate that links AWS-LC. The count reads the edges of both, so a
/// dependency only the FIPS build brings counts too.
fn builds_sites(ordinary: &str, fips: &str, lockfile: &str) -> Result<Vec<Site>> {
    let ordinary = graph(ordinary)?;
    check_module(&ordinary.edges)?;
    let fips = graph(fips)?;
    check_fips_selection(&fips)?;
    let edges = ordinary.edges.union(&fips.edges).cloned().collect();
    crypto_sites(&edges, lockfile)
}

pub fn product_sites(root: &Path) -> Result<Vec<Site>> {
    builds_sites(
        &read_tree(root, Build::Ordinary)?,
        &read_tree(root, Build::Fips)?,
        &fs::read_to_string(root.join("Cargo.lock"))?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn two_trees(lines: &str) -> String {
        let one = format!("0nervix-server v1\n1aws-lc-rs v1\n2aws-lc-sys v1\n{lines}");
        format!("{one}\n{one}")
    }

    fn lockfile(names: &[&str]) -> String {
        names
            .iter()
            .map(|name| format!("[[package]]\nname = \"{name}\"\nversion = \"1\"\n"))
            .collect()
    }

    #[test]
    fn duplicate_release_edges_count_once_and_module_is_required() {
        let tree = "0nervix-server v1\n1aws-lc-sys v1\n1dep v1\n2sha2 v1\n0nervix-server \
                    v1\n1aws-lc-sys v1 (*)\n1dep v1 (*)\n";
        let lock = "[[package]]\nname = \"nervix-server\"\nversion = \"1\"\n[[package]]\nname = \
                    \"dep\"\nversion = \"1\"\n";
        let found = sites(tree, lock).unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].line, 4);
    }

    #[test]
    fn each_crypto_edge_points_at_its_dependents_lock_entry_and_extra_dependents_add_sites() {
        let lock = lockfile(&["nervix-server", "argon2", "nervix-models", "parquet"]);
        let base = two_trees("1argon2 v1\n2blake2 v1\n1nervix-models v1\n2sha2 v1\n");
        let before = sites(&base, &lock).unwrap();
        assert_eq!(before.len(), 3);
        assert_eq!(
            before[0].render(),
            "Cargo.lock:1: non_aws_lc_crypto: nervix-server 1 -> argon2 1"
        );
        assert_eq!(
            before[1].render(),
            "Cargo.lock:4: non_aws_lc_crypto: argon2 1 -> blake2 1"
        );
        assert_eq!(
            before[2].render(),
            "Cargo.lock:7: non_aws_lc_crypto: nervix-models 1 -> sha2 1"
        );
        let extra = two_trees(
            "1argon2 v1\n2blake2 v1\n1nervix-models v1\n2sha2 v1\n2argon2 v1 (*)\n1parquet \
             v1\n2ring v1\n",
        );
        let after = sites(&extra, &lock).unwrap();
        assert_eq!(after.len(), before.len() + 2);
        assert!(
            after
                .iter()
                .any(|site| site.detail.contains("nervix-models 1 -> argon2 1"))
        );
        assert!(
            after
                .iter()
                .any(|site| site.detail.contains("parquet 1 -> ring 1"))
        );
    }

    #[test]
    fn wrong_release_roots_depths_and_missing_lock_entries_are_refused() {
        let base = two_trees("1sha2 v1\n");
        for (tree, phrase) in [
            (
                base.replace("1sha2 v1", "1sha2"),
                "unrecognized product dependency graph line",
            ),
            (base.replace("1sha2 v1", "9sha2 v1"), "skips a level"),
            (
                base.replace("0nervix-server", "0nervix-models"),
                "starts at nervix-models",
            ),
            ("0nervix-server v1\n1aws-lc-sys v1\n".into(), "has 1 trees"),
            (String::new(), "has 0 trees"),
        ] {
            assert!(
                sites(&tree, "").unwrap_err().to_string().contains(phrase),
                "{phrase}"
            );
        }
        let missing = two_trees("1parquet v1\n2ring v1\n");
        assert!(
            sites(&missing, "")
                .unwrap_err()
                .to_string()
                .contains("no entry for parquet 1")
        );
    }

    #[test]
    fn release_graph_commands_keep_package_edges_features_and_both_targets() {
        for build in [Build::Ordinary, Build::Fips] {
            let command = tree_command(Path::new("/workspace"), build);
            let args: Vec<_> = command
                .get_args()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect();
            for expected in [
                "tree",
                "--locked",
                "--package",
                "nervix-server",
                "--edges",
                "normal,build",
                "--prefix",
                "depth",
                "x86_64-unknown-linux-gnu",
                "aarch64-unknown-linux-gnu",
            ] {
                assert!(args.iter().any(|arg| arg == expected), "missing {expected}");
            }
            assert!(
                args.windows(2)
                    .any(|pair| pair == ["--manifest-path", "/workspace/Cargo.toml"])
            );
            assert!(args.windows(2).any(|pair| pair == ["--format", "{p}|{f}"]));
            assert!(args.windows(2).any(|pair| pair == ["--color", "never"]));
            assert_eq!(
                args.iter().filter(|arg| arg.as_str() == "--target").count(),
                2
            );
            let selects_fips = args.windows(2).any(|pair| pair == ["--features", "fips"]);
            assert_eq!(selects_fips, build == Build::Fips, "{build:?}");
        }
    }

    #[test]
    fn distinct_versions_fips_and_per_target_modules_name_their_dependents() {
        let two_versions = two_trees("1rdkafka-sys v1\n2aws-lc-sys v2\n");
        let error = sites(&two_versions, "").unwrap_err().to_string();
        assert!(error.contains("2 AWS-LC modules"));
        assert!(error.contains("aws-lc-sys 1, linked by aws-lc-rs 1"));
        assert!(error.contains("aws-lc-sys 2, linked by rdkafka-sys 1"));
        let fips = two_trees("1rdkafka-sys v1\n2aws-lc-fips-sys v1\n");
        assert!(
            sites(&fips, "")
                .unwrap_err()
                .to_string()
                .contains("aws-lc-fips-sys 1, linked by rdkafka-sys 1")
        );
        let targets = "0nervix-server v1\n1aws-lc-sys v1\n0nervix-server v1\n1aws-lc-sys v2\n";
        assert!(
            sites(targets, "")
                .unwrap_err()
                .to_string()
                .contains("2 AWS-LC modules")
        );
    }

    #[test]
    fn second_module_and_missing_module_refuse() {
        let two = "0nervix-server v1\n1aws-lc-sys v1\n1aws-lc-fips-sys v1\n0nervix-server \
                   v1\n1aws-lc-sys v1\n";
        assert!(
            sites(two, "")
                .unwrap_err()
                .to_string()
                .contains("2 AWS-LC modules")
        );
        assert!(
            sites("0nervix-server v1\n0nervix-server v1\n", "")
                .unwrap_err()
                .to_string()
                .contains("no AWS-LC module")
        );
    }

    #[test]
    fn bolero_generated_depth_trees_recover_every_edge_and_feature_and_refuse_skipped_depths() {
        bolero::check!().with_type::<[u8; 32]>().for_each(|seed| {
            let mut tree = String::new();
            let mut expected = BTreeSet::new();
            let mut expected_features: BTreeMap<Package, BTreeSet<String>> = BTreeMap::new();
            for target in 0..2 {
                tree.push_str("0nervix-server v1|default\n1aws-lc-sys v1\n");
                expected_features.insert(
                    Package {
                        name: "nervix-server".into(),
                        version: "1".into(),
                    },
                    BTreeSet::from(["default".to_owned()]),
                );
                expected.insert(Edge {
                    dependent: Package {
                        name: "nervix-server".into(),
                        version: "1".into(),
                    },
                    dependency: Package {
                        name: "aws-lc-sys".into(),
                        version: "1".into(),
                    },
                });
                let mut ancestors = vec![
                    Package {
                        name: "nervix-server".into(),
                        version: "1".into(),
                    },
                    Package {
                        name: "aws-lc-sys".into(),
                        version: "1".into(),
                    },
                ];
                for (index, byte) in seed.iter().take(12).enumerate() {
                    let depth = (1 + usize::from(*byte % 3)).min(ancestors.len());
                    let package = Package {
                        name: format!("p{index}"),
                        version: "1".into(),
                    };
                    // Each package names up to two of three features per tree, so a package both
                    // trees name keeps the features both give it, and the `(*)` of a repeated line
                    // follows its features.
                    let features: BTreeSet<String> = ["a", "b", "c"]
                        .into_iter()
                        .enumerate()
                        .filter(|(bit, _)| (seed[(index + 12 * target) % 32] >> bit) & 1 == 1)
                        .take(2)
                        .map(|(_, feature)| feature.to_owned())
                        .collect();
                    let listed = features.iter().cloned().collect::<Vec<_>>().join(",");
                    let repeated = if byte & 0x80 == 0 { "" } else { " (*)" };
                    tree.push_str(&format!(
                        "{depth}{} v1 (/source)|{listed}{repeated}\n",
                        package.name
                    ));
                    match expected_features.get_mut(&package) {
                        Some(kept) => kept.retain(|feature| features.contains(feature)),
                        None => {
                            expected_features.insert(package.clone(), features);
                        }
                    }
                    expected.insert(Edge {
                        dependent: ancestors[depth - 1].clone(),
                        dependency: package.clone(),
                    });
                    ancestors.truncate(depth);
                    ancestors.push(package);
                }
            }
            let found = graph(&tree).unwrap();
            assert_eq!(found.edges, expected);
            assert_eq!(found.features, expected_features);
            tree.push_str("9skipped v1|\n");
            assert!(graph(&tree).is_err());
        });
    }

    /// Two release trees of one FIPS build, each with the given lines below the server.
    fn fips_trees(lines: &str) -> String {
        let one = format!("0nervix-server v1|default,fips\n{lines}");
        format!("{one}\n{one}")
    }

    /// The FIPS build as the product resolves it: each selector links aws-lc-fips-sys with its
    /// `fips` feature, and aws-lc-sys stays in the graph for the two that rustls and the Kafka
    /// connector also give it.
    const SELECTED: &str = "1aws-lc-rs v1|aws-lc-sys,default,fips\n2aws-lc-fips-sys \
                            v2|fips\n2aws-lc-sys v1|ssl\n1nervix-crypto v1|fips\n2aws-lc-fips-sys \
                            v2|fips (*)\n1rdkafka-sys v1|aws-lc,fips\n2aws-lc-fips-sys v2|fips \
                            (*)\n2aws-lc-sys v1|ssl (*)\n";

    fn fips_error(lines: &str) -> String {
        check_fips_selection(&graph(&fips_trees(lines)).unwrap())
            .unwrap_err()
            .to_string()
    }

    #[test]
    fn fips_build_selecting_the_fips_module_everywhere_passes() {
        assert!(check_fips_selection(&graph(&fips_trees(SELECTED)).unwrap()).is_ok());
        let ordinary = two_trees("");
        let lock = lockfile(&["nervix-server"]);
        assert!(builds_sites(&ordinary, &fips_trees(SELECTED), &lock).is_ok());
    }

    #[test]
    fn fips_build_refuses_a_crate_that_links_the_ordinary_module() {
        // Before the Kafka fork's `fips` feature: rdkafka-sys builds librdkafka on aws-lc-sys.
        let kafka = SELECTED.replace("1rdkafka-sys v1|aws-lc,fips", "1rdkafka-sys v1|aws-lc");
        let kafka = kafka.replace("2aws-lc-fips-sys v2|fips (*)\n2aws-lc-sys", "2aws-lc-sys");
        let error = fips_error(&kafka);
        assert!(error.contains("must link one AWS-LC module, aws-lc-fips-sys"));
        assert!(
            error.contains(
                "rdkafka-sys 1 does not enable its `fips` feature, so it links aws-lc-sys"
            ),
            "{error}"
        );
        let unlisted = format!("{SELECTED}1openssl-thing v1|\n2aws-lc-sys v1|ssl (*)\n");
        assert!(fips_error(&unlisted).contains(
            "openssl-thing 1 links aws-lc-sys 1, but it is not a listed AWS-LC module selector"
        ));
        let without_dependency = SELECTED.replace(
            "1nervix-crypto v1|fips\n2aws-lc-fips-sys v2|fips (*)\n",
            "1nervix-crypto v1|fips\n2aws-lc-sys v1|ssl (*)\n",
        );
        assert!(fips_error(&without_dependency).contains(
            "nervix-crypto 1 enables its `fips` feature but does not depend on aws-lc-fips-sys"
        ));
    }

    #[test]
    fn fips_build_refuses_misaligned_versions_and_a_missing_fips_module() {
        let two_fips = format!("{SELECTED}1other v1|\n2aws-lc-fips-sys v3|fips\n");
        let error = fips_error(&two_fips.replace("1other v1|", "1rdkafka-sys v1|aws-lc,fips (*)"));
        assert!(
            error.contains(
                "resolves 2 versions of aws-lc-fips-sys: aws-lc-fips-sys 2, aws-lc-fips-sys 3"
            ),
            "{error}"
        );
        let two_ordinary = SELECTED.replace("2aws-lc-sys v1|ssl (*)", "2aws-lc-sys v9|ssl");
        assert!(
            fips_error(&two_ordinary)
                .contains("resolves 2 versions of aws-lc-sys: aws-lc-sys 1, aws-lc-sys 9")
        );
        let ordinary_only = "1aws-lc-rs v1|aws-lc-sys,default\n2aws-lc-sys v1|ssl\n";
        let error = fips_error(ordinary_only);
        assert!(error.contains("it resolves no aws-lc-fips-sys"), "{error}");
        assert!(error.contains("aws-lc-rs 1 does not enable its `fips` feature"));
    }

    #[test]
    fn a_selector_must_enable_fips_on_both_release_targets() {
        let one = format!("0nervix-server v1|default,fips\n{SELECTED}");
        let other = one.replace("1rdkafka-sys v1|aws-lc,fips", "1rdkafka-sys v1|aws-lc");
        let found = graph(&format!("{one}\n{other}")).unwrap();
        assert!(
            check_fips_selection(&found)
                .unwrap_err()
                .to_string()
                .contains("rdkafka-sys 1 does not enable its `fips` feature")
        );
    }

    #[test]
    fn a_crypto_edge_only_the_fips_build_brings_counts() {
        let lock = lockfile(&["nervix-server", "fips-only"]);
        let fips = fips_trees(&format!("{SELECTED}1fips-only v1|\n2sha2 v1|\n"));
        let found = builds_sites(&two_trees(""), &fips, &lock).unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(
            found[0].render(),
            "Cargo.lock:4: non_aws_lc_crypto: fips-only 1 -> sha2 1"
        );
    }

    #[test]
    fn feature_lists_parse_with_repeats_and_refuse_spaces() {
        let (depth, package, features) =
            parse_line("3rdkafka-sys v4.10.0+2.12.1 (https://x#y)|aws-lc,fips (*)").unwrap();
        assert_eq!(depth, 3);
        assert_eq!(package.render(), "rdkafka-sys 4.10.0+2.12.1");
        assert_eq!(
            features.unwrap(),
            BTreeSet::from(["aws-lc".to_owned(), "fips".to_owned()])
        );
        assert_eq!(
            parse_line("1cfg-if v1.0.5|").unwrap().2.unwrap(),
            BTreeSet::new()
        );
        assert_eq!(parse_line("1cfg-if v1.0.5").unwrap().2, None);
        assert!(parse_line("1cfg-if v1.0.5|a, b").is_err());
    }
}
