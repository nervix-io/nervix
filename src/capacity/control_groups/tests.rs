use std::{fs, path::Path};

use nervix_arbitrary::{Arbitrary, Domain, Entropy};
use tempfile::TempDir;

use super::*;

const ROOT_MOUNT: &str = "28 1 259:2 / / rw,relatime shared:1 - ext4 /dev/nvme0n1p2 rw\n";
const UNIFIED_MOUNT: &str = "37 28 0:32 / /sys/fs/cgroup rw,nosuid,nodev,noexec,relatime shared:9 \
                             - cgroup2 cgroup2 rw,nsdelegate,memory_recursiveprot\n";
const MEMORY_MOUNT: &str = "41 36 0:35 / /sys/fs/cgroup/memory rw,nosuid,nodev,noexec,relatime \
                            shared:14 - cgroup cgroup rw,memory\n";

const NOT_REPORTED: Measured<u64> = Measured::Unmeasured(UnmeasuredReason::NotReported);
const UNREADABLE: Measured<u64> = Measured::Unmeasured(UnmeasuredReason::Unreadable);
const NOT_UNDERSTOOD: Measured<u64> = Measured::Unmeasured(UnmeasuredReason::NotUnderstood);

/// What a process finds below a root directory, in the forms the kernel writes.
struct ServedFiles {
    root: TempDir,
}

impl ServedFiles {
    fn new(own_groups: &str, mounts: &str) -> Self {
        let served = Self::empty();
        served.write(OWN_GROUPS, own_groups);
        served.write(OWN_MOUNTS, mounts);
        served
    }

    fn empty() -> Self {
        Self {
            root: tempfile::tempdir().expect("a directory for the kernel's files"),
        }
    }

    fn write(&self, file: impl AsRef<Path>, text: impl AsRef<[u8]>) {
        let path = self.root.path().join(file);
        let directory = path.parent().expect("every file is in a directory");
        fs::create_dir_all(directory).expect("the file's directory");
        fs::write(path, text).expect("the file");
    }

    fn remove(&self, file: &str) {
        fs::remove_file(self.root.path().join(file)).expect("the file was written");
    }

    /// Puts something in the file's place that opens and cannot be read.
    fn make_unreadable(&self, file: &str) {
        self.remove(file);
        fs::create_dir(self.root.path().join(file)).expect("a directory in the file's place");
    }

    fn read(&self) -> Measured<Vec<ControlGroupMemory>> {
        ControlGroupFiles::below(self.root.path()).read()
    }
}

fn group(
    hierarchy: ControlGroupHierarchy,
    path: &str,
    limit_bytes: u64,
    used_bytes: u64,
    file_cache_bytes: u64,
) -> ControlGroupMemory {
    ControlGroupMemory {
        group: ControlGroup {
            hierarchy,
            path: path.to_string(),
        },
        limit_bytes: Measured::Value(limit_bytes),
        used_bytes: Measured::Value(used_bytes),
        file_cache_bytes: Measured::Value(file_cache_bytes),
    }
}

#[test]
fn version_2_lists_each_limiting_group_from_the_process_outwards() {
    let served = ServedFiles::new(
        "0::/orders.slice/pod.slice/server.service\n",
        &format!("{ROOT_MOUNT}{UNIFIED_MOUNT}"),
    );
    // The root of the hierarchy has details and no limit file.
    served.write("sys/fs/cgroup/memory.stat", "anon 1\nfile 2\n");
    let orders = Path::new("sys/fs/cgroup/orders.slice");
    served.write(orders.join("memory.max"), "8589934592\n");
    served.write(orders.join("memory.current"), "6442450944\n");
    served.write(
        orders.join("memory.stat"),
        "anon 4096\nfile 5000000\nshmem 77\ninactive_file 3000000\nactive_file 1000000\nslab 9\n",
    );
    let pod = orders.join("pod.slice");
    served.write(pod.join("memory.max"), "max\n");
    let server = pod.join("server.service");
    served.write(server.join("memory.max"), "1073741824\n");
    served.write(server.join("memory.current"), "536870912\n");
    served.write(
        server.join("memory.stat"),
        "active_file 0\ninactive_file 4096\n",
    );
    assert_eq!(
        served.read(),
        Measured::Value(vec![
            group(
                ControlGroupHierarchy::Unified,
                "/orders.slice/pod.slice/server.service",
                1_073_741_824,
                536_870_912,
                4_096,
            ),
            group(
                ControlGroupHierarchy::Unified,
                "/orders.slice",
                8_589_934_592,
                6_442_450_944,
                4_000_000,
            ),
        ]),
        "neither the group without a limit nor the root bounds anything"
    );
}

#[test]
fn a_container_with_a_namespace_of_its_own_is_limited_by_the_group_it_sees_as_the_root() {
    let served = ServedFiles::new("0::/\n", &format!("{ROOT_MOUNT}{UNIFIED_MOUNT}"));
    served.write("sys/fs/cgroup/memory.max", "1073741824\n");
    served.write("sys/fs/cgroup/memory.current", "1048576\n");
    served.write(
        "sys/fs/cgroup/memory.stat",
        "active_file 10\ninactive_file 20\n",
    );
    assert_eq!(
        served.read(),
        Measured::Value(vec![group(
            ControlGroupHierarchy::Unified,
            "/",
            1_073_741_824,
            1_048_576,
            30,
        )])
    );
}

#[test]
fn a_version_1_memory_controller_decides_and_keeps_the_name_the_host_gives_the_group() {
    // A container without a namespace of its own: the kernel names its group by the host's path
    // and mounts that group alone.
    let served = ServedFiles::new(
        "12:cpu,cpuacct:/docker/abc\n11:memory:/docker/abc\n1:name=systemd:/docker/abc\n0::/\
         unified\n",
        "40 36 0:33 / /sys/fs/cgroup/unified ro,relatime - cgroup2 cgroup rw\n41 36 0:35 \
         /docker/abc /sys/fs/cgroup/memory ro,relatime master:14 - cgroup cgroup rw,memory\n42 36 \
         0:36 /docker/abc /sys/fs/cgroup/cpu,cpuacct ro,relatime - cgroup cgroup rw,cpu,cpuacct\n",
    );
    served.write("sys/fs/cgroup/unified/unified/memory.max", "1\n");
    let memory = Path::new("sys/fs/cgroup/memory");
    served.write(memory.join("memory.limit_in_bytes"), "536870912\n");
    served.write(memory.join("memory.usage_in_bytes"), "4096\n");
    // The entries without `total_` count the group alone, without the groups below it.
    served.write(
        memory.join("memory.stat"),
        "cache 1\nactive_file 1\ninactive_file 2\nhierarchical_memory_limit \
         536870912\ntotal_active_file 100\ntotal_inactive_file 200\n",
    );
    assert_eq!(
        served.read(),
        Measured::Value(vec![group(
            ControlGroupHierarchy::MemoryController,
            "/docker/abc",
            536_870_912,
            4_096,
            300,
        )])
    );
    for unlimited in ["9223372036854771712\n", "9223372036854710272\n"] {
        served.write(memory.join("memory.limit_in_bytes"), unlimited);
        assert_eq!(
            served.read(),
            Measured::Value(Vec::new()),
            "{unlimited} is no limit with pages of 4 KiB and of 64 KiB"
        );
    }
    served.write(
        memory.join("memory.limit_in_bytes"),
        "9223372036854710271\n",
    );
    assert_eq!(
        served.read(),
        Measured::Value(vec![group(
            ControlGroupHierarchy::MemoryController,
            "/docker/abc",
            9_223_372_036_854_710_271,
            4_096,
            300,
        )])
    );
}

#[test]
fn a_later_mount_covers_an_earlier_one_at_the_same_place() {
    let narrowed = "44 37 0:32 /server /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n";
    let served = ServedFiles::new("0::/server\n", &format!("{UNIFIED_MOUNT}{narrowed}"));
    served.write("sys/fs/cgroup/memory.max", "8192\n");
    served.write("sys/fs/cgroup/memory.current", "4096\n");
    served.write(
        "sys/fs/cgroup/memory.stat",
        "active_file 0\ninactive_file 0\n",
    );
    assert_eq!(
        served.read(),
        Measured::Value(vec![group(
            ControlGroupHierarchy::Unified,
            "/server",
            8_192,
            4_096,
            0,
        )])
    );
}

#[test]
fn a_group_the_process_cannot_see_leaves_every_limit_unknown() {
    let outside = UNIFIED_MOUNT.replacen("0:32 / ", "0:32 /.. ", 1);
    let sibling = UNIFIED_MOUNT.replacen("0:32 / ", "0:32 /other ", 1);
    let elsewhere = UNIFIED_MOUNT.replacen("/sys/fs/cgroup", "/mnt/cgroup", 1);
    for (own_groups, mounts, why) in [
        ("0::/server\n", ROOT_MOUNT, "no hierarchy is mounted"),
        (
            "0::/\n",
            outside.as_str(),
            "the mount starts outside the process's namespace",
        ),
        (
            "0::/server\n",
            sibling.as_str(),
            "the mount shows another group",
        ),
        (
            "0::/server\n",
            elsewhere.as_str(),
            "the mount is in another place",
        ),
        (
            "0::/../server\n",
            UNIFIED_MOUNT,
            "the group is outside the process's namespace",
        ),
        (
            "0::/removed\n",
            UNIFIED_MOUNT,
            "the group has no directory in the mount",
        ),
        (
            "11:memory:/server\n",
            UNIFIED_MOUNT,
            "the memory controller's own hierarchy is not mounted",
        ),
    ] {
        let served = ServedFiles::new(own_groups, mounts);
        served.write("sys/fs/cgroup/server/memory.max", "1\n");
        served.write("mnt/cgroup/server/memory.max", "1\n");
        assert_eq!(
            served.read(),
            Measured::Unmeasured(UnmeasuredReason::NotReported),
            "{why}"
        );
    }
}

#[test]
fn a_process_that_no_hierarchy_accounts_memory_for_has_no_limit() {
    for own_groups in ["", "3:cpu,cpuacct:/a\n1:name=systemd:/a\n"] {
        let served = ServedFiles::new(own_groups, UNIFIED_MOUNT);
        assert_eq!(served.read(), Measured::Value(Vec::new()), "{own_groups:?}");
    }
}

#[test]
fn the_groups_are_unknown_when_the_kernel_does_not_say_where_the_process_is() {
    let missing = |reason| Measured::Unmeasured(reason);
    for file in [OWN_GROUPS, OWN_MOUNTS] {
        let served = ServedFiles::new("0::/\n", UNIFIED_MOUNT);
        served.write("sys/fs/cgroup/memory.max", "1\n");
        served.write(file, "garbage\n");
        assert_eq!(
            served.read(),
            missing(UnmeasuredReason::NotUnderstood),
            "{file}"
        );
        served.make_unreadable(file);
        assert_eq!(
            served.read(),
            missing(UnmeasuredReason::Unreadable),
            "{file}"
        );
        fs::remove_dir(served.root.path().join(file)).expect("the directory is empty");
        assert_eq!(
            served.read(),
            missing(UnmeasuredReason::NotReported),
            "{file}"
        );
    }
}

#[test]
fn a_name_that_is_no_text_hides_only_what_it_names() {
    let mut mounts = b"29 28 0:40 / /srv/\xff rw,relatime - tmpfs tmpfs rw\n".to_vec();
    mounts.extend_from_slice(UNIFIED_MOUNT.as_bytes());
    let served = ServedFiles::empty();
    served.write(OWN_GROUPS, "0::/server\n");
    served.write(OWN_MOUNTS, mounts);
    served.write("sys/fs/cgroup/server/memory.max", "8192\n");
    served.write("sys/fs/cgroup/server/memory.current", "4096\n");
    served.write(
        "sys/fs/cgroup/server/memory.stat",
        "active_file 1\ninactive_file 2\n",
    );
    assert_eq!(
        served.read(),
        Measured::Value(vec![group(
            ControlGroupHierarchy::Unified,
            "/server",
            8_192,
            4_096,
            3,
        )]),
        "another mount's name is beside the point"
    );
    served.write(OWN_GROUPS, b"0::/\xff\n");
    assert_eq!(
        served.read(),
        Measured::Unmeasured(UnmeasuredReason::NotReported),
        "the process's own group has no directory of that name"
    );
}

#[test]
fn each_missing_figure_of_a_group_says_why_beside_the_figures_that_were_read() {
    const LIMIT: &str = "sys/fs/cgroup/memory.max";
    const USED: &str = "sys/fs/cgroup/memory.current";
    const DETAILS: &str = "sys/fs/cgroup/memory.stat";
    let served = || {
        let served = ServedFiles::new("0::/\n", UNIFIED_MOUNT);
        served.write(LIMIT, "4096\n");
        served.write(USED, "2048\n");
        served.write(DETAILS, "active_file 1\ninactive_file 2\n");
        served
    };
    let expected = |limit_bytes, used_bytes, file_cache_bytes| {
        Measured::Value(vec![ControlGroupMemory {
            group: ControlGroup {
                hierarchy: ControlGroupHierarchy::Unified,
                path: "/".to_string(),
            },
            limit_bytes,
            used_bytes,
            file_cache_bytes,
        }])
    };
    let limit = Measured::Value(4_096);
    let used = Measured::Value(2_048);
    let cache = Measured::Value(3);
    assert_eq!(served().read(), expected(limit, used, cache));

    for (file, text, answer) in [
        (LIMIT, "unlimited\n", expected(NOT_UNDERSTOOD, used, cache)),
        (USED, "2 KiB\n", expected(limit, NOT_UNDERSTOOD, cache)),
        (
            DETAILS,
            "active_file 1\ninactive_file two\n",
            expected(limit, used, NOT_UNDERSTOOD),
        ),
        (
            DETAILS,
            "active_file 1\n",
            expected(limit, used, NOT_REPORTED),
        ),
    ] {
        let served = served();
        served.write(file, text);
        assert_eq!(served.read(), answer, "{file} says {text:?}");
    }
    for (file, answer) in [
        (LIMIT, expected(UNREADABLE, used, cache)),
        (USED, expected(limit, UNREADABLE, cache)),
        (DETAILS, expected(limit, used, UNREADABLE)),
    ] {
        let served = served();
        served.make_unreadable(file);
        assert_eq!(served.read(), answer, "{file} cannot be read");
    }
    for (file, answer) in [
        // A group without a limit file sets no limit.
        (LIMIT, Measured::Value(Vec::new())),
        (USED, expected(limit, NOT_REPORTED, cache)),
        (DETAILS, expected(limit, used, NOT_REPORTED)),
    ] {
        let served = served();
        served.remove(file);
        assert_eq!(served.read(), answer, "{file} is not served");
    }
    // A key and a number on every line, and more of them than the kernel's one page holds.
    let mut endless = "active_file 1\ninactive_file 2\n".to_string();
    while endless.len() < 64 * 1024 {
        endless.push_str("anon 4096\n");
    }
    let served = served();
    served.write(DETAILS, endless);
    assert_eq!(served.read(), expected(limit, used, NOT_UNDERSTOOD));
}

#[test]
fn text_in_another_form_is_no_figure() {
    for text in [
        "",
        "\n",
        "+1\n",
        "-1\n",
        " 1\n",
        "1 \n",
        "1\r\n",
        "1\n\n",
        "1\n2\n",
        "1.5\n",
        "0x10\n",
        "1_000\n",
        "\u{661}\n",
        "max\n",
        "18446744073709551616\n",
    ] {
        assert_eq!(parse_byte_count(text), None, "{text:?}");
    }
    assert_eq!(parse_byte_count("0\n"), Some(0));
    assert_eq!(
        parse_byte_count("18446744073709551615\n"),
        Some(u64::MAX),
        "the largest count the kernel holds"
    );

    let unified = ControlGroupHierarchy::Unified;
    let memory_controller = ControlGroupHierarchy::MemoryController;
    assert_eq!(
        GroupLimit::parse(unified, "max\n"),
        Some(GroupLimit::Unlimited)
    );
    assert_eq!(
        GroupLimit::parse(unified, "9223372036854771712\n"),
        Some(GroupLimit::Bytes(9_223_372_036_854_771_712)),
        "version 2 has a word for no limit, so every number is one"
    );
    for text in ["MAX\n", "max \n", "max\n\n", "maximum\n", "-1\n"] {
        assert_eq!(GroupLimit::parse(unified, text), None, "{text:?}");
    }
    assert_eq!(
        GroupLimit::parse(memory_controller, "max\n"),
        None,
        "version 1 has no such word"
    );

    for text in [
        "active_file 1\n\ninactive_file 2\n",
        "active_file  1\ninactive_file 2\n",
        "active_file\t1\ninactive_file 2\n",
        "active_file 1\ninactive_file 2 kB\n",
        "active_file 1\ninactive_file 2\nactive_file 1\n",
        "active_file 1\ninactive_file 2\nanon\n",
        "active_file 1\ninactive_file 2\nanon many\n",
        "active_file 18446744073709551615\ninactive_file 1\n",
    ] {
        assert_eq!(
            FileCache::parse(unified, text),
            FileCache::NotUnderstood,
            "{text:?}"
        );
    }
    assert_eq!(
        FileCache::parse(unified, ""),
        FileCache::NoEntry("active_file")
    );
    assert_eq!(
        FileCache::parse(memory_controller, "active_file 1\ninactive_file 2\n"),
        FileCache::NoEntry("total_active_file"),
        "version 1 names the group alone without the prefix"
    );
}

/// One group on a generated path, with the texts the kernel would write for its figures.
struct GeneratedGroup {
    limit: Option<u64>,
    limit_text: Option<String>,
    used: u64,
    file_cache: u64,
    details: Vec<String>,
}

impl GeneratedGroup {
    fn new(entropy: &mut Entropy<'_>, hierarchy: ControlGroupHierarchy) -> Self {
        let no_limit = match hierarchy {
            ControlGroupHierarchy::Unified => "max\n",
            ControlGroupHierarchy::MemoryController => "9223372036854771712\n",
        };
        let largest = match hierarchy {
            ControlGroupHierarchy::Unified => u64::MAX,
            ControlGroupHierarchy::MemoryController => NO_LIMIT_FROM_BYTES - 1,
        };
        let (limit, limit_text) = match entropy.up_to(3) {
            0 => (None, None),
            1 => (None, Some(no_limit.to_string())),
            _ => {
                let limit = entropy.boundary_biased(0..=largest);
                (Some(limit), Some(format!("{limit}\n")))
            }
        };
        let file_cache = entropy.any_u64();
        let active = entropy.up_to(file_cache);
        let [active_entry, inactive_entry] = FileCache::entries(hierarchy);
        let mut details = vec![
            format!("{active_entry} {active}\n"),
            format!("{inactive_entry} {}\n", file_cache - active),
        ];
        // The kernel puts entries among these in any release, so no reader counts on a place.
        for name in ["anon", "file", "shmem", "active_anon", "workingset_refault"] {
            let place = entropy.count(details.len());
            details.insert(place, format!("{name} {}\n", entropy.any_u64()));
        }
        Self {
            limit,
            limit_text,
            used: entropy.any_u64(),
            file_cache,
            details,
        }
    }
}

#[test]
fn bolero_every_figure_the_kernel_serves_is_read_back() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(512)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let entropy = arbitrary.entropy();
            let hierarchy = entropy.pick([
                ControlGroupHierarchy::Unified,
                ControlGroupHierarchy::MemoryController,
            ]);
            // The mount shows the hierarchy from its own root, or from a group the host names.
            let mut mount_root = String::new();
            for _ in 0..entropy.count(2) {
                mount_root.push('/');
                mount_root.push_str(entropy.pick(["docker", "kubepods.slice", "4f1d"]));
            }
            let mut own_path = mount_root.clone();
            let mut below_mount = vec![String::new()];
            for _ in 0..entropy.count(3) {
                let name = entropy.pick(["orders", "server.service", "user@1000", "a:b", "x y"]);
                own_path.push('/');
                own_path.push_str(name);
                let outer = below_mount.last().expect("the mount itself comes first");
                below_mount.push(format!("{outer}{name}/"));
            }
            let shown = |path: &str| match path {
                "" => "/".to_string(),
                path => path.to_string(),
            };
            let (own_groups, mount_point, mount) = match hierarchy {
                ControlGroupHierarchy::Unified => (
                    format!("0::{}\n", shown(&own_path)),
                    "sys/fs/cgroup",
                    UNIFIED_MOUNT.replacen("0:32 / ", &format!("0:32 {} ", shown(&mount_root)), 1),
                ),
                ControlGroupHierarchy::MemoryController => (
                    format!(
                        "9:cpu:/\n8:hugetlb,memory:{}\n0::/elsewhere\n",
                        shown(&own_path)
                    ),
                    "sys/fs/cgroup/memory",
                    MEMORY_MOUNT.replacen("0:35 / ", &format!("0:35 {} ", shown(&mount_root)), 1),
                ),
            };
            let served = ServedFiles::new(&own_groups, &format!("{ROOT_MOUNT}{mount}"));

            let mut expected = Vec::new();
            let mut path = own_path.as_str();
            for below_mount in below_mount.iter().rev() {
                let directory = Path::new(mount_point).join(below_mount);
                let generated = GeneratedGroup::new(entropy, hierarchy);
                let (limit_file, used_file) = match hierarchy {
                    ControlGroupHierarchy::Unified => ("memory.max", "memory.current"),
                    ControlGroupHierarchy::MemoryController => {
                        ("memory.limit_in_bytes", "memory.usage_in_bytes")
                    }
                };
                if let Some(text) = generated.limit_text {
                    served.write(directory.join(limit_file), text);
                }
                served.write(directory.join(used_file), format!("{}\n", generated.used));
                served.write(directory.join(DETAILS_FILE), generated.details.concat());
                if let Some(limit) = generated.limit {
                    expected.push(group(
                        hierarchy,
                        &shown(path),
                        limit,
                        generated.used,
                        generated.file_cache,
                    ));
                }
                path = match path.rsplit_once('/') {
                    Some((outer, _)) => outer,
                    None => path,
                };
            }
            assert_eq!(served.read(), Measured::Value(expected));
        });
}

/// A byte count worked out digit by digit, apart from the reader.
fn reference_byte_count(text: &str) -> Option<u64> {
    let digits = text.strip_suffix('\n').unwrap_or(text);
    if digits.is_empty() {
        return None;
    }
    let mut value = 0_u64;
    for character in digits.chars() {
        let digit = character.to_digit(10)?;
        value = value.checked_mul(10)?.checked_add(u64::from(digit))?;
    }
    Some(value)
}

#[test]
fn bolero_text_in_another_form_gives_no_figure() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| {
            // Any text: a figure comes out exactly where the documented form holds one.
            let text = String::from_utf8_lossy(bytes);
            let count = reference_byte_count(&text);
            assert_eq!(parse_byte_count(&text), count, "{text:?}");
            let unified = match text.as_ref() {
                "max" | "max\n" => Some(GroupLimit::Unlimited),
                _ => count.map(GroupLimit::Bytes),
            };
            assert_eq!(
                GroupLimit::parse(ControlGroupHierarchy::Unified, &text),
                unified,
                "{text:?}"
            );
            let memory_controller = count.map(|bytes| match bytes {
                0x7FFF_FFFF_FFFF_0000.. => GroupLimit::Unlimited,
                bytes => GroupLimit::Bytes(bytes),
            });
            assert_eq!(
                GroupLimit::parse(ControlGroupHierarchy::MemoryController, &text),
                memory_controller,
                "{text:?}"
            );

            // The details of a group with one line spoiled: no figure, and the reason why.
            let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
            let entropy = arbitrary.entropy();
            let hierarchy = entropy.pick([
                ControlGroupHierarchy::Unified,
                ControlGroupHierarchy::MemoryController,
            ]);
            let mut generated = GeneratedGroup::new(entropy, hierarchy);
            assert_eq!(
                FileCache::parse(hierarchy, &generated.details.concat()),
                FileCache::Bytes(generated.file_cache)
            );
            let spoiled = entropy.count(generated.details.len() - 1);
            let line = generated.details[spoiled].clone();
            let (key, number) = line.split_once(' ').expect("a key and a number");
            let mut refusal = FileCache::NotUnderstood;
            match entropy.up_to(7) {
                0 => generated.details[spoiled] = format!("{key}\n"),
                1 => generated.details[spoiled] = format!("{key} \n"),
                2 => generated.details[spoiled] = format!("{key}  {number}"),
                3 => generated.details[spoiled] = format!("{key} -{number}"),
                4 => generated.details[spoiled] = format!("{key} {number}\n"),
                5 => generated.details[spoiled] = format!("{key} 0x{number}"),
                6 => {
                    let [active, _] = FileCache::entries(hierarchy);
                    generated.details.push(format!("{active} {number}"));
                }
                _ => {
                    let [active, _] = FileCache::entries(hierarchy);
                    generated
                        .details
                        .retain(|line| !line.starts_with(&format!("{active} ")));
                    refusal = FileCache::NoEntry(active);
                }
            }
            let text = generated.details.concat();
            assert_eq!(FileCache::parse(hierarchy, &text), refusal, "{text:?}");
        });
}
