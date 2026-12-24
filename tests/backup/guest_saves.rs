//! Public checks of guest save capture, interruption, and resumed restore bytes.
//!
//! Layer: test harness.
//! - **Owns.** Arming a guest-section interruption and comparing the raw guest blobs of two
//!   verified public archives.
//! - **Depends on.** The backup scenario's archive reader and fault injection.
//! - **Must not know.** The node's checkpoint or staged-section representation.

use nervix_models::ModelName;

use super::{archive_path, restore::copy_of_archive, scenario_domain, *};

#[given(
    expr = "the next guest save capture of {string} in domain {string} is interrupted after {int} \
            chunks"
)]
fn given_guest_save_capture_is_interrupted(
    world: &mut ScenarioWorld,
    entity: String,
    domain: String,
    chunks: u64,
) {
    let domain = scenario_domain(world, &domain);
    let entity = ModelName::parse(&entity).assured("the scenario names a valid processor");
    world
        .fault_injection
        .interrupt_guest_save_capture(domain, entity, chunks);
}

/// The least each compared save holds: any state at all.
const ANY_GUEST_SAVE_BYTES: usize = 1;

/// The least each compared save holds: more than the default bulk budget.
const LARGE_GUEST_SAVE_BYTES: usize = 32 * 1024 * 1024 + 1;

/// The guest saves an archive holds, keyed by processor and branch fingerprint. Each holds at
/// least `smallest` bytes.
fn archived_guest_saves(path: &std::path::Path, smallest: usize) -> BTreeMap<String, Vec<u8>> {
    let copy = copy_of_archive(path);
    let mut saves = BTreeMap::new();
    for (section, bytes) in copy.sections {
        let Some((_, relative)) = section.split_once("/state/wasm_processor/") else {
            continue;
        };
        if !section.ends_with("/guest.bin") {
            continue;
        }
        saves.insert(relative.to_string(), bytes);
    }
    assert_eq!(saves.len(), 2, "both guest branches have archived saves");
    for (entry, bytes) in &saves {
        assert!(
            bytes.len() >= smallest,
            "the saved guest {entry} holds {} bytes, fewer than {smallest}",
            bytes.len()
        );
    }
    saves
}

/// How many bytes from the first differing offset a mismatch reports.
const GUEST_SAVE_DIFFERENCE_WINDOW: usize = 16;

/// One archived guest save, described without its bytes.
struct GuestSaveSummary {
    length: usize,
    blake3: String,
}

impl GuestSaveSummary {
    fn of(bytes: &[u8]) -> Self {
        Self {
            length: bytes.len(),
            blake3: blake3::hash(bytes).to_hex().to_string(),
        }
    }
}

/// Where two archives disagree about one branch's guest save, bounded however large the saves
/// are: a 40 MiB save printed whole buries the difference in hundreds of megabytes of output.
struct GuestSaveDifference {
    entry: String,
    first: Option<GuestSaveSummary>,
    second: Option<GuestSaveSummary>,
    first_differing_offset: Option<usize>,
    first_bytes_at_offset: Vec<u8>,
    second_bytes_at_offset: Vec<u8>,
}

impl GuestSaveDifference {
    fn between(first: &BTreeMap<String, Vec<u8>>, second: &BTreeMap<String, Vec<u8>>) -> Vec<Self> {
        let entries = first.keys().chain(second.keys()).collect::<BTreeSet<_>>();
        let mut differences = Vec::new();
        for entry in entries {
            let first_bytes = first.get(entry);
            let second_bytes = second.get(entry);
            if first_bytes == second_bytes {
                continue;
            }
            differences.push(Self::of(entry, first_bytes, second_bytes));
        }
        differences
    }

    fn of(entry: &str, first: Option<&Vec<u8>>, second: Option<&Vec<u8>>) -> Self {
        let mut difference = Self {
            entry: entry.to_string(),
            first: first.map(|bytes| GuestSaveSummary::of(bytes)),
            second: second.map(|bytes| GuestSaveSummary::of(bytes)),
            first_differing_offset: None,
            first_bytes_at_offset: Vec::new(),
            second_bytes_at_offset: Vec::new(),
        };
        let (Some(first), Some(second)) = (first, second) else {
            return difference;
        };
        let mismatch = first
            .iter()
            .zip(second.iter())
            .position(|(first_byte, second_byte)| first_byte != second_byte);
        // Saves that agree on their common prefix differ first where the shorter one ends.
        let offset = match mismatch {
            Some(offset) => offset,
            None => first.len().min(second.len()),
        };
        difference.first_differing_offset = Some(offset);
        difference.first_bytes_at_offset = Self::window(first, offset);
        difference.second_bytes_at_offset = Self::window(second, offset);
        difference
    }

    /// Qualify the comparison against known alterations of `saves`, so a passing comparison is
    /// never a vacuous one: a save altered in its last byte is reported at exactly that offset,
    /// and a save one archive lacks is reported as absent there.
    fn qualify(saves: &BTreeMap<String, Vec<u8>>) {
        let mut altered = saves.clone();
        let mut entries = altered.keys().cloned();
        let changed_entry = entries
            .next()
            .verified("archived_guest_saves asserted that the archive holds two saves");
        let removed_entry = entries
            .next()
            .verified("archived_guest_saves asserted that the archive holds two saves");
        let changed = altered
            .get_mut(&changed_entry)
            .verified("the entry was just read from this map");
        let last_offset = changed
            .len()
            .checked_sub(1)
            .verified("archived_guest_saves asserted that every save holds some bytes");
        let original_byte = changed[last_offset];
        changed[last_offset] = !original_byte;
        altered.remove(&removed_entry);

        let differences = Self::between(saves, &altered);
        assert_eq!(differences.len(), 2, "both altered saves are reported");
        let changed_difference = &differences[0];
        assert_eq!(changed_difference.entry, changed_entry);
        assert_eq!(changed_difference.first_differing_offset, Some(last_offset));
        assert_eq!(
            changed_difference.first_bytes_at_offset,
            vec![original_byte]
        );
        assert_eq!(
            changed_difference.second_bytes_at_offset,
            vec![!original_byte]
        );
        let removed_difference = &differences[1];
        assert_eq!(removed_difference.entry, removed_entry);
        assert!(
            removed_difference.second.is_none(),
            "the removed save is reported absent"
        );
        let described = removed_difference.to_string();
        assert!(
            described.ends_with(", second absent"),
            "the absent save is described as absent: {described}"
        );
        let described = changed_difference.to_string();
        assert!(
            described.contains(&format!("first differing offset {last_offset}")),
            "the altered save is described at its offset: {described}"
        );
    }

    fn window(bytes: &[u8], offset: usize) -> Vec<u8> {
        let tail = bytes.get(offset..).unwrap_or_default();
        tail.iter()
            .take(GUEST_SAVE_DIFFERENCE_WINDOW)
            .copied()
            .collect()
    }
}

impl std::fmt::Display for GuestSaveSummary {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{} bytes, blake3 {}", self.length, self.blake3)
    }
}

impl std::fmt::Display for GuestSaveDifference {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: first ", self.entry)?;
        match &self.first {
            Some(summary) => write!(formatter, "{summary}")?,
            None => write!(formatter, "absent")?,
        }
        write!(formatter, ", second ")?;
        match &self.second {
            Some(summary) => write!(formatter, "{summary}")?,
            None => write!(formatter, "absent")?,
        }
        if let Some(offset) = self.first_differing_offset {
            write!(
                formatter,
                ", first differing offset {offset}: first {:02x?}, second {:02x?}",
                self.first_bytes_at_offset, self.second_bytes_at_offset
            )?;
        }
        Ok(())
    }
}

#[then(expr = "backup archives {string} and {string} have identical guest saves")]
async fn then_guest_saves_match(world: &mut ScenarioWorld, first: String, second: String) {
    let comparison = GuestSaveComparison::of(world, first, second, ANY_GUEST_SAVE_BYTES);
    comparison.assert_identical().await;
}

#[then(expr = "backup archives {string} and {string} have identical guest saves above 32 MiB")]
async fn then_large_guest_saves_match(world: &mut ScenarioWorld, first: String, second: String) {
    let comparison = GuestSaveComparison::of(world, first, second, LARGE_GUEST_SAVE_BYTES);
    comparison.assert_identical().await;
}

/// Two archives whose guest saves a scenario compares, by the names it calls them.
struct GuestSaveComparison {
    first: String,
    first_path: PathBuf,
    second: String,
    second_path: PathBuf,
    smallest: usize,
}

impl GuestSaveComparison {
    fn of(world: &mut ScenarioWorld, first: String, second: String, smallest: usize) -> Self {
        let first_path = archive_path(world, &first);
        let second_path = archive_path(world, &second);
        Self {
            first,
            first_path,
            second,
            second_path,
            smallest,
        }
    }

    /// Asserts that both archives hold byte-for-byte identical guest saves. Large saves take a
    /// while to read, digest and compare, so a blocking task does it.
    async fn assert_identical(self) {
        off_the_runner(move || {
            let first_saves = archived_guest_saves(&self.first_path, self.smallest);
            let second_saves = archived_guest_saves(&self.second_path, self.smallest);
            GuestSaveDifference::qualify(&first_saves);
            let differences = GuestSaveDifference::between(&first_saves, &second_saves);
            let described = differences
                .iter()
                .map(GuestSaveDifference::to_string)
                .collect::<Vec<_>>();
            assert!(
                differences.is_empty(),
                "the guest saves are byte-for-byte identical; {} and {} differ in: {}",
                self.first,
                self.second,
                described.join("; ")
            );
        })
        .await;
    }
}
