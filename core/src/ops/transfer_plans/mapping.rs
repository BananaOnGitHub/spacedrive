//! Portable destination path mapping, root normalization, and name validation.
//!
//! All path representations are sequences of validated UTF-8 segments, never
//! host-separator strings. Portable collision detection checks exact bytes,
//! Unicode NFC equivalence, case-folded NFC + HFS-ignorable equivalence, Windows
//! reserved names, trailing dots/spaces, and forbidden destination characters.

use std::{
	collections::HashSet,
	path::{Path, PathBuf},
};

use uuid::Uuid;

use super::{
	DestinationPlatformProfile, RootDisposition, TransferConflictKind, TransferPlanRootInput,
};

pub const MAX_SEGMENTS: usize = 128;
pub const MAX_PATH_BYTES: usize = 32 * 1024;
pub const MAX_COMPONENT_BYTES: usize = 255;
pub const MAX_COMPONENT_UTF16: usize = 255;

/// Validated portable relative path represented as segment sequences.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortableRelPath {
	pub segments: Vec<String>,
	pub exact_key: String,
	pub nfc_key: String,
	pub folded_key: String,
	pub parent_folded_key: String,
}

impl PortableRelPath {
	pub fn from_validated_segments(segments: Vec<String>) -> Self {
		let exact_key = join_segments(&segments);
		let nfc_segments: Vec<String> = segments
			.iter()
			.map(|s| sd_store::normalize_nfc(s))
			.collect();
		let nfc_key = join_segments(&nfc_segments);
		let folded_segments: Vec<String> = segments.iter().map(|s| fold_segment(s)).collect();
		let folded_key = join_segments(&folded_segments);
		let parent_folded_key = if folded_segments.len() <= 1 {
			String::new()
		} else {
			join_segments(&folded_segments[..folded_segments.len() - 1])
		};
		Self {
			segments,
			exact_key,
			nfc_key,
			folded_key,
			parent_folded_key,
		}
	}

	pub fn child(&self, name: &str) -> Result<Self, String> {
		validate_structural_segment(name)?;
		let mut segments = self.segments.clone();
		segments.push(name.to_string());
		check_path_budget(&segments)?;
		Ok(Self::from_validated_segments(segments))
	}

	pub fn ancestor_folded_keys(&self) -> Vec<String> {
		let mut out = Vec::with_capacity(self.segments.len().saturating_sub(1));
		let mut prefix = String::new();
		for seg in self
			.segments
			.iter()
			.take(self.segments.len().saturating_sub(1))
		{
			let folded = fold_segment(seg);
			if !prefix.is_empty() {
				prefix.push('/');
			}
			prefix.push_str(&folded);
			out.push(prefix.clone());
		}
		out
	}

	pub fn join_under(&self, root: &Path) -> PathBuf {
		self.segments
			.iter()
			.fold(root.to_path_buf(), |acc, seg| acc.join(seg))
	}
}

pub fn join_segments(segments: &[String]) -> String {
	segments.join("/")
}

pub fn parent_key(segments: &[String]) -> String {
	if segments.len() <= 1 {
		String::new()
	} else {
		join_segments(&segments[..segments.len() - 1])
	}
}

/// Validates a single source-relative segment against path traversal, separators,
/// and length bounds.
pub fn validate_source_segment(segment: &str) -> Result<(), String> {
	validate_structural_segment(segment)
}

/// Validates a structural relative segment (forbids empty, `.`, `..`, `/`, `\`, NUL).
pub fn validate_structural_segment(segment: &str) -> Result<(), String> {
	if segment.is_empty() || segment == "." || segment == ".." {
		return Err("relative path cannot contain empty, '.' or '..' segments".to_string());
	}
	if segment.contains(['/', '\\', '\0']) {
		return Err("path segment cannot contain separators or NUL".to_string());
	}
	Ok(())
}

pub fn check_path_budget(segments: &[String]) -> Result<(), String> {
	if segments.len() > MAX_SEGMENTS {
		return Err(format!("path exceeds maximum depth of {MAX_SEGMENTS}"));
	}
	let total_bytes: usize = segments.iter().map(String::len).sum();
	if total_bytes > MAX_PATH_BYTES {
		return Err(format!(
			"path exceeds maximum length of {MAX_PATH_BYTES} bytes"
		));
	}
	Ok(())
}

pub fn validate_source_segments(segments: &[String]) -> Result<(), String> {
	check_path_budget(segments)?;
	for seg in segments {
		validate_source_segment(seg)?;
	}
	Ok(())
}

pub fn validate_structural_dest_segments(segments: &[String]) -> Result<(), String> {
	check_path_budget(segments)?;
	for seg in segments {
		validate_structural_segment(seg)?;
	}
	Ok(())
}

/// Code points ignored by HFS+/APFS path comparisons.
fn hfs_ignorable(c: char) -> bool {
	matches!(
		c,
		'\u{200c}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{206a}'..='\u{206f}' | '\u{feff}'
	)
}

/// Canonical folded segment key used for case-insensitive and normalization-equivalence
/// collision detection.
pub fn fold_segment(segment: &str) -> String {
	let nfc = sd_store::normalize_nfc(segment);
	let kept: String = nfc.chars().filter(|c| !hfs_ignorable(*c)).collect();
	let folded = sd_store::normalize_nfc(&kept.to_lowercase());
	let trimmed = folded.trim_end_matches(['.', ' ']);
	if trimmed.is_empty() {
		folded
	} else {
		trimmed.to_string()
	}
}

/// A portable destination name validation issue, preserving the original segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DestinationNameViolation {
	pub kind: TransferConflictKind,
	pub segment: String,
	pub detail: String,
}

/// Validates a single destination path segment against `profile` without
/// mutating or sanitizing the original source name.
pub fn validate_destination_segment(
	segment: &str,
	profile: DestinationPlatformProfile,
) -> Vec<DestinationNameViolation> {
	let mut violations = Vec::new();
	if segment.is_empty() || segment == "." || segment == ".." {
		violations.push(DestinationNameViolation {
			kind: TransferConflictKind::InvalidDestinationChar,
			segment: segment.to_string(),
			detail: "destination segment cannot be empty, '.', or '..'".to_string(),
		});
		return violations;
	}
	if segment.len() > MAX_COMPONENT_BYTES
		|| (profile == DestinationPlatformProfile::PortableStrict
			&& segment.encode_utf16().count() > MAX_COMPONENT_UTF16)
	{
		violations.push(DestinationNameViolation {
			kind: TransferConflictKind::ComponentTooLong,
			segment: segment.to_string(),
			detail: format!(
				"segment exceeds portable length limit (utf8={}, utf16={})",
				segment.len(),
				segment.encode_utf16().count()
			),
		});
	}

	match profile {
		DestinationPlatformProfile::PosixExact => {
			if segment.contains(['/', '\0']) {
				violations.push(DestinationNameViolation {
					kind: TransferConflictKind::InvalidDestinationChar,
					segment: segment.to_string(),
					detail: "segment contains '/' or NUL".to_string(),
				});
			}
		}
		DestinationPlatformProfile::PortableStrict => {
			let has_forbidden = segment.chars().any(|c| {
				matches!(
					c,
					'\0' | '/' | '\\' | ':' | '<' | '>' | '"' | '|' | '?' | '*'
				) || ('\x00'..='\x1f').contains(&c)
					|| c == '\x7f'
			});
			if has_forbidden {
				violations.push(DestinationNameViolation {
					kind: TransferConflictKind::InvalidDestinationChar,
					segment: segment.to_string(),
					detail: "segment contains forbidden portable destination characters"
						.to_string(),
				});
			}
			if segment.ends_with(' ') || segment.ends_with('.') {
				violations.push(DestinationNameViolation {
					kind: TransferConflictKind::TrailingSpaceOrPeriod,
					segment: segment.to_string(),
					detail: "destination segment ends with a trailing space or period".to_string(),
				});
			}
			if is_windows_reserved_name(segment) {
				violations.push(DestinationNameViolation {
					kind: TransferConflictKind::WindowsReservedName,
					segment: segment.to_string(),
					detail: "destination segment matches a Windows reserved device name"
						.to_string(),
				});
			}
		}
	}

	violations
}

pub fn validate_destination_segments(
	segments: &[String],
	profile: DestinationPlatformProfile,
) -> Vec<DestinationNameViolation> {
	let mut violations = Vec::new();
	if let Err(err) = check_path_budget(segments) {
		violations.push(DestinationNameViolation {
			kind: TransferConflictKind::ComponentTooLong,
			segment: segments.last().cloned().unwrap_or_default(),
			detail: err,
		});
	}
	for seg in segments {
		violations.extend(validate_destination_segment(seg, profile));
	}
	violations
}

fn is_windows_reserved_name(segment: &str) -> bool {
	let trimmed = segment.trim_end_matches(['.', ' ']);
	let stem = trimmed
		.split('.')
		.next()
		.unwrap_or(trimmed)
		.trim_end_matches(' ');
	let upper = stem.to_ascii_uppercase();
	matches!(
		upper.as_str(),
		"CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
	) || matches!(
		upper.as_bytes(),
		[b'C', b'O', b'M', digit] | [b'L', b'P', b'T', digit] if matches!(digit, b'1'..=b'9')
	)
}

/// Normalized root entry prepared during plan creation.
#[derive(Debug, Clone)]
pub struct NormalizedRoot {
	pub id: Uuid,
	pub order_index: i32,
	pub source: PortableRelPath,
	pub dest: PortableRelPath,
	pub disposition: RootDisposition,
	pub collapsed_into_root_id: Option<Uuid>,
}

/// Validates and normalizes selected roots, collapsing exact duplicates and
/// compatible ancestor-covered selections without altering distinct destination
/// mappings.
pub fn normalize_selected_roots(
	inputs: &[TransferPlanRootInput],
) -> Result<Vec<NormalizedRoot>, String> {
	if inputs.is_empty() {
		return Err("at least one selected source root is required".to_string());
	}
	if inputs.len() > super::MAX_SELECTED_ROOTS {
		return Err(format!(
			"at most {} selected roots are permitted",
			super::MAX_SELECTED_ROOTS
		));
	}

	let mut prepared = Vec::with_capacity(inputs.len());
	for (idx, item) in inputs.iter().enumerate() {
		validate_source_segments(&item.source_relative_segments)?;
		let dest_segments = match &item.destination_relative_segments {
			Some(dest) => {
				validate_structural_dest_segments(dest)?;
				dest.clone()
			}
			None => {
				let Some(last) = item.source_relative_segments.last() else {
					return Err(
						"source root with empty relative path requires explicit destination_relative_segments"
							.to_string(),
					);
				};
				vec![last.clone()]
			}
		};
		prepared.push(NormalizedRoot {
			id: Uuid::now_v7(),
			order_index: idx as i32,
			source: PortableRelPath::from_validated_segments(item.source_relative_segments.clone()),
			dest: PortableRelPath::from_validated_segments(dest_segments),
			disposition: RootDisposition::Active,
			collapsed_into_root_id: None,
		});
	}

	// Process shortest source paths first so an ancestor always serves as the
	// canonical root regardless of caller ordering.
	let mut order: Vec<usize> = (0..prepared.len()).collect();
	order.sort_by_key(|&idx| {
		(
			prepared[idx].source.segments.len(),
			prepared[idx].order_index,
		)
	});

	let mut active_indices: Vec<usize> = Vec::new();
	for idx in order {
		let candidate = &prepared[idx];
		let mut collapsed: Option<(RootDisposition, Uuid)> = None;
		for &canon_idx in &active_indices {
			let canon = &prepared[canon_idx];
			if candidate.source.segments == canon.source.segments
				&& candidate.dest.segments == canon.dest.segments
			{
				collapsed = Some((RootDisposition::CollapsedDuplicate, canon.id));
				break;
			}
			if candidate.source.segments.len() > canon.source.segments.len()
				&& candidate
					.source
					.segments
					.starts_with(&canon.source.segments)
			{
				let suffix = &candidate.source.segments[canon.source.segments.len()..];
				let mut expected_dest = canon.dest.segments.clone();
				expected_dest.extend_from_slice(suffix);
				if candidate.dest.segments == expected_dest {
					collapsed = Some((RootDisposition::CoveredByAncestor, canon.id));
					break;
				}
			}
		}
		if let Some((disposition, target_id)) = collapsed {
			prepared[idx].disposition = disposition;
			prepared[idx].collapsed_into_root_id = Some(target_id);
		} else {
			active_indices.push(idx);
		}
	}

	Ok(prepared)
}

/// Checks if `source_segments` falls under any explicit exclusion prefix.
pub fn is_excluded_by_prefix(source_segments: &[String], exclusions: &[Vec<String>]) -> bool {
	exclusions
		.iter()
		.any(|prefix| source_segments.starts_with(prefix))
}

/// Computes the kind of collision between two destination entries sharing a
/// folded key.
pub fn classify_pair_conflict(
	first_kind: &str,
	first_dest_exact: &str,
	first_dest_nfc: &str,
	second_kind: &str,
	second_dest_exact: &str,
	second_dest_nfc: &str,
) -> TransferConflictKind {
	if first_kind != second_kind {
		return TransferConflictKind::FileVsDirectory;
	}
	if first_dest_exact == second_dest_exact {
		return TransferConflictKind::DuplicateDestinationPath;
	}
	if first_dest_nfc == second_dest_nfc {
		return TransferConflictKind::UnicodeNormalizationCollision;
	}
	TransferConflictKind::CaseInsensitiveCollision
}

/// Observation of an existing filesystem item colliding with a planned entry
/// beneath `destination_root`.
#[derive(Debug, Clone)]
pub struct ExistingDestinationMatch {
	pub existing_name: String,
	pub is_dir: bool,
	pub is_symlink: bool,
	pub conflict_kind: TransferConflictKind,
}

/// Probes `destination_root` on disk (read-only) for any existing entries
/// colliding with `batch` items sharing `parent_dest_segments`, streaming
/// `read_dir` one entry at a time to keep memory bounded to `O(batch.len())`.
pub fn probe_existing_destination_batch(
	destination_root: &Path,
	parent_dest_segments: &[String],
	leaf_names_and_kinds: &[(String, bool)], // (dest_name, is_dir)
	profile: DestinationPlatformProfile,
) -> Result<Vec<(usize, ExistingDestinationMatch)>, String> {
	let root_meta = match std::fs::symlink_metadata(destination_root) {
		Ok(meta) => meta,
		Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
		Err(err) => {
			return Err(format!(
				"cannot inspect destination root {}: {err}",
				destination_root.display()
			))
		}
	};
	if !root_meta.is_dir() {
		return Err(format!(
			"destination root {} is not a directory",
			destination_root.display()
		));
	}

	// Walk `parent_dest_segments` without following symlinks or scanning
	// unrelated directories.
	let mut current_dir = destination_root.to_path_buf();
	for seg in parent_dest_segments {
		let candidate = resolve_child_in_dir(&current_dir, seg, profile)?;
		match candidate {
			ChildLookup::Missing => return Ok(Vec::new()),
			ChildLookup::Found {
				path,
				is_dir: true,
				is_symlink: false,
				..
			} => {
				current_dir = path;
			}
			ChildLookup::Found {
				matched_name,
				is_dir,
				is_symlink,
				..
			} => {
				// An ancestor segment already exists as a file or symlink on disk.
				let matches = leaf_names_and_kinds
					.iter()
					.enumerate()
					.map(|(idx, _)| {
						(
							idx,
							ExistingDestinationMatch {
								existing_name: matched_name.clone(),
								is_dir,
								is_symlink,
								conflict_kind: TransferConflictKind::FileVsDirectory,
							},
						)
					})
					.collect();
				return Ok(matches);
			}
		}
	}

	// Build bounded lookup keys only for this batch (<= 256 items).
	let mut wanted_folded: HashSet<String> = HashSet::with_capacity(leaf_names_and_kinds.len());
	let mut wanted_exact: HashSet<&str> = HashSet::with_capacity(leaf_names_and_kinds.len());
	for (name, _) in leaf_names_and_kinds {
		wanted_exact.insert(name.as_str());
		if profile == DestinationPlatformProfile::PortableStrict {
			wanted_folded.insert(fold_segment(name));
		}
	}

	let mut hits = Vec::new();
	let entries = match std::fs::read_dir(&current_dir) {
		Ok(entries) => entries,
		Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
		Err(err) => {
			return Err(format!(
				"cannot inspect destination directory {}: {err}",
				current_dir.display()
			))
		}
	};

	for entry in entries {
		let Ok(entry) = entry else {
			continue;
		};
		let os_name = entry.file_name();
		let Some(existing_name) = os_name.to_str().map(str::to_string) else {
			continue;
		};
		let existing_folded = if profile == DestinationPlatformProfile::PortableStrict {
			fold_segment(&existing_name)
		} else {
			existing_name.clone()
		};
		let maybe_match = if profile == DestinationPlatformProfile::PortableStrict {
			wanted_folded.contains(&existing_folded)
		} else {
			wanted_exact.contains(existing_name.as_str())
		};
		if !maybe_match {
			continue;
		}
		let Ok(file_type) = entry.file_type() else {
			continue;
		};
		let is_symlink = file_type.is_symlink();
		let is_dir = !is_symlink && file_type.is_dir();
		let existing_nfc = sd_store::normalize_nfc(&existing_name);

		for (idx, (planned_name, planned_is_dir)) in leaf_names_and_kinds.iter().enumerate() {
			let matches_item = if profile == DestinationPlatformProfile::PortableStrict {
				fold_segment(planned_name) == existing_folded
			} else {
				planned_name == &existing_name
			};
			if !matches_item {
				continue;
			}
			let conflict_kind = if *planned_is_dir != is_dir || is_symlink {
				TransferConflictKind::FileVsDirectory
			} else if planned_name == &existing_name {
				TransferConflictKind::ExistingDestinationEntry
			} else if sd_store::normalize_nfc(planned_name) == existing_nfc {
				TransferConflictKind::UnicodeNormalizationCollision
			} else {
				TransferConflictKind::CaseInsensitiveCollision
			};
			hits.push((
				idx,
				ExistingDestinationMatch {
					existing_name: existing_name.clone(),
					is_dir,
					is_symlink,
					conflict_kind,
				},
			));
		}
	}

	Ok(hits)
}

enum ChildLookup {
	Missing,
	Found {
		path: PathBuf,
		matched_name: String,
		is_dir: bool,
		is_symlink: bool,
	},
}

fn resolve_child_in_dir(
	dir: &Path,
	segment: &str,
	profile: DestinationPlatformProfile,
) -> Result<ChildLookup, String> {
	let direct = dir.join(segment);
	match std::fs::symlink_metadata(&direct) {
		Ok(meta) => {
			let is_symlink = meta.file_type().is_symlink();
			return Ok(ChildLookup::Found {
				path: direct,
				matched_name: segment.to_string(),
				is_dir: !is_symlink && meta.is_dir(),
				is_symlink,
			});
		}
		Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
		Err(err) => {
			return Err(format!(
				"cannot inspect destination path {}: {err}",
				direct.display()
			))
		}
	}

	if profile == DestinationPlatformProfile::PosixExact {
		return Ok(ChildLookup::Missing);
	}

	let target_folded = fold_segment(segment);
	let entries = match std::fs::read_dir(dir) {
		Ok(entries) => entries,
		Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(ChildLookup::Missing),
		Err(err) => {
			return Err(format!(
				"cannot inspect destination directory {}: {err}",
				dir.display()
			))
		}
	};
	for entry in entries {
		let Ok(entry) = entry else {
			continue;
		};
		let os_name = entry.file_name();
		let Some(name) = os_name.to_str() else {
			continue;
		};
		if fold_segment(name) == target_folded {
			let Ok(file_type) = entry.file_type() else {
				continue;
			};
			let is_symlink = file_type.is_symlink();
			return Ok(ChildLookup::Found {
				path: entry.path(),
				matched_name: name.to_string(),
				is_dir: !is_symlink && file_type.is_dir(),
				is_symlink,
			});
		}
	}

	Ok(ChildLookup::Missing)
}

#[cfg(test)]
mod tests {
	use super::*;

	fn root(src: &[&str], dst: Option<&[&str]>) -> TransferPlanRootInput {
		TransferPlanRootInput {
			source_relative_segments: src.iter().map(|s| (*s).to_string()).collect(),
			destination_relative_segments: dst
				.map(|d| d.iter().map(|s| (*s).to_string()).collect()),
		}
	}

	#[test]
	fn normalizes_overlapping_and_duplicate_roots_shortest_first() {
		let roots = vec![
			root(
				&["photos", "2026", "summer"],
				Some(&["photos", "2026", "summer"]),
			),
			root(&["photos"], None),
			root(&["photos"], Some(&["photos"])),
			root(&["docs"], Some(&["documents"])),
			// Selecting a child with default dest maps to "winter" at root, which differs from photos/winter.
			root(&["photos", "winter"], None),
		];
		let normalized = normalize_selected_roots(&roots).expect("normalize");
		assert_eq!(normalized.len(), 5);

		let active: Vec<_> = normalized
			.iter()
			.filter(|r| r.disposition == RootDisposition::Active)
			.map(|r| r.source.exact_key.as_str())
			.collect();
		assert_eq!(active, vec!["photos", "docs", "photos/winter"]);

		let collapsed = normalized
			.iter()
			.find(|r| r.order_index == 2)
			.expect("duplicate");
		assert_eq!(collapsed.disposition, RootDisposition::CollapsedDuplicate);

		let covered = normalized
			.iter()
			.find(|r| r.order_index == 0)
			.expect("descendant");
		assert_eq!(covered.disposition, RootDisposition::CoveredByAncestor);
	}

	#[test]
	fn validates_destination_name_portability_rules() {
		let strict = DestinationPlatformProfile::PortableStrict;
		for reserved in ["CON", "con", "nul.txt", "LPT1.tar.gz", "prn", "COM9"] {
			let v = validate_destination_segment(reserved, strict);
			assert!(
				v.iter()
					.any(|x| x.kind == TransferConflictKind::WindowsReservedName),
				"expected reserved conflict for {reserved}: {v:?}"
			);
		}
		for trailing in ["name ", "name.", "name ."] {
			let v = validate_destination_segment(trailing, strict);
			assert!(
				v.iter()
					.any(|x| x.kind == TransferConflictKind::TrailingSpaceOrPeriod),
				"expected trailing space/period conflict for {trailing:?}: {v:?}"
			);
		}
		for invalid in ["bad:name", "wild*card", "q?mark", "pipe|char", "a<b", "a>b"] {
			let v = validate_destination_segment(invalid, strict);
			assert!(
				v.iter()
					.any(|x| x.kind == TransferConflictKind::InvalidDestinationChar),
				"expected invalid char conflict for {invalid:?}: {v:?}"
			);
			// PosixExact allows ':' and '?' in single filename segments.
			assert!(
				validate_destination_segment(invalid, DestinationPlatformProfile::PosixExact)
					.is_empty()
			);
		}

		let long_name = "x".repeat(256);
		let v = validate_destination_segment(&long_name, strict);
		assert!(v
			.iter()
			.any(|x| x.kind == TransferConflictKind::ComponentTooLong));
	}

	#[test]
	fn classifies_case_unicode_and_kind_collisions() {
		let a_exact =
			PortableRelPath::from_validated_segments(vec!["dir".into(), "Report.txt".into()]);
		let b_case =
			PortableRelPath::from_validated_segments(vec!["dir".into(), "report.txt".into()]);
		assert_eq!(a_exact.folded_key, b_case.folded_key);
		assert_ne!(a_exact.exact_key, b_case.exact_key);
		assert_eq!(
			classify_pair_conflict(
				"file",
				&a_exact.exact_key,
				&a_exact.nfc_key,
				"file",
				&b_case.exact_key,
				&b_case.nfc_key,
			),
			TransferConflictKind::CaseInsensitiveCollision
		);

		let nfc = PortableRelPath::from_validated_segments(vec!["caf\u{00e9}.txt".into()]);
		let nfd = PortableRelPath::from_validated_segments(vec!["cafe\u{0301}.txt".into()]);
		assert_eq!(nfc.nfc_key, nfd.nfc_key);
		assert_eq!(
			classify_pair_conflict(
				"file",
				&nfc.exact_key,
				&nfc.nfc_key,
				"file",
				&nfd.exact_key,
				&nfd.nfc_key,
			),
			TransferConflictKind::UnicodeNormalizationCollision
		);

		assert_eq!(
			classify_pair_conflict(
				"file",
				&a_exact.exact_key,
				&a_exact.nfc_key,
				"directory",
				&b_case.exact_key,
				&b_case.nfc_key,
			),
			TransferConflictKind::FileVsDirectory
		);
		assert_eq!(
			classify_pair_conflict(
				"file",
				&a_exact.exact_key,
				&a_exact.nfc_key,
				"file",
				&a_exact.exact_key,
				&a_exact.nfc_key,
			),
			TransferConflictKind::DuplicateDestinationPath
		);
	}

	#[test]
	fn rejects_unsafe_source_segments() {
		assert!(validate_source_segments(&["..".into()]).is_err());
		assert!(validate_source_segments(&[".".into()]).is_err());
		assert!(validate_source_segments(&["a/b".into()]).is_err());
		assert!(validate_source_segments(&["a\\b".into()]).is_err());
		assert!(validate_source_segments(&["a:b".into()]).is_ok());
		assert!(validate_source_segments(&["bad\0".into()]).is_err());
		assert!(validate_source_segments(&["caf\u{00e9}".into(), "notes.md".into()]).is_ok());
	}
}
