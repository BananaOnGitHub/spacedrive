//! # Persistent Transfer Planning
//!
//! `core::ops::transfer_plans` converts authoritative remote directory
//! observations from `agent.enumerate_directory` into a durable, restart-safe
//! transfer plan in `library.db`.
//!
//! A plan keeps its own stable UUID separate from ephemeral enumeration cursors,
//! never persists bearer tokens, records `LiveNonSnapshot` consistency limits
//! explicitly, validates portable destination mappings without silent renames or
//! overwrites, and stops short of transferring payloads (`spacedrive/download/1`
//! remains unchanged and blocked pending Phase 1.2.4 grant-scoped payload
//! authorization).

pub mod engine;
pub mod enumerator;
pub mod mapping;
pub mod ops;
pub mod store;

use std::{
	collections::HashMap,
	fmt,
	path::PathBuf,
	sync::{
		atomic::{AtomicBool, Ordering},
		Arc,
	},
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use specta::Type;
use tokio::sync::{watch, Mutex};
use uuid::Uuid;

use crate::{
	library::Library,
	ops::{agent_enumeration::EnumerationConsistency, grants::TokenFormat},
};

pub use engine::{enumerate_plan, enumerate_plan_with, reconcile_interrupted_plans};
pub use enumerator::{
	register_planner_observer, unregister_planner_observer, DirectoryEnumerator,
	PeerDirectoryEnumerator, PlannerHookAction, PlannerLifecycleHook, PlannerObserver,
};
pub use ops::{
	CancelTransferPlanAction, CancelTransferPlanInput, CreateTransferPlanAction,
	CreateTransferPlanInput, EnumerateTransferPlanAction, EnumerateTransferPlanInput,
	ExcludeTransferPlanPathAction, ExcludeTransferPlanPathInput, GetTransferPlanInput,
	GetTransferPlanQuery, ListTransferPlanAttemptsInput, ListTransferPlanAttemptsOutput,
	ListTransferPlanAttemptsQuery, ListTransferPlanConflictsInput, ListTransferPlanConflictsOutput,
	ListTransferPlanConflictsQuery, ListTransferPlanEntriesInput, ListTransferPlanEntriesOutput,
	ListTransferPlanEntriesQuery, ListTransferPlanExclusionsInput,
	ListTransferPlanExclusionsOutput, ListTransferPlanExclusionsQuery,
	ListTransferPlanPendingDirsInput, ListTransferPlanPendingDirsOutput,
	ListTransferPlanPendingDirsQuery, ListTransferPlansInput, ListTransferPlansOutput,
	ListTransferPlansQuery,
};

pub const PAYLOAD_AUTHORIZATION_BLOCKER: &str =
	"spacedrive/download/1 lacks grant-scoped payload authorization (Phase 1.2.4)";

pub const MAX_SELECTED_ROOTS: usize = 128;
pub const MAX_QUERY_LIMIT: u32 = 500;
pub const DEFAULT_QUERY_LIMIT: u32 = 100;

fn default_max_dir_retries() -> u32 {
	3
}

fn default_max_concurrent_dirs() -> u8 {
	2
}

/// Lifecycle state of a persisted transfer plan, kept distinct from any future
/// file-copy job execution state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum TransferPlanStatus {
	Created,
	Enumerating,
	AwaitingAuthorization,
	BlockedByConflict,
	EnumerationIncomplete,
	ReadyForExecution,
	Cancelled,
	Failed,
}

impl TransferPlanStatus {
	pub fn as_str(self) -> &'static str {
		match self {
			Self::Created => "created",
			Self::Enumerating => "enumerating",
			Self::AwaitingAuthorization => "awaiting_authorization",
			Self::BlockedByConflict => "blocked_by_conflict",
			Self::EnumerationIncomplete => "enumeration_incomplete",
			Self::ReadyForExecution => "ready_for_execution",
			Self::Cancelled => "cancelled",
			Self::Failed => "failed",
		}
	}

	pub fn parse(value: &str) -> Self {
		match value {
			"created" => Self::Created,
			"enumerating" => Self::Enumerating,
			"awaiting_authorization" => Self::AwaitingAuthorization,
			"blocked_by_conflict" => Self::BlockedByConflict,
			"enumeration_incomplete" => Self::EnumerationIncomplete,
			"ready_for_execution" => Self::ReadyForExecution,
			"cancelled" => Self::Cancelled,
			_ => Self::Failed,
		}
	}
}

/// Owner-issued grant metadata persisted for authorization context.
/// Never carries a bearer token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct TransferPlanGrantRef {
	pub grant_id: Uuid,
	#[serde(default)]
	pub space_id: Option<Uuid>,
	#[serde(default)]
	pub expires_at: Option<DateTime<Utc>>,
	#[serde(default)]
	pub label: Option<String>,
	#[serde(default)]
	pub token_format: Option<TokenFormat>,
}

/// Selected source-relative root and its destination prefix mapping.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct TransferPlanRootInput {
	pub source_relative_segments: Vec<String>,
	#[serde(default)]
	pub destination_relative_segments: Option<Vec<String>>,
}

/// Destination name and collision checking strictness.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum DestinationPlatformProfile {
	/// Enforces case-insensitive, Unicode normalization, Windows-reserved,
	/// trailing space/period, and cross-platform invalid character rules.
	#[default]
	PortableStrict,
	/// Enforces POSIX exact byte collision and `/` + `\0` constraints only.
	PosixExact,
}

/// Conflict resolution policy for transfer planning.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum TransferConflictPolicy {
	/// Never silently overwrite, merge, or rename conflicting entries.
	#[default]
	BlockForReview,
}

/// Mapping and traversal policy persisted with a plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct TransferPlanPolicy {
	#[serde(default)]
	pub destination_profile: DestinationPlatformProfile,
	#[serde(default)]
	pub conflict_policy: TransferConflictPolicy,
	#[serde(default = "default_max_dir_retries")]
	pub max_dir_retries: u32,
	#[serde(default = "default_max_concurrent_dirs")]
	pub max_concurrent_dirs: u8,
}

impl Default for TransferPlanPolicy {
	fn default() -> Self {
		Self {
			destination_profile: DestinationPlatformProfile::PortableStrict,
			conflict_policy: TransferConflictPolicy::BlockForReview,
			max_dir_retries: default_max_dir_retries(),
			max_concurrent_dirs: default_max_concurrent_dirs(),
		}
	}
}

/// How a selected root relates to other selected roots in the same plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum RootDisposition {
	Active,
	CollapsedDuplicate,
	CoveredByAncestor,
}

impl RootDisposition {
	pub fn as_str(self) -> &'static str {
		match self {
			Self::Active => "active",
			Self::CollapsedDuplicate => "collapsed_duplicate",
			Self::CoveredByAncestor => "covered_by_ancestor",
		}
	}

	pub fn parse(value: &str) -> Self {
		match value {
			"collapsed_duplicate" => Self::CollapsedDuplicate,
			"covered_by_ancestor" => Self::CoveredByAncestor,
			_ => Self::Active,
		}
	}
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct TransferPlanRootInfo {
	pub id: Uuid,
	pub order_index: i32,
	pub source_relative_segments: Vec<String>,
	pub destination_relative_segments: Vec<String>,
	pub disposition: RootDisposition,
	pub collapsed_into_root_id: Option<Uuid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum TransferPlanEntryKind {
	File,
	Directory,
}

impl TransferPlanEntryKind {
	pub fn as_str(self) -> &'static str {
		match self {
			Self::File => "file",
			Self::Directory => "directory",
		}
	}

	pub fn parse(value: &str) -> Self {
		match value {
			"directory" => Self::Directory,
			_ => Self::File,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum TransferPlanEntryState {
	Staged,
	Planned,
	Conflicted,
	Invalidated,
	Superseded,
	Excluded,
}

impl TransferPlanEntryState {
	pub fn as_str(self) -> &'static str {
		match self {
			Self::Staged => "staged",
			Self::Planned => "planned",
			Self::Conflicted => "conflicted",
			Self::Invalidated => "invalidated",
			Self::Superseded => "superseded",
			Self::Excluded => "excluded",
		}
	}

	pub fn parse(value: &str) -> Self {
		match value {
			"staged" => Self::Staged,
			"planned" => Self::Planned,
			"conflicted" => Self::Conflicted,
			"invalidated" => Self::Invalidated,
			"superseded" => Self::Superseded,
			"excluded" => Self::Excluded,
			_ => Self::Invalidated,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum TransferConflictKind {
	CaseInsensitiveCollision,
	UnicodeNormalizationCollision,
	WindowsReservedName,
	TrailingSpaceOrPeriod,
	InvalidDestinationChar,
	ComponentTooLong,
	FileVsDirectory,
	DuplicateDestinationPath,
	ExistingDestinationEntry,
}

impl TransferConflictKind {
	pub fn as_str(self) -> &'static str {
		match self {
			Self::CaseInsensitiveCollision => "case_insensitive_collision",
			Self::UnicodeNormalizationCollision => "unicode_normalization_collision",
			Self::WindowsReservedName => "windows_reserved_name",
			Self::TrailingSpaceOrPeriod => "trailing_space_or_period",
			Self::InvalidDestinationChar => "invalid_destination_char",
			Self::ComponentTooLong => "component_too_long",
			Self::FileVsDirectory => "file_vs_directory",
			Self::DuplicateDestinationPath => "duplicate_destination_path",
			Self::ExistingDestinationEntry => "existing_destination_entry",
		}
	}

	pub fn parse(value: &str) -> Self {
		match value {
			"case_insensitive_collision" => Self::CaseInsensitiveCollision,
			"unicode_normalization_collision" => Self::UnicodeNormalizationCollision,
			"windows_reserved_name" => Self::WindowsReservedName,
			"trailing_space_or_period" => Self::TrailingSpaceOrPeriod,
			"invalid_destination_char" => Self::InvalidDestinationChar,
			"component_too_long" => Self::ComponentTooLong,
			"file_vs_directory" => Self::FileVsDirectory,
			"duplicate_destination_path" => Self::DuplicateDestinationPath,
			_ => Self::ExistingDestinationEntry,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum ExclusionReason {
	UserExcluded,
	SymlinkBlocked,
	NestedSourceBoundary,
	FilesystemBoundary,
	BoundaryUnknown,
	SpecialFileOther,
	GoneDuringRead,
	PermissionDenied,
	InvalidNameEncoding,
	UnsupportedName,
	DirectoryNotFound,
	NotDirectory,
	SourceChanged,
	IoError,
	BoundaryError,
}

impl ExclusionReason {
	pub fn as_str(self) -> &'static str {
		match self {
			Self::UserExcluded => "user_excluded",
			Self::SymlinkBlocked => "symlink_blocked",
			Self::NestedSourceBoundary => "nested_source_boundary",
			Self::FilesystemBoundary => "filesystem_boundary",
			Self::BoundaryUnknown => "boundary_unknown",
			Self::SpecialFileOther => "special_file_other",
			Self::GoneDuringRead => "gone_during_read",
			Self::PermissionDenied => "permission_denied",
			Self::InvalidNameEncoding => "invalid_name_encoding",
			Self::UnsupportedName => "unsupported_name",
			Self::DirectoryNotFound => "directory_not_found",
			Self::NotDirectory => "not_directory",
			Self::SourceChanged => "source_changed",
			Self::IoError => "io_error",
			Self::BoundaryError => "boundary_error",
		}
	}

	pub fn parse(value: &str) -> Self {
		match value {
			"user_excluded" => Self::UserExcluded,
			"symlink_blocked" => Self::SymlinkBlocked,
			"nested_source_boundary" => Self::NestedSourceBoundary,
			"filesystem_boundary" => Self::FilesystemBoundary,
			"boundary_unknown" => Self::BoundaryUnknown,
			"special_file_other" => Self::SpecialFileOther,
			"gone_during_read" => Self::GoneDuringRead,
			"permission_denied" => Self::PermissionDenied,
			"invalid_name_encoding" => Self::InvalidNameEncoding,
			"unsupported_name" => Self::UnsupportedName,
			"directory_not_found" => Self::DirectoryNotFound,
			"not_directory" => Self::NotDirectory,
			"source_changed" => Self::SourceChanged,
			"boundary_error" => Self::BoundaryError,
			_ => Self::IoError,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum AttemptStatus {
	InProgress,
	Promoting,
	Completed,
	Invalidated,
	Interrupted,
	Failed,
}

impl AttemptStatus {
	pub fn as_str(self) -> &'static str {
		match self {
			Self::InProgress => "in_progress",
			Self::Promoting => "promoting",
			Self::Completed => "completed",
			Self::Invalidated => "invalidated",
			Self::Interrupted => "interrupted",
			Self::Failed => "failed",
		}
	}

	pub fn parse(value: &str) -> Self {
		match value {
			"in_progress" => Self::InProgress,
			"promoting" => Self::Promoting,
			"completed" => Self::Completed,
			"invalidated" => Self::Invalidated,
			"interrupted" => Self::Interrupted,
			_ => Self::Failed,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
#[serde(rename_all = "snake_case")]
pub enum PendingDirStatus {
	Staged,
	Pending,
	InProgress,
	Completed,
	Incomplete,
	Excluded,
	StalePriorPass,
	Superseded,
}

impl PendingDirStatus {
	pub fn as_str(self) -> &'static str {
		match self {
			Self::Staged => "staged",
			Self::Pending => "pending",
			Self::InProgress => "in_progress",
			Self::Completed => "completed",
			Self::Incomplete => "incomplete",
			Self::Excluded => "excluded",
			Self::StalePriorPass => "stale_prior_pass",
			Self::Superseded => "superseded",
		}
	}

	pub fn parse(value: &str) -> Self {
		match value {
			"staged" => Self::Staged,
			"pending" => Self::Pending,
			"in_progress" => Self::InProgress,
			"completed" => Self::Completed,
			"incomplete" => Self::Incomplete,
			"excluded" => Self::Excluded,
			"stale_prior_pass" => Self::StalePriorPass,
			_ => Self::Superseded,
		}
	}
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct TransferPlanSummary {
	pub id: Uuid,
	pub status: TransferPlanStatus,
	pub source_device_id: Uuid,
	pub serving_library_id: Uuid,
	pub source_id: Uuid,
	pub grant: TransferPlanGrantRef,
	pub destination_device_id: Uuid,
	pub destination_library_id: Uuid,
	pub destination_source_id: Option<Uuid>,
	pub destination_root_path: PathBuf,
	pub policy: TransferPlanPolicy,
	pub consistency: EnumerationConsistency,
	pub snapshot_guaranteed: bool,
	pub content_identity_guaranteed: bool,
	pub payload_authorization_ready: bool,
	pub payload_blocker: Option<String>,
	pub current_pass: i64,
	pub total_roots: u64,
	pub completed_dirs: u64,
	pub pending_dirs: u64,
	pub incomplete_dirs: u64,
	pub planned_files: u64,
	pub planned_dirs: u64,
	pub planned_bytes: u64,
	pub exclusion_count: u64,
	pub blocking_exclusion_count: u64,
	pub conflict_count: u64,
	pub last_error_code: Option<String>,
	pub last_error_message: Option<String>,
	pub created_at: DateTime<Utc>,
	pub updated_at: DateTime<Utc>,
	pub completed_at: Option<DateTime<Utc>>,
	pub cancelled_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct TransferPlanDetail {
	pub summary: TransferPlanSummary,
	pub roots: Vec<TransferPlanRootInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct TransferPlanEntryInfo {
	pub id: Uuid,
	pub root_id: Uuid,
	pub attempt_id: Uuid,
	pub plan_pass: i64,
	pub source_relative_segments: Vec<String>,
	pub source_name: String,
	pub destination_relative_segments: Vec<String>,
	pub destination_name: String,
	pub kind: TransferPlanEntryKind,
	pub size: u64,
	pub modified_seconds: Option<i64>,
	pub modified_nanoseconds: Option<i32>,
	/// Ephemeral owner observation hint; never a durable file identity.
	pub observed_object_hint: Option<String>,
	pub consistency: EnumerationConsistency,
	pub state: TransferPlanEntryState,
	pub metadata_changed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct TransferPlanConflictInfo {
	pub id: Uuid,
	pub kind: TransferConflictKind,
	pub primary_entry_id: Option<Uuid>,
	pub conflicting_entry_id: Option<Uuid>,
	pub destination_relative_segments: Vec<String>,
	pub source_relative_primary: Option<Vec<String>>,
	pub source_relative_conflicting: Option<Vec<String>>,
	pub original_name: String,
	pub conflicting_name: Option<String>,
	pub resolved: bool,
	pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct TransferPlanExclusionInfo {
	pub id: Uuid,
	pub root_id: Option<Uuid>,
	pub attempt_id: Option<Uuid>,
	pub plan_pass: i64,
	pub source_relative_segments: Vec<String>,
	pub exact_name: Option<String>,
	pub entry_kind: Option<String>,
	pub reason: ExclusionReason,
	pub blocks_readiness: bool,
	pub resolved_by_user: bool,
	pub state: String,
	pub detail: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct TransferPlanAttemptInfo {
	pub id: Uuid,
	pub root_id: Uuid,
	pub pending_dir_id: Uuid,
	pub plan_pass: i64,
	pub attempt_number: i32,
	pub directory_relative_segments: Vec<String>,
	pub status: AttemptStatus,
	pub consistency: EnumerationConsistency,
	pub observed_directory_binding: Option<String>,
	pub last_page_number: Option<i64>,
	pub pages_persisted: u64,
	pub entries_observed: u64,
	pub issues_observed: u64,
	pub end_of_directory: bool,
	pub incomplete: bool,
	pub error_code: Option<String>,
	pub error_message: Option<String>,
	pub started_at: DateTime<Utc>,
	pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct TransferPlanPendingDirInfo {
	pub id: Uuid,
	pub root_id: Uuid,
	pub directory_relative_segments: Vec<String>,
	pub destination_relative_segments: Vec<String>,
	pub depth: i32,
	pub status: PendingDirStatus,
	pub plan_pass: i64,
	pub retry_count: i32,
	pub active_attempt_id: Option<Uuid>,
	pub completed_attempt_id: Option<Uuid>,
	pub last_directory_binding: Option<String>,
	pub last_error_code: Option<String>,
	pub last_error_message: Option<String>,
}

/// Coordinates active in-memory transfer plan enumeration tasks without
/// storing any bearer credentials.
#[derive(Default)]
pub struct TransferPlanCoordinator {
	active: parking_lot::Mutex<HashMap<Uuid, ActivePlanRun>>,
	db_locks: parking_lot::Mutex<HashMap<Uuid, Arc<Mutex<()>>>>,
}

struct ActivePlanRun {
	library_id: Uuid,
	cancel: watch::Sender<bool>,
	cancelled: Arc<AtomicBool>,
	shutting_down: Arc<AtomicBool>,
	finished: Arc<tokio::sync::Notify>,
}

pub(crate) struct ActiveRunGuard {
	coordinator: Arc<TransferPlanCoordinator>,
	plan_id: Uuid,
	finished: Arc<tokio::sync::Notify>,
}

impl Drop for ActiveRunGuard {
	fn drop(&mut self) {
		self.coordinator.active.lock().remove(&self.plan_id);
		self.finished.notify_waiters();
	}
}

impl TransferPlanCoordinator {
	pub(crate) fn try_acquire(
		self: &Arc<Self>,
		plan_id: Uuid,
		library_id: Uuid,
	) -> Option<(
		ActiveRunGuard,
		watch::Receiver<bool>,
		Arc<AtomicBool>,
		Arc<AtomicBool>,
	)> {
		let mut active = self.active.lock();
		if active.contains_key(&plan_id) {
			return None;
		}
		let (cancel, cancel_rx) = watch::channel(false);
		let cancelled = Arc::new(AtomicBool::new(false));
		let shutting_down = Arc::new(AtomicBool::new(false));
		let finished = Arc::new(tokio::sync::Notify::new());
		active.insert(
			plan_id,
			ActivePlanRun {
				library_id,
				cancel,
				cancelled: cancelled.clone(),
				shutting_down: shutting_down.clone(),
				finished: finished.clone(),
			},
		);
		Some((
			ActiveRunGuard {
				coordinator: self.clone(),
				plan_id,
				finished,
			},
			cancel_rx,
			cancelled,
			shutting_down,
		))
	}

	pub(crate) fn db_lock(&self, plan_id: Uuid) -> Arc<Mutex<()>> {
		self.db_locks
			.lock()
			.entry(plan_id)
			.or_insert_with(|| Arc::new(Mutex::new(())))
			.clone()
	}

	pub fn cancel(&self, plan_id: Uuid) -> bool {
		let active = self.active.lock();
		let Some(run) = active.get(&plan_id) else {
			return false;
		};
		run.cancelled.store(true, Ordering::Release);
		let _ = run.cancel.send(true);
		true
	}

	pub fn is_active(&self, plan_id: Uuid) -> bool {
		self.active.lock().contains_key(&plan_id)
	}

	/// Signals any active enumeration tasks for `library_id` to stop cleanly
	/// before `library.db` closes during shutdown without marking plans cancelled.
	pub async fn shutdown_library(&self, library_id: Uuid) {
		let waiters: Vec<Arc<tokio::sync::Notify>> = {
			let active = self.active.lock();
			active
				.values()
				.filter(|run| run.library_id == library_id)
				.map(|run| {
					run.shutting_down.store(true, Ordering::Release);
					let _ = run.cancel.send(true);
					run.finished.clone()
				})
				.collect()
		};
		for notify in waiters {
			let _ =
				tokio::time::timeout(std::time::Duration::from_secs(5), notify.notified()).await;
		}
	}
}

pub(crate) fn redact_text(message: &str) -> String {
	crate::common::redact::redact_secrets(message).into_owned()
}

pub(crate) fn ensure_plan_not_cancelled(
	cancelled: &AtomicBool,
) -> Result<(), TransferPlanRuntimeError> {
	if cancelled.load(Ordering::Acquire) {
		return Err(TransferPlanRuntimeError::Cancelled);
	}
	Ok(())
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum TransferPlanRuntimeError {
	#[error("transfer plan enumeration cancelled")]
	Cancelled,
	#[error("database error: {0}")]
	Database(#[from] sea_orm::DbErr),
	#[error("invalid plan state: {0}")]
	InvalidState(String),
}

impl fmt::Display for TransferPlanStatus {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(self.as_str())
	}
}

pub(crate) async fn reconcile_on_library_open(library: &Arc<Library>) {
	if let Err(err) = reconcile_interrupted_plans(library).await {
		tracing::warn!(
			library = %library.id(),
			error = %err,
			"Failed to reconcile interrupted transfer plans"
		);
	}
}
