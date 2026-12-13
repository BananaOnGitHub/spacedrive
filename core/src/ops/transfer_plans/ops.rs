//! Wire-registered actions and queries for persistent transfer planning.

use std::{fmt, path::PathBuf, sync::Arc};

use serde::{Deserialize, Serialize};
use specta::Type;
use uuid::Uuid;

use crate::{
	context::CoreContext,
	infra::{
		action::{error::ActionError, LibraryAction},
		api::{Caller, SessionContext},
		query::{LibraryQuery, QueryError, QueryResult},
	},
	library::Library,
};

use super::{
	engine, store, PendingDirStatus, TransferPlanAttemptInfo, TransferPlanConflictInfo,
	TransferPlanDetail, TransferPlanEntryInfo, TransferPlanEntryState, TransferPlanExclusionInfo,
	TransferPlanGrantRef, TransferPlanPendingDirInfo, TransferPlanPolicy, TransferPlanRootInput,
	TransferPlanStatus, TransferPlanSummary, MAX_SELECTED_ROOTS,
};

fn reject_remote_caller_action(action: &str) -> Result<(), ActionError> {
	if Caller::current().peer().is_some() {
		return Err(ActionError::PermissionDenied {
			action: action.to_string(),
			reason: "transfer planning operations are restricted to local sessions".to_string(),
		});
	}
	Ok(())
}

fn reject_remote_caller_query(query: &str, session: &SessionContext) -> Result<(), QueryError> {
	if session.caller.peer().is_some() || Caller::current().peer().is_some() {
		return Err(QueryError::PermissionDenied {
			query: query.to_string(),
			reason: "transfer planning queries are restricted to local sessions".to_string(),
		});
	}
	Ok(())
}

async fn resolve_query_library(
	context: &Arc<CoreContext>,
	session: &SessionContext,
) -> Result<Arc<Library>, QueryError> {
	let library_id = session
		.current_library_id
		.ok_or_else(|| QueryError::InvalidInput("no library selected".to_string()))?;
	context
		.libraries()
		.await
		.get_library(library_id)
		.await
		.ok_or(QueryError::LibraryNotFound(library_id))
}

async fn ensure_plan_exists(library: &Arc<Library>, plan_id: Uuid) -> Result<(), QueryError> {
	if plan_id.is_nil() {
		return Err(QueryError::InvalidInput(
			"plan_id cannot be nil".to_string(),
		));
	}
	let exists = store::get_plan_row(library.db().conn(), plan_id)
		.await?
		.is_some();
	if !exists {
		return Err(QueryError::InvalidInput(format!(
			"transfer plan {plan_id} not found"
		)));
	}
	Ok(())
}

/// Input to create a persistent recursive transfer plan without starting
/// payload transfers.
#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct CreateTransferPlanInput {
	pub source_device_id: Uuid,
	pub serving_library_id: Uuid,
	pub source_id: Uuid,
	pub grant: TransferPlanGrantRef,
	#[serde(default)]
	pub destination_source_id: Option<Uuid>,
	pub destination_root_path: PathBuf,
	pub roots: Vec<TransferPlanRootInput>,
	#[serde(default)]
	pub exclusions: Vec<Vec<String>>,
	#[serde(default)]
	pub policy: TransferPlanPolicy,
}

#[derive(Debug, Clone)]
pub struct CreateTransferPlanAction {
	input: CreateTransferPlanInput,
}

impl LibraryAction for CreateTransferPlanAction {
	type Input = CreateTransferPlanInput;
	type Output = TransferPlanDetail;

	fn from_input(input: Self::Input) -> Result<Self, String> {
		if input.roots.is_empty() {
			return Err("roots must contain at least one selected root".to_string());
		}
		if input.roots.len() > MAX_SELECTED_ROOTS {
			return Err(format!(
				"roots exceeds maximum selection count ({MAX_SELECTED_ROOTS})"
			));
		}
		Ok(Self { input })
	}

	async fn execute(
		self,
		library: Arc<Library>,
		context: Arc<CoreContext>,
	) -> Result<Self::Output, ActionError> {
		reject_remote_caller_action(self.action_kind())?;
		let destination_device_id = context
			.device_manager
			.device_id()
			.map_err(|e| ActionError::DeviceManager(e.to_string()))?;
		store::create_plan(
			library.db().conn(),
			self.input,
			destination_device_id,
			library.id(),
		)
		.await
		.map_err(ActionError::InvalidInput)
	}

	fn action_kind(&self) -> &'static str {
		"transfer_plans.create"
	}
}

crate::register_library_action!(CreateTransferPlanAction, "transfer_plans.create");

/// Input to start, resume, or re-run directory enumeration for a transfer plan.
///
/// The bearer `token` is kept in memory only for the duration of the RPCs and
/// is never persisted or written in `Debug` output.
#[derive(Clone, Serialize, Deserialize, Type)]
pub struct EnumerateTransferPlanInput {
	pub plan_id: Uuid,
	pub token: String,
	#[serde(default)]
	pub updated_grant: Option<TransferPlanGrantRef>,
	#[serde(default)]
	pub re_enumerate: bool,
}

impl fmt::Debug for EnumerateTransferPlanInput {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("EnumerateTransferPlanInput")
			.field("plan_id", &self.plan_id)
			.field("token", &"[REDACTED]")
			.field("updated_grant", &self.updated_grant)
			.field("re_enumerate", &self.re_enumerate)
			.finish()
	}
}

#[derive(Clone)]
pub struct EnumerateTransferPlanAction {
	input: EnumerateTransferPlanInput,
}

impl fmt::Debug for EnumerateTransferPlanAction {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("EnumerateTransferPlanAction")
			.field("input", &self.input)
			.finish()
	}
}

impl LibraryAction for EnumerateTransferPlanAction {
	type Input = EnumerateTransferPlanInput;
	type Output = TransferPlanSummary;

	fn from_input(input: Self::Input) -> Result<Self, String> {
		if input.plan_id.is_nil() {
			return Err("plan_id cannot be nil".to_string());
		}
		Ok(Self { input })
	}

	async fn execute(
		self,
		library: Arc<Library>,
		context: Arc<CoreContext>,
	) -> Result<Self::Output, ActionError> {
		reject_remote_caller_action(self.action_kind())?;
		engine::enumerate_plan(
			&library,
			&context,
			self.input.plan_id,
			self.input.token,
			self.input.updated_grant,
			self.input.re_enumerate,
		)
		.await
		.map_err(|msg| {
			if msg.contains("not found") || msg.contains("cannot enumerate") {
				ActionError::InvalidInput(msg)
			} else {
				ActionError::Internal(msg)
			}
		})
	}

	fn action_kind(&self) -> &'static str {
		"transfer_plans.enumerate"
	}
}

crate::register_library_action!(EnumerateTransferPlanAction, "transfer_plans.enumerate");

/// Input to cancel a transfer plan cleanly without corrupting persisted rows.
#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct CancelTransferPlanInput {
	pub plan_id: Uuid,
}

#[derive(Debug, Clone)]
pub struct CancelTransferPlanAction {
	input: CancelTransferPlanInput,
}

impl LibraryAction for CancelTransferPlanAction {
	type Input = CancelTransferPlanInput;
	type Output = TransferPlanDetail;

	fn from_input(input: Self::Input) -> Result<Self, String> {
		if input.plan_id.is_nil() {
			return Err("plan_id cannot be nil".to_string());
		}
		Ok(Self { input })
	}

	async fn execute(
		self,
		library: Arc<Library>,
		context: Arc<CoreContext>,
	) -> Result<Self::Output, ActionError> {
		reject_remote_caller_action(self.action_kind())?;
		context.transfer_plans.cancel(self.input.plan_id);
		let db_lock = context.transfer_plans.db_lock(self.input.plan_id);
		let _guard = db_lock.lock().await;
		store::mark_plan_cancelled(library.db().conn(), self.input.plan_id)
			.await
			.map_err(|msg| {
				if msg.contains("not found") {
					ActionError::InvalidInput(msg)
				} else {
					ActionError::Database(msg)
				}
			})
	}

	fn action_kind(&self) -> &'static str {
		"transfer_plans.cancel"
	}
}

crate::register_library_action!(CancelTransferPlanAction, "transfer_plans.cancel");

/// Input to exclude a source-relative file or subtree from a transfer plan.
#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct ExcludeTransferPlanPathInput {
	pub plan_id: Uuid,
	pub source_relative_segments: Vec<String>,
	#[serde(default)]
	pub reason_detail: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ExcludeTransferPlanPathAction {
	input: ExcludeTransferPlanPathInput,
}

impl LibraryAction for ExcludeTransferPlanPathAction {
	type Input = ExcludeTransferPlanPathInput;
	type Output = TransferPlanDetail;

	fn from_input(input: Self::Input) -> Result<Self, String> {
		if input.plan_id.is_nil() {
			return Err("plan_id cannot be nil".to_string());
		}
		Ok(Self { input })
	}

	async fn execute(
		self,
		library: Arc<Library>,
		context: Arc<CoreContext>,
	) -> Result<Self::Output, ActionError> {
		reject_remote_caller_action(self.action_kind())?;
		if context.transfer_plans.is_active(self.input.plan_id) {
			return Err(ActionError::InvalidInput(
				"cannot modify exclusions while enumeration is active".to_string(),
			));
		}
		let db_lock = context.transfer_plans.db_lock(self.input.plan_id);
		let _guard = db_lock.lock().await;
		store::exclude_path(
			library.db().conn(),
			self.input.plan_id,
			self.input.source_relative_segments,
			self.input.reason_detail,
		)
		.await
		.map_err(ActionError::InvalidInput)
	}

	fn action_kind(&self) -> &'static str {
		"transfer_plans.exclude_path"
	}
}

crate::register_library_action!(ExcludeTransferPlanPathAction, "transfer_plans.exclude_path");

/// Fetch a transfer plan summary and its root mappings.
#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct GetTransferPlanInput {
	pub plan_id: Uuid,
}

#[derive(Debug, Clone)]
pub struct GetTransferPlanQuery {
	input: GetTransferPlanInput,
}

impl LibraryQuery for GetTransferPlanQuery {
	type Input = GetTransferPlanInput;
	type Output = TransferPlanDetail;

	fn from_input(input: Self::Input) -> QueryResult<Self> {
		if input.plan_id.is_nil() {
			return Err(QueryError::InvalidInput(
				"plan_id cannot be nil".to_string(),
			));
		}
		Ok(Self { input })
	}

	async fn execute(
		self,
		context: Arc<CoreContext>,
		session: SessionContext,
	) -> QueryResult<Self::Output> {
		reject_remote_caller_query("transfer_plans.get", &session)?;
		let library = resolve_query_library(&context, &session).await?;
		store::get_plan_detail(library.db().conn(), self.input.plan_id)
			.await?
			.ok_or_else(|| {
				QueryError::InvalidInput(format!("transfer plan {} not found", self.input.plan_id))
			})
	}
}

crate::register_library_query!(GetTransferPlanQuery, "transfer_plans.get");

/// Paginated listing of persisted transfer plans in the selected library.
#[derive(Debug, Clone, Default, Serialize, Deserialize, Type)]
pub struct ListTransferPlansInput {
	#[serde(default)]
	pub status: Option<TransferPlanStatus>,
	#[serde(default)]
	pub limit: Option<u32>,
	#[serde(default)]
	pub offset: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct ListTransferPlansOutput {
	pub plans: Vec<TransferPlanSummary>,
	pub total: u64,
}

#[derive(Debug, Clone)]
pub struct ListTransferPlansQuery {
	input: ListTransferPlansInput,
}

impl LibraryQuery for ListTransferPlansQuery {
	type Input = ListTransferPlansInput;
	type Output = ListTransferPlansOutput;

	fn from_input(input: Self::Input) -> QueryResult<Self> {
		Ok(Self { input })
	}

	async fn execute(
		self,
		context: Arc<CoreContext>,
		session: SessionContext,
	) -> QueryResult<Self::Output> {
		reject_remote_caller_query("transfer_plans.list", &session)?;
		let library = resolve_query_library(&context, &session).await?;
		let (plans, total) = store::list_plans(
			library.db().conn(),
			self.input.status,
			self.input.limit,
			self.input.offset,
		)
		.await?;
		Ok(ListTransferPlansOutput { plans, total })
	}
}

crate::register_library_query!(ListTransferPlansQuery, "transfer_plans.list");

/// Paginated listing of planned, conflicted, or excluded entries for a plan.
#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct ListTransferPlanEntriesInput {
	pub plan_id: Uuid,
	#[serde(default)]
	pub state: Option<TransferPlanEntryState>,
	#[serde(default)]
	pub root_id: Option<Uuid>,
	#[serde(default)]
	pub limit: Option<u32>,
	#[serde(default)]
	pub offset: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct ListTransferPlanEntriesOutput {
	pub entries: Vec<TransferPlanEntryInfo>,
	pub total: u64,
}

#[derive(Debug, Clone)]
pub struct ListTransferPlanEntriesQuery {
	input: ListTransferPlanEntriesInput,
}

impl LibraryQuery for ListTransferPlanEntriesQuery {
	type Input = ListTransferPlanEntriesInput;
	type Output = ListTransferPlanEntriesOutput;

	fn from_input(input: Self::Input) -> QueryResult<Self> {
		if input.plan_id.is_nil() {
			return Err(QueryError::InvalidInput(
				"plan_id cannot be nil".to_string(),
			));
		}
		Ok(Self { input })
	}

	async fn execute(
		self,
		context: Arc<CoreContext>,
		session: SessionContext,
	) -> QueryResult<Self::Output> {
		reject_remote_caller_query("transfer_plans.list_entries", &session)?;
		let library = resolve_query_library(&context, &session).await?;
		ensure_plan_exists(&library, self.input.plan_id).await?;
		let (entries, total) = store::list_entries(
			library.db().conn(),
			self.input.plan_id,
			self.input.state,
			self.input.root_id,
			self.input.limit,
			self.input.offset,
		)
		.await?;
		Ok(ListTransferPlanEntriesOutput { entries, total })
	}
}

crate::register_library_query!(ListTransferPlanEntriesQuery, "transfer_plans.list_entries");

/// Paginated listing of destination conflicts recorded on a transfer plan.
#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct ListTransferPlanConflictsInput {
	pub plan_id: Uuid,
	#[serde(default)]
	pub include_resolved: bool,
	#[serde(default)]
	pub limit: Option<u32>,
	#[serde(default)]
	pub offset: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct ListTransferPlanConflictsOutput {
	pub conflicts: Vec<TransferPlanConflictInfo>,
	pub total: u64,
}

#[derive(Debug, Clone)]
pub struct ListTransferPlanConflictsQuery {
	input: ListTransferPlanConflictsInput,
}

impl LibraryQuery for ListTransferPlanConflictsQuery {
	type Input = ListTransferPlanConflictsInput;
	type Output = ListTransferPlanConflictsOutput;

	fn from_input(input: Self::Input) -> QueryResult<Self> {
		if input.plan_id.is_nil() {
			return Err(QueryError::InvalidInput(
				"plan_id cannot be nil".to_string(),
			));
		}
		Ok(Self { input })
	}

	async fn execute(
		self,
		context: Arc<CoreContext>,
		session: SessionContext,
	) -> QueryResult<Self::Output> {
		reject_remote_caller_query("transfer_plans.list_conflicts", &session)?;
		let library = resolve_query_library(&context, &session).await?;
		ensure_plan_exists(&library, self.input.plan_id).await?;
		let (conflicts, total) = store::list_conflicts(
			library.db().conn(),
			self.input.plan_id,
			self.input.include_resolved,
			self.input.limit,
			self.input.offset,
		)
		.await?;
		Ok(ListTransferPlanConflictsOutput { conflicts, total })
	}
}

crate::register_library_query!(
	ListTransferPlanConflictsQuery,
	"transfer_plans.list_conflicts"
);

/// Paginated listing of exclusions and per-entry enumeration issues on a plan.
#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct ListTransferPlanExclusionsInput {
	pub plan_id: Uuid,
	#[serde(default)]
	pub blocking_only: bool,
	#[serde(default)]
	pub limit: Option<u32>,
	#[serde(default)]
	pub offset: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct ListTransferPlanExclusionsOutput {
	pub exclusions: Vec<TransferPlanExclusionInfo>,
	pub total: u64,
}

#[derive(Debug, Clone)]
pub struct ListTransferPlanExclusionsQuery {
	input: ListTransferPlanExclusionsInput,
}

impl LibraryQuery for ListTransferPlanExclusionsQuery {
	type Input = ListTransferPlanExclusionsInput;
	type Output = ListTransferPlanExclusionsOutput;

	fn from_input(input: Self::Input) -> QueryResult<Self> {
		if input.plan_id.is_nil() {
			return Err(QueryError::InvalidInput(
				"plan_id cannot be nil".to_string(),
			));
		}
		Ok(Self { input })
	}

	async fn execute(
		self,
		context: Arc<CoreContext>,
		session: SessionContext,
	) -> QueryResult<Self::Output> {
		reject_remote_caller_query("transfer_plans.list_exclusions", &session)?;
		let library = resolve_query_library(&context, &session).await?;
		ensure_plan_exists(&library, self.input.plan_id).await?;
		let (exclusions, total) = store::list_exclusions(
			library.db().conn(),
			self.input.plan_id,
			self.input.blocking_only,
			self.input.limit,
			self.input.offset,
		)
		.await?;
		Ok(ListTransferPlanExclusionsOutput { exclusions, total })
	}
}

crate::register_library_query!(
	ListTransferPlanExclusionsQuery,
	"transfer_plans.list_exclusions"
);

/// Paginated listing of enumeration attempts recorded on a transfer plan.
#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct ListTransferPlanAttemptsInput {
	pub plan_id: Uuid,
	#[serde(default)]
	pub plan_pass: Option<i64>,
	#[serde(default)]
	pub limit: Option<u32>,
	#[serde(default)]
	pub offset: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct ListTransferPlanAttemptsOutput {
	pub attempts: Vec<TransferPlanAttemptInfo>,
	pub total: u64,
}

#[derive(Debug, Clone)]
pub struct ListTransferPlanAttemptsQuery {
	input: ListTransferPlanAttemptsInput,
}

impl LibraryQuery for ListTransferPlanAttemptsQuery {
	type Input = ListTransferPlanAttemptsInput;
	type Output = ListTransferPlanAttemptsOutput;

	fn from_input(input: Self::Input) -> QueryResult<Self> {
		if input.plan_id.is_nil() {
			return Err(QueryError::InvalidInput(
				"plan_id cannot be nil".to_string(),
			));
		}
		Ok(Self { input })
	}

	async fn execute(
		self,
		context: Arc<CoreContext>,
		session: SessionContext,
	) -> QueryResult<Self::Output> {
		reject_remote_caller_query("transfer_plans.list_attempts", &session)?;
		let library = resolve_query_library(&context, &session).await?;
		ensure_plan_exists(&library, self.input.plan_id).await?;
		let (attempts, total) = store::list_attempts(
			library.db().conn(),
			self.input.plan_id,
			self.input.plan_pass,
			self.input.limit,
			self.input.offset,
		)
		.await?;
		Ok(ListTransferPlanAttemptsOutput { attempts, total })
	}
}

crate::register_library_query!(
	ListTransferPlanAttemptsQuery,
	"transfer_plans.list_attempts"
);

/// Paginated listing of directory traversal queue entries for a transfer plan.
#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct ListTransferPlanPendingDirsInput {
	pub plan_id: Uuid,
	#[serde(default)]
	pub status: Option<PendingDirStatus>,
	#[serde(default)]
	pub limit: Option<u32>,
	#[serde(default)]
	pub offset: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct ListTransferPlanPendingDirsOutput {
	pub pending_dirs: Vec<TransferPlanPendingDirInfo>,
	pub total: u64,
}

#[derive(Debug, Clone)]
pub struct ListTransferPlanPendingDirsQuery {
	input: ListTransferPlanPendingDirsInput,
}

impl LibraryQuery for ListTransferPlanPendingDirsQuery {
	type Input = ListTransferPlanPendingDirsInput;
	type Output = ListTransferPlanPendingDirsOutput;

	fn from_input(input: Self::Input) -> QueryResult<Self> {
		if input.plan_id.is_nil() {
			return Err(QueryError::InvalidInput(
				"plan_id cannot be nil".to_string(),
			));
		}
		Ok(Self { input })
	}

	async fn execute(
		self,
		context: Arc<CoreContext>,
		session: SessionContext,
	) -> QueryResult<Self::Output> {
		reject_remote_caller_query("transfer_plans.list_pending_dirs", &session)?;
		let library = resolve_query_library(&context, &session).await?;
		ensure_plan_exists(&library, self.input.plan_id).await?;
		let (pending_dirs, total) = store::list_pending_dirs(
			library.db().conn(),
			self.input.plan_id,
			self.input.status,
			self.input.limit,
			self.input.offset,
		)
		.await?;
		Ok(ListTransferPlanPendingDirsOutput {
			pending_dirs,
			total,
		})
	}
}

crate::register_library_query!(
	ListTransferPlanPendingDirsQuery,
	"transfer_plans.list_pending_dirs"
);

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn enumerate_input_redacts_bearer_token_in_debug() {
		let secret = "sdg_super_secret_bearer_token_998877";
		let input = EnumerateTransferPlanInput {
			plan_id: Uuid::now_v7(),
			token: secret.to_string(),
			updated_grant: None,
			re_enumerate: false,
		};
		let formatted = format!("{input:?}");
		assert!(!formatted.contains(secret));
		assert!(formatted.contains("[REDACTED]"));

		let action = EnumerateTransferPlanAction::from_input(input).expect("action");
		let formatted_action = format!("{action:?}");
		assert!(!formatted_action.contains(secret));
		assert!(formatted_action.contains("[REDACTED]"));
	}
}
