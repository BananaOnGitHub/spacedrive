//! Bounded SQLite persistence for transfer plans.
//!
//! All page writes, entry promotions, collision lookups, and progress queries
//! operate in bounded batches (at most `PROMOTE_BATCH_SIZE` = 256 rows) so
//! large trees never materialize in memory.

use std::{
	collections::{HashMap, HashSet},
	path::{Path, PathBuf},
};

use chrono::{DateTime, Utc};
use sea_orm::{
	sea_query::Expr, ActiveModelTrait, ActiveValue::Set, ColumnTrait, ConnectionTrait,
	DatabaseConnection, DbErr, EntityTrait, PaginatorTrait, QueryFilter, QueryOrder, QuerySelect,
	TransactionTrait,
};
use serde_json;
use uuid::Uuid;

use crate::{
	infra::db::entities::{
		transfer_plan, transfer_plan_attempt, transfer_plan_conflict, transfer_plan_entry,
		transfer_plan_exclusion, transfer_plan_page, transfer_plan_pending_dir, transfer_plan_root,
	},
	ops::{
		agent_enumeration::{
			DirectoryPage, EntryIssue, EnumerationConsistency, EnumerationEntry, EnumerationKind,
			Traversal,
		},
		grants::TokenFormat,
	},
};

use super::{
	mapping::{
		self, classify_pair_conflict, fold_segment, join_segments, parent_key,
		probe_existing_destination_batch, validate_destination_segments, validate_source_segments,
		validate_structural_segment, PortableRelPath,
	},
	AttemptStatus, CreateTransferPlanInput, DestinationPlatformProfile, ExclusionReason,
	PendingDirStatus, RootDisposition, TransferConflictKind, TransferPlanAttemptInfo,
	TransferPlanConflictInfo, TransferPlanDetail, TransferPlanEntryInfo, TransferPlanEntryKind,
	TransferPlanEntryState, TransferPlanExclusionInfo, TransferPlanGrantRef,
	TransferPlanPendingDirInfo, TransferPlanPolicy, TransferPlanRootInfo, TransferPlanStatus,
	TransferPlanSummary, DEFAULT_QUERY_LIMIT, MAX_QUERY_LIMIT, PAYLOAD_AUTHORIZATION_BLOCKER,
};

pub const PROMOTE_BATCH_SIZE: u64 = 256;
const QUEUE_SLOT_ACTIVE: Uuid = Uuid::nil();
const ROOT_SELF_PARENT_KEY: &str = "__root_self__";

#[derive(Debug)]
pub enum PersistPageOutcome {
	Accepted,
	Deduplicated,
	Incompatible(String),
}

pub(crate) struct ActiveRootInfo {
	pub id: Uuid,
	pub source: PortableRelPath,
	pub dest: PortableRelPath,
}

pub(crate) async fn create_plan(
	db: &DatabaseConnection,
	input: CreateTransferPlanInput,
	destination_device_id: Uuid,
	destination_library_id: Uuid,
) -> Result<TransferPlanDetail, String> {
	if input.source_device_id.is_nil() {
		return Err("source_device_id cannot be nil".to_string());
	}
	if input.serving_library_id.is_nil() {
		return Err("serving_library_id cannot be nil".to_string());
	}
	if input.source_id.is_nil() {
		return Err("source_id cannot be nil".to_string());
	}
	if input.grant.grant_id.is_nil() {
		return Err("grant.grant_id cannot be nil".to_string());
	}
	if !input.destination_root_path.is_absolute() {
		return Err("destination_root_path must be an absolute path".to_string());
	}
	let dest_root_check = input.destination_root_path.clone();
	tokio::task::spawn_blocking(move || validate_dest_root_on_disk(&dest_root_check))
		.await
		.map_err(|e| format!("destination check failed: {e}"))??;

	let normalized_roots = mapping::normalize_selected_roots(&input.roots)?;
	for excl in &input.exclusions {
		validate_source_segments(excl)?;
	}

	let policy = clamp_policy(input.policy);
	let policy_json =
		serde_json::to_string(&policy).map_err(|e| format!("serialize policy: {e}"))?;

	let now = Utc::now();
	let plan_id = Uuid::now_v7();
	let txn = db.begin().await.map_err(|e| e.to_string())?;

	transfer_plan::ActiveModel {
		uuid: Set(plan_id),
		status: Set(TransferPlanStatus::Created.as_str().to_string()),
		source_device_id: Set(input.source_device_id),
		serving_library_id: Set(input.serving_library_id),
		source_id: Set(input.source_id),
		grant_id: Set(input.grant.grant_id),
		grant_space_id: Set(input.grant.space_id),
		grant_expires_at: Set(input.grant.expires_at),
		grant_label: Set(input.grant.label.clone()),
		grant_token_format: Set(input.grant.token_format.map(|f| f.as_str().to_string())),
		destination_device_id: Set(destination_device_id),
		destination_library_id: Set(destination_library_id),
		destination_source_id: Set(input.destination_source_id),
		destination_root_path: Set(input.destination_root_path.to_string_lossy().into_owned()),
		mapping_policy_json: Set(policy_json),
		consistency: Set("LiveNonSnapshot".to_string()),
		snapshot_guaranteed: Set(false),
		content_identity_guaranteed: Set(false),
		payload_authorization_ready: Set(false),
		payload_blocker: Set(Some(PAYLOAD_AUTHORIZATION_BLOCKER.to_string())),
		current_pass: Set(1),
		total_roots: Set(normalized_roots.len() as i64),
		completed_dirs: Set(0),
		pending_dirs: Set(0),
		incomplete_dirs: Set(0),
		planned_files: Set(0),
		planned_dirs: Set(0),
		planned_bytes: Set(0),
		exclusion_count: Set(0),
		blocking_exclusion_count: Set(0),
		conflict_count: Set(0),
		last_error_code: Set(None),
		last_error_message: Set(None),
		created_at: Set(now),
		updated_at: Set(now),
		completed_at: Set(None),
		cancelled_at: Set(None),
		..Default::default()
	}
	.insert(&txn)
	.await
	.map_err(|e| format!("insert transfer plan: {e}"))?;

	for excl in &input.exclusions {
		let excl_json = serde_json::to_string(excl).map_err(|e| e.to_string())?;
		let excl_key = join_segments(excl);
		transfer_plan_exclusion::ActiveModel {
			uuid: Set(Uuid::now_v7()),
			plan_id: Set(plan_id),
			root_id: Set(None),
			attempt_id: Set(None),
			plan_pass: Set(1),
			source_rel_json: Set(excl_json),
			source_rel_key: Set(excl_key),
			exact_name: Set(excl.last().cloned()),
			entry_kind: Set(None),
			reason: Set(ExclusionReason::UserExcluded.as_str().to_string()),
			blocks_readiness: Set(false),
			resolved_by_user: Set(false),
			state: Set("active".to_string()),
			detail: Set(Some("explicitly excluded at plan creation".to_string())),
			created_at: Set(now),
			updated_at: Set(now),
			..Default::default()
		}
		.insert(&txn)
		.await
		.map_err(|e| format!("insert exclusion: {e}"))?;
	}

	for root in &normalized_roots {
		let source_json =
			serde_json::to_string(&root.source.segments).map_err(|e| e.to_string())?;
		let dest_json = serde_json::to_string(&root.dest.segments).map_err(|e| e.to_string())?;
		transfer_plan_root::ActiveModel {
			uuid: Set(root.id),
			plan_id: Set(plan_id),
			order_index: Set(root.order_index),
			source_rel_json: Set(source_json.clone()),
			source_rel_key: Set(root.source.exact_key.clone()),
			dest_rel_json: Set(dest_json.clone()),
			dest_rel_key: Set(root.dest.exact_key.clone()),
			dest_nfc_key: Set(root.dest.nfc_key.clone()),
			dest_folded_key: Set(root.dest.folded_key.clone()),
			disposition: Set(root.disposition.as_str().to_string()),
			collapsed_into_root_id: Set(root.collapsed_into_root_id),
			created_at: Set(now),
			..Default::default()
		}
		.insert(&txn)
		.await
		.map_err(|e| format!("insert transfer plan root: {e}"))?;

		if root.disposition == RootDisposition::Active {
			let excluded = mapping::is_excluded_by_prefix(&root.source.segments, &input.exclusions);
			let status = if excluded {
				PendingDirStatus::Excluded
			} else {
				PendingDirStatus::Pending
			};
			transfer_plan_pending_dir::ActiveModel {
				uuid: Set(Uuid::now_v7()),
				plan_id: Set(plan_id),
				root_id: Set(root.id),
				discovered_by_attempt_id: Set(None),
				queue_slot: Set(QUEUE_SLOT_ACTIVE),
				dir_rel_json: Set(source_json),
				dir_rel_key: Set(root.source.exact_key.clone()),
				dest_rel_json: Set(dest_json),
				dest_rel_key: Set(root.dest.exact_key.clone()),
				depth: Set(0),
				status: Set(status.as_str().to_string()),
				plan_pass: Set(1),
				retry_count: Set(0),
				active_attempt_id: Set(None),
				completed_attempt_id: Set(None),
				last_directory_binding: Set(None),
				last_error_code: Set(None),
				last_error_message: Set(None),
				created_at: Set(now),
				updated_at: Set(now),
				completed_at: Set(None),
				..Default::default()
			}
			.insert(&txn)
			.await
			.map_err(|e| format!("insert root pending dir: {e}"))?;
		}
	}

	refresh_counts_in_txn(&txn, plan_id, None, None, None)
		.await
		.map_err(|e| e.to_string())?;
	txn.commit().await.map_err(|e| e.to_string())?;

	get_plan_detail(db, plan_id)
		.await
		.map_err(|e| e.to_string())?
		.ok_or_else(|| "created transfer plan vanished".to_string())
}

fn validate_dest_root_on_disk(dest_root: &Path) -> Result<(), String> {
	match std::fs::symlink_metadata(dest_root) {
		Ok(meta) => {
			if meta.file_type().is_symlink() || !meta.is_dir() {
				return Err(format!(
					"destination_root_path {} exists and is not a directory",
					dest_root.display()
				));
			}
			Ok(())
		}
		Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
		Err(err) => Err(format!(
			"cannot inspect destination_root_path {}: {err}",
			dest_root.display()
		)),
	}
}

fn clamp_policy(mut policy: TransferPlanPolicy) -> TransferPlanPolicy {
	policy.max_concurrent_dirs = policy.max_concurrent_dirs.clamp(1, 2);
	if policy.max_dir_retries == 0 {
		policy.max_dir_retries = 1;
	}
	policy
}

pub(crate) async fn get_plan_row(
	db: &impl ConnectionTrait,
	plan_id: Uuid,
) -> Result<Option<transfer_plan::Model>, DbErr> {
	transfer_plan::Entity::find()
		.filter(transfer_plan::Column::Uuid.eq(plan_id))
		.one(db)
		.await
}

pub async fn get_plan_detail(
	db: &DatabaseConnection,
	plan_id: Uuid,
) -> Result<Option<TransferPlanDetail>, DbErr> {
	let Some(plan) = get_plan_row(db, plan_id).await? else {
		return Ok(None);
	};
	let roots = transfer_plan_root::Entity::find()
		.filter(transfer_plan_root::Column::PlanId.eq(plan_id))
		.order_by_asc(transfer_plan_root::Column::OrderIndex)
		.all(db)
		.await?;
	Ok(Some(TransferPlanDetail {
		summary: model_to_summary(plan),
		roots: roots.into_iter().map(root_model_to_info).collect(),
	}))
}

pub async fn list_plans(
	db: &DatabaseConnection,
	status: Option<TransferPlanStatus>,
	limit: Option<u32>,
	offset: Option<u64>,
) -> Result<(Vec<TransferPlanSummary>, u64), DbErr> {
	let mut base = transfer_plan::Entity::find();
	if let Some(status) = status {
		base = base.filter(transfer_plan::Column::Status.eq(status.as_str()));
	}
	let total = base.clone().count(db).await?;
	let limit = clamp_limit(limit);
	let offset = offset.unwrap_or(0);
	let rows = base
		.order_by_desc(transfer_plan::Column::Id)
		.offset(offset)
		.limit(limit as u64)
		.all(db)
		.await?;
	Ok((rows.into_iter().map(model_to_summary).collect(), total))
}

pub async fn list_entries(
	db: &DatabaseConnection,
	plan_id: Uuid,
	state: Option<TransferPlanEntryState>,
	root_id: Option<Uuid>,
	limit: Option<u32>,
	offset: Option<u64>,
) -> Result<(Vec<TransferPlanEntryInfo>, u64), DbErr> {
	let mut base =
		transfer_plan_entry::Entity::find().filter(transfer_plan_entry::Column::PlanId.eq(plan_id));
	if let Some(state) = state {
		base = base.filter(transfer_plan_entry::Column::State.eq(state.as_str()));
	} else {
		base = base.filter(transfer_plan_entry::Column::State.is_in([
			TransferPlanEntryState::Planned.as_str(),
			TransferPlanEntryState::Conflicted.as_str(),
			TransferPlanEntryState::Excluded.as_str(),
		]));
	}
	if let Some(root_id) = root_id {
		base = base.filter(transfer_plan_entry::Column::RootId.eq(root_id));
	}
	let total = base.clone().count(db).await?;
	let limit = clamp_limit(limit);
	let rows = base
		.order_by_asc(transfer_plan_entry::Column::Id)
		.offset(offset.unwrap_or(0))
		.limit(limit as u64)
		.all(db)
		.await?;
	Ok((rows.into_iter().map(entry_model_to_info).collect(), total))
}

pub async fn list_conflicts(
	db: &DatabaseConnection,
	plan_id: Uuid,
	include_resolved: bool,
	limit: Option<u32>,
	offset: Option<u64>,
) -> Result<(Vec<TransferPlanConflictInfo>, u64), DbErr> {
	let mut base = transfer_plan_conflict::Entity::find()
		.filter(transfer_plan_conflict::Column::PlanId.eq(plan_id));
	if !include_resolved {
		base = base.filter(transfer_plan_conflict::Column::Resolved.eq(false));
	}
	let total = base.clone().count(db).await?;
	let limit = clamp_limit(limit);
	let rows = base
		.order_by_asc(transfer_plan_conflict::Column::Id)
		.offset(offset.unwrap_or(0))
		.limit(limit as u64)
		.all(db)
		.await?;
	Ok((
		rows.into_iter().map(conflict_model_to_info).collect(),
		total,
	))
}

pub async fn list_exclusions(
	db: &DatabaseConnection,
	plan_id: Uuid,
	blocking_only: bool,
	limit: Option<u32>,
	offset: Option<u64>,
) -> Result<(Vec<TransferPlanExclusionInfo>, u64), DbErr> {
	let mut base = transfer_plan_exclusion::Entity::find()
		.filter(transfer_plan_exclusion::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_exclusion::Column::State.eq("active"));
	if blocking_only {
		base = base
			.filter(transfer_plan_exclusion::Column::BlocksReadiness.eq(true))
			.filter(transfer_plan_exclusion::Column::ResolvedByUser.eq(false));
	}
	let total = base.clone().count(db).await?;
	let limit = clamp_limit(limit);
	let rows = base
		.order_by_asc(transfer_plan_exclusion::Column::Id)
		.offset(offset.unwrap_or(0))
		.limit(limit as u64)
		.all(db)
		.await?;
	Ok((
		rows.into_iter().map(exclusion_model_to_info).collect(),
		total,
	))
}

pub async fn list_attempts(
	db: &DatabaseConnection,
	plan_id: Uuid,
	plan_pass: Option<i64>,
	limit: Option<u32>,
	offset: Option<u64>,
) -> Result<(Vec<TransferPlanAttemptInfo>, u64), DbErr> {
	let mut base = transfer_plan_attempt::Entity::find()
		.filter(transfer_plan_attempt::Column::PlanId.eq(plan_id));
	if let Some(pass) = plan_pass {
		base = base.filter(transfer_plan_attempt::Column::PlanPass.eq(pass));
	}
	let total = base.clone().count(db).await?;
	let limit = clamp_limit(limit);
	let rows = base
		.order_by_asc(transfer_plan_attempt::Column::Id)
		.offset(offset.unwrap_or(0))
		.limit(limit as u64)
		.all(db)
		.await?;
	Ok((rows.into_iter().map(attempt_model_to_info).collect(), total))
}

pub async fn list_pending_dirs(
	db: &DatabaseConnection,
	plan_id: Uuid,
	status: Option<PendingDirStatus>,
	limit: Option<u32>,
	offset: Option<u64>,
) -> Result<(Vec<TransferPlanPendingDirInfo>, u64), DbErr> {
	let mut base = transfer_plan_pending_dir::Entity::find()
		.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE));
	if let Some(status) = status {
		base = base.filter(transfer_plan_pending_dir::Column::Status.eq(status.as_str()));
	}
	let total = base.clone().count(db).await?;
	let limit = clamp_limit(limit);
	let rows = base
		.order_by_asc(transfer_plan_pending_dir::Column::Id)
		.offset(offset.unwrap_or(0))
		.limit(limit as u64)
		.all(db)
		.await?;
	Ok((
		rows.into_iter().map(pending_dir_model_to_info).collect(),
		total,
	))
}

fn clamp_limit(limit: Option<u32>) -> u32 {
	limit
		.unwrap_or(DEFAULT_QUERY_LIMIT)
		.clamp(1, MAX_QUERY_LIMIT)
}

pub(crate) async fn load_active_roots(
	db: &impl ConnectionTrait,
	plan_id: Uuid,
) -> Result<HashMap<Uuid, ActiveRootInfo>, DbErr> {
	let rows = transfer_plan_root::Entity::find()
		.filter(transfer_plan_root::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_root::Column::Disposition.eq(RootDisposition::Active.as_str()))
		.all(db)
		.await?;
	let mut map = HashMap::with_capacity(rows.len());
	for row in rows {
		let source_segs: Vec<String> =
			serde_json::from_str(&row.source_rel_json).unwrap_or_default();
		let dest_segs: Vec<String> = serde_json::from_str(&row.dest_rel_json).unwrap_or_default();
		map.insert(
			row.uuid,
			ActiveRootInfo {
				id: row.uuid,
				source: PortableRelPath::from_validated_segments(source_segs),
				dest: PortableRelPath::from_validated_segments(dest_segs),
			},
		);
	}
	Ok(map)
}

pub(crate) async fn load_user_exclusions(
	db: &impl ConnectionTrait,
	plan_id: Uuid,
) -> Result<Vec<Vec<String>>, DbErr> {
	let rows = transfer_plan_exclusion::Entity::find()
		.filter(transfer_plan_exclusion::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_exclusion::Column::Reason.eq(ExclusionReason::UserExcluded.as_str()))
		.filter(transfer_plan_exclusion::Column::State.eq("active"))
		.all(db)
		.await?;
	Ok(rows
		.into_iter()
		.filter_map(|row| serde_json::from_str::<Vec<String>>(&row.source_rel_json).ok())
		.collect())
}

pub(crate) async fn begin_enumeration(
	db: &DatabaseConnection,
	plan_id: Uuid,
	updated_grant: Option<TransferPlanGrantRef>,
	re_enumerate: bool,
) -> Result<(transfer_plan::Model, i64), String> {
	let txn = db.begin().await.map_err(|e| e.to_string())?;
	let Some(plan) = get_plan_row(&txn, plan_id)
		.await
		.map_err(|e| e.to_string())?
	else {
		return Err(format!("transfer plan {plan_id} not found"));
	};
	let status = TransferPlanStatus::parse(&plan.status);
	if status == TransferPlanStatus::Cancelled {
		return Err("cannot enumerate a cancelled transfer plan".to_string());
	}
	if status == TransferPlanStatus::Failed {
		return Err("cannot enumerate a permanently failed transfer plan".to_string());
	}

	reconcile_single_plan_in_txn(&txn, &plan)
		.await
		.map_err(|e| e.to_string())?;

	let now = Utc::now();
	let next_pass = if re_enumerate {
		plan.current_pass + 1
	} else {
		plan.current_pass
	};

	if re_enumerate {
		// Mark prior pass non-user exclusions superseded so pass 2 evaluates fresh.
		transfer_plan_exclusion::Entity::update_many()
			.col_expr(
				transfer_plan_exclusion::Column::State,
				Expr::value("superseded"),
			)
			.col_expr(transfer_plan_exclusion::Column::UpdatedAt, Expr::value(now))
			.filter(transfer_plan_exclusion::Column::PlanId.eq(plan_id))
			.filter(transfer_plan_exclusion::Column::State.eq("active"))
			.filter(
				transfer_plan_exclusion::Column::Reason.ne(ExclusionReason::UserExcluded.as_str()),
			)
			.exec(&txn)
			.await
			.map_err(|e| e.to_string())?;

		// Stale prior non-root queue directories; root directories re-queue cleanly.
		transfer_plan_pending_dir::Entity::update_many()
			.col_expr(
				transfer_plan_pending_dir::Column::Status,
				Expr::value(PendingDirStatus::StalePriorPass.as_str()),
			)
			.col_expr(
				transfer_plan_pending_dir::Column::UpdatedAt,
				Expr::value(now),
			)
			.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
			.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE))
			.filter(transfer_plan_pending_dir::Column::Depth.gt(0))
			.filter(
				transfer_plan_pending_dir::Column::Status.ne(PendingDirStatus::Excluded.as_str()),
			)
			.exec(&txn)
			.await
			.map_err(|e| e.to_string())?;

		transfer_plan_pending_dir::Entity::update_many()
			.col_expr(
				transfer_plan_pending_dir::Column::Status,
				Expr::value(PendingDirStatus::Pending.as_str()),
			)
			.col_expr(
				transfer_plan_pending_dir::Column::PlanPass,
				Expr::value(next_pass),
			)
			.col_expr(
				transfer_plan_pending_dir::Column::RetryCount,
				Expr::value(0),
			)
			.col_expr(
				transfer_plan_pending_dir::Column::ActiveAttemptId,
				Expr::value(Option::<Uuid>::None),
			)
			.col_expr(
				transfer_plan_pending_dir::Column::LastErrorCode,
				Expr::value(Option::<String>::None),
			)
			.col_expr(
				transfer_plan_pending_dir::Column::LastErrorMessage,
				Expr::value(Option::<String>::None),
			)
			.col_expr(
				transfer_plan_pending_dir::Column::UpdatedAt,
				Expr::value(now),
			)
			.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
			.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE))
			.filter(transfer_plan_pending_dir::Column::Depth.eq(0))
			.filter(
				transfer_plan_pending_dir::Column::Status.ne(PendingDirStatus::Excluded.as_str()),
			)
			.exec(&txn)
			.await
			.map_err(|e| e.to_string())?;
	} else {
		// If resuming an incomplete plan whose pending queue is empty, retry incomplete dirs.
		let pending_count = transfer_plan_pending_dir::Entity::find()
			.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
			.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE))
			.filter(
				transfer_plan_pending_dir::Column::Status.eq(PendingDirStatus::Pending.as_str()),
			)
			.count(&txn)
			.await
			.map_err(|e| e.to_string())?;
		if pending_count == 0 {
			let incomplete_dirs = transfer_plan_pending_dir::Entity::find()
				.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
				.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE))
				.filter(
					transfer_plan_pending_dir::Column::Status
						.eq(PendingDirStatus::Incomplete.as_str()),
				)
				.all(&txn)
				.await
				.map_err(|e| e.to_string())?;
			for dir in incomplete_dirs {
				transfer_plan_exclusion::Entity::update_many()
					.col_expr(
						transfer_plan_exclusion::Column::State,
						Expr::value("superseded"),
					)
					.col_expr(transfer_plan_exclusion::Column::UpdatedAt, Expr::value(now))
					.filter(transfer_plan_exclusion::Column::PlanId.eq(plan_id))
					.filter(transfer_plan_exclusion::Column::RootId.eq(dir.root_id))
					.filter(
						transfer_plan_exclusion::Column::SourceRelKey.eq(dir.dir_rel_key.clone()),
					)
					.filter(transfer_plan_exclusion::Column::BlocksReadiness.eq(true))
					.filter(
						transfer_plan_exclusion::Column::Reason
							.ne(ExclusionReason::UserExcluded.as_str()),
					)
					.exec(&txn)
					.await
					.map_err(|e| e.to_string())?;
				let mut active_dir: transfer_plan_pending_dir::ActiveModel = dir.into();
				active_dir.status = Set(PendingDirStatus::Pending.as_str().to_string());
				active_dir.retry_count = Set(0);
				active_dir.last_error_code = Set(None);
				active_dir.last_error_message = Set(None);
				active_dir.updated_at = Set(now);
				active_dir.update(&txn).await.map_err(|e| e.to_string())?;
			}
		}
	}

	let mut active_plan: transfer_plan::ActiveModel = plan.into();
	active_plan.status = Set(TransferPlanStatus::Enumerating.as_str().to_string());
	active_plan.current_pass = Set(next_pass);
	active_plan.last_error_code = Set(None);
	active_plan.last_error_message = Set(None);
	active_plan.completed_at = Set(None);
	active_plan.updated_at = Set(now);
	if let Some(grant) = updated_grant {
		if grant.grant_id.is_nil() {
			return Err("updated_grant.grant_id cannot be nil".to_string());
		}
		active_plan.grant_id = Set(grant.grant_id);
		active_plan.grant_space_id = Set(grant.space_id);
		active_plan.grant_expires_at = Set(grant.expires_at);
		active_plan.grant_label = Set(grant.label);
		active_plan.grant_token_format = Set(grant.token_format.map(|f| f.as_str().to_string()));
	}
	let updated = active_plan.update(&txn).await.map_err(|e| e.to_string())?;
	refresh_counts_in_txn(&txn, plan_id, None, None, None)
		.await
		.map_err(|e| e.to_string())?;
	txn.commit().await.map_err(|e| e.to_string())?;

	let refreshed = get_plan_row(db, plan_id)
		.await
		.map_err(|e| e.to_string())?
		.unwrap_or(updated);
	Ok((refreshed, next_pass))
}

pub(crate) async fn claim_next_pending_dir(
	db: &DatabaseConnection,
	plan_id: Uuid,
	plan_pass: i64,
) -> Result<
	Option<(
		transfer_plan_pending_dir::Model,
		transfer_plan_attempt::Model,
	)>,
	DbErr,
> {
	let txn = db.begin().await?;
	let next = transfer_plan_pending_dir::Entity::find()
		.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE))
		.filter(transfer_plan_pending_dir::Column::Status.eq(PendingDirStatus::Pending.as_str()))
		.order_by_asc(transfer_plan_pending_dir::Column::Depth)
		.order_by_asc(transfer_plan_pending_dir::Column::Id)
		.one(&txn)
		.await?;
	let Some(dir) = next else {
		txn.commit().await?;
		return Ok(None);
	};

	let max_attempt: Option<i32> = transfer_plan_attempt::Entity::find()
		.filter(transfer_plan_attempt::Column::PendingDirId.eq(dir.uuid))
		.select_only()
		.column_as(
			transfer_plan_attempt::Column::AttemptNumber.max(),
			"max_attempt",
		)
		.into_tuple()
		.one(&txn)
		.await?
		.flatten();
	let attempt_number = max_attempt.unwrap_or(0) + 1;
	let attempt_id = Uuid::now_v7();
	let now = Utc::now();

	let attempt = transfer_plan_attempt::ActiveModel {
		uuid: Set(attempt_id),
		plan_id: Set(plan_id),
		root_id: Set(dir.root_id),
		pending_dir_id: Set(dir.uuid),
		plan_pass: Set(plan_pass),
		attempt_number: Set(attempt_number),
		dir_rel_json: Set(dir.dir_rel_json.clone()),
		dir_rel_key: Set(dir.dir_rel_key.clone()),
		status: Set(AttemptStatus::InProgress.as_str().to_string()),
		consistency: Set("LiveNonSnapshot".to_string()),
		observed_directory_binding: Set(None),
		last_page_number: Set(None),
		pages_persisted: Set(0),
		entries_observed: Set(0),
		issues_observed: Set(0),
		end_of_directory: Set(false),
		incomplete: Set(false),
		error_code: Set(None),
		error_message: Set(None),
		started_at: Set(now),
		updated_at: Set(now),
		finished_at: Set(None),
		..Default::default()
	}
	.insert(&txn)
	.await?;

	let mut active_dir: transfer_plan_pending_dir::ActiveModel = dir.into();
	active_dir.status = Set(PendingDirStatus::InProgress.as_str().to_string());
	active_dir.plan_pass = Set(plan_pass);
	active_dir.active_attempt_id = Set(Some(attempt_id));
	active_dir.updated_at = Set(now);
	let updated_dir = active_dir.update(&txn).await?;

	txn.commit().await?;
	Ok(Some((updated_dir, attempt)))
}

pub(crate) async fn persist_page(
	db: &DatabaseConnection,
	plan: &transfer_plan::Model,
	root: &ActiveRootInfo,
	dir: &transfer_plan_pending_dir::Model,
	attempt_id: Uuid,
	page: &DirectoryPage,
	user_exclusions: &[Vec<String>],
) -> Result<PersistPageOutcome, DbErr> {
	let dir_segs: Vec<String> = serde_json::from_str(&dir.dir_rel_json).unwrap_or_default();
	if page.version != 1
		|| page.source_device_id != plan.source_device_id
		|| page.serving_library_id != plan.serving_library_id
		|| page.source_id != plan.source_id
		|| page.source_relative_segments != dir_segs
	{
		return Ok(PersistPageOutcome::Incompatible(
			"enumeration page identity mismatch".to_string(),
		));
	}

	let canonical_bytes = serde_json::to_vec(&(
		&page.source_relative_segments,
		&page.directory_binding,
		&page.entries,
		page.end_of_directory,
		page.incomplete,
	))
	.unwrap_or_default();
	let page_digest = blake3::hash(&canonical_bytes).to_hex().to_string();

	let txn = db.begin().await?;
	let Some(attempt) = transfer_plan_attempt::Entity::find()
		.filter(transfer_plan_attempt::Column::Uuid.eq(attempt_id))
		.one(&txn)
		.await?
	else {
		return Ok(PersistPageOutcome::Incompatible(
			"attempt record missing".to_string(),
		));
	};

	if let Some(existing_page) = transfer_plan_page::Entity::find()
		.filter(transfer_plan_page::Column::AttemptId.eq(attempt_id))
		.filter(transfer_plan_page::Column::PageNumber.eq(page.page_number as i64))
		.one(&txn)
		.await?
	{
		if existing_page.page_digest == page_digest
			&& existing_page.directory_binding == page.directory_binding
		{
			txn.commit().await?;
			return Ok(PersistPageOutcome::Deduplicated);
		}
		return Ok(PersistPageOutcome::Incompatible(
			"duplicate page number carried differing observations".to_string(),
		));
	}

	if let Some(prev_binding) = &attempt.observed_directory_binding {
		if prev_binding != &page.directory_binding {
			return Ok(PersistPageOutcome::Incompatible(
				"directory binding changed mid-attempt".to_string(),
			));
		}
	}
	let expected_page = attempt.last_page_number.map_or(0, |last| last + 1);
	if page.page_number as i64 != expected_page {
		return Ok(PersistPageOutcome::Incompatible(format!(
			"unexpected page number {} (expected {expected_page})",
			page.page_number
		)));
	}

	let policy: TransferPlanPolicy =
		serde_json::from_str(&plan.mapping_policy_json).unwrap_or_default();
	let now = Utc::now();
	let mut entry_count = 0i32;
	let mut issue_count = 0i32;
	let mut attempt_incomplete = attempt.incomplete;
	let mut page_has_blocking_issue = false;

	// Stage the root's own directory entry on page 0 so overlapping root
	// destinations and root destination name limits are checked uniformly.
	if dir.depth == 0 && page.page_number == 0 && !root.dest.segments.is_empty() {
		let source_json = serde_json::to_string(&root.source.segments).unwrap_or_default();
		let dest_json = serde_json::to_string(&root.dest.segments).unwrap_or_default();
		let source_name = root.source.segments.last().cloned().unwrap_or_default();
		let dest_name = root.dest.segments.last().cloned().unwrap_or_default();
		let existing = transfer_plan_entry::Entity::find()
			.filter(transfer_plan_entry::Column::AttemptId.eq(attempt_id))
			.filter(transfer_plan_entry::Column::SourceRelKey.eq(&root.source.exact_key))
			.one(&txn)
			.await?;
		if existing.is_none() {
			transfer_plan_entry::ActiveModel {
				uuid: Set(Uuid::now_v7()),
				plan_id: Set(plan.uuid),
				root_id: Set(root.id),
				attempt_id: Set(attempt_id),
				plan_pass: Set(attempt.plan_pass),
				parent_rel_key: Set(ROOT_SELF_PARENT_KEY.to_string()),
				source_rel_json: Set(source_json),
				source_rel_key: Set(root.source.exact_key.clone()),
				source_name: Set(source_name),
				dest_rel_json: Set(dest_json),
				dest_rel_key: Set(root.dest.exact_key.clone()),
				dest_nfc_key: Set(root.dest.nfc_key.clone()),
				dest_folded_key: Set(root.dest.folded_key.clone()),
				dest_parent_folded_key: Set(root.dest.parent_folded_key.clone()),
				dest_name: Set(dest_name),
				kind: Set(TransferPlanEntryKind::Directory.as_str().to_string()),
				size: Set(0),
				modified_seconds: Set(None),
				modified_nanoseconds: Set(None),
				observed_object_hint: Set(Some(page.directory_binding.clone())),
				traversal: Set("allowed".to_string()),
				consistency: Set("LiveNonSnapshot".to_string()),
				state: Set(TransferPlanEntryState::Staged.as_str().to_string()),
				metadata_changed: Set(false),
				created_at: Set(now),
				updated_at: Set(now),
				..Default::default()
			}
			.insert(&txn)
			.await?;
		}
	}

	let suffix_start = root.source.segments.len();
	let mut staged_entries = Vec::new();
	let mut staged_dirs = Vec::new();
	let mut staged_exclusions = Vec::new();

	for (ordinal, item) in page.entries.iter().enumerate() {
		match item {
			EnumerationEntry::Observed {
				name,
				entry_type,
				size,
				modified_seconds,
				modified_nanoseconds,
				object_hint,
				traversal,
			} => {
				if validate_structural_segment(name).is_err() {
					if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\0'])
					{
						return Ok(PersistPageOutcome::Incompatible(
							"peer returned unsafe path segment".to_string(),
						));
					}
					let mut source_segs = dir_segs.clone();
					source_segs.push(name.clone());
					if mapping::is_excluded_by_prefix(&source_segs, user_exclusions) {
						continue;
					}
					issue_count += 1;
					page_has_blocking_issue = true;
					staged_exclusions.push(build_staged_exclusion(
						plan.uuid,
						Some(root.id),
						Some(attempt_id),
						attempt.plan_pass,
						&source_segs,
						Some(name.clone()),
						Some(kind_label(entry_type).to_string()),
						ExclusionReason::UnsupportedName,
						true,
						Some("observed name contains unsupported characters".to_string()),
						now,
					));
					continue;
				}
				if validate_source_segments(std::slice::from_ref(name)).is_err() {
					let mut source_segs = dir_segs.clone();
					source_segs.push(name.clone());
					if mapping::is_excluded_by_prefix(&source_segs, user_exclusions) {
						continue;
					}
					issue_count += 1;
					page_has_blocking_issue = true;
					staged_exclusions.push(build_staged_exclusion(
						plan.uuid,
						Some(root.id),
						Some(attempt_id),
						attempt.plan_pass,
						&source_segs,
						Some(name.clone()),
						Some(kind_label(entry_type).to_string()),
						ExclusionReason::UnsupportedName,
						true,
						Some(
							"observed source name exceeds portable source segment limits"
								.to_string(),
						),
						now,
					));
					continue;
				}

				let mut source_segs = dir_segs.clone();
				source_segs.push(name.clone());
				if mapping::is_excluded_by_prefix(&source_segs, user_exclusions) {
					continue;
				}

				if *traversal != Traversal::Allowed
					|| !matches!(
						entry_type,
						EnumerationKind::File | EnumerationKind::Directory
					) {
					let (reason, blocks) = match (entry_type, traversal) {
						(EnumerationKind::Symlink, _) | (_, Traversal::SymlinkBlocked) => {
							(ExclusionReason::SymlinkBlocked, false)
						}
						(_, Traversal::NestedSourceBoundary) => {
							(ExclusionReason::NestedSourceBoundary, false)
						}
						(_, Traversal::FilesystemBoundary) => {
							(ExclusionReason::FilesystemBoundary, false)
						}
						(_, Traversal::BoundaryUnknown) => {
							page_has_blocking_issue = true;
							(ExclusionReason::BoundaryUnknown, true)
						}
						(EnumerationKind::Other, _) => (ExclusionReason::SpecialFileOther, false),
						(
							EnumerationKind::File | EnumerationKind::Directory,
							Traversal::Allowed,
						) => {
							unreachable!()
						}
					};
					issue_count += 1;
					staged_exclusions.push(build_staged_exclusion(
						plan.uuid,
						Some(root.id),
						Some(attempt_id),
						attempt.plan_pass,
						&source_segs,
						Some(name.clone()),
						Some(kind_label(entry_type).to_string()),
						reason,
						blocks,
						None,
						now,
					));
					continue;
				}

				let mut dest_segs = root.dest.segments.clone();
				if source_segs.len() > suffix_start {
					dest_segs.extend_from_slice(&source_segs[suffix_start..]);
				}
				let source_portable = PortableRelPath::from_validated_segments(source_segs);
				let dest_portable = PortableRelPath::from_validated_segments(dest_segs);
				let kind = match entry_type {
					EnumerationKind::Directory => TransferPlanEntryKind::Directory,
					_ => TransferPlanEntryKind::File,
				};
				let size_i64 = if kind == TransferPlanEntryKind::Directory {
					0
				} else {
					i64::try_from(*size).map_err(|_| {
						DbErr::Custom(format!("file size exceeds i64 range: {size}"))
					})?
				};

				// Deduplicate or reject mutation within the same directory attempt.
				if let Some(existing) = transfer_plan_entry::Entity::find()
					.filter(transfer_plan_entry::Column::AttemptId.eq(attempt_id))
					.filter(
						transfer_plan_entry::Column::SourceRelKey.eq(&source_portable.exact_key),
					)
					.one(&txn)
					.await?
				{
					if existing.kind == kind.as_str()
						&& existing.size == size_i64
						&& existing.modified_seconds == Some(*modified_seconds)
						&& existing.modified_nanoseconds == Some(*modified_nanoseconds as i32)
						&& existing.observed_object_hint.as_deref() == Some(object_hint.as_str())
					{
						continue;
					}
					return Ok(PersistPageOutcome::Incompatible(format!(
						"entry {:?} mutated within directory attempt",
						name
					)));
				}

				entry_count += 1;
				let source_json =
					serde_json::to_string(&source_portable.segments).unwrap_or_default();
				let dest_json = serde_json::to_string(&dest_portable.segments).unwrap_or_default();
				staged_entries.push(transfer_plan_entry::ActiveModel {
					uuid: Set(Uuid::now_v7()),
					plan_id: Set(plan.uuid),
					root_id: Set(root.id),
					attempt_id: Set(attempt_id),
					plan_pass: Set(attempt.plan_pass),
					parent_rel_key: Set(dir.dir_rel_key.clone()),
					source_rel_json: Set(source_json.clone()),
					source_rel_key: Set(source_portable.exact_key.clone()),
					source_name: Set(name.clone()),
					dest_rel_json: Set(dest_json.clone()),
					dest_rel_key: Set(dest_portable.exact_key.clone()),
					dest_nfc_key: Set(dest_portable.nfc_key),
					dest_folded_key: Set(dest_portable.folded_key),
					dest_parent_folded_key: Set(dest_portable.parent_folded_key),
					dest_name: Set(name.clone()),
					kind: Set(kind.as_str().to_string()),
					size: Set(size_i64),
					modified_seconds: Set(Some(*modified_seconds)),
					modified_nanoseconds: Set(Some(*modified_nanoseconds as i32)),
					observed_object_hint: Set(Some(object_hint.clone())),
					traversal: Set("allowed".to_string()),
					consistency: Set("LiveNonSnapshot".to_string()),
					state: Set(TransferPlanEntryState::Staged.as_str().to_string()),
					metadata_changed: Set(false),
					created_at: Set(now),
					updated_at: Set(now),
					..Default::default()
				});

				if kind == TransferPlanEntryKind::Directory {
					staged_dirs.push(transfer_plan_pending_dir::ActiveModel {
						uuid: Set(Uuid::now_v7()),
						plan_id: Set(plan.uuid),
						root_id: Set(root.id),
						discovered_by_attempt_id: Set(Some(attempt_id)),
						queue_slot: Set(attempt_id),
						dir_rel_json: Set(source_json),
						dir_rel_key: Set(source_portable.exact_key),
						dest_rel_json: Set(dest_json),
						dest_rel_key: Set(dest_portable.exact_key),
						depth: Set(dir.depth + 1),
						status: Set(PendingDirStatus::Staged.as_str().to_string()),
						plan_pass: Set(attempt.plan_pass),
						retry_count: Set(0),
						active_attempt_id: Set(None),
						completed_attempt_id: Set(None),
						last_directory_binding: Set(None),
						last_error_code: Set(None),
						last_error_message: Set(None),
						created_at: Set(now),
						updated_at: Set(now),
						completed_at: Set(None),
						..Default::default()
					});
				}
			}
			EnumerationEntry::Issue { name, code } => {
				let mut source_segs = dir_segs.clone();
				let mut blocks_readiness = true;
				if let Some(exact) = name {
					source_segs.push(exact.clone());
					if validate_structural_segment(exact).is_ok()
						&& mapping::is_excluded_by_prefix(&source_segs, user_exclusions)
					{
						continue;
					}
					if matches!(code, EntryIssue::UnsupportedName)
						&& validate_structural_segment(exact).is_ok()
					{
						let mut dest_segs = root.dest.segments.clone();
						if source_segs.len() > suffix_start {
							dest_segs.extend_from_slice(&source_segs[suffix_start..]);
						}
						if !validate_destination_segments(&dest_segs, policy.destination_profile)
							.is_empty()
						{
							// Treat portable destination-name refusals as destination conflicts
							// rather than an incomplete directory read.
							blocks_readiness = false;
						}
					}
				} else {
					source_segs.push(format!(
						"<invalid-encoding-p{}-{ordinal}>",
						page.page_number
					));
				}
				issue_count += 1;
				if blocks_readiness {
					page_has_blocking_issue = true;
				}
				let reason = match code {
					EntryIssue::GoneDuringRead => ExclusionReason::GoneDuringRead,
					EntryIssue::PermissionDenied => ExclusionReason::PermissionDenied,
					EntryIssue::InvalidNameEncoding => ExclusionReason::InvalidNameEncoding,
					EntryIssue::UnsupportedName => ExclusionReason::UnsupportedName,
					EntryIssue::BoundaryUnknown => ExclusionReason::BoundaryUnknown,
					EntryIssue::Io => ExclusionReason::IoError,
				};
				staged_exclusions.push(build_staged_exclusion(
					plan.uuid,
					Some(root.id),
					Some(attempt_id),
					attempt.plan_pass,
					&source_segs,
					name.clone(),
					Some("unknown".to_string()),
					reason,
					blocks_readiness,
					None,
					now,
				));
			}
		}
	}

	if page_has_blocking_issue || (page.incomplete && issue_count == 0) {
		attempt_incomplete = true;
	}

	if !staged_entries.is_empty() {
		transfer_plan_entry::Entity::insert_many(staged_entries)
			.exec(&txn)
			.await?;
	}
	if !staged_dirs.is_empty() {
		transfer_plan_pending_dir::Entity::insert_many(staged_dirs)
			.on_conflict(
				sea_orm::sea_query::OnConflict::columns([
					transfer_plan_pending_dir::Column::PlanId,
					transfer_plan_pending_dir::Column::RootId,
					transfer_plan_pending_dir::Column::DirRelKey,
					transfer_plan_pending_dir::Column::QueueSlot,
				])
				.do_nothing()
				.to_owned(),
			)
			.exec(&txn)
			.await?;
	}
	if !staged_exclusions.is_empty() {
		transfer_plan_exclusion::Entity::insert_many(staged_exclusions)
			.exec(&txn)
			.await?;
	}

	transfer_plan_page::ActiveModel {
		plan_id: Set(plan.uuid),
		attempt_id: Set(attempt_id),
		page_number: Set(page.page_number as i64),
		directory_binding: Set(page.directory_binding.clone()),
		entry_count: Set(entry_count),
		issue_count: Set(issue_count),
		end_of_directory: Set(page.end_of_directory),
		incomplete: Set(page.incomplete),
		consistency: Set("LiveNonSnapshot".to_string()),
		page_digest: Set(page_digest),
		received_at: Set(now),
		..Default::default()
	}
	.insert(&txn)
	.await?;

	let mut active_attempt: transfer_plan_attempt::ActiveModel = attempt.into();
	active_attempt.observed_directory_binding = Set(Some(page.directory_binding.clone()));
	active_attempt.last_page_number = Set(Some(page.page_number as i64));
	active_attempt.pages_persisted = Set(active_attempt.pages_persisted.unwrap() + 1);
	active_attempt.entries_observed =
		Set(active_attempt.entries_observed.unwrap() + entry_count as i64);
	active_attempt.issues_observed =
		Set(active_attempt.issues_observed.unwrap() + issue_count as i64);
	active_attempt.end_of_directory = Set(page.end_of_directory);
	active_attempt.incomplete = Set(attempt_incomplete);
	if page.end_of_directory {
		active_attempt.status = Set(AttemptStatus::Promoting.as_str().to_string());
	}
	active_attempt.updated_at = Set(now);
	active_attempt.update(&txn).await?;

	txn.commit().await?;
	Ok(PersistPageOutcome::Accepted)
}

fn kind_label(kind: &EnumerationKind) -> &'static str {
	match kind {
		EnumerationKind::File => "file",
		EnumerationKind::Directory => "directory",
		EnumerationKind::Symlink => "symlink",
		EnumerationKind::Other => "other",
	}
}

#[allow(clippy::too_many_arguments)]
fn build_staged_exclusion(
	plan_id: Uuid,
	root_id: Option<Uuid>,
	attempt_id: Option<Uuid>,
	plan_pass: i64,
	source_segs: &[String],
	exact_name: Option<String>,
	entry_kind: Option<String>,
	reason: ExclusionReason,
	blocks_readiness: bool,
	detail: Option<String>,
	now: DateTime<Utc>,
) -> transfer_plan_exclusion::ActiveModel {
	transfer_plan_exclusion::ActiveModel {
		uuid: Set(Uuid::now_v7()),
		plan_id: Set(plan_id),
		root_id: Set(root_id),
		attempt_id: Set(attempt_id),
		plan_pass: Set(plan_pass),
		source_rel_json: Set(serde_json::to_string(source_segs).unwrap_or_default()),
		source_rel_key: Set(join_segments(source_segs)),
		exact_name: Set(exact_name),
		entry_kind: Set(entry_kind),
		reason: Set(reason.as_str().to_string()),
		blocks_readiness: Set(blocks_readiness),
		resolved_by_user: Set(false),
		state: Set("staged".to_string()),
		detail: Set(detail),
		created_at: Set(now),
		updated_at: Set(now),
		..Default::default()
	}
}

pub(crate) async fn promote_attempt(
	db: &DatabaseConnection,
	plan_id: Uuid,
	destination_root: &Path,
	policy: &TransferPlanPolicy,
	attempt_id: Uuid,
) -> Result<(), String> {
	let Some(attempt) = transfer_plan_attempt::Entity::find()
		.filter(transfer_plan_attempt::Column::Uuid.eq(attempt_id))
		.one(db)
		.await
		.map_err(|e| e.to_string())?
	else {
		return Err("attempt missing during promotion".to_string());
	};

	if attempt.plan_pass > 1 {
		reconcile_prior_pass_entries_for_dir(db, &attempt)
			.await
			.map_err(|e| e.to_string())?;
	}

	// Promote staged exclusions for this completed attempt and materialize
	// destination name conflicts from non-blocking UnsupportedName issues.
	let now = Utc::now();
	let active_roots = load_active_roots(db, plan_id)
		.await
		.map_err(|e| e.to_string())?;
	let txn = db.begin().await.map_err(|e| e.to_string())?;
	let staged_exclusions = transfer_plan_exclusion::Entity::find()
		.filter(transfer_plan_exclusion::Column::AttemptId.eq(attempt_id))
		.filter(transfer_plan_exclusion::Column::State.eq("staged"))
		.all(&txn)
		.await
		.map_err(|e| e.to_string())?;
	for excl in staged_exclusions {
		if excl.reason == ExclusionReason::UnsupportedName.as_str() && !excl.blocks_readiness {
			if let (Some(root_id), Some(exact_name)) = (excl.root_id, excl.exact_name.as_ref()) {
				if let Some(root) = active_roots.get(&root_id) {
					let source_segs: Vec<String> =
						serde_json::from_str(&excl.source_rel_json).unwrap_or_default();
					let mut dest_segs = root.dest.segments.clone();
					if source_segs.len() > root.source.segments.len() {
						dest_segs.extend_from_slice(&source_segs[root.source.segments.len()..]);
					}
					let dest_portable = PortableRelPath::from_validated_segments(dest_segs.clone());
					let dest_json = serde_json::to_string(&dest_segs).unwrap_or_default();
					for violation in
						validate_destination_segments(&dest_segs, policy.destination_profile)
					{
						let conflict_key = format!(
							"issue:{}:{}:{}",
							violation.kind.as_str(),
							excl.uuid,
							violation.segment
						);
						upsert_conflict(
							&txn,
							plan_id,
							conflict_key,
							violation.kind,
							None,
							None,
							&dest_json,
							&dest_portable.exact_key,
							&dest_portable.folded_key,
							Some(excl.source_rel_json.clone()),
							None,
							exact_name.clone(),
							None,
							violation.detail,
							now,
						)
						.await
						.map_err(|e| e.to_string())?;
					}
				}
			}
		}
	}
	transfer_plan_exclusion::Entity::update_many()
		.col_expr(
			transfer_plan_exclusion::Column::State,
			Expr::value("active"),
		)
		.col_expr(transfer_plan_exclusion::Column::UpdatedAt, Expr::value(now))
		.filter(transfer_plan_exclusion::Column::AttemptId.eq(attempt_id))
		.filter(transfer_plan_exclusion::Column::State.eq("staged"))
		.exec(&txn)
		.await
		.map_err(|e| e.to_string())?;
	txn.commit().await.map_err(|e| e.to_string())?;

	// Promote staged child directories in bounded chunks of PROMOTE_BATCH_SIZE.
	loop {
		let txn = db.begin().await.map_err(|e| e.to_string())?;
		let staged_dirs = transfer_plan_pending_dir::Entity::find()
			.filter(transfer_plan_pending_dir::Column::DiscoveredByAttemptId.eq(attempt_id))
			.filter(transfer_plan_pending_dir::Column::Status.eq(PendingDirStatus::Staged.as_str()))
			.order_by_asc(transfer_plan_pending_dir::Column::Id)
			.limit(PROMOTE_BATCH_SIZE)
			.all(&txn)
			.await
			.map_err(|e| e.to_string())?;
		if staged_dirs.is_empty() {
			txn.commit().await.map_err(|e| e.to_string())?;
			break;
		}
		let mut ids = Vec::with_capacity(staged_dirs.len());
		for staged in staged_dirs {
			ids.push(staged.id);
			let existing = transfer_plan_pending_dir::Entity::find()
				.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
				.filter(transfer_plan_pending_dir::Column::RootId.eq(staged.root_id))
				.filter(transfer_plan_pending_dir::Column::DirRelKey.eq(&staged.dir_rel_key))
				.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE))
				.one(&txn)
				.await
				.map_err(|e| e.to_string())?;
			if let Some(existing) = existing {
				if existing.status == PendingDirStatus::StalePriorPass.as_str() {
					let mut active: transfer_plan_pending_dir::ActiveModel = existing.into();
					active.status = Set(PendingDirStatus::Pending.as_str().to_string());
					active.plan_pass = Set(attempt.plan_pass);
					active.retry_count = Set(0);
					active.active_attempt_id = Set(None);
					active.last_error_code = Set(None);
					active.last_error_message = Set(None);
					active.updated_at = Set(now);
					active.update(&txn).await.map_err(|e| e.to_string())?;
				}
			} else {
				transfer_plan_pending_dir::ActiveModel {
					uuid: Set(Uuid::now_v7()),
					plan_id: Set(plan_id),
					root_id: Set(staged.root_id),
					discovered_by_attempt_id: Set(Some(attempt_id)),
					queue_slot: Set(QUEUE_SLOT_ACTIVE),
					dir_rel_json: Set(staged.dir_rel_json),
					dir_rel_key: Set(staged.dir_rel_key),
					dest_rel_json: Set(staged.dest_rel_json),
					dest_rel_key: Set(staged.dest_rel_key),
					depth: Set(staged.depth),
					status: Set(PendingDirStatus::Pending.as_str().to_string()),
					plan_pass: Set(attempt.plan_pass),
					retry_count: Set(0),
					active_attempt_id: Set(None),
					completed_attempt_id: Set(None),
					last_directory_binding: Set(None),
					last_error_code: Set(None),
					last_error_message: Set(None),
					created_at: Set(now),
					updated_at: Set(now),
					completed_at: Set(None),
					..Default::default()
				}
				.insert(&txn)
				.await
				.map_err(|e| e.to_string())?;
			}
		}
		transfer_plan_pending_dir::Entity::delete_many()
			.filter(transfer_plan_pending_dir::Column::Id.is_in(ids))
			.exec(&txn)
			.await
			.map_err(|e| e.to_string())?;
		txn.commit().await.map_err(|e| e.to_string())?;
	}

	// Promote staged entries in bounded chunks of PROMOTE_BATCH_SIZE with
	// destination validation and collision checks.
	loop {
		let chunk = transfer_plan_entry::Entity::find()
			.filter(transfer_plan_entry::Column::PlanId.eq(plan_id))
			.filter(transfer_plan_entry::Column::AttemptId.eq(attempt_id))
			.filter(transfer_plan_entry::Column::State.eq(TransferPlanEntryState::Staged.as_str()))
			.order_by_asc(transfer_plan_entry::Column::Id)
			.limit(PROMOTE_BATCH_SIZE)
			.all(db)
			.await
			.map_err(|e| e.to_string())?;
		if chunk.is_empty() {
			break;
		}
		promote_entry_chunk(db, plan_id, destination_root, policy, chunk).await?;
	}

	// Finalize attempt and pending_dir.
	let txn = db.begin().await.map_err(|e| e.to_string())?;
	let finished = Utc::now();
	transfer_plan_attempt::Entity::update_many()
		.col_expr(
			transfer_plan_attempt::Column::Status,
			Expr::value(AttemptStatus::Completed.as_str()),
		)
		.col_expr(
			transfer_plan_attempt::Column::FinishedAt,
			Expr::value(finished),
		)
		.col_expr(
			transfer_plan_attempt::Column::UpdatedAt,
			Expr::value(finished),
		)
		.filter(transfer_plan_attempt::Column::Uuid.eq(attempt_id))
		.exec(&txn)
		.await
		.map_err(|e| e.to_string())?;

	let dir_status = if attempt.incomplete {
		PendingDirStatus::Incomplete
	} else {
		PendingDirStatus::Completed
	};
	transfer_plan_pending_dir::Entity::update_many()
		.col_expr(
			transfer_plan_pending_dir::Column::Status,
			Expr::value(dir_status.as_str()),
		)
		.col_expr(
			transfer_plan_pending_dir::Column::ActiveAttemptId,
			Expr::value(Option::<Uuid>::None),
		)
		.col_expr(
			transfer_plan_pending_dir::Column::CompletedAttemptId,
			Expr::value(Some(attempt_id)),
		)
		.col_expr(
			transfer_plan_pending_dir::Column::LastDirectoryBinding,
			Expr::value(attempt.observed_directory_binding.clone()),
		)
		.col_expr(
			transfer_plan_pending_dir::Column::CompletedAt,
			Expr::value(finished),
		)
		.col_expr(
			transfer_plan_pending_dir::Column::UpdatedAt,
			Expr::value(finished),
		)
		.filter(transfer_plan_pending_dir::Column::Uuid.eq(attempt.pending_dir_id))
		.exec(&txn)
		.await
		.map_err(|e| e.to_string())?;

	txn.commit().await.map_err(|e| e.to_string())?;
	Ok(())
}

async fn reconcile_prior_pass_entries_for_dir(
	db: &DatabaseConnection,
	attempt: &transfer_plan_attempt::Model,
) -> Result<(), DbErr> {
	let now = Utc::now();
	let mut after_id = 0i64;
	loop {
		let prior_batch = transfer_plan_entry::Entity::find()
			.filter(transfer_plan_entry::Column::PlanId.eq(attempt.plan_id))
			.filter(transfer_plan_entry::Column::RootId.eq(attempt.root_id))
			.filter(transfer_plan_entry::Column::ParentRelKey.eq(&attempt.dir_rel_key))
			.filter(transfer_plan_entry::Column::AttemptId.ne(attempt.uuid))
			.filter(transfer_plan_entry::Column::State.is_in([
				TransferPlanEntryState::Planned.as_str(),
				TransferPlanEntryState::Conflicted.as_str(),
			]))
			.filter(transfer_plan_entry::Column::Id.gt(after_id))
			.order_by_asc(transfer_plan_entry::Column::Id)
			.limit(PROMOTE_BATCH_SIZE)
			.all(db)
			.await?;
		if prior_batch.is_empty() {
			break;
		}
		after_id = prior_batch.last().map(|r| r.id).unwrap_or(after_id);
		let keys: Vec<String> = prior_batch
			.iter()
			.map(|r| r.source_rel_key.clone())
			.collect();
		let new_matches = transfer_plan_entry::Entity::find()
			.filter(transfer_plan_entry::Column::AttemptId.eq(attempt.uuid))
			.filter(transfer_plan_entry::Column::SourceRelKey.is_in(keys))
			.all(db)
			.await?;
		let mut new_by_key: HashMap<String, transfer_plan_entry::Model> = new_matches
			.into_iter()
			.map(|m| (m.source_rel_key.clone(), m))
			.collect();

		let txn = db.begin().await?;
		for old in prior_batch {
			if let Some(new_row) = new_by_key.remove(&old.source_rel_key) {
				let changed = old.kind != new_row.kind
					|| old.size != new_row.size
					|| old.modified_seconds != new_row.modified_seconds
					|| old.modified_nanoseconds != new_row.modified_nanoseconds
					|| old.observed_object_hint != new_row.observed_object_hint;
				if changed {
					transfer_plan_entry::Entity::update_many()
						.col_expr(
							transfer_plan_entry::Column::MetadataChanged,
							Expr::value(true),
						)
						.filter(transfer_plan_entry::Column::Id.eq(new_row.id))
						.exec(&txn)
						.await?;
				}
				if old.kind == TransferPlanEntryKind::Directory.as_str()
					&& new_row.kind != TransferPlanEntryKind::Directory.as_str()
				{
					supersede_descendants_in_txn(
						&txn,
						attempt.plan_id,
						attempt.root_id,
						&old.source_rel_key,
						Some(attempt.plan_pass - 1),
						now,
					)
					.await?;
				}
			} else if old.kind == TransferPlanEntryKind::Directory.as_str() {
				supersede_descendants_in_txn(
					&txn,
					attempt.plan_id,
					attempt.root_id,
					&old.source_rel_key,
					Some(attempt.plan_pass - 1),
					now,
				)
				.await?;
			}

			transfer_plan_entry::Entity::update_many()
				.col_expr(
					transfer_plan_entry::Column::State,
					Expr::value(TransferPlanEntryState::Superseded.as_str()),
				)
				.col_expr(transfer_plan_entry::Column::UpdatedAt, Expr::value(now))
				.filter(transfer_plan_entry::Column::Id.eq(old.id))
				.exec(&txn)
				.await?;
		}
		txn.commit().await?;
	}
	Ok(())
}

async fn supersede_descendants_in_txn(
	txn: &impl ConnectionTrait,
	plan_id: Uuid,
	root_id: Uuid,
	dir_key: &str,
	max_plan_pass: Option<i64>,
	now: DateTime<Utc>,
) -> Result<(), DbErr> {
	let lower = format!("{dir_key}/");
	let upper = format!("{dir_key}0");
	let mut entry_upd = transfer_plan_entry::Entity::update_many()
		.col_expr(
			transfer_plan_entry::Column::State,
			Expr::value(TransferPlanEntryState::Superseded.as_str()),
		)
		.col_expr(transfer_plan_entry::Column::UpdatedAt, Expr::value(now))
		.filter(transfer_plan_entry::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_entry::Column::RootId.eq(root_id))
		.filter(transfer_plan_entry::Column::SourceRelKey.gte(lower.clone()))
		.filter(transfer_plan_entry::Column::SourceRelKey.lt(upper.clone()))
		.filter(transfer_plan_entry::Column::State.is_in([
			TransferPlanEntryState::Planned.as_str(),
			TransferPlanEntryState::Conflicted.as_str(),
		]));
	if let Some(max_pass) = max_plan_pass {
		entry_upd = entry_upd.filter(transfer_plan_entry::Column::PlanPass.lte(max_pass));
	}
	entry_upd.exec(txn).await?;

	let mut dir_upd = transfer_plan_pending_dir::Entity::update_many()
		.col_expr(
			transfer_plan_pending_dir::Column::Status,
			Expr::value(PendingDirStatus::Superseded.as_str()),
		)
		.col_expr(
			transfer_plan_pending_dir::Column::UpdatedAt,
			Expr::value(now),
		)
		.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_pending_dir::Column::RootId.eq(root_id))
		.filter(transfer_plan_pending_dir::Column::DirRelKey.gte(lower))
		.filter(transfer_plan_pending_dir::Column::DirRelKey.lt(upper))
		.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE));
	if let Some(max_pass) = max_plan_pass {
		dir_upd = dir_upd.filter(transfer_plan_pending_dir::Column::PlanPass.lte(max_pass));
	}
	dir_upd.exec(txn).await?;
	Ok(())
}

async fn promote_entry_chunk(
	db: &DatabaseConnection,
	plan_id: Uuid,
	destination_root: &Path,
	policy: &TransferPlanPolicy,
	chunk: Vec<transfer_plan_entry::Model>,
) -> Result<(), String> {
	let profile = policy.destination_profile;
	let mut key_lookup: HashSet<String> = HashSet::with_capacity(chunk.len() * 2);
	let mut parsed_dests: Vec<Vec<String>> = Vec::with_capacity(chunk.len());
	let mut parsed_sources: Vec<Vec<String>> = Vec::with_capacity(chunk.len());
	let mut by_parent: HashMap<Vec<String>, Vec<(usize, String, bool)>> = HashMap::new();

	for (idx, entry) in chunk.iter().enumerate() {
		let dest_segs: Vec<String> = serde_json::from_str(&entry.dest_rel_json).unwrap_or_default();
		let src_segs: Vec<String> =
			serde_json::from_str(&entry.source_rel_json).unwrap_or_default();
		let portable = PortableRelPath::from_validated_segments(dest_segs.clone());
		key_lookup.insert(entry_match_key(entry, profile).to_string());
		for anc in portable.ancestor_folded_keys() {
			if profile == DestinationPlatformProfile::PortableStrict {
				key_lookup.insert(anc);
			}
		}
		if profile == DestinationPlatformProfile::PosixExact {
			let mut prefix = String::new();
			for seg in dest_segs.iter().take(dest_segs.len().saturating_sub(1)) {
				if !prefix.is_empty() {
					prefix.push('/');
				}
				prefix.push_str(seg);
				key_lookup.insert(prefix.clone());
			}
		}
		let parent_segs = if dest_segs.len() <= 1 {
			Vec::new()
		} else {
			dest_segs[..dest_segs.len() - 1].to_vec()
		};
		let leaf = dest_segs.last().cloned().unwrap_or_default();
		let is_dir = entry.kind == TransferPlanEntryKind::Directory.as_str();
		if !leaf.is_empty() {
			by_parent
				.entry(parent_segs)
				.or_default()
				.push((idx, leaf, is_dir));
		}
		parsed_dests.push(dest_segs);
		parsed_sources.push(src_segs);
	}

	// Probe existing destination directory entries off the async runtime.
	let mut disk_hits: HashMap<usize, Vec<mapping::ExistingDestinationMatch>> = HashMap::new();
	if !by_parent.is_empty() {
		let dest_root_owned = destination_root.to_path_buf();
		let probes: Vec<(Vec<String>, Vec<(usize, String, bool)>)> =
			by_parent.into_iter().collect();
		let resolved = tokio::task::spawn_blocking(move || {
			let mut all = Vec::new();
			for (parent_segs, items) in probes {
				let query: Vec<(String, bool)> =
					items.iter().map(|(_, n, d)| (n.clone(), *d)).collect();
				let hits = probe_existing_destination_batch(
					&dest_root_owned,
					&parent_segs,
					&query,
					profile,
				)?;
				for (local_idx, m) in hits {
					all.push((items[local_idx].0, m));
				}
			}
			Ok::<_, String>(all)
		})
		.await
		.map_err(|e| format!("destination probe panicked: {e}"))??;
		for (entry_idx, m) in resolved {
			disk_hits.entry(entry_idx).or_default().push(m);
		}
	}

	let txn = db.begin().await.map_err(|e| e.to_string())?;
	let lookup_vec: Vec<String> = key_lookup.into_iter().collect();
	let existing_rows = if lookup_vec.is_empty() {
		Vec::new()
	} else {
		let mut q = transfer_plan_entry::Entity::find()
			.filter(transfer_plan_entry::Column::PlanId.eq(plan_id))
			.filter(transfer_plan_entry::Column::State.is_in([
				TransferPlanEntryState::Planned.as_str(),
				TransferPlanEntryState::Conflicted.as_str(),
			]));
		q = match profile {
			DestinationPlatformProfile::PortableStrict => {
				q.filter(transfer_plan_entry::Column::DestFoldedKey.is_in(lookup_vec))
			}
			DestinationPlatformProfile::PosixExact => {
				q.filter(transfer_plan_entry::Column::DestRelKey.is_in(lookup_vec))
			}
		};
		q.all(&txn).await.map_err(|e| e.to_string())?
	};

	let mut existing_by_key: HashMap<String, Vec<transfer_plan_entry::Model>> = HashMap::new();
	for row in existing_rows {
		existing_by_key
			.entry(entry_match_key(&row, profile).to_string())
			.or_default()
			.push(row);
	}

	let now = Utc::now();
	let mut seen_in_chunk: HashMap<String, usize> = HashMap::new();
	let mut chunk_conflicted = vec![false; chunk.len()];
	let mut existing_to_conflicted: HashSet<i64> = HashSet::new();

	for (idx, entry) in chunk.iter().enumerate() {
		let dest_segs = &parsed_dests[idx];
		let src_segs = &parsed_sources[idx];
		let match_key = entry_match_key(entry, profile).to_string();

		// 1. Validate portable destination segment names.
		for violation in validate_destination_segments(dest_segs, profile) {
			chunk_conflicted[idx] = true;
			let conflict_key = format!(
				"name:{}:{}:{}",
				violation.kind.as_str(),
				entry.uuid,
				violation.segment
			);
			upsert_conflict(
				&txn,
				plan_id,
				conflict_key,
				violation.kind,
				Some(entry.uuid),
				None,
				&entry.dest_rel_json,
				&entry.dest_rel_key,
				&entry.dest_folded_key,
				Some(entry.source_rel_json.clone()),
				None,
				entry.source_name.clone(),
				None,
				violation.detail,
				now,
			)
			.await
			.map_err(|e| e.to_string())?;
		}

		// 2. Existing entries on destination disk.
		if let Some(matches) = disk_hits.get(&idx) {
			for m in matches {
				chunk_conflicted[idx] = true;
				let conflict_key = format!(
					"disk:{}:{}:{}",
					m.conflict_kind.as_str(),
					entry.uuid,
					m.existing_name
				);
				let detail = if m.is_symlink {
					format!(
						"destination path already holds a symlink '{}'",
						m.existing_name
					)
				} else if m.is_dir {
					format!("destination directory '{}' already exists", m.existing_name)
				} else {
					format!("destination file '{}' already exists", m.existing_name)
				};
				upsert_conflict(
					&txn,
					plan_id,
					conflict_key,
					m.conflict_kind,
					Some(entry.uuid),
					None,
					&entry.dest_rel_json,
					&entry.dest_rel_key,
					&entry.dest_folded_key,
					Some(entry.source_rel_json.clone()),
					None,
					entry.source_name.clone(),
					Some(m.existing_name.clone()),
					detail,
					now,
				)
				.await
				.map_err(|e| e.to_string())?;
			}
		}

		// 3. Ancestor path in plan is a File where this entry needs a Directory.
		let ancestor_keys = if profile == DestinationPlatformProfile::PortableStrict {
			PortableRelPath::from_validated_segments(dest_segs.clone()).ancestor_folded_keys()
		} else {
			let mut out = Vec::new();
			let mut prefix = String::new();
			for seg in dest_segs.iter().take(dest_segs.len().saturating_sub(1)) {
				if !prefix.is_empty() {
					prefix.push('/');
				}
				prefix.push_str(seg);
				out.push(prefix.clone());
			}
			out
		};
		for anc_key in &ancestor_keys {
			if let Some(holders) = existing_by_key.get(anc_key) {
				for holder in holders {
					if holder.kind == TransferPlanEntryKind::File.as_str() {
						chunk_conflicted[idx] = true;
						existing_to_conflicted.insert(holder.id);
						let conflict_key = pair_conflict_key(
							TransferConflictKind::FileVsDirectory,
							holder.uuid,
							entry.uuid,
						);
						upsert_conflict(
							&txn,
							plan_id,
							conflict_key,
							TransferConflictKind::FileVsDirectory,
							Some(holder.uuid),
							Some(entry.uuid),
							&holder.dest_rel_json,
							&holder.dest_rel_key,
							&holder.dest_folded_key,
							Some(holder.source_rel_json.clone()),
							Some(entry.source_rel_json.clone()),
							holder.source_name.clone(),
							Some(entry.source_name.clone()),
							"ancestor destination segment is already claimed by a file".to_string(),
							now,
						)
						.await
						.map_err(|e| e.to_string())?;
					}
				}
			}
		}

		// 4. If this entry is a File, ensure no existing planned descendant sits under it.
		if entry.kind == TransferPlanEntryKind::File.as_str() && !match_key.is_empty() {
			let lower = format!("{match_key}/");
			let upper = format!("{match_key}0");
			let mut desc_q = transfer_plan_entry::Entity::find()
				.filter(transfer_plan_entry::Column::PlanId.eq(plan_id))
				.filter(transfer_plan_entry::Column::State.is_in([
					TransferPlanEntryState::Planned.as_str(),
					TransferPlanEntryState::Conflicted.as_str(),
				]));
			desc_q = match profile {
				DestinationPlatformProfile::PortableStrict => desc_q
					.filter(transfer_plan_entry::Column::DestFoldedKey.gte(lower))
					.filter(transfer_plan_entry::Column::DestFoldedKey.lt(upper)),
				DestinationPlatformProfile::PosixExact => desc_q
					.filter(transfer_plan_entry::Column::DestRelKey.gte(lower))
					.filter(transfer_plan_entry::Column::DestRelKey.lt(upper)),
			};
			if let Some(desc) = desc_q.one(&txn).await.map_err(|e| e.to_string())? {
				chunk_conflicted[idx] = true;
				existing_to_conflicted.insert(desc.id);
				let conflict_key =
					pair_conflict_key(TransferConflictKind::FileVsDirectory, entry.uuid, desc.uuid);
				upsert_conflict(
					&txn,
					plan_id,
					conflict_key,
					TransferConflictKind::FileVsDirectory,
					Some(entry.uuid),
					Some(desc.uuid),
					&entry.dest_rel_json,
					&entry.dest_rel_key,
					&entry.dest_folded_key,
					Some(entry.source_rel_json.clone()),
					Some(desc.source_rel_json.clone()),
					entry.source_name.clone(),
					Some(desc.source_name.clone()),
					"destination path conflicts with descendant directory entries".to_string(),
					now,
				)
				.await
				.map_err(|e| e.to_string())?;
			}
		}

		// 5. Same-key collisions against existing DB entries.
		if !match_key.is_empty() {
			if let Some(holders) = existing_by_key.get(&match_key) {
				for holder in holders {
					if holder.uuid == entry.uuid {
						continue;
					}
					chunk_conflicted[idx] = true;
					existing_to_conflicted.insert(holder.id);
					let kind = classify_pair_conflict(
						&holder.kind,
						&holder.dest_rel_key,
						&holder.dest_nfc_key,
						&entry.kind,
						&entry.dest_rel_key,
						&entry.dest_nfc_key,
					);
					let conflict_key = pair_conflict_key(kind, holder.uuid, entry.uuid);
					let detail =
						describe_pair_conflict(kind, &holder.dest_rel_key, &entry.dest_rel_key);
					upsert_conflict(
						&txn,
						plan_id,
						conflict_key,
						kind,
						Some(holder.uuid),
						Some(entry.uuid),
						&entry.dest_rel_json,
						&entry.dest_rel_key,
						&entry.dest_folded_key,
						Some(holder.source_rel_json.clone()),
						Some(entry.source_rel_json.clone()),
						holder.source_name.clone(),
						Some(entry.source_name.clone()),
						detail,
						now,
					)
					.await
					.map_err(|e| e.to_string())?;
				}
			}

			// 6. Intra-chunk collisions.
			if let Some(&first_idx) = seen_in_chunk.get(&match_key) {
				let first = &chunk[first_idx];
				chunk_conflicted[first_idx] = true;
				chunk_conflicted[idx] = true;
				let kind = classify_pair_conflict(
					&first.kind,
					&first.dest_rel_key,
					&first.dest_nfc_key,
					&entry.kind,
					&entry.dest_rel_key,
					&entry.dest_nfc_key,
				);
				let conflict_key = pair_conflict_key(kind, first.uuid, entry.uuid);
				let detail = describe_pair_conflict(kind, &first.dest_rel_key, &entry.dest_rel_key);
				upsert_conflict(
					&txn,
					plan_id,
					conflict_key,
					kind,
					Some(first.uuid),
					Some(entry.uuid),
					&entry.dest_rel_json,
					&entry.dest_rel_key,
					&entry.dest_folded_key,
					Some(first.source_rel_json.clone()),
					Some(entry.source_rel_json.clone()),
					first.source_name.clone(),
					Some(entry.source_name.clone()),
					detail,
					now,
				)
				.await
				.map_err(|e| e.to_string())?;
			} else {
				seen_in_chunk.insert(match_key.clone(), idx);
			}
		}
		let _ = src_segs;
	}

	// Update existing entries newly involved in a collision.
	if !existing_to_conflicted.is_empty() {
		let ids: Vec<i64> = existing_to_conflicted.into_iter().collect();
		transfer_plan_entry::Entity::update_many()
			.col_expr(
				transfer_plan_entry::Column::State,
				Expr::value(TransferPlanEntryState::Conflicted.as_str()),
			)
			.col_expr(transfer_plan_entry::Column::UpdatedAt, Expr::value(now))
			.filter(transfer_plan_entry::Column::Id.is_in(ids))
			.exec(&txn)
			.await
			.map_err(|e| e.to_string())?;
	}

	let mut planned_ids = Vec::new();
	let mut conflicted_ids = Vec::new();
	for (idx, entry) in chunk.iter().enumerate() {
		if chunk_conflicted[idx] {
			conflicted_ids.push(entry.id);
		} else {
			planned_ids.push(entry.id);
		}
	}
	if !planned_ids.is_empty() {
		transfer_plan_entry::Entity::update_many()
			.col_expr(
				transfer_plan_entry::Column::State,
				Expr::value(TransferPlanEntryState::Planned.as_str()),
			)
			.col_expr(transfer_plan_entry::Column::UpdatedAt, Expr::value(now))
			.filter(transfer_plan_entry::Column::Id.is_in(planned_ids))
			.exec(&txn)
			.await
			.map_err(|e| e.to_string())?;
	}
	if !conflicted_ids.is_empty() {
		transfer_plan_entry::Entity::update_many()
			.col_expr(
				transfer_plan_entry::Column::State,
				Expr::value(TransferPlanEntryState::Conflicted.as_str()),
			)
			.col_expr(transfer_plan_entry::Column::UpdatedAt, Expr::value(now))
			.filter(transfer_plan_entry::Column::Id.is_in(conflicted_ids))
			.exec(&txn)
			.await
			.map_err(|e| e.to_string())?;
	}

	txn.commit().await.map_err(|e| e.to_string())?;
	Ok(())
}

fn entry_match_key(
	entry: &transfer_plan_entry::Model,
	profile: DestinationPlatformProfile,
) -> &str {
	match profile {
		DestinationPlatformProfile::PortableStrict => &entry.dest_folded_key,
		DestinationPlatformProfile::PosixExact => &entry.dest_rel_key,
	}
}

fn pair_conflict_key(kind: TransferConflictKind, a: Uuid, b: Uuid) -> String {
	let (first, second) = if a <= b { (a, b) } else { (b, a) };
	format!("pair:{}:{}:{}", kind.as_str(), first, second)
}

fn describe_pair_conflict(
	kind: TransferConflictKind,
	first_dest: &str,
	second_dest: &str,
) -> String {
	match kind {
		TransferConflictKind::FileVsDirectory => {
			format!("file vs directory collision at '{first_dest}' / '{second_dest}'")
		}
		TransferConflictKind::DuplicateDestinationPath => {
			format!("multiple source items map to identical destination path '{second_dest}'")
		}
		TransferConflictKind::UnicodeNormalizationCollision => {
			format!("Unicode normalization equivalence collision between '{first_dest}' and '{second_dest}'")
		}
		TransferConflictKind::CaseInsensitiveCollision => {
			format!(
				"case-insensitive destination collision between '{first_dest}' and '{second_dest}'"
			)
		}
		_ => format!("destination conflict between '{first_dest}' and '{second_dest}'"),
	}
}

#[allow(clippy::too_many_arguments)]
async fn upsert_conflict(
	txn: &impl ConnectionTrait,
	plan_id: Uuid,
	conflict_key: String,
	kind: TransferConflictKind,
	primary_entry_id: Option<Uuid>,
	conflicting_entry_id: Option<Uuid>,
	dest_rel_json: &str,
	dest_rel_key: &str,
	dest_folded_key: &str,
	source_rel_primary_json: Option<String>,
	source_rel_conflicting_json: Option<String>,
	original_name: String,
	conflicting_name: Option<String>,
	detail: String,
	now: DateTime<Utc>,
) -> Result<(), DbErr> {
	transfer_plan_conflict::ActiveModel {
		uuid: Set(Uuid::now_v7()),
		plan_id: Set(plan_id),
		conflict_key: Set(conflict_key),
		conflict_kind: Set(kind.as_str().to_string()),
		primary_entry_id: Set(primary_entry_id),
		conflicting_entry_id: Set(conflicting_entry_id),
		dest_rel_json: Set(dest_rel_json.to_string()),
		dest_rel_key: Set(dest_rel_key.to_string()),
		dest_folded_key: Set(dest_folded_key.to_string()),
		source_rel_primary_json: Set(source_rel_primary_json),
		source_rel_conflicting_json: Set(source_rel_conflicting_json),
		original_name: Set(original_name),
		conflicting_name: Set(conflicting_name),
		resolved: Set(false),
		detail: Set(detail),
		created_at: Set(now),
		updated_at: Set(now),
		..Default::default()
	}
	.insert(txn)
	.await
	.or_else(|err| {
		// Unique constraint on `(plan_id, conflict_key)` makes recovery idempotent.
		if is_unique_violation(&err) {
			Ok(transfer_plan_conflict::Model {
				id: 0,
				uuid: Uuid::nil(),
				plan_id,
				conflict_key: String::new(),
				conflict_kind: String::new(),
				primary_entry_id: None,
				conflicting_entry_id: None,
				dest_rel_json: String::new(),
				dest_rel_key: String::new(),
				dest_folded_key: String::new(),
				source_rel_primary_json: None,
				source_rel_conflicting_json: None,
				original_name: String::new(),
				conflicting_name: None,
				resolved: false,
				detail: String::new(),
				created_at: now,
				updated_at: now,
			})
		} else {
			Err(err)
		}
	})?;
	Ok(())
}

fn is_unique_violation(err: &DbErr) -> bool {
	let text = err.to_string();
	text.contains("UNIQUE constraint failed") || text.contains("2067")
}

pub(crate) async fn invalidate_attempt(
	db: &DatabaseConnection,
	pending_dir_id: Uuid,
	attempt_id: Uuid,
	attempt_status: AttemptStatus,
	dir_status: PendingDirStatus,
	increment_retry: bool,
	error_code: Option<&str>,
	error_message: Option<&str>,
) -> Result<(), DbErr> {
	let txn = db.begin().await?;
	invalidate_attempt_in_txn(
		&txn,
		pending_dir_id,
		attempt_id,
		attempt_status,
		dir_status,
		increment_retry,
		error_code,
		error_message,
	)
	.await?;
	txn.commit().await
}

#[allow(clippy::too_many_arguments)]
async fn invalidate_attempt_in_txn(
	txn: &impl ConnectionTrait,
	pending_dir_id: Uuid,
	attempt_id: Uuid,
	attempt_status: AttemptStatus,
	dir_status: PendingDirStatus,
	increment_retry: bool,
	error_code: Option<&str>,
	error_message: Option<&str>,
) -> Result<(), DbErr> {
	let now = Utc::now();
	transfer_plan_attempt::Entity::update_many()
		.col_expr(
			transfer_plan_attempt::Column::Status,
			Expr::value(attempt_status.as_str()),
		)
		.col_expr(
			transfer_plan_attempt::Column::ErrorCode,
			Expr::value(error_code.map(str::to_string)),
		)
		.col_expr(
			transfer_plan_attempt::Column::ErrorMessage,
			Expr::value(error_message.map(str::to_string)),
		)
		.col_expr(transfer_plan_attempt::Column::FinishedAt, Expr::value(now))
		.col_expr(transfer_plan_attempt::Column::UpdatedAt, Expr::value(now))
		.filter(transfer_plan_attempt::Column::Uuid.eq(attempt_id))
		.exec(txn)
		.await?;

	// Remove unpromoted staged observations so invalidated attempts can never
	// merge with future attempts.
	transfer_plan_entry::Entity::delete_many()
		.filter(transfer_plan_entry::Column::AttemptId.eq(attempt_id))
		.filter(transfer_plan_entry::Column::State.eq(TransferPlanEntryState::Staged.as_str()))
		.exec(txn)
		.await?;

	transfer_plan_pending_dir::Entity::delete_many()
		.filter(transfer_plan_pending_dir::Column::DiscoveredByAttemptId.eq(attempt_id))
		.filter(transfer_plan_pending_dir::Column::Status.eq(PendingDirStatus::Staged.as_str()))
		.exec(txn)
		.await?;

	transfer_plan_exclusion::Entity::delete_many()
		.filter(transfer_plan_exclusion::Column::AttemptId.eq(attempt_id))
		.filter(transfer_plan_exclusion::Column::State.eq("staged"))
		.exec(txn)
		.await?;

	if let Some(dir) = transfer_plan_pending_dir::Entity::find()
		.filter(transfer_plan_pending_dir::Column::Uuid.eq(pending_dir_id))
		.one(txn)
		.await?
	{
		let next_retry = if increment_retry {
			dir.retry_count + 1
		} else {
			dir.retry_count
		};
		let mut active: transfer_plan_pending_dir::ActiveModel = dir.into();
		active.status = Set(dir_status.as_str().to_string());
		active.retry_count = Set(next_retry);
		active.active_attempt_id = Set(None);
		active.last_error_code = Set(error_code.map(str::to_string));
		active.last_error_message = Set(error_message.map(str::to_string));
		active.updated_at = Set(now);
		active.update(txn).await?;
	}
	Ok(())
}

pub(crate) async fn record_directory_open_issue(
	db: &DatabaseConnection,
	plan_id: Uuid,
	root_id: Uuid,
	attempt_id: Uuid,
	plan_pass: i64,
	dir_rel_json: &str,
	dir_rel_key: &str,
	reason: ExclusionReason,
	detail: Option<String>,
) -> Result<(), DbErr> {
	let now = Utc::now();
	let segs: Vec<String> = serde_json::from_str(dir_rel_json).unwrap_or_default();
	let txn = db.begin().await?;
	supersede_descendants_in_txn(&txn, plan_id, root_id, dir_rel_key, None, now).await?;
	transfer_plan_entry::Entity::update_many()
		.col_expr(
			transfer_plan_entry::Column::State,
			Expr::value(TransferPlanEntryState::Superseded.as_str()),
		)
		.col_expr(transfer_plan_entry::Column::UpdatedAt, Expr::value(now))
		.filter(transfer_plan_entry::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_entry::Column::RootId.eq(root_id))
		.filter(transfer_plan_entry::Column::SourceRelKey.eq(dir_rel_key))
		.filter(transfer_plan_entry::Column::State.is_in([
			TransferPlanEntryState::Planned.as_str(),
			TransferPlanEntryState::Conflicted.as_str(),
		]))
		.exec(&txn)
		.await?;
	transfer_plan_exclusion::ActiveModel {
		uuid: Set(Uuid::now_v7()),
		plan_id: Set(plan_id),
		root_id: Set(Some(root_id)),
		attempt_id: Set(Some(attempt_id)),
		plan_pass: Set(plan_pass),
		source_rel_json: Set(dir_rel_json.to_string()),
		source_rel_key: Set(dir_rel_key.to_string()),
		exact_name: Set(segs.last().cloned()),
		entry_kind: Set(Some("directory".to_string())),
		reason: Set(reason.as_str().to_string()),
		blocks_readiness: Set(true),
		resolved_by_user: Set(false),
		state: Set("active".to_string()),
		detail: Set(detail),
		created_at: Set(now),
		updated_at: Set(now),
		..Default::default()
	}
	.insert(&txn)
	.await?;
	txn.commit().await?;
	Ok(())
}

pub(crate) async fn finalize_pass_stale_dirs(
	db: &DatabaseConnection,
	plan_id: Uuid,
) -> Result<(), DbErr> {
	let now = Utc::now();
	loop {
		let stale = transfer_plan_pending_dir::Entity::find()
			.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
			.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE))
			.filter(
				transfer_plan_pending_dir::Column::Status
					.eq(PendingDirStatus::StalePriorPass.as_str()),
			)
			.order_by_asc(transfer_plan_pending_dir::Column::Id)
			.limit(PROMOTE_BATCH_SIZE)
			.all(db)
			.await?;
		if stale.is_empty() {
			break;
		}
		let txn = db.begin().await?;
		for dir in stale {
			let dir_pass = dir.plan_pass;
			supersede_descendants_in_txn(
				&txn,
				plan_id,
				dir.root_id,
				&dir.dir_rel_key,
				Some(dir_pass),
				now,
			)
			.await?;
			transfer_plan_entry::Entity::update_many()
				.col_expr(
					transfer_plan_entry::Column::State,
					Expr::value(TransferPlanEntryState::Superseded.as_str()),
				)
				.col_expr(transfer_plan_entry::Column::UpdatedAt, Expr::value(now))
				.filter(transfer_plan_entry::Column::PlanId.eq(plan_id))
				.filter(transfer_plan_entry::Column::RootId.eq(dir.root_id))
				.filter(transfer_plan_entry::Column::SourceRelKey.eq(&dir.dir_rel_key))
				.filter(transfer_plan_entry::Column::PlanPass.lte(dir_pass))
				.filter(transfer_plan_entry::Column::State.is_in([
					TransferPlanEntryState::Planned.as_str(),
					TransferPlanEntryState::Conflicted.as_str(),
				]))
				.exec(&txn)
				.await?;
			let mut active: transfer_plan_pending_dir::ActiveModel = dir.into();
			active.status = Set(PendingDirStatus::Superseded.as_str().to_string());
			active.updated_at = Set(now);
			active.update(&txn).await?;
		}
		txn.commit().await?;
	}
	Ok(())
}

pub(crate) async fn reconcile_conflicts_after_changes(
	db: &DatabaseConnection,
	plan_id: Uuid,
	policy: &TransferPlanPolicy,
) -> Result<(), String> {
	let now = Utc::now();
	let mut after_id = 0i64;
	let mut affected_keys: HashSet<String> = HashSet::new();
	loop {
		let conflicts = transfer_plan_conflict::Entity::find()
			.filter(transfer_plan_conflict::Column::PlanId.eq(plan_id))
			.filter(transfer_plan_conflict::Column::Resolved.eq(false))
			.filter(transfer_plan_conflict::Column::Id.gt(after_id))
			.order_by_asc(transfer_plan_conflict::Column::Id)
			.limit(PROMOTE_BATCH_SIZE)
			.all(db)
			.await
			.map_err(|e| e.to_string())?;
		if conflicts.is_empty() {
			break;
		}
		after_id = conflicts.last().map(|c| c.id).unwrap_or(after_id);
		let mut entry_ids: HashSet<Uuid> = HashSet::new();
		for c in &conflicts {
			if let Some(id) = c.primary_entry_id {
				entry_ids.insert(id);
			}
			if let Some(id) = c.conflicting_entry_id {
				entry_ids.insert(id);
			}
		}
		let rows = if entry_ids.is_empty() {
			Vec::new()
		} else {
			transfer_plan_entry::Entity::find()
				.filter(
					transfer_plan_entry::Column::Uuid
						.is_in(entry_ids.into_iter().collect::<Vec<_>>()),
				)
				.all(db)
				.await
				.map_err(|e| e.to_string())?
		};
		let by_uuid: HashMap<Uuid, transfer_plan_entry::Model> =
			rows.into_iter().map(|r| (r.uuid, r)).collect();

		let user_exclusions = load_user_exclusions(db, plan_id)
			.await
			.map_err(|e| e.to_string())?;
		let txn = db.begin().await.map_err(|e| e.to_string())?;
		for conflict in conflicts {
			let primary_alive = if let Some(id) = conflict.primary_entry_id {
				by_uuid.get(&id).is_some_and(|e| {
					e.state == TransferPlanEntryState::Planned.as_str()
						|| e.state == TransferPlanEntryState::Conflicted.as_str()
				})
			} else if conflict.conflicting_entry_id.is_none() {
				// Conflicts synthesized from non-blocking UnsupportedName issues
				// stay active until excluded or superseded in a later pass.
				if let Some(src_json) = &conflict.source_rel_primary_json {
					let segs: Vec<String> = serde_json::from_str(src_json).unwrap_or_default();
					if mapping::is_excluded_by_prefix(&segs, &user_exclusions) {
						false
					} else {
						let key = join_segments(&segs);
						transfer_plan_exclusion::Entity::find()
							.filter(transfer_plan_exclusion::Column::PlanId.eq(plan_id))
							.filter(transfer_plan_exclusion::Column::SourceRelKey.eq(&key))
							.filter(
								transfer_plan_exclusion::Column::Reason
									.eq(ExclusionReason::UnsupportedName.as_str()),
							)
							.filter(transfer_plan_exclusion::Column::State.eq("active"))
							.filter(transfer_plan_exclusion::Column::ResolvedByUser.eq(false))
							.count(&txn)
							.await
							.map_err(|e| e.to_string())?
							> 0
					}
				} else {
					true
				}
			} else {
				true
			};
			let secondary_alive = conflict.conflicting_entry_id.is_none_or(|id| {
				by_uuid.get(&id).is_some_and(|e| {
					e.state == TransferPlanEntryState::Planned.as_str()
						|| e.state == TransferPlanEntryState::Conflicted.as_str()
				})
			});
			if !primary_alive || !secondary_alive {
				affected_keys.insert(conflict.dest_folded_key.clone());
				transfer_plan_conflict::Entity::delete_by_id(conflict.id)
					.exec(&txn)
					.await
					.map_err(|e| e.to_string())?;
			}
		}
		txn.commit().await.map_err(|e| e.to_string())?;
	}

	// Re-evaluate any previously conflicted entries whose conflict partner was removed.
	for key in affected_keys {
		let mut q = transfer_plan_entry::Entity::find()
			.filter(transfer_plan_entry::Column::PlanId.eq(plan_id))
			.filter(
				transfer_plan_entry::Column::State.eq(TransferPlanEntryState::Conflicted.as_str()),
			);
		q = match policy.destination_profile {
			DestinationPlatformProfile::PortableStrict => {
				q.filter(transfer_plan_entry::Column::DestFoldedKey.eq(&key))
			}
			DestinationPlatformProfile::PosixExact => {
				q.filter(transfer_plan_entry::Column::DestRelKey.eq(&key))
			}
		};
		let candidates = q.all(db).await.map_err(|e| e.to_string())?;
		if candidates.is_empty() {
			continue;
		}
		let txn = db.begin().await.map_err(|e| e.to_string())?;
		for entry in candidates {
			let remaining = transfer_plan_conflict::Entity::find()
				.filter(transfer_plan_conflict::Column::PlanId.eq(plan_id))
				.filter(transfer_plan_conflict::Column::Resolved.eq(false))
				.filter(
					sea_orm::Condition::any()
						.add(transfer_plan_conflict::Column::PrimaryEntryId.eq(entry.uuid))
						.add(transfer_plan_conflict::Column::ConflictingEntryId.eq(entry.uuid)),
				)
				.count(&txn)
				.await
				.map_err(|e| e.to_string())?;
			if remaining == 0 {
				transfer_plan_entry::Entity::update_many()
					.col_expr(
						transfer_plan_entry::Column::State,
						Expr::value(TransferPlanEntryState::Planned.as_str()),
					)
					.col_expr(transfer_plan_entry::Column::UpdatedAt, Expr::value(now))
					.filter(transfer_plan_entry::Column::Id.eq(entry.id))
					.exec(&txn)
					.await
					.map_err(|e| e.to_string())?;
			}
		}
		txn.commit().await.map_err(|e| e.to_string())?;
	}
	Ok(())
}

pub(crate) async fn exclude_path(
	db: &DatabaseConnection,
	plan_id: Uuid,
	source_segments: Vec<String>,
	reason_detail: Option<String>,
) -> Result<TransferPlanDetail, String> {
	validate_source_segments(&source_segments)?;
	let plan = get_plan_row(db, plan_id)
		.await
		.map_err(|e| e.to_string())?
		.ok_or_else(|| format!("transfer plan {plan_id} not found"))?;
	if TransferPlanStatus::parse(&plan.status) == TransferPlanStatus::Enumerating {
		return Err("cannot modify exclusions while enumeration is active".to_string());
	}
	if TransferPlanStatus::parse(&plan.status) == TransferPlanStatus::Cancelled {
		return Err("cannot modify exclusions on a cancelled transfer plan".to_string());
	}
	let policy: TransferPlanPolicy =
		serde_json::from_str(&plan.mapping_policy_json).unwrap_or_default();
	let key = join_segments(&source_segments);
	let now = Utc::now();

	let txn = db.begin().await.map_err(|e| e.to_string())?;
	transfer_plan_exclusion::ActiveModel {
		uuid: Set(Uuid::now_v7()),
		plan_id: Set(plan_id),
		root_id: Set(None),
		attempt_id: Set(None),
		plan_pass: Set(plan.current_pass),
		source_rel_json: Set(serde_json::to_string(&source_segments).unwrap_or_default()),
		source_rel_key: Set(key.clone()),
		exact_name: Set(source_segments.last().cloned()),
		entry_kind: Set(None),
		reason: Set(ExclusionReason::UserExcluded.as_str().to_string()),
		blocks_readiness: Set(false),
		resolved_by_user: Set(false),
		state: Set("active".to_string()),
		detail: Set(reason_detail),
		created_at: Set(now),
		updated_at: Set(now),
		..Default::default()
	}
	.insert(&txn)
	.await
	.map_err(|e| e.to_string())?;

	let lower = if key.is_empty() {
		String::new()
	} else {
		format!("{key}/")
	};
	let upper = if key.is_empty() {
		String::new()
	} else {
		format!("{key}0")
	};

	// Mark matching planned/conflicted entries excluded.
	let mut entry_upd = transfer_plan_entry::Entity::update_many()
		.col_expr(
			transfer_plan_entry::Column::State,
			Expr::value(TransferPlanEntryState::Excluded.as_str()),
		)
		.col_expr(transfer_plan_entry::Column::UpdatedAt, Expr::value(now))
		.filter(transfer_plan_entry::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_entry::Column::State.is_in([
			TransferPlanEntryState::Planned.as_str(),
			TransferPlanEntryState::Conflicted.as_str(),
		]));
	if !key.is_empty() {
		entry_upd = entry_upd.filter(
			sea_orm::Condition::any()
				.add(transfer_plan_entry::Column::SourceRelKey.eq(&key))
				.add(
					sea_orm::Condition::all()
						.add(transfer_plan_entry::Column::SourceRelKey.gte(lower.clone()))
						.add(transfer_plan_entry::Column::SourceRelKey.lt(upper.clone())),
				),
		);
	}
	entry_upd.exec(&txn).await.map_err(|e| e.to_string())?;

	// Mark matching pending/incomplete dirs excluded.
	let mut dir_upd = transfer_plan_pending_dir::Entity::update_many()
		.col_expr(
			transfer_plan_pending_dir::Column::Status,
			Expr::value(PendingDirStatus::Excluded.as_str()),
		)
		.col_expr(
			transfer_plan_pending_dir::Column::UpdatedAt,
			Expr::value(now),
		)
		.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE))
		.filter(transfer_plan_pending_dir::Column::Status.is_in([
			PendingDirStatus::Pending.as_str(),
			PendingDirStatus::Incomplete.as_str(),
		]));
	if !key.is_empty() {
		dir_upd = dir_upd.filter(
			sea_orm::Condition::any()
				.add(transfer_plan_pending_dir::Column::DirRelKey.eq(&key))
				.add(
					sea_orm::Condition::all()
						.add(transfer_plan_pending_dir::Column::DirRelKey.gte(lower.clone()))
						.add(transfer_plan_pending_dir::Column::DirRelKey.lt(upper.clone())),
				),
		);
	}
	dir_upd.exec(&txn).await.map_err(|e| e.to_string())?;

	// Resolve any active issue exclusions at or beneath the excluded path.
	let mut excl_upd = transfer_plan_exclusion::Entity::update_many()
		.col_expr(
			transfer_plan_exclusion::Column::ResolvedByUser,
			Expr::value(true),
		)
		.col_expr(transfer_plan_exclusion::Column::UpdatedAt, Expr::value(now))
		.filter(transfer_plan_exclusion::Column::PlanId.eq(plan_id))
		.filter(
			sea_orm::Condition::any()
				.add(transfer_plan_exclusion::Column::BlocksReadiness.eq(true))
				.add(
					transfer_plan_exclusion::Column::Reason
						.eq(ExclusionReason::UnsupportedName.as_str()),
				),
		);
	if !key.is_empty() {
		excl_upd = excl_upd.filter(
			sea_orm::Condition::any()
				.add(transfer_plan_exclusion::Column::SourceRelKey.eq(&key))
				.add(
					sea_orm::Condition::all()
						.add(transfer_plan_exclusion::Column::SourceRelKey.gte(lower))
						.add(transfer_plan_exclusion::Column::SourceRelKey.lt(upper)),
				),
		);
	}
	excl_upd.exec(&txn).await.map_err(|e| e.to_string())?;
	txn.commit().await.map_err(|e| e.to_string())?;

	reconcile_conflicts_after_changes(db, plan_id, &policy).await?;

	let txn = db.begin().await.map_err(|e| e.to_string())?;
	let counts = refresh_counts_in_txn(&txn, plan_id, None, None, None)
		.await
		.map_err(|e| e.to_string())?;
	if TransferPlanStatus::parse(&plan.status) != TransferPlanStatus::AwaitingAuthorization {
		let next_status = derive_settled_status(&counts);
		refresh_counts_in_txn(&txn, plan_id, Some(next_status), None, None)
			.await
			.map_err(|e| e.to_string())?;
	}
	txn.commit().await.map_err(|e| e.to_string())?;

	get_plan_detail(db, plan_id)
		.await
		.map_err(|e| e.to_string())?
		.ok_or_else(|| "transfer plan missing".to_string())
}

pub(crate) async fn mark_plan_cancelled(
	db: &DatabaseConnection,
	plan_id: Uuid,
) -> Result<TransferPlanDetail, String> {
	let txn = db.begin().await.map_err(|e| e.to_string())?;
	let Some(plan) = get_plan_row(&txn, plan_id)
		.await
		.map_err(|e| e.to_string())?
	else {
		return Err(format!("transfer plan {plan_id} not found"));
	};
	if TransferPlanStatus::parse(&plan.status) == TransferPlanStatus::Cancelled {
		txn.commit().await.map_err(|e| e.to_string())?;
		return get_plan_detail(db, plan_id)
			.await
			.map_err(|e| e.to_string())?
			.ok_or_else(|| "transfer plan missing".to_string());
	}

	// Clean up any unfinished in_progress attempt while leaving completed work intact.
	let in_prog = transfer_plan_attempt::Entity::find()
		.filter(transfer_plan_attempt::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_attempt::Column::Status.eq(AttemptStatus::InProgress.as_str()))
		.all(&txn)
		.await
		.map_err(|e| e.to_string())?;
	for attempt in in_prog {
		invalidate_attempt_in_txn(
			&txn,
			attempt.pending_dir_id,
			attempt.uuid,
			AttemptStatus::Interrupted,
			PendingDirStatus::Pending,
			false,
			Some("Cancelled"),
			Some("enumeration cancelled by caller"),
		)
		.await
		.map_err(|e| e.to_string())?;
	}

	let now = Utc::now();
	transfer_plan::Entity::update_many()
		.col_expr(transfer_plan::Column::CancelledAt, Expr::value(Some(now)))
		.filter(transfer_plan::Column::Uuid.eq(plan_id))
		.exec(&txn)
		.await
		.map_err(|e| e.to_string())?;
	refresh_counts_in_txn(
		&txn,
		plan_id,
		Some(TransferPlanStatus::Cancelled),
		Some(None),
		Some(None),
	)
	.await
	.map_err(|e| e.to_string())?;
	txn.commit().await.map_err(|e| e.to_string())?;

	get_plan_detail(db, plan_id)
		.await
		.map_err(|e| e.to_string())?
		.ok_or_else(|| "transfer plan missing".to_string())
}

pub(crate) async fn reconcile_interrupted_plans_in_db(
	db: &DatabaseConnection,
) -> Result<usize, String> {
	let plans = transfer_plan::Entity::find()
		.filter(transfer_plan::Column::Status.eq(TransferPlanStatus::Enumerating.as_str()))
		.all(db)
		.await
		.map_err(|e| e.to_string())?;
	let count = plans.len();
	for plan in plans {
		let policy: TransferPlanPolicy =
			serde_json::from_str(&plan.mapping_policy_json).unwrap_or_default();
		let dest_root = PathBuf::from(&plan.destination_root_path);

		// First finish promoting any attempt that already reached EOF before restart.
		let promoting = transfer_plan_attempt::Entity::find()
			.filter(transfer_plan_attempt::Column::PlanId.eq(plan.uuid))
			.filter(transfer_plan_attempt::Column::Status.eq(AttemptStatus::Promoting.as_str()))
			.all(db)
			.await
			.map_err(|e| e.to_string())?;
		for attempt in promoting {
			promote_attempt(db, plan.uuid, &dest_root, &policy, attempt.uuid).await?;
		}

		let txn = db.begin().await.map_err(|e| e.to_string())?;
		reconcile_single_plan_in_txn(&txn, &plan)
			.await
			.map_err(|e| e.to_string())?;
		let counts = refresh_counts_in_txn(&txn, plan.uuid, None, None, None)
			.await
			.map_err(|e| e.to_string())?;
		let (next_status, err_code, err_msg) = if counts.pending_dirs > 0 {
			(
				TransferPlanStatus::AwaitingAuthorization,
				Some("AuthorizationRequiredAfterRestart".to_string()),
				Some(
					"enumeration interrupted by daemon restart; supply an owner-issued bearer token to resume"
						.to_string(),
				),
			)
		} else {
			(derive_settled_status(&counts), None, None)
		};
		refresh_counts_in_txn(
			&txn,
			plan.uuid,
			Some(next_status),
			Some(err_code),
			Some(err_msg),
		)
		.await
		.map_err(|e| e.to_string())?;
		txn.commit().await.map_err(|e| e.to_string())?;
	}
	Ok(count)
}

async fn reconcile_single_plan_in_txn(
	txn: &impl ConnectionTrait,
	plan: &transfer_plan::Model,
) -> Result<(), DbErr> {
	let in_prog = transfer_plan_attempt::Entity::find()
		.filter(transfer_plan_attempt::Column::PlanId.eq(plan.uuid))
		.filter(transfer_plan_attempt::Column::Status.eq(AttemptStatus::InProgress.as_str()))
		.all(txn)
		.await?;
	for attempt in in_prog {
		invalidate_attempt_in_txn(
			txn,
			attempt.pending_dir_id,
			attempt.uuid,
			AttemptStatus::Interrupted,
			PendingDirStatus::Pending,
			false,
			Some("DaemonRestarted"),
			Some("enumeration attempt interrupted before end of directory"),
		)
		.await?;
	}

	// Ensure no orphaned in_progress directory rows survive without an active attempt.
	let now = Utc::now();
	transfer_plan_pending_dir::Entity::update_many()
		.col_expr(
			transfer_plan_pending_dir::Column::Status,
			Expr::value(PendingDirStatus::Pending.as_str()),
		)
		.col_expr(
			transfer_plan_pending_dir::Column::ActiveAttemptId,
			Expr::value(Option::<Uuid>::None),
		)
		.col_expr(
			transfer_plan_pending_dir::Column::UpdatedAt,
			Expr::value(now),
		)
		.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan.uuid))
		.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE))
		.filter(transfer_plan_pending_dir::Column::Status.eq(PendingDirStatus::InProgress.as_str()))
		.exec(txn)
		.await?;
	Ok(())
}

pub(crate) struct PlanCounts {
	pub completed_dirs: i64,
	pub pending_dirs: i64,
	pub incomplete_dirs: i64,
	pub planned_files: i64,
	pub planned_dirs: i64,
	pub planned_bytes: i64,
	pub exclusion_count: i64,
	pub blocking_exclusion_count: i64,
	pub conflict_count: i64,
}

pub(crate) fn derive_settled_status(counts: &PlanCounts) -> TransferPlanStatus {
	if counts.pending_dirs > 0 || counts.incomplete_dirs > 0 || counts.blocking_exclusion_count > 0
	{
		TransferPlanStatus::EnumerationIncomplete
	} else if counts.conflict_count > 0 {
		TransferPlanStatus::BlockedByConflict
	} else {
		TransferPlanStatus::ReadyForExecution
	}
}

pub(crate) async fn update_plan_outcome(
	db: &DatabaseConnection,
	plan_id: Uuid,
	forced_status: Option<TransferPlanStatus>,
	error_code: Option<String>,
	error_message: Option<String>,
) -> Result<TransferPlanSummary, DbErr> {
	let txn = db.begin().await?;
	let counts = refresh_counts_in_txn(&txn, plan_id, None, None, None).await?;
	let status = forced_status.unwrap_or_else(|| derive_settled_status(&counts));
	refresh_counts_in_txn(
		&txn,
		plan_id,
		Some(status),
		Some(error_code),
		Some(error_message),
	)
	.await?;
	txn.commit().await?;
	let row = get_plan_row(db, plan_id)
		.await?
		.ok_or_else(|| DbErr::RecordNotFound(format!("plan {plan_id}")))?;
	Ok(model_to_summary(row))
}

async fn refresh_counts_in_txn(
	txn: &impl ConnectionTrait,
	plan_id: Uuid,
	new_status: Option<TransferPlanStatus>,
	new_error_code: Option<Option<String>>,
	new_error_message: Option<Option<String>>,
) -> Result<PlanCounts, DbErr> {
	let completed_dirs = transfer_plan_pending_dir::Entity::find()
		.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE))
		.filter(transfer_plan_pending_dir::Column::Status.eq(PendingDirStatus::Completed.as_str()))
		.count(txn)
		.await? as i64;
	let pending_dirs = transfer_plan_pending_dir::Entity::find()
		.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE))
		.filter(transfer_plan_pending_dir::Column::Status.is_in([
			PendingDirStatus::Pending.as_str(),
			PendingDirStatus::InProgress.as_str(),
		]))
		.count(txn)
		.await? as i64;
	let incomplete_dirs = transfer_plan_pending_dir::Entity::find()
		.filter(transfer_plan_pending_dir::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_pending_dir::Column::QueueSlot.eq(QUEUE_SLOT_ACTIVE))
		.filter(transfer_plan_pending_dir::Column::Status.eq(PendingDirStatus::Incomplete.as_str()))
		.count(txn)
		.await? as i64;

	let planned_files = transfer_plan_entry::Entity::find()
		.filter(transfer_plan_entry::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_entry::Column::Kind.eq(TransferPlanEntryKind::File.as_str()))
		.filter(transfer_plan_entry::Column::State.is_in([
			TransferPlanEntryState::Planned.as_str(),
			TransferPlanEntryState::Conflicted.as_str(),
		]))
		.count(txn)
		.await? as i64;

	let planned_dirs = transfer_plan_entry::Entity::find()
		.filter(transfer_plan_entry::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_entry::Column::Kind.eq(TransferPlanEntryKind::Directory.as_str()))
		.filter(transfer_plan_entry::Column::State.is_in([
			TransferPlanEntryState::Planned.as_str(),
			TransferPlanEntryState::Conflicted.as_str(),
		]))
		.count(txn)
		.await? as i64;

	let bytes_sum: Option<i64> = transfer_plan_entry::Entity::find()
		.filter(transfer_plan_entry::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_entry::Column::Kind.eq(TransferPlanEntryKind::File.as_str()))
		.filter(transfer_plan_entry::Column::State.is_in([
			TransferPlanEntryState::Planned.as_str(),
			TransferPlanEntryState::Conflicted.as_str(),
		]))
		.select_only()
		.column_as(transfer_plan_entry::Column::Size.sum(), "total_bytes")
		.into_tuple()
		.one(txn)
		.await?
		.flatten();
	let planned_bytes = bytes_sum.unwrap_or(0);

	let exclusion_count = transfer_plan_exclusion::Entity::find()
		.filter(transfer_plan_exclusion::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_exclusion::Column::State.eq("active"))
		.count(txn)
		.await? as i64;
	let blocking_exclusion_count = transfer_plan_exclusion::Entity::find()
		.filter(transfer_plan_exclusion::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_exclusion::Column::State.eq("active"))
		.filter(transfer_plan_exclusion::Column::BlocksReadiness.eq(true))
		.filter(transfer_plan_exclusion::Column::ResolvedByUser.eq(false))
		.count(txn)
		.await? as i64;

	let conflict_count = transfer_plan_conflict::Entity::find()
		.filter(transfer_plan_conflict::Column::PlanId.eq(plan_id))
		.filter(transfer_plan_conflict::Column::Resolved.eq(false))
		.count(txn)
		.await? as i64;

	let now = Utc::now();
	let mut update = transfer_plan::Entity::update_many()
		.col_expr(
			transfer_plan::Column::CompletedDirs,
			Expr::value(completed_dirs),
		)
		.col_expr(
			transfer_plan::Column::PendingDirs,
			Expr::value(pending_dirs),
		)
		.col_expr(
			transfer_plan::Column::IncompleteDirs,
			Expr::value(incomplete_dirs),
		)
		.col_expr(
			transfer_plan::Column::PlannedFiles,
			Expr::value(planned_files),
		)
		.col_expr(
			transfer_plan::Column::PlannedDirs,
			Expr::value(planned_dirs),
		)
		.col_expr(
			transfer_plan::Column::PlannedBytes,
			Expr::value(planned_bytes),
		)
		.col_expr(
			transfer_plan::Column::ExclusionCount,
			Expr::value(exclusion_count),
		)
		.col_expr(
			transfer_plan::Column::BlockingExclusionCount,
			Expr::value(blocking_exclusion_count),
		)
		.col_expr(
			transfer_plan::Column::ConflictCount,
			Expr::value(conflict_count),
		)
		.col_expr(transfer_plan::Column::UpdatedAt, Expr::value(now))
		.filter(transfer_plan::Column::Uuid.eq(plan_id));

	if let Some(status) = new_status {
		update = update.col_expr(transfer_plan::Column::Status, Expr::value(status.as_str()));
		if matches!(
			status,
			TransferPlanStatus::ReadyForExecution
				| TransferPlanStatus::BlockedByConflict
				| TransferPlanStatus::EnumerationIncomplete
		) {
			update = update.col_expr(transfer_plan::Column::CompletedAt, Expr::value(Some(now)));
		}
	}
	if let Some(code) = new_error_code {
		update = update.col_expr(transfer_plan::Column::LastErrorCode, Expr::value(code));
	}
	if let Some(msg) = new_error_message {
		update = update.col_expr(
			transfer_plan::Column::LastErrorMessage,
			Expr::value(msg.map(|m| super::redact_text(&m))),
		);
	}
	update.exec(txn).await?;

	Ok(PlanCounts {
		completed_dirs,
		pending_dirs,
		incomplete_dirs,
		planned_files,
		planned_dirs,
		planned_bytes,
		exclusion_count,
		blocking_exclusion_count,
		conflict_count,
	})
}

pub(crate) fn model_to_summary(row: transfer_plan::Model) -> TransferPlanSummary {
	let policy: TransferPlanPolicy =
		serde_json::from_str(&row.mapping_policy_json).unwrap_or_default();
	TransferPlanSummary {
		id: row.uuid,
		status: TransferPlanStatus::parse(&row.status),
		source_device_id: row.source_device_id,
		serving_library_id: row.serving_library_id,
		source_id: row.source_id,
		grant: TransferPlanGrantRef {
			grant_id: row.grant_id,
			space_id: row.grant_space_id,
			expires_at: row.grant_expires_at,
			label: row.grant_label,
			token_format: row.grant_token_format.as_deref().map(TokenFormat::parse),
		},
		destination_device_id: row.destination_device_id,
		destination_library_id: row.destination_library_id,
		destination_source_id: row.destination_source_id,
		destination_root_path: PathBuf::from(row.destination_root_path),
		policy,
		consistency: EnumerationConsistency::LiveNonSnapshot,
		snapshot_guaranteed: row.snapshot_guaranteed,
		content_identity_guaranteed: row.content_identity_guaranteed,
		payload_authorization_ready: row.payload_authorization_ready,
		payload_blocker: row.payload_blocker,
		current_pass: row.current_pass,
		total_roots: row.total_roots.max(0) as u64,
		completed_dirs: row.completed_dirs.max(0) as u64,
		pending_dirs: row.pending_dirs.max(0) as u64,
		incomplete_dirs: row.incomplete_dirs.max(0) as u64,
		planned_files: row.planned_files.max(0) as u64,
		planned_dirs: row.planned_dirs.max(0) as u64,
		planned_bytes: row.planned_bytes.max(0) as u64,
		exclusion_count: row.exclusion_count.max(0) as u64,
		blocking_exclusion_count: row.blocking_exclusion_count.max(0) as u64,
		conflict_count: row.conflict_count.max(0) as u64,
		last_error_code: row.last_error_code,
		last_error_message: row.last_error_message,
		created_at: row.created_at,
		updated_at: row.updated_at,
		completed_at: row.completed_at,
		cancelled_at: row.cancelled_at,
	}
}

fn root_model_to_info(row: transfer_plan_root::Model) -> TransferPlanRootInfo {
	TransferPlanRootInfo {
		id: row.uuid,
		order_index: row.order_index,
		source_relative_segments: serde_json::from_str(&row.source_rel_json).unwrap_or_default(),
		destination_relative_segments: serde_json::from_str(&row.dest_rel_json).unwrap_or_default(),
		disposition: RootDisposition::parse(&row.disposition),
		collapsed_into_root_id: row.collapsed_into_root_id,
	}
}

fn entry_model_to_info(row: transfer_plan_entry::Model) -> TransferPlanEntryInfo {
	TransferPlanEntryInfo {
		id: row.uuid,
		root_id: row.root_id,
		attempt_id: row.attempt_id,
		plan_pass: row.plan_pass,
		source_relative_segments: serde_json::from_str(&row.source_rel_json).unwrap_or_default(),
		source_name: row.source_name,
		destination_relative_segments: serde_json::from_str(&row.dest_rel_json).unwrap_or_default(),
		destination_name: row.dest_name,
		kind: TransferPlanEntryKind::parse(&row.kind),
		size: row.size.max(0) as u64,
		modified_seconds: row.modified_seconds,
		modified_nanoseconds: row.modified_nanoseconds,
		observed_object_hint: row.observed_object_hint,
		consistency: EnumerationConsistency::LiveNonSnapshot,
		state: TransferPlanEntryState::parse(&row.state),
		metadata_changed: row.metadata_changed,
	}
}

fn conflict_model_to_info(row: transfer_plan_conflict::Model) -> TransferPlanConflictInfo {
	TransferPlanConflictInfo {
		id: row.uuid,
		kind: TransferConflictKind::parse(&row.conflict_kind),
		primary_entry_id: row.primary_entry_id,
		conflicting_entry_id: row.conflicting_entry_id,
		destination_relative_segments: serde_json::from_str(&row.dest_rel_json).unwrap_or_default(),
		source_relative_primary: row
			.source_rel_primary_json
			.as_deref()
			.and_then(|s| serde_json::from_str(s).ok()),
		source_relative_conflicting: row
			.source_rel_conflicting_json
			.as_deref()
			.and_then(|s| serde_json::from_str(s).ok()),
		original_name: row.original_name,
		conflicting_name: row.conflicting_name,
		resolved: row.resolved,
		detail: row.detail,
	}
}

fn exclusion_model_to_info(row: transfer_plan_exclusion::Model) -> TransferPlanExclusionInfo {
	TransferPlanExclusionInfo {
		id: row.uuid,
		root_id: row.root_id,
		attempt_id: row.attempt_id,
		plan_pass: row.plan_pass,
		source_relative_segments: serde_json::from_str(&row.source_rel_json).unwrap_or_default(),
		exact_name: row.exact_name,
		entry_kind: row.entry_kind,
		reason: ExclusionReason::parse(&row.reason),
		blocks_readiness: row.blocks_readiness,
		resolved_by_user: row.resolved_by_user,
		state: row.state,
		detail: row.detail,
	}
}

fn attempt_model_to_info(row: transfer_plan_attempt::Model) -> TransferPlanAttemptInfo {
	TransferPlanAttemptInfo {
		id: row.uuid,
		root_id: row.root_id,
		pending_dir_id: row.pending_dir_id,
		plan_pass: row.plan_pass,
		attempt_number: row.attempt_number,
		directory_relative_segments: serde_json::from_str(&row.dir_rel_json).unwrap_or_default(),
		status: AttemptStatus::parse(&row.status),
		consistency: EnumerationConsistency::LiveNonSnapshot,
		observed_directory_binding: row.observed_directory_binding,
		last_page_number: row.last_page_number,
		pages_persisted: row.pages_persisted.max(0) as u64,
		entries_observed: row.entries_observed.max(0) as u64,
		issues_observed: row.issues_observed.max(0) as u64,
		end_of_directory: row.end_of_directory,
		incomplete: row.incomplete,
		error_code: row.error_code,
		error_message: row.error_message,
		started_at: row.started_at,
		finished_at: row.finished_at,
	}
}

fn pending_dir_model_to_info(row: transfer_plan_pending_dir::Model) -> TransferPlanPendingDirInfo {
	TransferPlanPendingDirInfo {
		id: row.uuid,
		root_id: row.root_id,
		directory_relative_segments: serde_json::from_str(&row.dir_rel_json).unwrap_or_default(),
		destination_relative_segments: serde_json::from_str(&row.dest_rel_json).unwrap_or_default(),
		depth: row.depth,
		status: PendingDirStatus::parse(&row.status),
		plan_pass: row.plan_pass,
		retry_count: row.retry_count,
		active_attempt_id: row.active_attempt_id,
		completed_attempt_id: row.completed_attempt_id,
		last_directory_binding: row.last_directory_binding,
		last_error_code: row.last_error_code,
		last_error_message: row.last_error_message,
	}
}
