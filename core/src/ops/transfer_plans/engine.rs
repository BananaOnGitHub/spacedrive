//! Restart-safe durable enumeration engine for transfer plans.
//!
//! Consumes `agent.enumerate_directory` page by page using Open/Next/Close,
//! persists each accepted page atomically, closes cursors promptly after EOF or
//! errors, handles cursor expiration and source mutations without merging
//! incompatible attempts, and never writes bearer credentials to disk.

use std::{
	path::PathBuf,
	sync::{
		atomic::{AtomicBool, AtomicUsize, Ordering},
		Arc,
	},
};

use tokio::sync::{watch, Mutex, Notify};
use uuid::Uuid;

use crate::{
	context::CoreContext,
	library::Library,
	ops::agent_enumeration::{
		DirectoryPage, EnumerateDirectoryInput, EnumerateDirectoryOutput, EnumerationCommand,
		EnumerationError,
	},
};

use super::{
	enumerator::{
		notify_observer, DirectoryEnumerator, PeerDirectoryEnumerator, PlannerHookAction,
		PlannerLifecycleHook,
	},
	redact_text, store, AttemptStatus, ExclusionReason, PendingDirStatus, TransferPlanGrantRef,
	TransferPlanPolicy, TransferPlanStatus, TransferPlanSummary,
};

const MAX_DUPLICATE_PAGES_PER_STEP: usize = 3;

pub async fn reconcile_interrupted_plans(library: &Arc<Library>) -> Result<usize, String> {
	store::reconcile_interrupted_plans_in_db(library.db().conn()).await
}

/// Enumerate or resume a transfer plan against its remote source device using
/// `PeerDirectoryEnumerator`. The bearer `token` stays in memory only.
pub async fn enumerate_plan(
	library: &Arc<Library>,
	context: &Arc<CoreContext>,
	plan_id: Uuid,
	token: String,
	updated_grant: Option<TransferPlanGrantRef>,
	re_enumerate: bool,
) -> Result<TransferPlanSummary, String> {
	let plan = store::get_plan_row(library.db().conn(), plan_id)
		.await
		.map_err(|e| e.to_string())?
		.ok_or_else(|| format!("transfer plan {plan_id} not found"))?;
	let enumerator = Arc::new(PeerDirectoryEnumerator {
		device_id: plan.source_device_id,
	});
	enumerate_plan_with(
		library,
		context,
		plan_id,
		token,
		updated_grant,
		re_enumerate,
		enumerator,
	)
	.await
}

/// Enumerate or resume a transfer plan using a caller-supplied
/// [`DirectoryEnumerator`].
pub async fn enumerate_plan_with(
	library: &Arc<Library>,
	context: &Arc<CoreContext>,
	plan_id: Uuid,
	token: String,
	updated_grant: Option<TransferPlanGrantRef>,
	re_enumerate: bool,
	enumerator: Arc<dyn DirectoryEnumerator>,
) -> Result<TransferPlanSummary, String> {
	let db = library.db().conn();
	let Some((_run_guard, cancel_rx, cancelled, shutting_down)) =
		context.transfer_plans.try_acquire(plan_id, library.id())
	else {
		return Err("enumeration is already running for this transfer plan".to_string());
	};

	let db_lock = context.transfer_plans.db_lock(plan_id);
	let (plan, plan_pass) = {
		let _guard = db_lock.lock().await;
		store::begin_enumeration(db, plan_id, updated_grant, re_enumerate).await?
	};

	if token.is_empty() {
		let _guard = db_lock.lock().await;
		return store::update_plan_outcome(
			db,
			plan_id,
			Some(TransferPlanStatus::AwaitingAuthorization),
			Some("TokenRequired".to_string()),
			Some("owner-issued bearer token is required to enumerate source".to_string()),
		)
		.await
		.map_err(|e| e.to_string());
	}

	let policy: TransferPlanPolicy =
		serde_json::from_str(&plan.mapping_policy_json).unwrap_or_default();
	let active_roots = Arc::new(
		store::load_active_roots(db, plan_id)
			.await
			.map_err(|e| e.to_string())?,
	);
	let user_exclusions = Arc::new(
		store::load_user_exclusions(db, plan_id)
			.await
			.map_err(|e| e.to_string())?,
	);

	let shared = Arc::new(SharedRunState {
		library: library.clone(),
		context: context.clone(),
		plan,
		plan_pass,
		policy: policy.clone(),
		token: Arc::new(token),
		active_roots,
		user_exclusions,
		enumerator,
		db_lock: db_lock.clone(),
		cancelled,
		shutting_down,
		auth_halted: Arc::new(AtomicBool::new(false)),
		simulated_abort: Arc::new(AtomicBool::new(false)),
		fatal_error: Arc::new(Mutex::new(None)),
		transient_halt: Arc::new(Mutex::new(None)),
		auth_error: Arc::new(Mutex::new(None)),
		in_flight_workers: Arc::new(AtomicUsize::new(0)),
		work_notify: Arc::new(Notify::new()),
	});

	let worker_count = (policy.max_concurrent_dirs as usize).clamp(1, 2);
	let mut handles = Vec::with_capacity(worker_count);
	for _ in 0..worker_count {
		let shared = shared.clone();
		let cancel_rx = cancel_rx.clone();
		handles.push(tokio::spawn(async move {
			worker_loop(shared, cancel_rx).await;
		}));
	}
	for handle in handles {
		let _ = handle.await;
	}

	if shared.simulated_abort.load(Ordering::Acquire) {
		return Err("simulated process abort during transfer planning".to_string());
	}

	let _guard = db_lock.lock().await;
	if shared.cancelled.load(Ordering::Acquire) {
		let detail = store::mark_plan_cancelled(db, plan_id).await?;
		return Ok(detail.summary);
	}
	if shared.shutting_down.load(Ordering::Acquire) {
		return store::update_plan_outcome(
			db,
			plan_id,
			Some(TransferPlanStatus::AwaitingAuthorization),
			Some("DaemonShutdown".to_string()),
			Some(
				"enumeration interrupted by daemon shutdown; supply an owner-issued bearer token to resume"
					.to_string(),
			),
		)
		.await
		.map_err(|e| e.to_string());
	}
	if shared.auth_halted.load(Ordering::Acquire) {
		let err = shared.auth_error.lock().await.clone();
		let (code, msg) = err.unwrap_or_else(|| {
			(
				"Unauthorized".to_string(),
				"grant authorization was refused or revoked".to_string(),
			)
		});
		return store::update_plan_outcome(
			db,
			plan_id,
			Some(TransferPlanStatus::AwaitingAuthorization),
			Some(code),
			Some(msg),
		)
		.await
		.map_err(|e| e.to_string());
	}
	if let Some((code, msg)) = shared.fatal_error.lock().await.clone() {
		return store::update_plan_outcome(
			db,
			plan_id,
			Some(TransferPlanStatus::Failed),
			Some(code),
			Some(msg),
		)
		.await
		.map_err(|e| e.to_string());
	}
	if let Some((code, msg)) = shared.transient_halt.lock().await.clone() {
		return store::update_plan_outcome(
			db,
			plan_id,
			Some(TransferPlanStatus::EnumerationIncomplete),
			Some(code),
			Some(msg),
		)
		.await
		.map_err(|e| e.to_string());
	}

	if re_enumerate {
		store::finalize_pass_stale_dirs(db, plan_id)
			.await
			.map_err(|e| e.to_string())?;
	}
	store::reconcile_conflicts_after_changes(db, plan_id, &policy).await?;

	store::update_plan_outcome(db, plan_id, None, None, None)
		.await
		.map_err(|e| e.to_string())
}

struct SharedRunState {
	library: Arc<Library>,
	context: Arc<CoreContext>,
	plan: crate::infra::db::entities::transfer_plan::Model,
	plan_pass: i64,
	policy: TransferPlanPolicy,
	token: Arc<String>,
	active_roots: Arc<std::collections::HashMap<Uuid, store::ActiveRootInfo>>,
	user_exclusions: Arc<Vec<Vec<String>>>,
	enumerator: Arc<dyn DirectoryEnumerator>,
	db_lock: Arc<Mutex<()>>,
	cancelled: Arc<AtomicBool>,
	shutting_down: Arc<AtomicBool>,
	auth_halted: Arc<AtomicBool>,
	simulated_abort: Arc<AtomicBool>,
	fatal_error: Arc<Mutex<Option<(String, String)>>>,
	transient_halt: Arc<Mutex<Option<(String, String)>>>,
	auth_error: Arc<Mutex<Option<(String, String)>>>,
	in_flight_workers: Arc<AtomicUsize>,
	work_notify: Arc<Notify>,
}

impl SharedRunState {
	async fn should_stop(&self) -> bool {
		self.cancelled.load(Ordering::Acquire)
			|| self.shutting_down.load(Ordering::Acquire)
			|| self.auth_halted.load(Ordering::Acquire)
			|| self.simulated_abort.load(Ordering::Acquire)
			|| self.fatal_error.lock().await.is_some()
			|| self.transient_halt.lock().await.is_some()
	}
}

async fn worker_loop(shared: Arc<SharedRunState>, mut cancel_rx: watch::Receiver<bool>) {
	let db = shared.library.db().conn();
	loop {
		if shared.should_stop().await {
			shared.work_notify.notify_waiters();
			return;
		}

		let claimed = {
			let _guard = shared.db_lock.lock().await;
			if shared.should_stop().await {
				shared.work_notify.notify_waiters();
				return;
			}
			store::claim_next_pending_dir(db, shared.plan.uuid, shared.plan_pass).await
		};

		match claimed {
			Ok(Some((dir, attempt))) => {
				shared.in_flight_workers.fetch_add(1, Ordering::AcqRel);
				enumerate_single_directory(&shared, dir, attempt, &mut cancel_rx).await;
				shared.in_flight_workers.fetch_sub(1, Ordering::AcqRel);
				shared.work_notify.notify_waiters();
			}
			Ok(None) => {
				if shared.in_flight_workers.load(Ordering::Acquire) == 0 {
					shared.work_notify.notify_waiters();
					return;
				}
				let notified = shared.work_notify.notified();
				tokio::select! {
					_ = notified => {}
					_ = cancel_rx.changed() => {
						shared.work_notify.notify_waiters();
						return;
					}
				}
			}
			Err(err) => {
				let mut fatal = shared.fatal_error.lock().await;
				if fatal.is_none() {
					*fatal = Some(("DatabaseError".to_string(), redact_text(&err.to_string())));
				}
				shared.work_notify.notify_waiters();
				return;
			}
		}
	}
}

async fn enumerate_single_directory(
	shared: &Arc<SharedRunState>,
	dir: crate::infra::db::entities::transfer_plan_pending_dir::Model,
	attempt: crate::infra::db::entities::transfer_plan_attempt::Model,
	cancel_rx: &mut watch::Receiver<bool>,
) {
	let db = shared.library.db().conn();
	let dir_segs: Vec<String> = serde_json::from_str(&dir.dir_rel_json).unwrap_or_default();
	let Some(root) = shared.active_roots.get(&dir.root_id) else {
		let _guard = shared.db_lock.lock().await;
		let _ = store::invalidate_attempt(
			db,
			dir.uuid,
			attempt.uuid,
			AttemptStatus::Failed,
			PendingDirStatus::Incomplete,
			false,
			Some("MissingRoot"),
			Some("active root metadata missing"),
		)
		.await;
		return;
	};

	let mut active_cursor: Option<String> = None;
	let mut next_page_number: u64 = 0;
	let mut duplicate_count: usize = 0;
	let mut command = EnumerationCommand::Open {
		source_relative_segments: dir_segs.clone(),
	};

	loop {
		if shared.should_stop().await {
			close_cursor_best_effort(shared, active_cursor.take()).await;
			let _guard = shared.db_lock.lock().await;
			let _ = store::invalidate_attempt(
				db,
				dir.uuid,
				attempt.uuid,
				AttemptStatus::Interrupted,
				PendingDirStatus::Pending,
				false,
				Some("Interrupted"),
				Some("enumeration stopped before completion"),
			)
			.await;
			return;
		}

		let input = EnumerateDirectoryInput {
			serving_library_id: shared.plan.serving_library_id,
			source_id: shared.plan.source_id,
			token: (*shared.token).clone(),
			command: command.clone(),
		};

		let response = tokio::select! {
			res = shared.enumerator.enumerate(&shared.context, input) => res,
			_ = cancel_rx.changed() => {
				close_cursor_best_effort(shared, active_cursor.take()).await;
				let is_shutdown = shared.shutting_down.load(Ordering::Acquire);
				let (err_code, err_msg) = if is_shutdown {
					("DaemonShutdown", "enumeration stopped during daemon shutdown")
				} else {
					("Cancelled", "enumeration cancelled by caller")
				};
				let _guard = shared.db_lock.lock().await;
				let _ = store::invalidate_attempt(
					db,
					dir.uuid,
					attempt.uuid,
					AttemptStatus::Interrupted,
					PendingDirStatus::Pending,
					false,
					Some(err_code),
					Some(err_msg),
				)
				.await;
				return;
			}
		};

		match response {
			Ok(EnumerateDirectoryOutput::Page(page)) => {
				let cursor_for_page = page.cursor.clone();
				active_cursor = Some(cursor_for_page.clone());
				if let Some(reason) =
					validate_page_contract(&shared.plan, &dir_segs, &page, next_page_number)
				{
					close_cursor_best_effort(shared, active_cursor.take()).await;
					handle_incompatible_attempt(shared, &dir, attempt.uuid, &dir_segs, reason)
						.await;
					return;
				}

				let outcome = {
					let _guard = shared.db_lock.lock().await;
					store::persist_page(
						db,
						&shared.plan,
						root,
						&dir,
						attempt.uuid,
						&page,
						&shared.user_exclusions,
					)
					.await
				};

				match outcome {
					Ok(store::PersistPageOutcome::Accepted) => {
						duplicate_count = 0;
						if page.page_number == 0 {
							let action = notify_observer(
								shared.plan.uuid,
								PlannerLifecycleHook::DirectoryOpened {
									plan_id: shared.plan.uuid,
									pending_dir_id: dir.uuid,
									attempt_id: attempt.uuid,
									dir_segments: dir_segs.clone(),
									page_number: 0,
								},
							)
							.await;
							if action == PlannerHookAction::AbortProcessSimulated {
								shared.simulated_abort.store(true, Ordering::Release);
								return;
							}
						}
						let action = notify_observer(
							shared.plan.uuid,
							PlannerLifecycleHook::PagePersisted {
								plan_id: shared.plan.uuid,
								pending_dir_id: dir.uuid,
								attempt_id: attempt.uuid,
								dir_segments: dir_segs.clone(),
								page_number: page.page_number,
								end_of_directory: page.end_of_directory,
							},
						)
						.await;
						if action == PlannerHookAction::AbortProcessSimulated {
							shared.simulated_abort.store(true, Ordering::Release);
							return;
						}

						if page.end_of_directory {
							close_cursor_best_effort(shared, active_cursor.take()).await;
							let dest_root = PathBuf::from(&shared.plan.destination_root_path);
							let promote_res = {
								let _guard = shared.db_lock.lock().await;
								store::promote_attempt(
									db,
									shared.plan.uuid,
									&dest_root,
									&shared.policy,
									attempt.uuid,
								)
								.await
							};
							if let Err(err) = promote_res {
								let mut fatal = shared.fatal_error.lock().await;
								if fatal.is_none() {
									*fatal =
										Some(("PromotionError".to_string(), redact_text(&err)));
								}
								return;
							}
							let _ = notify_observer(
								shared.plan.uuid,
								PlannerLifecycleHook::DirectoryCompleted {
									plan_id: shared.plan.uuid,
									pending_dir_id: dir.uuid,
									attempt_id: attempt.uuid,
									dir_segments: dir_segs,
								},
							)
							.await;
							return;
						}

						next_page_number = page.page_number + 1;
						command = EnumerationCommand::Next {
							cursor: cursor_for_page,
							page_number: next_page_number,
						};
					}
					Ok(store::PersistPageOutcome::Deduplicated) => {
						duplicate_count += 1;
						if page.end_of_directory {
							close_cursor_best_effort(shared, active_cursor.take()).await;
							let dest_root = PathBuf::from(&shared.plan.destination_root_path);
							let promote_res = {
								let _guard = shared.db_lock.lock().await;
								store::promote_attempt(
									db,
									shared.plan.uuid,
									&dest_root,
									&shared.policy,
									attempt.uuid,
								)
								.await
							};
							if let Err(err) = promote_res {
								let mut fatal = shared.fatal_error.lock().await;
								if fatal.is_none() {
									*fatal =
										Some(("PromotionError".to_string(), redact_text(&err)));
								}
							}
							return;
						}
						if duplicate_count > MAX_DUPLICATE_PAGES_PER_STEP {
							close_cursor_best_effort(shared, active_cursor.take()).await;
							handle_incompatible_attempt(
								shared,
								&dir,
								attempt.uuid,
								&dir_segs,
								"repeated duplicate page prevented forward progress".to_string(),
							)
							.await;
							return;
						}
						next_page_number = page.page_number + 1;
						command = EnumerationCommand::Next {
							cursor: cursor_for_page,
							page_number: next_page_number,
						};
					}
					Ok(store::PersistPageOutcome::Incompatible(reason)) => {
						close_cursor_best_effort(shared, active_cursor.take()).await;
						handle_incompatible_attempt(shared, &dir, attempt.uuid, &dir_segs, reason)
							.await;
						return;
					}
					Err(err) => {
						close_cursor_best_effort(shared, active_cursor.take()).await;
						let mut fatal = shared.fatal_error.lock().await;
						if fatal.is_none() {
							*fatal =
								Some(("DatabaseError".to_string(), redact_text(&err.to_string())));
						}
						return;
					}
				}
			}
			Ok(EnumerateDirectoryOutput::Closed) => {
				active_cursor = None;
				handle_incompatible_attempt(
					shared,
					&dir,
					attempt.uuid,
					&dir_segs,
					"unexpected Closed response while paging directory".to_string(),
				)
				.await;
				return;
			}
			Ok(EnumerateDirectoryOutput::Error { code }) => {
				close_cursor_best_effort(shared, active_cursor.take()).await;
				handle_enumeration_error(shared, &dir, attempt.uuid, &dir_segs, code).await;
				return;
			}
			Err(err) => {
				close_cursor_best_effort(shared, active_cursor.take()).await;
				let msg = redact_text(&err.to_string());
				let _guard = shared.db_lock.lock().await;
				let _ = store::invalidate_attempt(
					db,
					dir.uuid,
					attempt.uuid,
					AttemptStatus::Interrupted,
					PendingDirStatus::Pending,
					false,
					Some("TransportError"),
					Some(&msg),
				)
				.await;
				let mut halt = shared.transient_halt.lock().await;
				if halt.is_none() {
					*halt = Some(("TransportError".to_string(), msg));
				}
				return;
			}
		}
	}
}

fn validate_page_contract(
	plan: &crate::infra::db::entities::transfer_plan::Model,
	dir_segs: &[String],
	page: &DirectoryPage,
	expected_page_number: u64,
) -> Option<String> {
	if page.version != 1 {
		return Some(format!("unsupported enumeration version {}", page.version));
	}
	if page.source_device_id != plan.source_device_id
		|| page.serving_library_id != plan.serving_library_id
		|| page.source_id != plan.source_id
	{
		return Some("enumeration response source/library/device mismatch".to_string());
	}
	if page.source_relative_segments != dir_segs {
		return Some("enumeration response directory segments mismatch".to_string());
	}
	if page.page_number > expected_page_number {
		return Some(format!(
			"unexpected page number {} (expected at most {expected_page_number})",
			page.page_number
		));
	}
	None
}

async fn handle_incompatible_attempt(
	shared: &Arc<SharedRunState>,
	dir: &crate::infra::db::entities::transfer_plan_pending_dir::Model,
	attempt_id: Uuid,
	dir_segs: &[String],
	reason: String,
) {
	let db = shared.library.db().conn();
	let next_retry = dir.retry_count + 1;
	let can_retry = (next_retry as u32) < shared.policy.max_dir_retries;
	let dir_status = if can_retry {
		PendingDirStatus::Pending
	} else {
		PendingDirStatus::Incomplete
	};
	{
		let _guard = shared.db_lock.lock().await;
		let _ = store::invalidate_attempt(
			db,
			dir.uuid,
			attempt_id,
			AttemptStatus::Invalidated,
			dir_status,
			true,
			Some("IncompatibleAttempt"),
			Some(&reason),
		)
		.await;
		if !can_retry {
			let _ = store::record_directory_open_issue(
				db,
				shared.plan.uuid,
				dir.root_id,
				attempt_id,
				shared.plan_pass,
				&dir.dir_rel_json,
				&dir.dir_rel_key,
				ExclusionReason::SourceChanged,
				Some(reason.clone()),
			)
			.await;
		}
	}
	let _ = notify_observer(
		shared.plan.uuid,
		PlannerLifecycleHook::AttemptInvalidated {
			plan_id: shared.plan.uuid,
			pending_dir_id: dir.uuid,
			attempt_id,
			dir_segments: dir_segs.to_vec(),
			reason,
		},
	)
	.await;
}

async fn handle_enumeration_error(
	shared: &Arc<SharedRunState>,
	dir: &crate::infra::db::entities::transfer_plan_pending_dir::Model,
	attempt_id: Uuid,
	dir_segs: &[String],
	code: EnumerationError,
) {
	let db = shared.library.db().conn();
	let code_name = format!("{code:?}");
	match code {
		EnumerationError::Unauthorized => {
			shared.auth_halted.store(true, Ordering::Release);
			let mut auth = shared.auth_error.lock().await;
			if auth.is_none() {
				*auth = Some((
					"Unauthorized".to_string(),
					"grant authorization revoked, expired, or rejected".to_string(),
				));
			}
			let _guard = shared.db_lock.lock().await;
			let _ = store::invalidate_attempt(
				db,
				dir.uuid,
				attempt_id,
				AttemptStatus::Interrupted,
				PendingDirStatus::Pending,
				false,
				Some("Unauthorized"),
				Some("grant authorization refused"),
			)
			.await;
		}
		EnumerationError::AccessDenied if dir.depth == 0 => {
			shared.auth_halted.store(true, Ordering::Release);
			let mut auth = shared.auth_error.lock().await;
			if auth.is_none() {
				*auth = Some((
					"AccessDenied".to_string(),
					"grant scope does not authorize the selected root".to_string(),
				));
			}
			let _guard = shared.db_lock.lock().await;
			let _ = store::invalidate_attempt(
				db,
				dir.uuid,
				attempt_id,
				AttemptStatus::Interrupted,
				PendingDirStatus::Pending,
				false,
				Some("AccessDenied"),
				Some("grant scope does not cover selected root"),
			)
			.await;
		}
		EnumerationError::AccessDenied => {
			let _guard = shared.db_lock.lock().await;
			let _ = store::invalidate_attempt(
				db,
				dir.uuid,
				attempt_id,
				AttemptStatus::Failed,
				PendingDirStatus::Incomplete,
				false,
				Some("PermissionDenied"),
				Some("permission denied enumerating directory"),
			)
			.await;
			let _ = store::record_directory_open_issue(
				db,
				shared.plan.uuid,
				dir.root_id,
				attempt_id,
				shared.plan_pass,
				&dir.dir_rel_json,
				&dir.dir_rel_key,
				ExclusionReason::PermissionDenied,
				Some("AccessDenied on child directory".to_string()),
			)
			.await;
		}
		EnumerationError::SourceUnavailable => {
			let mut halt = shared.transient_halt.lock().await;
			if halt.is_none() {
				*halt = Some((
					"SourceUnavailable".to_string(),
					"remote registered source is detached or unavailable".to_string(),
				));
			}
			let _guard = shared.db_lock.lock().await;
			let _ = store::invalidate_attempt(
				db,
				dir.uuid,
				attempt_id,
				AttemptStatus::Interrupted,
				PendingDirStatus::Pending,
				false,
				Some("SourceUnavailable"),
				Some("source unavailable or detached"),
			)
			.await;
		}
		EnumerationError::CursorExpired
		| EnumerationError::InvalidCursor
		| EnumerationError::SourceChanged => {
			let next_retry = dir.retry_count + 1;
			let can_retry = (next_retry as u32) < shared.policy.max_dir_retries;
			let dir_status = if can_retry {
				PendingDirStatus::Pending
			} else {
				PendingDirStatus::Incomplete
			};
			{
				let _guard = shared.db_lock.lock().await;
				let _ = store::invalidate_attempt(
					db,
					dir.uuid,
					attempt_id,
					AttemptStatus::Invalidated,
					dir_status,
					true,
					Some(&code_name),
					Some("directory cursor expired or source changed during enumeration"),
				)
				.await;
				if !can_retry {
					let _ = store::record_directory_open_issue(
						db,
						shared.plan.uuid,
						dir.root_id,
						attempt_id,
						shared.plan_pass,
						&dir.dir_rel_json,
						&dir.dir_rel_key,
						ExclusionReason::SourceChanged,
						Some(format!("exhausted retries after {code_name}")),
					)
					.await;
				}
			}
			let _ = notify_observer(
				shared.plan.uuid,
				PlannerLifecycleHook::AttemptInvalidated {
					plan_id: shared.plan.uuid,
					pending_dir_id: dir.uuid,
					attempt_id,
					dir_segments: dir_segs.to_vec(),
					reason: code_name,
				},
			)
			.await;
		}
		EnumerationError::NotFound
		| EnumerationError::NotDirectory
		| EnumerationError::SymlinkTraversal
		| EnumerationError::FilesystemBoundary
		| EnumerationError::NestedSourceBoundary => {
			let reason = match code {
				EnumerationError::NotFound => ExclusionReason::DirectoryNotFound,
				EnumerationError::NotDirectory => ExclusionReason::NotDirectory,
				EnumerationError::SymlinkTraversal => ExclusionReason::SymlinkBlocked,
				EnumerationError::FilesystemBoundary => ExclusionReason::FilesystemBoundary,
				EnumerationError::NestedSourceBoundary => ExclusionReason::NestedSourceBoundary,
				_ => unreachable!(),
			};
			let _guard = shared.db_lock.lock().await;
			let _ = store::invalidate_attempt(
				db,
				dir.uuid,
				attempt_id,
				AttemptStatus::Failed,
				PendingDirStatus::Incomplete,
				false,
				Some(&code_name),
				Some("directory could not be opened as an in-boundary directory"),
			)
			.await;
			let _ = store::record_directory_open_issue(
				db,
				shared.plan.uuid,
				dir.root_id,
				attempt_id,
				shared.plan_pass,
				&dir.dir_rel_json,
				&dir.dir_rel_key,
				reason,
				Some(format!("directory open returned {code_name}")),
			)
			.await;
		}
		EnumerationError::Busy
		| EnumerationError::ResourceLimit
		| EnumerationError::TimedOut
		| EnumerationError::Io => {
			let next_retry = dir.retry_count + 1;
			let can_retry = (next_retry as u32) < shared.policy.max_dir_retries;
			let dir_status = if can_retry {
				PendingDirStatus::Pending
			} else {
				PendingDirStatus::Pending
			};
			if !can_retry {
				let mut halt = shared.transient_halt.lock().await;
				if halt.is_none() {
					*halt = Some((
						code_name.clone(),
						format!("directory enumeration interrupted after {code_name}"),
					));
				}
			}
			let _guard = shared.db_lock.lock().await;
			let _ = store::invalidate_attempt(
				db,
				dir.uuid,
				attempt_id,
				AttemptStatus::Interrupted,
				dir_status,
				true,
				Some(&code_name),
				Some("transient enumeration failure"),
			)
			.await;
			if can_retry {
				tokio::task::yield_now().await;
			}
		}
		EnumerationError::Unsupported | EnumerationError::InvalidRequest => {
			let mut fatal = shared.fatal_error.lock().await;
			if fatal.is_none() {
				*fatal = Some((
					code_name.clone(),
					format!("remote source refused enumeration with {code_name}"),
				));
			}
			let _guard = shared.db_lock.lock().await;
			let _ = store::invalidate_attempt(
				db,
				dir.uuid,
				attempt_id,
				AttemptStatus::Failed,
				PendingDirStatus::Incomplete,
				false,
				Some(&code_name),
				Some("unsupported or invalid enumeration request"),
			)
			.await;
		}
		EnumerationError::Cancelled => {
			let _guard = shared.db_lock.lock().await;
			let _ = store::invalidate_attempt(
				db,
				dir.uuid,
				attempt_id,
				AttemptStatus::Interrupted,
				PendingDirStatus::Pending,
				false,
				Some("Cancelled"),
				Some("enumeration cancelled"),
			)
			.await;
		}
	}
}

async fn close_cursor_best_effort(shared: &Arc<SharedRunState>, cursor: Option<String>) {
	let Some(cursor) = cursor else {
		return;
	};
	let _ = shared
		.enumerator
		.enumerate(
			&shared.context,
			EnumerateDirectoryInput {
				serving_library_id: shared.plan.serving_library_id,
				source_id: shared.plan.source_id,
				token: String::new(),
				command: EnumerationCommand::Close { cursor },
			},
		)
		.await;
}
