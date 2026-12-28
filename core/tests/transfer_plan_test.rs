//! Regression and scaling tests for Phase 1.2.3 persistent transfer planning.

#![cfg(unix)]
#![allow(dead_code)]

use std::{
	collections::HashSet,
	path::{Path, PathBuf},
	sync::{
		atomic::{AtomicBool, AtomicUsize, Ordering},
		Arc, Mutex,
	},
	time::Duration,
};

use async_trait::async_trait;
use sd_core::{
	context::CoreContext,
	infra::{
		action::LibraryAction,
		api::{Caller, SessionContext},
		daemon::rpc::execute_json_operation_with_context,
		db::entities::{
			transfer_plan, transfer_plan_attempt, transfer_plan_conflict, transfer_plan_entry,
			transfer_plan_exclusion, transfer_plan_page, transfer_plan_pending_dir,
			transfer_plan_root,
		},
		job::types::JobId,
		query::LibraryQuery,
	},
	library::Library,
	ops::{
		agent_enumeration::{
			EnumerateDirectoryInput, EnumerateDirectoryOutput, EnumerationCommand,
			EnumerationConsistency, EnumerationEntry, EnumerationError, EnumerationKind, Traversal,
		},
		grants::{
			create::{CreateGrantAction, CreateGrantInput, CreateGrantOutput},
			revoke::{RevokeGrantAction, RevokeGrantInput},
			GrantCap,
		},
		sources::track::{TrackSourceAction, TrackSourceInput},
		transfer_plans::{
			enumerate_plan_with, reconcile_interrupted_plans, register_planner_observer,
			unregister_planner_observer, AttemptStatus, CancelTransferPlanAction,
			CancelTransferPlanInput, CreateTransferPlanAction, CreateTransferPlanInput,
			DestinationPlatformProfile, DirectoryEnumerator, ExcludeTransferPlanPathAction,
			ExcludeTransferPlanPathInput, ExclusionReason, GetTransferPlanInput,
			GetTransferPlanQuery, ListTransferPlanAttemptsInput, ListTransferPlanAttemptsQuery,
			ListTransferPlanConflictsInput, ListTransferPlanConflictsQuery,
			ListTransferPlanEntriesInput, ListTransferPlanEntriesQuery,
			ListTransferPlanExclusionsInput, ListTransferPlanExclusionsQuery,
			ListTransferPlanPendingDirsInput, ListTransferPlanPendingDirsQuery,
			ListTransferPlansInput, ListTransferPlansQuery, PendingDirStatus, PlannerHookAction,
			PlannerLifecycleHook, PlannerObserver, RootDisposition, TransferConflictKind,
			TransferConflictPolicy, TransferPlanEntryState, TransferPlanGrantRef,
			TransferPlanPolicy, TransferPlanRootInput, TransferPlanStatus,
			PAYLOAD_AUTHORIZATION_BLOCKER,
		},
	},
	service::network::{
		device::{registry::DeviceRegistry, DeviceInfo, DeviceType, PairingType, SessionKeys},
		protocol::remote_ops::{RemoteOpResponse, RemoteOpsProtocolHandler},
		utils::{identity::NetworkFingerprint, logging::SilentLogger},
	},
	Core,
};
use sea_orm::EntityTrait;
use serde_json::json;
use tempfile::TempDir;
use tokio::sync::Notify;
use uuid::Uuid;

struct OwnerHarness {
	_temp: TempDir,
	core: Core,
	library: Arc<Library>,
	device_id: Uuid,
}

impl OwnerHarness {
	async fn shutdown(self) -> anyhow::Result<()> {
		let lib_id = self.library.id();
		self.core.libraries.close_library(lib_id).await?;
		drop(self.library);
		self.core
			.shutdown()
			.await
			.map_err(|e| anyhow::anyhow!("owner shutdown: {e}"))?;
		Ok(())
	}
}

struct OwnerSetup {
	harness: OwnerHarness,
	source_id: Uuid,
	source_dir: PathBuf,
	peer_handler: Arc<RemoteOpsProtocolHandler>,
	peer_device_id: Uuid,
}

impl OwnerSetup {
	async fn new(_test_name: &str, peer_device_id: Uuid) -> anyhow::Result<Self> {
		let temp = TempDir::new()?;
		let owner_data_dir = temp.path().join("owner_core");
		tokio::fs::create_dir_all(&owner_data_dir).await?;
		let core = Core::new(owner_data_dir)
			.await
			.map_err(|e| anyhow::anyhow!("owner core init: {e}"))?;
		let library = core
			.libraries
			.list()
			.await
			.into_iter()
			.next()
			.ok_or_else(|| anyhow::anyhow!("owner default library missing"))?;
		let device_id = core.device.device_id()?;

		let raw_source_dir = temp.path().join("source_root");
		tokio::fs::create_dir_all(&raw_source_dir).await?;
		let source_dir = std::fs::canonicalize(&raw_source_dir)?;

		let tracked = TrackSourceAction::from_input(TrackSourceInput {
			path: source_dir.clone(),
			name: Some("SourceRoot".to_string()),
			overrides: Default::default(),
		})
		.map_err(anyhow::Error::msg)?
		.execute(library.clone(), core.context.clone())
		.await?;
		if let Some(job_id) = tracked.job_id {
			if let Some(walk) = library.jobs().get_job(JobId(job_id)).await {
				walk.wait().await?;
			}
		}
		let source_id = tracked.id;

		let harness = OwnerHarness {
			_temp: temp,
			core,
			library,
			device_id,
		};

		let context = harness.core.context.clone();
		let registry = DeviceRegistry::new(
			context.device_manager.clone(),
			context.key_manager.clone(),
			Arc::new(SilentLogger),
		);
		let info = DeviceInfo {
			device_id: peer_device_id,
			device_name: "Planner".to_string(),
			device_slug: "planner".to_string(),
			device_type: DeviceType::Desktop,
			os_version: "test".to_string(),
			app_version: "test".to_string(),
			network_fingerprint: NetworkFingerprint {
				node_id: format!("planner-node-{peer_device_id}"),
				public_key_hash: format!("planner-key-{peer_device_id}"),
			},
			last_seen: chrono::Utc::now(),
		};
		registry
			.persistence()
			.add_paired_device(
				peer_device_id,
				info,
				SessionKeys::from_shared_secret(vec![9; 32]),
				None,
				PairingType::Direct,
				None,
				None,
			)
			.await?;
		let peer_handler = Arc::new(RemoteOpsProtocolHandler::new(
			context,
			Arc::new(tokio::sync::RwLock::new(registry)),
		));

		Ok(Self {
			harness,
			source_id,
			source_dir,
			peer_handler,
			peer_device_id,
		})
	}

	async fn grant_read(&self, subpath: &str) -> anyhow::Result<CreateGrantOutput> {
		let path = if subpath.is_empty() {
			self.source_dir.clone()
		} else {
			self.source_dir.join(subpath)
		};
		Ok(CreateGrantAction::from_input(CreateGrantInput {
			path,
			caps: Some(GrantCap::Read),
			ttl_seconds: None,
			label: Some("transfer-plan-test".to_string()),
			kind: None,
			token_format: None,
		})
		.map_err(anyhow::Error::msg)?
		.execute(
			self.harness.library.clone(),
			self.harness.core.context.clone(),
		)
		.await?)
	}

	async fn revoke_grant(&self, grant_id: Uuid) -> anyhow::Result<()> {
		RevokeGrantAction::from_input(RevokeGrantInput { id: grant_id })
			.map_err(anyhow::Error::msg)?
			.execute(
				self.harness.library.clone(),
				self.harness.core.context.clone(),
			)
			.await?;
		Ok(())
	}

	fn grant_ref(grant: &CreateGrantOutput) -> TransferPlanGrantRef {
		TransferPlanGrantRef {
			grant_id: grant.grant.id,
			space_id: None,
			expires_at: Some(grant.grant.expires_at),
			label: Some("transfer-plan-test".to_string()),
			token_format: None,
		}
	}

	fn enumerator(&self) -> Arc<RemoteOpsEnumerator> {
		Arc::new(RemoteOpsEnumerator::new(
			self.peer_handler.clone(),
			self.peer_device_id,
			self.harness.library.id(),
		))
	}
}

async fn write_owner_file(path: &Path, content: &[u8]) -> anyhow::Result<()> {
	if let Some(parent) = path.parent() {
		tokio::fs::create_dir_all(parent).await?;
	}
	tokio::fs::write(path, content).await?;
	Ok(())
}

struct PlannerNode {
	_temp: TempDir,
	data_dir: PathBuf,
	core: Core,
	library: Arc<Library>,
}

impl PlannerNode {
	async fn new() -> anyhow::Result<Self> {
		let temp = TempDir::new()?;
		let data_dir = temp.path().join("planner_core");
		tokio::fs::create_dir_all(&data_dir).await?;
		let core = Core::new(data_dir.clone())
			.await
			.map_err(|e| anyhow::anyhow!("planner core init: {e}"))?;
		let library = core
			.libraries
			.list()
			.await
			.into_iter()
			.next()
			.ok_or_else(|| anyhow::anyhow!("planner default library missing"))?;
		Ok(Self {
			_temp: temp,
			data_dir,
			core,
			library,
		})
	}

	fn device_id(&self) -> Uuid {
		self.core.device.device_id().expect("device id")
	}

	fn session(&self) -> SessionContext {
		let mut session = SessionContext::device_session(
			self.device_id(),
			self.core.device.config().expect("device config").slug,
		);
		session.current_library_id = Some(self.library.id());
		session
	}

	async fn restart(self) -> anyhow::Result<Self> {
		let temp = self._temp;
		let data_dir = self.data_dir;
		let lib_id = self.library.id();
		self.core.libraries.close_library(lib_id).await?;
		drop(self.library);
		self.core
			.shutdown()
			.await
			.map_err(|e| anyhow::anyhow!("planner shutdown: {e}"))?;

		let core = Core::new(data_dir.clone())
			.await
			.map_err(|e| anyhow::anyhow!("planner restart: {e}"))?;
		let library = core
			.libraries
			.get_library(lib_id)
			.await
			.ok_or_else(|| anyhow::anyhow!("restarted library {lib_id} missing"))?;
		Ok(Self {
			_temp: temp,
			data_dir,
			core,
			library,
		})
	}

	/// Shut down Core after `AbortProcessSimulated` returned while SQLite still
	/// holds `Enumerating`/`InProgress`/staged rows, then reopen via `Core::new`.
	async fn crash_and_restart(self) -> anyhow::Result<Self> {
		self.restart().await
	}
}

/// Drives real `agent.enumerate_directory` through `RemoteOpsProtocolHandler::respond_call`,
/// recording commands and optionally rewriting/duplicating/failing specific RPCs.
struct RemoteOpsEnumerator {
	handler: Arc<RemoteOpsProtocolHandler>,
	peer_id: Uuid,
	library_id: Uuid,
	opened_cursors: Mutex<HashSet<String>>,
	closed_cursors: Mutex<HashSet<String>>,
	intercept: Mutex<Option<Intercept>>,
}

type Intercept =
	Box<dyn FnMut(&EnumerateDirectoryInput, Option<serde_json::Value>) -> InterceptDecision + Send>;

enum InterceptDecision {
	PassThrough,
	ReplaceRaw(serde_json::Value),
	DuplicateNextResponse(usize),
	InjectOutput(EnumerateDirectoryOutput),
}

impl RemoteOpsEnumerator {
	fn new(handler: Arc<RemoteOpsProtocolHandler>, peer_id: Uuid, library_id: Uuid) -> Self {
		Self {
			handler,
			peer_id,
			library_id,
			opened_cursors: Mutex::new(HashSet::new()),
			closed_cursors: Mutex::new(HashSet::new()),
			intercept: Mutex::new(None),
		}
	}

	fn set_interceptor<F>(&self, f: F)
	where
		F: FnMut(&EnumerateDirectoryInput, Option<serde_json::Value>) -> InterceptDecision
			+ Send
			+ 'static,
	{
		*self.intercept.lock().unwrap() = Some(Box::new(f));
	}

	fn assert_all_cursors_closed(&self) {
		let opened = self.opened_cursors.lock().unwrap();
		let closed = self.closed_cursors.lock().unwrap();
		assert!(
			!opened.is_empty(),
			"expected at least one opened cursor in test"
		);
		for cursor in opened.iter() {
			assert!(
				closed.contains(cursor),
				"cursor {cursor} opened but never explicitly closed"
			);
		}
	}
}

#[async_trait]
impl DirectoryEnumerator for RemoteOpsEnumerator {
	async fn enumerate(
		&self,
		_context: &Arc<CoreContext>,
		input: EnumerateDirectoryInput,
	) -> anyhow::Result<EnumerateDirectoryOutput> {
		if let EnumerationCommand::Close { cursor } = &input.command {
			self.closed_cursors.lock().unwrap().insert(cursor.clone());
		}

		// Allow injecting errors before contacting owner when testing retry/unavailable.
		let pre_decision = {
			let mut guard = self.intercept.lock().unwrap();
			guard
				.as_mut()
				.map(|f| f(&input, None))
				.unwrap_or(InterceptDecision::PassThrough)
		};
		match pre_decision {
			InterceptDecision::InjectOutput(out) => return Ok(out),
			InterceptDecision::ReplaceRaw(raw) => {
				return Ok(serde_json::from_value(raw)?);
			}
			InterceptDecision::PassThrough | InterceptDecision::DuplicateNextResponse(_) => {}
		}

		let payload = serde_json::to_value(&input)?;
		let resp = self
			.handler
			.respond_call(
				self.peer_id,
				"query:agent.enumerate_directory".to_string(),
				Some(self.library_id),
				payload,
			)
			.await;

		let raw = match resp {
			RemoteOpResponse::Ok(val) => val,
			RemoteOpResponse::Err(msg) => anyhow::bail!("remote_ops error: {msg}"),
			RemoteOpResponse::Log(_) => anyhow::bail!("unexpected remote_ops Log frame"),
		};

		if let Some(cursor) = raw.get("cursor").and_then(|v| v.as_str()) {
			self.opened_cursors
				.lock()
				.unwrap()
				.insert(cursor.to_string());
		}

		let post_decision = {
			let mut guard = self.intercept.lock().unwrap();
			guard
				.as_mut()
				.map(|f| f(&input, Some(raw.clone())))
				.unwrap_or(InterceptDecision::PassThrough)
		};
		match post_decision {
			InterceptDecision::InjectOutput(out) => Ok(out),
			InterceptDecision::ReplaceRaw(modified) => Ok(serde_json::from_value(modified)?),
			InterceptDecision::PassThrough | InterceptDecision::DuplicateNextResponse(_) => {
				Ok(serde_json::from_value(raw)?)
			}
		}
	}
}

async fn assert_no_bearer_token_persisted(db: &sea_orm::DatabaseConnection, token: &str) {
	let needle = token.strip_prefix("sdg_").unwrap_or(token);
	let plans = transfer_plan::Entity::find().all(db).await.unwrap();
	let roots = transfer_plan_root::Entity::find().all(db).await.unwrap();
	let attempts = transfer_plan_attempt::Entity::find().all(db).await.unwrap();
	let pages = transfer_plan_page::Entity::find().all(db).await.unwrap();
	let dirs = transfer_plan_pending_dir::Entity::find()
		.all(db)
		.await
		.unwrap();
	let entries = transfer_plan_entry::Entity::find().all(db).await.unwrap();
	let exclusions = transfer_plan_exclusion::Entity::find()
		.all(db)
		.await
		.unwrap();
	let conflicts = transfer_plan_conflict::Entity::find()
		.all(db)
		.await
		.unwrap();

	for dump in [
		format!("{plans:?}"),
		format!("{roots:?}"),
		format!("{attempts:?}"),
		format!("{pages:?}"),
		format!("{dirs:?}"),
		format!("{entries:?}"),
		format!("{exclusions:?}"),
		format!("{conflicts:?}"),
	] {
		assert!(
			!dump.contains(needle) && !dump.contains(token),
			"bearer token material found in persisted transfer_plan tables!"
		);
	}
}

fn dir_entry_names_recursively(dir: &Path) -> Vec<PathBuf> {
	let mut out = Vec::new();
	if !dir.exists() {
		return out;
	}
	for entry in std::fs::read_dir(dir).unwrap() {
		let entry = entry.unwrap();
		out.push(entry.path());
		if entry.file_type().unwrap().is_dir() {
			out.extend(dir_entry_names_recursively(&entry.path()));
		}
	}
	out
}

fn read_vm_rss_kib() -> Option<u64> {
	let status = std::fs::read_to_string("/proc/self/status").ok()?;
	for line in status.lines() {
		if let Some(rest) = line.strip_prefix("VmRSS:") {
			let num = rest
				.trim()
				.strip_suffix("kB")
				.unwrap_or(rest.trim())
				.trim()
				.parse::<u64>()
				.ok()?;
			return Some(num);
		}
	}
	None
}

static TEST_ISOLATION: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

#[tokio::test]
async fn plan_creation_persistence_boundaries_and_peer_isolation() -> anyhow::Result<()> {
	let _iso = TEST_ISOLATION.read().await;
	let planner = PlannerNode::new().await?;
	let owner = OwnerSetup::new("plan_create", planner.device_id()).await?;
	write_owner_file(&owner.source_dir.join("docs/readme.md"), b"hello").await?;
	let grant = owner.grant_read("").await?;

	let dest_dir = planner._temp.path().join("dest_empty");
	tokio::fs::create_dir_all(&dest_dir).await?;

	// Create via daemon JSON RPC helper to verify wire registration.
	let created_json = execute_json_operation_with_context(
		"action:transfer_plans.create.input",
		Some(planner.library.id()),
		json!({
			"source_device_id": owner.harness.device_id,
			"serving_library_id": owner.harness.library.id(),
			"source_id": owner.source_id,
			"grant": OwnerSetup::grant_ref(&grant),
			"destination_source_id": null,
			"destination_root_path": dest_dir,
			"roots": [{ "source_relative_segments": ["docs"], "destination_relative_segments": null }],
			"exclusions": [],
			"policy": {
				"destination_profile": "portable_strict",
				"conflict_policy": "block_for_review",
				"max_dir_retries": 3,
				"max_concurrent_dirs": 2
			}
		}),
		&planner.core.context,
		Caller::Local,
		None,
	)
	.await
	.map_err(anyhow::Error::msg)?;
	let detail: sd_core::ops::transfer_plans::TransferPlanDetail =
		serde_json::from_value(created_json)?;

	assert_eq!(detail.summary.status, TransferPlanStatus::Created);
	assert!(matches!(
		detail.summary.consistency,
		EnumerationConsistency::LiveNonSnapshot
	));
	assert!(!detail.summary.snapshot_guaranteed);
	assert!(!detail.summary.content_identity_guaranteed);
	assert!(!detail.summary.payload_authorization_ready);
	assert_eq!(
		detail.summary.payload_blocker.as_deref(),
		Some(PAYLOAD_AUTHORIZATION_BLOCKER)
	);
	assert_eq!(detail.roots.len(), 1);
	assert_eq!(detail.summary.grant.grant_id, grant.grant.id);

	// Verify queries work and return exact persisted state.
	let fetched = GetTransferPlanQuery::from_input(GetTransferPlanInput {
		plan_id: detail.summary.id,
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;
	assert_eq!(fetched.summary.id, detail.summary.id);

	let listed = ListTransferPlansQuery::from_input(ListTransferPlansInput::default())?
		.execute(planner.core.context.clone(), planner.session())
		.await?;
	assert_eq!(listed.total, 1);

	// Paired peers must be rejected from invoking transfer_plans ops on another device.
	for method in [
		"action:transfer_plans.create.input",
		"action:transfer_plans.enumerate.input",
		"action:transfer_plans.cancel.input",
		"query:transfer_plans.list",
		"query:transfer_plans.get",
	] {
		let resp = owner
			.peer_handler
			.respond_call(
				planner.device_id(),
				method.to_string(),
				Some(owner.harness.library.id()),
				json!({}),
			)
			.await;
		assert!(
			matches!(resp, RemoteOpResponse::Err(ref msg) if msg.contains("not allowed from a peer")),
			"{method} unexpectedly allowed from peer: {resp:?}"
		);
	}

	assert_no_bearer_token_persisted(planner.library.db().conn(), &grant.token).await;
	assert!(dir_entry_names_recursively(&dest_dir).is_empty());

	owner.harness.shutdown().await?;
	Ok(())
}

#[tokio::test]
async fn multiple_overlapping_roots_and_duplicate_page_dedup() -> anyhow::Result<()> {
	let _iso = TEST_ISOLATION.read().await;
	let planner = PlannerNode::new().await?;
	let owner = OwnerSetup::new("overlap_dup", planner.device_id()).await?;

	let mut expected_bytes = 0u64;
	// 300 files in alpha -> 2 pages (256 + 44) plus nested dir covered by alpha.
	for i in 0..300 {
		let data = format!("alpha-file-{i}");
		expected_bytes += data.len() as u64;
		write_owner_file(
			&owner.source_dir.join(format!("alpha/f_{i:03}.txt")),
			data.as_bytes(),
		)
		.await?;
	}
	write_owner_file(&owner.source_dir.join("alpha/deep/nested.txt"), b"nested").await?;
	expected_bytes += b"nested".len() as u64;
	write_owner_file(&owner.source_dir.join("beta/sub/doc.md"), b"beta-doc").await?;
	expected_bytes += b"beta-doc".len() as u64;

	let grant = owner.grant_read("").await?;
	let dest_dir = planner._temp.path().join("dest_overlap");
	tokio::fs::create_dir_all(&dest_dir).await?;

	let detail = CreateTransferPlanAction::from_input(CreateTransferPlanInput {
		source_device_id: owner.harness.device_id,
		serving_library_id: owner.harness.library.id(),
		source_id: owner.source_id,
		grant: OwnerSetup::grant_ref(&grant),
		destination_source_id: None,
		destination_root_path: dest_dir.clone(),
		roots: vec![
			TransferPlanRootInput {
				source_relative_segments: vec!["alpha".into(), "deep".into()],
				destination_relative_segments: Some(vec!["alpha".into(), "deep".into()]),
			},
			TransferPlanRootInput {
				source_relative_segments: vec!["alpha".into()],
				destination_relative_segments: None,
			},
			TransferPlanRootInput {
				source_relative_segments: vec!["alpha".into()],
				destination_relative_segments: Some(vec!["alpha".into()]),
			},
			TransferPlanRootInput {
				source_relative_segments: vec!["beta".into()],
				destination_relative_segments: Some(vec!["custom_beta".into()]),
			},
		],
		exclusions: vec![],
		policy: TransferPlanPolicy::default(),
	})
	.map_err(anyhow::Error::msg)?
	.execute(planner.library.clone(), planner.core.context.clone())
	.await?;

	assert_eq!(detail.roots[1].disposition, RootDisposition::Active);
	assert_eq!(
		detail.roots[2].disposition,
		RootDisposition::CollapsedDuplicate
	);
	assert_eq!(
		detail.roots[0].disposition,
		RootDisposition::CoveredByAncestor
	);
	assert_eq!(detail.roots[3].disposition, RootDisposition::Active);

	// Wrap enumerator to deliver duplicate page 0 and page 1 for "alpha".
	let base_enum = owner.enumerator();
	struct DupPageEnumerator {
		inner: Arc<RemoteOpsEnumerator>,
		pending_dup_alpha_p0: Mutex<Option<EnumerateDirectoryOutput>>,
	}
	#[async_trait]
	impl DirectoryEnumerator for DupPageEnumerator {
		async fn enumerate(
			&self,
			context: &Arc<CoreContext>,
			input: EnumerateDirectoryInput,
		) -> anyhow::Result<EnumerateDirectoryOutput> {
			if let EnumerationCommand::Next {
				cursor,
				page_number: 1,
			} = &input.command
			{
				if let Some(saved) = self.pending_dup_alpha_p0.lock().unwrap().take() {
					let _ = cursor;
					return Ok(saved);
				}
			}
			let out = self.inner.enumerate(context, input.clone()).await?;
			if let EnumerationCommand::Open {
				source_relative_segments,
			} = &input.command
			{
				if source_relative_segments == &vec!["alpha".to_string()] {
					if let EnumerateDirectoryOutput::Page(_) = &out {
						let raw = serde_json::to_value(&out)?;
						let cloned: EnumerateDirectoryOutput = serde_json::from_value(raw)?;
						*self.pending_dup_alpha_p0.lock().unwrap() = Some(cloned);
					}
				}
			}
			Ok(out)
		}
	}

	let wrapper = Arc::new(DupPageEnumerator {
		inner: base_enum.clone(),
		pending_dup_alpha_p0: Mutex::new(None),
	});

	let summary = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		detail.summary.id,
		grant.token.clone(),
		None,
		false,
		wrapper,
	)
	.await
	.map_err(anyhow::Error::msg)?;

	assert_eq!(summary.status, TransferPlanStatus::ReadyForExecution);
	assert_eq!(summary.planned_files, 302);
	assert_eq!(summary.planned_bytes, expected_bytes);
	assert_eq!(summary.conflict_count, 0);
	assert!(!summary.payload_authorization_ready);
	assert_eq!(
		summary.payload_blocker.as_deref(),
		Some(PAYLOAD_AUTHORIZATION_BLOCKER)
	);

	// Check destination segments mapping for custom_beta/sub/doc.md
	let entries = ListTransferPlanEntriesQuery::from_input(ListTransferPlanEntriesInput {
		plan_id: detail.summary.id,
		state: Some(TransferPlanEntryState::Planned),
		root_id: None,
		limit: Some(500),
		offset: Some(0),
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;
	assert!(entries.entries.iter().any(|e| {
		e.source_relative_segments == ["beta", "sub", "doc.md"]
			&& e.destination_relative_segments == ["custom_beta", "sub", "doc.md"]
	}));

	base_enum.assert_all_cursors_closed();
	assert_no_bearer_token_persisted(planner.library.db().conn(), &grant.token).await;
	assert!(dir_entry_names_recursively(&dest_dir).is_empty());

	owner.harness.shutdown().await?;
	Ok(())
}

#[tokio::test]
async fn multipage_large_tree_and_bounded_memory() -> anyhow::Result<()> {
	// Hold exclusive isolation lock while sampling process-wide VmRSS so other
	// tests initializing Core/Iroh engines do not skew RSS measurement.
	let _iso = TEST_ISOLATION.write().await;
	let planner = PlannerNode::new().await?;
	let owner = OwnerSetup::new("large_tree", planner.device_id()).await?;

	// Build 3,500 files (600 directly in root + 290*10 in subdirectories) -> 12+ pages total.
	let mut total_bytes = 0u64;
	let mut total_files = 0u64;
	for i in 0..600 {
		let p = owner.source_dir.join(format!("big/root_f_{i:04}.dat"));
		let payload = format!("r{i}");
		total_bytes += payload.len() as u64;
		total_files += 1;
		write_owner_file(&p, payload.as_bytes()).await?;
	}
	for d in 0..10 {
		for f in 0..290 {
			let p = owner
				.source_dir
				.join(format!("big/sub_{d:02}/f_{f:04}.dat"));
			let payload = format!("d{d}f{f}");
			total_bytes += payload.len() as u64;
			total_files += 1;
			write_owner_file(&p, payload.as_bytes()).await?;
		}
	}

	let grant = owner.grant_read("").await?;
	let dest_dir = planner._temp.path().join("dest_large");
	tokio::fs::create_dir_all(&dest_dir).await?;

	let detail = CreateTransferPlanAction::from_input(CreateTransferPlanInput {
		source_device_id: owner.harness.device_id,
		serving_library_id: owner.harness.library.id(),
		source_id: owner.source_id,
		grant: OwnerSetup::grant_ref(&grant),
		destination_source_id: None,
		destination_root_path: dest_dir,
		roots: vec![TransferPlanRootInput {
			source_relative_segments: vec!["big".into()],
			destination_relative_segments: None,
		}],
		exclusions: vec![],
		policy: TransferPlanPolicy::default(),
	})
	.map_err(anyhow::Error::msg)?
	.execute(planner.library.clone(), planner.core.context.clone())
	.await?;

	let started_at = std::time::Instant::now();
	let rss_before_kib = read_vm_rss_kib();
	let enumerator = owner.enumerator();
	let summary = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		detail.summary.id,
		grant.token.clone(),
		None,
		false,
		enumerator.clone(),
	)
	.await
	.map_err(anyhow::Error::msg)?;
	let rss_after_kib = read_vm_rss_kib();
	let elapsed_ms = started_at.elapsed().as_millis();

	assert_eq!(summary.status, TransferPlanStatus::ReadyForExecution);
	assert_eq!(summary.planned_files, total_files);
	assert_eq!(summary.planned_bytes, total_bytes);
	assert_eq!(summary.completed_dirs, 11);

	if let (Some(before), Some(after)) = (rss_before_kib, rss_after_kib) {
		let delta_kib = after.saturating_sub(before);
		let delta_mib = delta_kib / 1024;
		println!(
			"LARGE_TREE_METRICS files={} dirs={} elapsed_ms={} rss_before_kib={} rss_after_kib={} delta_kib={} delta_mib={}",
			summary.planned_files,
			summary.planned_dirs,
			elapsed_ms,
			before,
			after,
			delta_kib,
			delta_mib
		);
		assert!(
			delta_mib < 64,
			"excessive RSS delta ({delta_mib} MiB) during bounded planning"
		);
	}

	// Paginate through all planned entries with bounded limit.
	let mut seen_ids = HashSet::new();
	let mut offset = 0u64;
	loop {
		let page = ListTransferPlanEntriesQuery::from_input(ListTransferPlanEntriesInput {
			plan_id: detail.summary.id,
			state: None,
			root_id: None,
			limit: Some(250),
			offset: Some(offset),
		})?
		.execute(planner.core.context.clone(), planner.session())
		.await?;
		if page.entries.is_empty() {
			break;
		}
		for e in &page.entries {
			assert!(
				seen_ids.insert(e.id),
				"duplicate entry id returned across pages"
			);
		}
		offset += page.entries.len() as u64;
	}
	assert_eq!(
		seen_ids.len() as u64,
		summary.planned_files + summary.planned_dirs
	);

	enumerator.assert_all_cursors_closed();
	owner.harness.shutdown().await?;
	Ok(())
}

#[tokio::test]
async fn interrupted_enumeration_daemon_restart_and_idempotent_recovery() -> anyhow::Result<()> {
	let _iso = TEST_ISOLATION.read().await;
	let planner = PlannerNode::new().await?;
	let owner = OwnerSetup::new("restart_recovery", planner.device_id()).await?;

	write_owner_file(&owner.source_dir.join("aaa_done/one.txt"), b"111").await?;
	write_owner_file(&owner.source_dir.join("aaa_done/sub/two.txt"), b"2222").await?;
	let mut interrupted_bytes = 7u64;
	for i in 0..600 {
		let body = format!("part-{i:04}");
		interrupted_bytes += body.len() as u64;
		write_owner_file(
			&owner.source_dir.join(format!("zzz_multi/f_{i:04}.txt")),
			body.as_bytes(),
		)
		.await?;
	}

	let grant = owner.grant_read("").await?;
	let dest_dir = planner._temp.path().join("dest_restart");
	tokio::fs::create_dir_all(&dest_dir).await?;

	let detail = CreateTransferPlanAction::from_input(CreateTransferPlanInput {
		source_device_id: owner.harness.device_id,
		serving_library_id: owner.harness.library.id(),
		source_id: owner.source_id,
		grant: OwnerSetup::grant_ref(&grant),
		destination_source_id: None,
		destination_root_path: dest_dir,
		roots: vec![
			TransferPlanRootInput {
				source_relative_segments: vec!["aaa_done".into()],
				destination_relative_segments: None,
			},
			TransferPlanRootInput {
				source_relative_segments: vec!["zzz_multi".into()],
				destination_relative_segments: None,
			},
		],
		exclusions: vec![],
		policy: TransferPlanPolicy {
			max_concurrent_dirs: 1,
			..Default::default()
		},
	})
	.map_err(anyhow::Error::msg)?
	.execute(planner.library.clone(), planner.core.context.clone())
	.await?;

	struct CrashAfterPage0 {
		abort_on_zzz: AtomicBool,
	}
	#[async_trait]
	impl PlannerObserver for CrashAfterPage0 {
		async fn on_event(&self, event: PlannerLifecycleHook) -> PlannerHookAction {
			if let PlannerLifecycleHook::PagePersisted {
				dir_segments,
				page_number: 0,
				end_of_directory: false,
				..
			} = event
			{
				if dir_segments == ["zzz_multi"] && !self.abort_on_zzz.swap(true, Ordering::AcqRel)
				{
					return PlannerHookAction::AbortProcessSimulated;
				}
			}
			PlannerHookAction::Continue
		}
	}

	let observer = Arc::new(CrashAfterPage0 {
		abort_on_zzz: AtomicBool::new(false),
	});
	register_planner_observer(detail.summary.id, observer);

	let enumerator = owner.enumerator();
	let err = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		detail.summary.id,
		grant.token.clone(),
		None,
		false,
		enumerator.clone(),
	)
	.await
	.expect_err("simulated abort should stop mid-enumeration");
	unregister_planner_observer(detail.summary.id);
	assert!(
		err.contains("simulated process abort"),
		"unexpected error: {err}"
	);

	// Verify DB left with Enumerating status, completed aaa_done, and staged rows hidden.
	let pre_restart = GetTransferPlanQuery::from_input(GetTransferPlanInput {
		plan_id: detail.summary.id,
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;
	assert_eq!(pre_restart.summary.status, TransferPlanStatus::Enumerating);
	let visible_before_restart =
		ListTransferPlanEntriesQuery::from_input(ListTransferPlanEntriesInput {
			plan_id: detail.summary.id,
			state: None,
			root_id: None,
			limit: Some(100),
			offset: Some(0),
		})?
		.execute(planner.core.context.clone(), planner.session())
		.await?;
	// Only aaa_done depth-0 entries (root dir, one.txt, sub dir) are visible as planned;
	// zzz_multi staged page is isolated and aaa_done/sub remains Pending under BFS order.
	assert_eq!(visible_before_restart.total, 3);

	// Restart daemon against same data directory -> reconcile_on_library_open runs automatically.
	let planner = planner.crash_and_restart().await?;
	// Call reconcile a second time to verify idempotency.
	let _ = reconcile_interrupted_plans(&planner.library)
		.await
		.map_err(anyhow::Error::msg)?;

	let post_restart = GetTransferPlanQuery::from_input(GetTransferPlanInput {
		plan_id: detail.summary.id,
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;
	assert_eq!(
		post_restart.summary.status,
		TransferPlanStatus::AwaitingAuthorization
	);
	assert_eq!(post_restart.summary.completed_dirs, 1);
	assert_eq!(post_restart.summary.pending_dirs, 2);

	let attempts_after_restart =
		ListTransferPlanAttemptsQuery::from_input(ListTransferPlanAttemptsInput {
			plan_id: detail.summary.id,
			plan_pass: None,
			limit: Some(50),
			offset: Some(0),
		})?
		.execute(planner.core.context.clone(), planner.session())
		.await?;
	assert!(attempts_after_restart
		.attempts
		.iter()
		.any(|a| a.directory_relative_segments == ["zzz_multi"]
			&& a.status == AttemptStatus::Interrupted
			&& !a.end_of_directory));

	// Resume after restart with bearer token. Previously completed aaa_done dirs are NOT re-run.
	let resumed = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		detail.summary.id,
		grant.token.clone(),
		None,
		false,
		enumerator.clone(),
	)
	.await
	.map_err(anyhow::Error::msg)?;

	assert_eq!(resumed.status, TransferPlanStatus::ReadyForExecution);
	assert_eq!(resumed.planned_files, 602);
	assert_eq!(resumed.planned_bytes, interrupted_bytes);
	assert_eq!(resumed.completed_dirs, 3);

	let attempts_final =
		ListTransferPlanAttemptsQuery::from_input(ListTransferPlanAttemptsInput {
			plan_id: detail.summary.id,
			plan_pass: None,
			limit: Some(50),
			offset: Some(0),
		})?
		.execute(planner.core.context.clone(), planner.session())
		.await?;
	let aaa_attempts = attempts_final
		.attempts
		.iter()
		.filter(|a| a.directory_relative_segments == ["aaa_done"])
		.count();
	assert_eq!(
		aaa_attempts, 1,
		"completed unrelated directory should not be re-enumerated on recovery"
	);

	// Also verify graceful daemon shutdown mid-run pauses cleanly to AwaitingAuthorization instead of Cancelling.
	let detail2 = CreateTransferPlanAction::from_input(CreateTransferPlanInput {
		source_device_id: owner.harness.device_id,
		serving_library_id: owner.harness.library.id(),
		source_id: owner.source_id,
		grant: OwnerSetup::grant_ref(&grant),
		destination_source_id: None,
		destination_root_path: planner._temp.path().join("dest_shutdown"),
		roots: vec![TransferPlanRootInput {
			source_relative_segments: vec!["zzz_multi".into()],
			destination_relative_segments: None,
		}],
		exclusions: vec![],
		policy: TransferPlanPolicy {
			max_concurrent_dirs: 1,
			..Default::default()
		},
	})
	.map_err(anyhow::Error::msg)?
	.execute(planner.library.clone(), planner.core.context.clone())
	.await?;

	struct HoldOnPage0 {
		reached: Arc<Notify>,
		proceed: Arc<Notify>,
	}
	#[async_trait]
	impl PlannerObserver for HoldOnPage0 {
		async fn on_event(&self, event: PlannerLifecycleHook) -> PlannerHookAction {
			if let PlannerLifecycleHook::PagePersisted { page_number: 0, .. } = event {
				self.reached.notify_waiters();
				self.proceed.notified().await;
			}
			PlannerHookAction::Continue
		}
	}
	let reached = Arc::new(Notify::new());
	let proceed = Arc::new(Notify::new());
	register_planner_observer(
		detail2.summary.id,
		Arc::new(HoldOnPage0 {
			reached: reached.clone(),
			proceed: proceed.clone(),
		}),
	);

	let lib_clone = planner.library.clone();
	let ctx_clone = planner.core.context.clone();
	let token_clone = grant.token.clone();
	let enum_clone = enumerator.clone();
	let plan2_id = detail2.summary.id;
	let run_handle = tokio::spawn(async move {
		enumerate_plan_with(
			&lib_clone,
			&ctx_clone,
			plan2_id,
			token_clone,
			None,
			false,
			enum_clone,
		)
		.await
	});

	reached.notified().await;
	let lib_id = planner.library.id();
	let data_dir = planner.data_dir.clone();
	let temp = planner._temp;
	let close_fut = planner.core.libraries.close_library(lib_id);
	proceed.notify_waiters();
	close_fut.await?;
	let shutdown_summary = run_handle.await?.map_err(anyhow::Error::msg)?;
	unregister_planner_observer(plan2_id);
	assert_eq!(
		shutdown_summary.status,
		TransferPlanStatus::AwaitingAuthorization
	);

	drop(planner.library);
	planner
		.core
		.shutdown()
		.await
		.map_err(|e| anyhow::anyhow!("planner shutdown: {e}"))?;
	let core2 = Core::new(data_dir.clone())
		.await
		.map_err(|e| anyhow::anyhow!("planner restart: {e}"))?;
	let lib2 = core2
		.libraries
		.get_library(lib_id)
		.await
		.ok_or_else(|| anyhow::anyhow!("restarted library {lib_id} missing"))?;
	let planner = PlannerNode {
		_temp: temp,
		data_dir,
		core: core2,
		library: lib2,
	};
	let resumed2 = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		plan2_id,
		grant.token.clone(),
		None,
		false,
		enumerator,
	)
	.await
	.map_err(anyhow::Error::msg)?;
	assert_eq!(resumed2.status, TransferPlanStatus::ReadyForExecution);
	assert_eq!(resumed2.planned_files, 600);

	owner.harness.shutdown().await?;
	Ok(())
}

#[tokio::test]
async fn expired_cursor_and_invalid_cursor_recovery() -> anyhow::Result<()> {
	let _iso = TEST_ISOLATION.read().await;
	let planner = PlannerNode::new().await?;
	let owner = OwnerSetup::new("cursor_expiry", planner.device_id()).await?;

	for i in 0..600 {
		write_owner_file(
			&owner.source_dir.join(format!("multi/item_{i:04}.txt")),
			b"x",
		)
		.await?;
	}
	let grant = owner.grant_read("").await?;
	let dest_dir = planner._temp.path().join("dest_cursor");
	tokio::fs::create_dir_all(&dest_dir).await?;

	let detail = CreateTransferPlanAction::from_input(CreateTransferPlanInput {
		source_device_id: owner.harness.device_id,
		serving_library_id: owner.harness.library.id(),
		source_id: owner.source_id,
		grant: OwnerSetup::grant_ref(&grant),
		destination_source_id: None,
		destination_root_path: dest_dir,
		roots: vec![TransferPlanRootInput {
			source_relative_segments: vec!["multi".into()],
			destination_relative_segments: None,
		}],
		exclusions: vec![],
		policy: TransferPlanPolicy {
			max_dir_retries: 4,
			..Default::default()
		},
	})
	.map_err(anyhow::Error::msg)?
	.execute(planner.library.clone(), planner.core.context.clone())
	.await?;

	let enumerator = owner.enumerator();
	let next_calls = Arc::new(AtomicUsize::new(0));
	let next_calls_cb = next_calls.clone();
	enumerator.set_interceptor(move |input, raw| {
		if raw.is_none() {
			if let EnumerationCommand::Next { page_number: 1, .. } = input.command {
				let n = next_calls_cb.fetch_add(1, Ordering::AcqRel);
				if n == 0 {
					return InterceptDecision::InjectOutput(EnumerateDirectoryOutput::Error {
						code: EnumerationError::CursorExpired,
					});
				}
				if n == 1 {
					return InterceptDecision::InjectOutput(EnumerateDirectoryOutput::Error {
						code: EnumerationError::InvalidCursor,
					});
				}
			}
		}
		InterceptDecision::PassThrough
	});

	let summary = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		detail.summary.id,
		grant.token.clone(),
		None,
		false,
		enumerator.clone(),
	)
	.await
	.map_err(anyhow::Error::msg)?;

	assert_eq!(summary.status, TransferPlanStatus::ReadyForExecution);
	assert_eq!(summary.planned_files, 600);
	assert_eq!(summary.planned_bytes, 600);

	let attempts = ListTransferPlanAttemptsQuery::from_input(ListTransferPlanAttemptsInput {
		plan_id: detail.summary.id,
		plan_pass: None,
		limit: Some(50),
		offset: Some(0),
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;
	assert_eq!(attempts.attempts.len(), 3);
	assert_eq!(attempts.attempts[0].status, AttemptStatus::Invalidated);
	assert_eq!(attempts.attempts[1].status, AttemptStatus::Invalidated);
	assert_eq!(attempts.attempts[2].status, AttemptStatus::Completed);
	assert!(attempts.attempts[2].end_of_directory);

	enumerator.assert_all_cursors_closed();
	owner.harness.shutdown().await?;
	Ok(())
}

#[tokio::test]
async fn directory_replacement_source_changes_and_second_pass_observation() -> anyhow::Result<()> {
	let _iso = TEST_ISOLATION.read().await;
	let planner = PlannerNode::new().await?;
	let owner = OwnerSetup::new("source_changes", planner.device_id()).await?;

	write_owner_file(&owner.source_dir.join("tree/keep.txt"), b"keep").await?;
	write_owner_file(&owner.source_dir.join("tree/remove.txt"), b"gone").await?;
	write_owner_file(&owner.source_dir.join("tree/rename_me.txt"), b"move").await?;
	write_owner_file(&owner.source_dir.join("tree/modify.txt"), b"v1").await?;
	write_owner_file(&owner.source_dir.join("tree/sub/child.txt"), b"inner").await?;
	write_owner_file(&owner.source_dir.join("tree/vanish/temp.txt"), b"vanish").await?;

	let grant = owner.grant_read("").await?;
	let dest_dir = planner._temp.path().join("dest_changes");
	tokio::fs::create_dir_all(&dest_dir).await?;

	let detail = CreateTransferPlanAction::from_input(CreateTransferPlanInput {
		source_device_id: owner.harness.device_id,
		serving_library_id: owner.harness.library.id(),
		source_id: owner.source_id,
		grant: OwnerSetup::grant_ref(&grant),
		destination_source_id: None,
		destination_root_path: dest_dir,
		roots: vec![TransferPlanRootInput {
			source_relative_segments: vec!["tree".into()],
			destination_relative_segments: None,
		}],
		exclusions: vec![],
		policy: TransferPlanPolicy::default(),
	})
	.map_err(anyhow::Error::msg)?
	.execute(planner.library.clone(), planner.core.context.clone())
	.await?;

	let enumerator = owner.enumerator();
	let pass1 = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		detail.summary.id,
		grant.token.clone(),
		None,
		false,
		enumerator.clone(),
	)
	.await
	.map_err(anyhow::Error::msg)?;
	assert_eq!(pass1.status, TransferPlanStatus::ReadyForExecution);
	assert_eq!(pass1.planned_files, 6);
	assert_eq!(pass1.current_pass, 1);

	// Mutate live source: add, remove, rename, modify metadata, and replace dir with file / delete dir.
	write_owner_file(&owner.source_dir.join("tree/added.txt"), b"brand-new").await?;
	tokio::fs::remove_file(owner.source_dir.join("tree/remove.txt")).await?;
	tokio::fs::rename(
		owner.source_dir.join("tree/rename_me.txt"),
		owner.source_dir.join("tree/renamed.txt"),
	)
	.await?;
	write_owner_file(
		&owner.source_dir.join("tree/modify.txt"),
		b"version-2-much-longer",
	)
	.await?;
	tokio::fs::remove_dir_all(owner.source_dir.join("tree/sub")).await?;
	write_owner_file(&owner.source_dir.join("tree/sub"), b"now-a-file").await?;
	tokio::fs::remove_dir_all(owner.source_dir.join("tree/vanish")).await?;

	// Also simulate disappearing child between parent discovery and child Open via second dir `poof`.
	write_owner_file(&owner.source_dir.join("tree/poof/inside.txt"), b"poof").await?;
	let poof_dir = owner.source_dir.join("tree/poof");
	struct DeletePoofAfterRootPage0 {
		poof_dir: PathBuf,
		deleted: AtomicBool,
	}
	#[async_trait]
	impl PlannerObserver for DeletePoofAfterRootPage0 {
		async fn on_event(&self, event: PlannerLifecycleHook) -> PlannerHookAction {
			if let PlannerLifecycleHook::PagePersisted {
				dir_segments,
				end_of_directory: true,
				..
			} = event
			{
				if dir_segments == ["tree"] && !self.deleted.swap(true, Ordering::AcqRel) {
					let _ = std::fs::remove_dir_all(&self.poof_dir);
				}
			}
			PlannerHookAction::Continue
		}
	}
	register_planner_observer(
		detail.summary.id,
		Arc::new(DeletePoofAfterRootPage0 {
			poof_dir,
			deleted: AtomicBool::new(false),
		}),
	);

	let pass2 = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		detail.summary.id,
		grant.token.clone(),
		None,
		true,
		enumerator.clone(),
	)
	.await
	.map_err(anyhow::Error::msg)?;
	unregister_planner_observer(detail.summary.id);

	assert_eq!(pass2.current_pass, 2);
	assert_eq!(pass2.status, TransferPlanStatus::EnumerationIncomplete);
	assert_eq!(pass2.incomplete_dirs, 1);

	let entries = ListTransferPlanEntriesQuery::from_input(ListTransferPlanEntriesInput {
		plan_id: detail.summary.id,
		state: Some(TransferPlanEntryState::Planned),
		root_id: None,
		limit: Some(200),
		offset: Some(0),
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;
	let names: HashSet<&str> = entries
		.entries
		.iter()
		.map(|e| e.source_name.as_str())
		.collect();
	assert!(names.contains("keep.txt"));
	assert!(names.contains("added.txt"));
	assert!(names.contains("renamed.txt"));
	assert!(names.contains("modify.txt"));
	assert!(names.contains("sub"));
	assert!(!names.contains("remove.txt"));
	assert!(!names.contains("rename_me.txt"));
	assert!(!names.contains("child.txt"));
	assert!(!names.contains("temp.txt"));

	let modified_entry = entries
		.entries
		.iter()
		.find(|e| e.source_name == "modify.txt")
		.expect("modify.txt entry");
	assert!(modified_entry.metadata_changed);
	assert_eq!(modified_entry.plan_pass, 2);

	let superseded = ListTransferPlanEntriesQuery::from_input(ListTransferPlanEntriesInput {
		plan_id: detail.summary.id,
		state: Some(TransferPlanEntryState::Superseded),
		root_id: None,
		limit: Some(200),
		offset: Some(0),
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;
	assert!(superseded
		.entries
		.iter()
		.any(|e| e.source_name == "remove.txt"));
	assert!(superseded
		.entries
		.iter()
		.any(|e| e.source_name == "rename_me.txt"));

	let exclusions =
		ListTransferPlanExclusionsQuery::from_input(ListTransferPlanExclusionsInput {
			plan_id: detail.summary.id,
			blocking_only: true,
			limit: Some(50),
			offset: Some(0),
		})?
		.execute(planner.core.context.clone(), planner.session())
		.await?;
	assert!(exclusions
		.exclusions
		.iter()
		.any(|ex| ex.source_relative_segments == ["tree", "poof"]
			&& ex.reason == ExclusionReason::DirectoryNotFound));

	// Pass 1 attempts remain distinguishable from Pass 2 attempts.
	let p1_attempts = ListTransferPlanAttemptsQuery::from_input(ListTransferPlanAttemptsInput {
		plan_id: detail.summary.id,
		plan_pass: Some(1),
		limit: Some(50),
		offset: Some(0),
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;
	let p2_attempts = ListTransferPlanAttemptsQuery::from_input(ListTransferPlanAttemptsInput {
		plan_id: detail.summary.id,
		plan_pass: Some(2),
		limit: Some(50),
		offset: Some(0),
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;
	assert!(!p1_attempts.attempts.is_empty());
	assert!(!p2_attempts.attempts.is_empty());
	assert!(p1_attempts.attempts.iter().all(|a| a.plan_pass == 1));
	assert!(p2_attempts.attempts.iter().all(|a| a.plan_pass == 2));

	// Replacing a child dir while pending -> NotDirectory when sub_dir was a file before opening.
	write_owner_file(&owner.source_dir.join("replace_parent/target/x.txt"), b"x").await?;
	let plan_not_dir = CreateTransferPlanAction::from_input(CreateTransferPlanInput {
		source_device_id: owner.harness.device_id,
		serving_library_id: owner.harness.library.id(),
		source_id: owner.source_id,
		grant: OwnerSetup::grant_ref(&grant),
		destination_source_id: None,
		destination_root_path: planner._temp.path().join("dest_not_dir"),
		roots: vec![TransferPlanRootInput {
			source_relative_segments: vec!["replace_parent".into()],
			destination_relative_segments: None,
		}],
		exclusions: vec![],
		policy: TransferPlanPolicy::default(),
	})
	.map_err(anyhow::Error::msg)?
	.execute(planner.library.clone(), planner.core.context.clone())
	.await?;

	struct ReplaceWithFileOnParentOpen {
		target_dir: PathBuf,
		done: AtomicBool,
	}
	#[async_trait]
	impl PlannerObserver for ReplaceWithFileOnParentOpen {
		async fn on_event(&self, event: PlannerLifecycleHook) -> PlannerHookAction {
			if let PlannerLifecycleHook::PagePersisted {
				dir_segments,
				end_of_directory: true,
				..
			} = event
			{
				if dir_segments == ["replace_parent"] && !self.done.swap(true, Ordering::AcqRel) {
					let _ = std::fs::remove_dir_all(&self.target_dir);
					let _ = std::fs::write(&self.target_dir, b"replaced-dir-with-file");
				}
			}
			PlannerHookAction::Continue
		}
	}
	register_planner_observer(
		plan_not_dir.summary.id,
		Arc::new(ReplaceWithFileOnParentOpen {
			target_dir: owner.source_dir.join("replace_parent/target"),
			done: AtomicBool::new(false),
		}),
	);
	let not_dir_summary = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		plan_not_dir.summary.id,
		grant.token.clone(),
		None,
		false,
		enumerator,
	)
	.await
	.map_err(anyhow::Error::msg)?;
	unregister_planner_observer(plan_not_dir.summary.id);
	assert_eq!(
		not_dir_summary.status,
		TransferPlanStatus::EnumerationIncomplete
	);
	let not_dir_excls =
		ListTransferPlanExclusionsQuery::from_input(ListTransferPlanExclusionsInput {
			plan_id: plan_not_dir.summary.id,
			blocking_only: true,
			limit: Some(20),
			offset: Some(0),
		})?
		.execute(planner.core.context.clone(), planner.session())
		.await?;
	assert!(not_dir_excls
		.exclusions
		.iter()
		.any(|e| e.reason == ExclusionReason::NotDirectory));

	owner.harness.shutdown().await?;
	Ok(())
}

#[tokio::test]
async fn source_detachment_and_mid_enumeration_grant_revocation() -> anyhow::Result<()> {
	let _iso = TEST_ISOLATION.read().await;
	let planner = PlannerNode::new().await?;
	let owner = OwnerSetup::new("detach_and_revoke", planner.device_id()).await?;

	write_owner_file(&owner.source_dir.join("part1/a.txt"), b"aaa").await?;
	write_owner_file(&owner.source_dir.join("part2/b.txt"), b"bbb").await?;
	let grant1 = owner.grant_read("").await?;

	// 1. Source detachment mid-enumeration -> EnumerationIncomplete, preserves part1, resumes cleanly.
	let detail1 = CreateTransferPlanAction::from_input(CreateTransferPlanInput {
		source_device_id: owner.harness.device_id,
		serving_library_id: owner.harness.library.id(),
		source_id: owner.source_id,
		grant: OwnerSetup::grant_ref(&grant1),
		destination_source_id: None,
		destination_root_path: planner._temp.path().join("dest_detach"),
		roots: vec![
			TransferPlanRootInput {
				source_relative_segments: vec!["part1".into()],
				destination_relative_segments: None,
			},
			TransferPlanRootInput {
				source_relative_segments: vec!["part2".into()],
				destination_relative_segments: None,
			},
		],
		exclusions: vec![],
		policy: TransferPlanPolicy {
			max_concurrent_dirs: 1,
			..Default::default()
		},
	})
	.map_err(anyhow::Error::msg)?
	.execute(planner.library.clone(), planner.core.context.clone())
	.await?;

	let enumerator = owner.enumerator();
	let detach = Arc::new(AtomicBool::new(true));
	let detach_cb = detach.clone();
	enumerator.set_interceptor(move |input, raw| {
		if raw.is_none() && detach_cb.load(Ordering::Acquire) {
			if let EnumerationCommand::Open {
				source_relative_segments,
			} = &input.command
			{
				if source_relative_segments == &vec!["part2".to_string()] {
					return InterceptDecision::InjectOutput(EnumerateDirectoryOutput::Error {
						code: EnumerationError::SourceUnavailable,
					});
				}
			}
		}
		InterceptDecision::PassThrough
	});

	let detached_summary = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		detail1.summary.id,
		grant1.token.clone(),
		None,
		false,
		enumerator.clone(),
	)
	.await
	.map_err(anyhow::Error::msg)?;
	assert_eq!(
		detached_summary.status,
		TransferPlanStatus::EnumerationIncomplete
	);
	assert_eq!(detached_summary.completed_dirs, 1);
	assert_eq!(detached_summary.pending_dirs, 1);

	detach.store(false, Ordering::Release);
	let reattached = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		detail1.summary.id,
		grant1.token.clone(),
		None,
		false,
		enumerator.clone(),
	)
	.await
	.map_err(anyhow::Error::msg)?;
	assert_eq!(reattached.status, TransferPlanStatus::ReadyForExecution);
	assert_eq!(reattached.planned_files, 2);

	// 2. Owner revokes grant mid-enumeration -> AwaitingAuthorization, new grant completes plan.
	let detail2 = CreateTransferPlanAction::from_input(CreateTransferPlanInput {
		source_device_id: owner.harness.device_id,
		serving_library_id: owner.harness.library.id(),
		source_id: owner.source_id,
		grant: OwnerSetup::grant_ref(&grant1),
		destination_source_id: None,
		destination_root_path: planner._temp.path().join("dest_revoke"),
		roots: vec![
			TransferPlanRootInput {
				source_relative_segments: vec!["part1".into()],
				destination_relative_segments: None,
			},
			TransferPlanRootInput {
				source_relative_segments: vec!["part2".into()],
				destination_relative_segments: None,
			},
		],
		exclusions: vec![],
		policy: TransferPlanPolicy {
			max_concurrent_dirs: 1,
			..Default::default()
		},
	})
	.map_err(anyhow::Error::msg)?
	.execute(planner.library.clone(), planner.core.context.clone())
	.await?;

	let part1_done = Arc::new(Notify::new());
	let revoke_applied = Arc::new(Notify::new());
	struct RevokeGate {
		part1_done: Arc<Notify>,
		revoke_applied: Arc<Notify>,
		fired: AtomicBool,
	}
	#[async_trait]
	impl PlannerObserver for RevokeGate {
		async fn on_event(&self, event: PlannerLifecycleHook) -> PlannerHookAction {
			if let PlannerLifecycleHook::DirectoryCompleted { dir_segments, .. } = event {
				if dir_segments == ["part1"] && !self.fired.swap(true, Ordering::AcqRel) {
					self.part1_done.notify_waiters();
					self.revoke_applied.notified().await;
				}
			}
			PlannerHookAction::Continue
		}
	}
	register_planner_observer(
		detail2.summary.id,
		Arc::new(RevokeGate {
			part1_done: part1_done.clone(),
			revoke_applied: revoke_applied.clone(),
			fired: AtomicBool::new(false),
		}),
	);

	let lib2 = planner.library.clone();
	let ctx2 = planner.core.context.clone();
	let tok2 = grant1.token.clone();
	let enum2 = owner.enumerator();
	let plan2_id = detail2.summary.id;
	let task = tokio::spawn(async move {
		enumerate_plan_with(&lib2, &ctx2, plan2_id, tok2, None, false, enum2).await
	});

	part1_done.notified().await;
	owner.revoke_grant(grant1.grant.id).await?;
	revoke_applied.notify_waiters();

	let halted_summary = task.await?.map_err(anyhow::Error::msg)?;
	unregister_planner_observer(plan2_id);
	assert_eq!(
		halted_summary.status,
		TransferPlanStatus::AwaitingAuthorization
	);
	assert_eq!(halted_summary.completed_dirs, 1);
	assert_eq!(halted_summary.pending_dirs, 1);

	let grant2 = owner.grant_read("").await?;
	let completed_summary = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		plan2_id,
		grant2.token.clone(),
		Some(OwnerSetup::grant_ref(&grant2)),
		false,
		owner.enumerator(),
	)
	.await
	.map_err(anyhow::Error::msg)?;
	assert_eq!(
		completed_summary.status,
		TransferPlanStatus::ReadyForExecution
	);
	assert_eq!(completed_summary.planned_files, 2);
	assert_eq!(completed_summary.grant.grant_id, grant2.grant.id);

	assert_no_bearer_token_persisted(planner.library.db().conn(), &grant2.token).await;
	owner.harness.shutdown().await?;
	Ok(())
}

#[tokio::test]
async fn destination_conflicts_all_rules_preserved_and_excluded() -> anyhow::Result<()> {
	let _iso = TEST_ISOLATION.read().await;
	let planner = PlannerNode::new().await?;
	let owner = OwnerSetup::new("conflicts_all", planner.device_id()).await?;

	// Case-insensitive collision across two folders mapped to same dest root.
	write_owner_file(&owner.source_dir.join("r1/Report.txt"), b"upper").await?;
	write_owner_file(&owner.source_dir.join("r2/report.txt"), b"lower").await?;
	// Unicode NFC vs NFD collision.
	write_owner_file(&owner.source_dir.join("r1/caf\u{00e9}.txt"), b"nfc").await?;
	write_owner_file(&owner.source_dir.join("r2/cafe\u{0301}.txt"), b"nfd").await?;
	// Windows-reserved filenames.
	write_owner_file(&owner.source_dir.join("r1/CON"), b"con").await?;
	write_owner_file(&owner.source_dir.join("r1/nul.txt"), b"nul").await?;
	// Trailing space and period.
	write_owner_file(&owner.source_dir.join("r1/space "), b"sp").await?;
	write_owner_file(&owner.source_dir.join("r1/dot."), b"dt").await?;
	// Invalid destination characters (valid on ext4!).
	write_owner_file(&owner.source_dir.join("r1/bad:name"), b"colon").await?;
	write_owner_file(&owner.source_dir.join("r1/ask?mark"), b"qmark").await?;
	// File vs Directory collision across two mapped roots.
	write_owner_file(&owner.source_dir.join("r1/shared"), b"file").await?;
	write_owner_file(&owner.source_dir.join("r2/shared/inner.txt"), b"dir").await?;
	// Exact duplicate mapped destination path.
	write_owner_file(&owner.source_dir.join("r1/dup.txt"), b"one").await?;
	write_owner_file(&owner.source_dir.join("r2/dup.txt"), b"two").await?;
	// Existing destination file on disk (must NEVER be overwritten or modified).
	write_owner_file(&owner.source_dir.join("r1/preexisting.txt"), b"new-source").await?;
	// Clean unaffected file that remains ready after excluding conflicts.
	write_owner_file(&owner.source_dir.join("r1/clean_ok.txt"), b"clean").await?;

	let dest_dir = planner._temp.path().join("dest_conflicts");
	tokio::fs::create_dir_all(&dest_dir).await?;
	let preexisting_dest = dest_dir.join("merged/preexisting.txt");
	write_owner_file(&preexisting_dest, b"keep-existing-content").await?;

	let grant = owner.grant_read("").await?;
	let detail = CreateTransferPlanAction::from_input(CreateTransferPlanInput {
		source_device_id: owner.harness.device_id,
		serving_library_id: owner.harness.library.id(),
		source_id: owner.source_id,
		grant: OwnerSetup::grant_ref(&grant),
		destination_source_id: None,
		destination_root_path: dest_dir.clone(),
		roots: vec![
			TransferPlanRootInput {
				source_relative_segments: vec!["r1".into()],
				destination_relative_segments: Some(vec!["merged".into()]),
			},
			TransferPlanRootInput {
				source_relative_segments: vec!["r2".into()],
				destination_relative_segments: Some(vec!["merged".into()]),
			},
		],
		exclusions: vec![],
		policy: TransferPlanPolicy {
			destination_profile: DestinationPlatformProfile::PortableStrict,
			conflict_policy: TransferConflictPolicy::BlockForReview,
			..Default::default()
		},
	})
	.map_err(anyhow::Error::msg)?
	.execute(planner.library.clone(), planner.core.context.clone())
	.await?;

	// Inject synthetic Observed entries on r2 to verify permissive-source validation
	// alongside real Linux UnsupportedName issue conversion on r1.
	let enumerator = owner.enumerator();
	enumerator.set_interceptor(|input, raw| {
		if let Some(val) = raw {
			if let EnumerationCommand::Open {
				source_relative_segments,
			} = &input.command
			{
				if source_relative_segments == &vec!["r2".to_string()] {
					if let Ok(mut out) = serde_json::from_value::<EnumerateDirectoryOutput>(val) {
						if let EnumerateDirectoryOutput::Page(ref mut page) = out {
							for synth in [
								"z".repeat(260),
								"COM1".to_string(),
								"bad*star".to_string(),
								"trail.".to_string(),
							] {
								page.entries.push(EnumerationEntry::Observed {
									name: synth,
									entry_type: EnumerationKind::File,
									size: 5,
									modified_seconds: 0,
									modified_nanoseconds: 0,
									object_hint: "synthetic:conflict".to_string(),
									traversal: Traversal::Allowed,
								});
							}
							if let Ok(new_raw) = serde_json::to_value(out) {
								return InterceptDecision::ReplaceRaw(new_raw);
							}
						}
					}
				}
			}
		}
		InterceptDecision::PassThrough
	});

	let summary = enumerate_plan_with(
		&planner.library,
		&planner.core.context,
		detail.summary.id,
		grant.token.clone(),
		None,
		false,
		enumerator,
	)
	.await
	.map_err(anyhow::Error::msg)?;

	assert_eq!(summary.status, TransferPlanStatus::BlockedByConflict);
	assert!(summary.conflict_count >= 9);

	let conflicts = ListTransferPlanConflictsQuery::from_input(ListTransferPlanConflictsInput {
		plan_id: detail.summary.id,
		include_resolved: false,
		limit: Some(200),
		offset: Some(0),
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;

	let kinds: Vec<TransferConflictKind> = conflicts.conflicts.iter().map(|c| c.kind).collect();
	for required in [
		TransferConflictKind::CaseInsensitiveCollision,
		TransferConflictKind::UnicodeNormalizationCollision,
		TransferConflictKind::WindowsReservedName,
		TransferConflictKind::TrailingSpaceOrPeriod,
		TransferConflictKind::InvalidDestinationChar,
		TransferConflictKind::ComponentTooLong,
		TransferConflictKind::FileVsDirectory,
		TransferConflictKind::DuplicateDestinationPath,
		TransferConflictKind::ExistingDestinationEntry,
	] {
		assert!(
			kinds.contains(&required),
			"missing conflict kind {required:?}; saw {kinds:?}"
		);
	}

	// Verify exact original source names preserved verbatim in conflicts, entries, and exclusions.
	let conflict_names: HashSet<&str> = conflicts
		.conflicts
		.iter()
		.map(|c| c.original_name.as_str())
		.collect();
	for orig in [
		"CON",
		"nul.txt",
		"space ",
		"dot.",
		"bad:name",
		"ask?mark",
		"COM1",
		"bad*star",
		"trail.",
		"preexisting.txt",
	] {
		assert!(
			conflict_names.contains(orig),
			"original source name {orig:?} missing from conflicts"
		);
	}

	let conflicted_entries =
		ListTransferPlanEntriesQuery::from_input(ListTransferPlanEntriesInput {
			plan_id: detail.summary.id,
			state: Some(TransferPlanEntryState::Conflicted),
			root_id: None,
			limit: Some(200),
			offset: Some(0),
		})?
		.execute(planner.core.context.clone(), planner.session())
		.await?;
	let preserved_names: HashSet<&str> = conflicted_entries
		.entries
		.iter()
		.map(|e| e.source_name.as_str())
		.collect();
	for orig in [
		"Report.txt",
		"report.txt",
		"caf\u{00e9}.txt",
		"cafe\u{0301}.txt",
		"COM1",
		"bad*star",
		"trail.",
		"preexisting.txt",
	] {
		assert!(
			preserved_names.contains(orig),
			"original source name {orig:?} not preserved verbatim in conflicted entries"
		);
	}

	// Pre-existing file on disk must be completely untouched.
	assert_eq!(
		tokio::fs::read(&preexisting_dest).await?,
		b"keep-existing-content"
	);

	// Exclude all conflicting paths -> plan reconciles conflicts (Observed & UnsupportedName)
	// and transitions cleanly to ReadyForExecution while keeping non-conflicting partners intact.
	let mut seen_excl: HashSet<Vec<String>> = HashSet::new();
	for conflict in &conflicts.conflicts {
		for candidate in [
			&conflict.source_relative_primary,
			&conflict.source_relative_conflicting,
		]
		.into_iter()
		.flatten()
		{
			if candidate.as_slice() != ["r1", "Report.txt"]
				&& candidate.as_slice() != ["r1", "caf\u{00e9}.txt"]
				&& candidate.as_slice() != ["r1", "dup.txt"]
				&& candidate.as_slice() != ["r1", "shared"]
				&& seen_excl.insert(candidate.clone())
			{
				let _ = ExcludeTransferPlanPathAction::from_input(ExcludeTransferPlanPathInput {
					plan_id: detail.summary.id,
					source_relative_segments: candidate.clone(),
					reason_detail: Some("resolved in test".to_string()),
				})
				.map_err(anyhow::Error::msg)?
				.execute(planner.library.clone(), planner.core.context.clone())
				.await?;
			}
		}
	}

	let settled = GetTransferPlanQuery::from_input(GetTransferPlanInput {
		plan_id: detail.summary.id,
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;
	assert_eq!(settled.summary.conflict_count, 0);
	assert_eq!(
		settled.summary.status,
		TransferPlanStatus::ReadyForExecution
	);
	assert!(!settled.summary.payload_authorization_ready);

	owner.harness.shutdown().await?;
	Ok(())
}

#[tokio::test]
async fn cancellation_during_active_enumeration() -> anyhow::Result<()> {
	let _iso = TEST_ISOLATION.read().await;
	let planner = PlannerNode::new().await?;
	let owner = OwnerSetup::new("cancel_active", planner.device_id()).await?;

	write_owner_file(&owner.source_dir.join("aaa_first/ok.txt"), b"ok").await?;
	for i in 0..600 {
		write_owner_file(
			&owner.source_dir.join(format!("bbb_second/f_{i:04}.txt")),
			b"body",
		)
		.await?;
	}
	let grant = owner.grant_read("").await?;

	let detail = CreateTransferPlanAction::from_input(CreateTransferPlanInput {
		source_device_id: owner.harness.device_id,
		serving_library_id: owner.harness.library.id(),
		source_id: owner.source_id,
		grant: OwnerSetup::grant_ref(&grant),
		destination_source_id: None,
		destination_root_path: planner._temp.path().join("dest_cancel"),
		roots: vec![
			TransferPlanRootInput {
				source_relative_segments: vec!["aaa_first".into()],
				destination_relative_segments: None,
			},
			TransferPlanRootInput {
				source_relative_segments: vec!["bbb_second".into()],
				destination_relative_segments: None,
			},
		],
		exclusions: vec![],
		policy: TransferPlanPolicy {
			max_concurrent_dirs: 1,
			..Default::default()
		},
	})
	.map_err(anyhow::Error::msg)?
	.execute(planner.library.clone(), planner.core.context.clone())
	.await?;

	let reached = Arc::new(Notify::new());
	let cancel_sent = Arc::new(Notify::new());
	struct CancelBarrier {
		reached: Arc<Notify>,
		cancel_sent: Arc<Notify>,
		hit: AtomicBool,
	}
	#[async_trait]
	impl PlannerObserver for CancelBarrier {
		async fn on_event(&self, event: PlannerLifecycleHook) -> PlannerHookAction {
			if let PlannerLifecycleHook::PagePersisted {
				dir_segments,
				page_number: 0,
				end_of_directory: false,
				..
			} = event
			{
				if dir_segments == ["bbb_second"] && !self.hit.swap(true, Ordering::AcqRel) {
					self.reached.notify_waiters();
					self.cancel_sent.notified().await;
				}
			}
			PlannerHookAction::Continue
		}
	}
	register_planner_observer(
		detail.summary.id,
		Arc::new(CancelBarrier {
			reached: reached.clone(),
			cancel_sent: cancel_sent.clone(),
			hit: AtomicBool::new(false),
		}),
	);

	let enumerator = owner.enumerator();
	let lib = planner.library.clone();
	let ctx = planner.core.context.clone();
	let tok = grant.token.clone();
	let enum_clone = enumerator.clone();
	let plan_id = detail.summary.id;
	let run = tokio::spawn(async move {
		enumerate_plan_with(&lib, &ctx, plan_id, tok, None, false, enum_clone).await
	});

	reached.notified().await;
	let cancel_fut = CancelTransferPlanAction::from_input(CancelTransferPlanInput { plan_id })
		.map_err(anyhow::Error::msg)?
		.execute(planner.library.clone(), planner.core.context.clone());
	cancel_sent.notify_waiters();

	let cancelled_detail = tokio::time::timeout(Duration::from_secs(10), cancel_fut).await??;
	let run_summary = tokio::time::timeout(Duration::from_secs(10), run)
		.await??
		.map_err(anyhow::Error::msg)?;
	unregister_planner_observer(plan_id);

	assert_eq!(
		cancelled_detail.summary.status,
		TransferPlanStatus::Cancelled
	);
	assert_eq!(run_summary.status, TransferPlanStatus::Cancelled);
	assert!(cancelled_detail.summary.cancelled_at.is_some());
	assert_eq!(cancelled_detail.summary.completed_dirs, 1);

	// Completed work from aaa_first stays intact while staged bbb_second rows do not pollute entries.
	let planned = ListTransferPlanEntriesQuery::from_input(ListTransferPlanEntriesInput {
		plan_id,
		state: Some(TransferPlanEntryState::Planned),
		root_id: None,
		limit: Some(50),
		offset: Some(0),
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;
	assert_eq!(planned.total, 2); // aaa_first dir + aaa_first/ok.txt

	let dirs = ListTransferPlanPendingDirsQuery::from_input(ListTransferPlanPendingDirsInput {
		plan_id,
		status: Some(PendingDirStatus::Completed),
		limit: Some(50),
		offset: Some(0),
	})?
	.execute(planner.core.context.clone(), planner.session())
	.await?;
	assert_eq!(dirs.total, 1);

	// Idempotent second cancel succeeds without corrupting plan.
	let second_cancel = CancelTransferPlanAction::from_input(CancelTransferPlanInput { plan_id })
		.map_err(anyhow::Error::msg)?
		.execute(planner.library.clone(), planner.core.context.clone())
		.await?;
	assert_eq!(second_cancel.summary.status, TransferPlanStatus::Cancelled);
	assert_eq!(second_cancel.summary.completed_dirs, 1);

	enumerator.assert_all_cursors_closed();
	owner.harness.shutdown().await?;
	Ok(())
}
