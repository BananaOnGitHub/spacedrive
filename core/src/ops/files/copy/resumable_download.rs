//! # Durable Resumable Peer Downloads
//!
//! Manages job-owned download staging, checkpoint validation, nonzero-offset
//! resumption, mandatory full-file BLAKE3 verification, atomic destination
//! publication, and safe capability negotiation for `spacedrive/download/1`.
//!
//! Each in-flight remote download is bound via [`DownloadStagingCheckpoint`]
//! in the job's existing `job_checkpoints` row (`jobs.db`) and writes to a
//! sibling partial file on the destination filesystem separate from
//! `receiving/` push staging and `BlockCache`.

use std::{
	collections::{BTreeMap, HashMap},
	path::{Path, PathBuf},
	sync::{Arc, Mutex, OnceLock},
	time::{Duration, SystemTime, UNIX_EPOCH},
};

use iroh::{Endpoint, EndpointAddr, EndpointId};
use sd_task_system::InterruptionKind;
use serde::{Deserialize, Serialize};
use tokio::{
	fs,
	io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};
use tracing::{debug, info, warn};
use uuid::Uuid;

use super::strategy::ProgressCallback;
use crate::{
	infra::job::{context::JobContext, error::JobError},
	service::network::{
		core::{reconnect, DOWNLOAD_ALPN, FILE_TRANSFER_ALPN},
		device::DeviceState,
		protocol::{
			download::{
				read_frame, write_frame, DownloadErrorCode, DownloadRequest, DownloadResponse,
				DownloadStreamFrame, DownloadTarget, SourceFileManifest, MAX_RESPONSE_FRAME,
			},
			staged_receive::rename_noreplace,
		},
		NetworkingService,
	},
};

const CHECKPOINT_INTERVAL_BYTES: u64 = 1024 * 1024;
const STREAM_READ_TIMEOUT: Duration = Duration::from_secs(30);
const NETWORK_STARTUP_WAIT: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const TRANSIENT_RETRY_DELAYS: [Duration; 3] = [
	Duration::from_millis(200),
	Duration::from_millis(500),
	Duration::from_secs(1),
];

/// A resumed job can start before the restarted receiver has discovered its
/// peer. Outlast one full reconnect first-dial window before giving up.
const INITIAL_CONNECT_BUDGET: Duration =
	Duration::from_secs(reconnect::DEFER_GRACE.as_secs() + reconnect::CONNECT_TIMEOUT.as_secs());
const INITIAL_CONNECT_BACKOFF_CAP: Duration = Duration::from_secs(2);

/// Lifecycle phase recorded in durable download staging checkpoints.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum DownloadStageState {
	/// Partial bytes `[0..verified_bytes]` are flushed to `partial_path` and match `verified_prefix_blake3`.
	Downloading,
	/// Entire partial file passed full BLAKE3 verification and is ready for atomic rename.
	VerifiedReadyToCommit,
	/// Atomic rename succeeded; awaiting job metadata and checkpoint cleanup.
	Committed,
}

/// Persistent per-source staging record owned by a single `FileCopyJob`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DownloadStagingCheckpoint {
	pub staging_id: Uuid,
	pub job_id: Uuid,
	pub source_index: usize,
	pub source_device_id: Uuid,
	pub source_id: Uuid,
	pub rel_segments: Vec<String>,
	pub source_path_display: String,
	pub expected_version: u64,
	pub expected_len: u64,
	pub expected_blake3: [u8; 32],
	pub modified_secs: Option<u64>,
	pub modified_nanos: Option<u32>,
	pub destination_path: PathBuf,
	pub partial_path: PathBuf,
	pub verified_bytes: u64,
	pub verified_prefix_blake3: [u8; 32],
	pub overwrite: bool,
	pub state: DownloadStageState,
}

/// Checkpoint payload persisted via `JobContext::save_state` for a `FileCopyJob`.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct FileCopyDownloadCheckpoints {
	pub entries: BTreeMap<usize, DownloadStagingCheckpoint>,
}

/// Deterministic lifecycle hooks used by regression tests to trigger pauses,
/// disconnects, source mutations, or crash simulations at exact boundaries.
#[derive(Debug, Clone)]
pub enum DownloadLifecycleHook {
	ManifestBound {
		job_id: Uuid,
		source_index: usize,
		expected_len: u64,
	},
	ChunkPersisted {
		job_id: Uuid,
		source_index: usize,
		verified_bytes: u64,
		total_len: u64,
	},
	BeforeAtomicCommit {
		job_id: Uuid,
		source_index: usize,
		partial_path: PathBuf,
		destination_path: PathBuf,
	},
	AfterAtomicCommitBeforeCleanup {
		job_id: Uuid,
		source_index: usize,
		destination_path: PathBuf,
	},
}

/// Action a [`DownloadObserver`] can inject at a lifecycle hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookAction {
	Continue,
	AbortProcessSimulated,
}

/// Observer interface for deterministic download regression testing.
pub trait DownloadObserver: Send + Sync {
	fn on_event(&self, event: DownloadLifecycleHook) -> HookAction;
}

static OBSERVERS: OnceLock<Mutex<HashMap<Uuid, Arc<dyn DownloadObserver>>>> = OnceLock::new();

fn observer_map() -> &'static Mutex<HashMap<Uuid, Arc<dyn DownloadObserver>>> {
	OBSERVERS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Register a deterministic test observer for a specific `job_id`.
pub fn register_download_observer(job_id: Uuid, observer: Arc<dyn DownloadObserver>) {
	observer_map().lock().unwrap().insert(job_id, observer);
}

/// Remove a previously registered download test observer.
pub fn unregister_download_observer(job_id: Uuid) {
	observer_map().lock().unwrap().remove(&job_id);
}

fn notify_observer(job_id: Uuid, event: DownloadLifecycleHook) -> HookAction {
	let obs = observer_map().lock().unwrap().get(&job_id).cloned();
	obs.map_or(HookAction::Continue, |o| o.on_event(event))
}

/// Deterministic staging filename on the destination filesystem, distinct from
/// push-transfer `.sd-<uuid>.sdpart` files tracked under `receiving/`.
pub fn staging_partial_path(dest_path: &Path, job_id: Uuid, source_index: usize) -> PathBuf {
	dest_path.with_file_name(format!(
		".sd-dl-{}-{}.sdpart",
		job_id.simple(),
		source_index
	))
}

/// Load saved download staging checkpoints for this job, if present.
pub async fn load_checkpoints(
	ctx: &JobContext<'_>,
) -> crate::infra::job::error::JobResult<Option<FileCopyDownloadCheckpoints>> {
	ctx.load_state::<FileCopyDownloadCheckpoints>().await
}

/// Persist updated download staging checkpoints for this job.
pub async fn save_checkpoints(
	ctx: &JobContext<'_>,
	checkpoints: &FileCopyDownloadCheckpoints,
) -> crate::infra::job::error::JobResult<()> {
	ctx.save_state(checkpoints).await
}

/// Remove all job-owned `.sdpart` staging files recorded inside a raw serialized
/// `FileCopyDownloadCheckpoints` blob (used during cancel/cleanup without modifying
/// final destinations).
pub async fn cleanup_staging_from_checkpoint_bytes(data: &[u8]) {
	let Ok(checkpoints) = rmp_serde::from_slice::<FileCopyDownloadCheckpoints>(data) else {
		return;
	};
	for entry in checkpoints.entries.values() {
		if let Err(err) = fs::remove_file(&entry.partial_path).await {
			if err.kind() != std::io::ErrorKind::NotFound {
				warn!(
					partial = %entry.partial_path.display(),
					error = %err,
					"Failed to remove cancelled download partial"
				);
			}
		}
	}
}

/// Remove every staged partial referenced by this job's checkpoint and clear it.
pub async fn cleanup_all_for_job(ctx: &JobContext<'_>) {
	if let Ok(Some(mut cps)) = load_checkpoints(ctx).await {
		for entry in cps.entries.values() {
			let _ = fs::remove_file(&entry.partial_path).await;
		}
		cps.entries.clear();
		let _ = save_checkpoints(ctx, &cps).await;
	}
}

/// Synchronously validate an existing `.sdpart` prefix on recovery before
/// trusting persisted bytes. Returns validated byte count (`0` if missing,
/// truncated, oversized-and-unverifiable, or corrupted).
pub fn validate_partial_prefix_sync(entry: &DownloadStagingCheckpoint) -> u64 {
	if entry.verified_bytes == 0 || entry.verified_bytes > entry.expected_len {
		return 0;
	}
	match verify_partial_file_prefix_sync(
		&entry.partial_path,
		entry.verified_bytes,
		entry.verified_prefix_blake3,
		false,
	) {
		Ok(true) => entry.verified_bytes,
		_ => 0,
	}
}

/// Execute a durable, identity-bound, resumable peer download into `dest_path`.
pub async fn execute_resumable_pull<'a>(
	ctx: &JobContext<'a>,
	source_index: usize,
	source: &crate::domain::addressing::SdPath,
	dest_path_input: &Path,
	overwrite: bool,
	preserve_timestamps: bool,
	require_checksum: bool,
	progress_callback: Option<&ProgressCallback<'a>>,
	allow_legacy_v1_fallback: bool,
) -> anyhow::Result<u64> {
	let (source_device_slug, source_path) = source
		.as_physical()
		.ok_or_else(|| anyhow::anyhow!("Source must be a physical path for PULL operation"))?;

	let library = ctx.library();
	let core_ctx = library.core_context();
	let mut source_device_id = library
		.resolve_device_slug(source_device_slug)
		.or_else(|| core_ctx.device_manager.resolve_by_slug(source_device_slug));
	if source_device_id.is_none() {
		// On daemon restart, libraries open and resume interrupted jobs before networking
		// finishes loading paired-device slug mappings into memory.
		if wait_for_networking(ctx).await.is_ok() {
			let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
			loop {
				source_device_id = library
					.resolve_device_slug(source_device_slug)
					.or_else(|| core_ctx.device_manager.resolve_by_slug(source_device_slug));
				if source_device_id.is_some() || tokio::time::Instant::now() >= deadline {
					break;
				}
				tokio::select! {
					_ = tokio::time::sleep(Duration::from_millis(50)) => {}
					kind = ctx.wait_interrupt_kind() => {
						let _ = kind;
						return Err(JobError::Interrupted.into());
					}
				}
			}
		}
	}
	let source_device_id = source_device_id.ok_or_else(|| {
		anyhow::anyhow!(
			"Could not resolve source device slug '{}' to UUID in library {}",
			source_device_slug,
			library.id()
		)
	})?;

	let mut checkpoints = load_checkpoints(ctx).await?.unwrap_or_default();
	let final_dest_path = resolve_dest_file_path(dest_path_input, source_path).await?;

	// Validate checkpoint ownership before trusting anything stored inside.
	if let Some(existing_cp) = checkpoints.entries.get(&source_index).cloned() {
		let matches_identity = existing_cp.job_id == ctx.id.0
			&& existing_cp.source_index == source_index
			&& existing_cp.source_device_id == source_device_id
			&& existing_cp.destination_path == final_dest_path;
		if !matches_identity {
			warn!(
				job_id = %ctx.id.0,
				source_index,
				"Ignoring mismatched download checkpoint for different peer, job, or destination"
			);
			if existing_cp.job_id == ctx.id.0 && existing_cp.source_index == source_index {
				let _ = fs::remove_file(&existing_cp.partial_path).await;
			}
			checkpoints.entries.remove(&source_index);
			save_checkpoints(ctx, &checkpoints).await?;
		} else if matches!(
			existing_cp.state,
			DownloadStageState::VerifiedReadyToCommit | DownloadStageState::Committed
		) {
			if let Some(committed_bytes) = try_recover_verified_commit(
				ctx,
				&mut checkpoints,
				source_index,
				&existing_cp,
				preserve_timestamps,
				progress_callback,
			)
			.await?
			{
				return Ok(committed_bytes);
			}
		}
	}

	// Validate and repair any in-progress `.sdpart` before opening the network stream.
	if let Some(cp) = checkpoints.entries.get_mut(&source_index) {
		repair_or_reset_partial(ctx, cp).await?;
		if cp.verified_bytes > 0 && cp.expected_len > 0 {
			if let Some(cb) = progress_callback {
				cb(cp.verified_bytes, cp.expected_len);
			}
		}
	}
	save_checkpoints(ctx, &checkpoints).await?;

	// Fail early if interrupted before dialing the peer.
	if let Some(kind) = ctx.check_interrupt_kind() {
		if is_cancel(kind) {
			remove_entry_and_partial(ctx, &mut checkpoints, source_index).await;
		}
		return Err(JobError::Interrupted.into());
	}

	let networking = wait_for_networking(ctx).await?;
	let node_id = verify_paired_peer_and_node(&networking, source_device_id).await?;
	let endpoint = networking
		.endpoint()
		.ok_or_else(|| anyhow::anyhow!("Networking endpoint not available"))?
		.clone();

	let normalized_source_path = PathBuf::from(source_path.to_string_lossy().replace('\\', "/"));

	// Negotiate spacedrive/download/1 (with explicit older-peer fallback if rejected on ALPN).
	let mut retry_idx = 0usize;
	let mut connect_deadline: Option<tokio::time::Instant> = None;
	let mut connect_attempts = 0u32;
	loop {
		if let Some(kind) = ctx.check_interrupt_kind() {
			if is_cancel(kind) {
				remove_entry_and_partial(ctx, &mut checkpoints, source_index).await;
			}
			return Err(JobError::Interrupted.into());
		}

		// Re-check authorization on every retry so a revoked peer cannot continue.
		let node_id = verify_paired_peer_and_node(&networking, source_device_id)
			.await
			.unwrap_or(node_id);
		if !is_device_paired(&networking, source_device_id).await {
			return Err(anyhow::anyhow!(
				"Peer device {} authorization was revoked",
				source_device_id
			));
		}

		let connection = match connect_download_alpn(ctx, &endpoint, node_id).await {
			Ok(conn) => {
				connect_deadline = None;
				connect_attempts = 0;
				conn
			}
			Err(ConnectAttemptError::Interrupted(kind)) => {
				if is_cancel(kind) {
					remove_entry_and_partial(ctx, &mut checkpoints, source_index).await;
				}
				return Err(JobError::Interrupted.into());
			}
			Err(ConnectAttemptError::UnsupportedProtocol) => {
				if checkpoints
					.entries
					.get(&source_index)
					.is_some_and(|cp| cp.verified_bytes > 0)
				{
					return Err(anyhow::anyhow!(
						"Peer {} does not support spacedrive/download/1; cannot resume partial transfer",
						source_device_id
					));
				}
				if !allow_legacy_v1_fallback {
					return Err(anyhow::anyhow!(
						"Peer {} does not support spacedrive/download/1",
						source_device_id
					));
				}
				let notice = format!(
					"Peer {} does not support spacedrive/download/1; falling back to verified non-resumable /1 pull (partial data cannot resume on interruption)",
					source_device_id
				);
				warn!("{notice}");
				ctx.log(notice.clone());
				ctx.add_non_critical_error(notice);
				return super::strategy::RemoteTransferStrategy::execute_pull_legacy_v1(
					ctx,
					source,
					dest_path_input,
					true,
					progress_callback,
				)
				.await;
			}
			Err(ConnectAttemptError::Transient(err)) => {
				let now = tokio::time::Instant::now();
				let deadline = *connect_deadline.get_or_insert(now + INITIAL_CONNECT_BUDGET);
				if now >= deadline {
					return Err(anyhow::anyhow!(
						"Failed to connect to paired peer {} for download: {}",
						source_device_id,
						err
					));
				}
				let delay = initial_connect_retry_delay(connect_attempts).min(deadline - now);
				connect_attempts += 1;
				ctx.log(format!(
					"Peer {} unavailable ({}); retrying in {:?}",
					source_device_id, err, delay
				));
				tokio::select! {
					_ = tokio::time::sleep(delay) => continue,
					kind = ctx.wait_interrupt_kind() => {
						if is_cancel(kind) {
							remove_entry_and_partial(ctx, &mut checkpoints, source_index).await;
						}
						return Err(JobError::Interrupted.into());
					}
				}
			}
		};

		// Bind manifest if this item doesn't have an active bound checkpoint yet.
		if !checkpoints.entries.contains_key(&source_index) {
			let manifest =
				match fetch_manifest(ctx, &connection, &normalized_source_path, source_device_id)
					.await
				{
					Ok(m) => m,
					Err(StreamError::Interrupted(kind)) => {
						if is_cancel(kind) {
							remove_entry_and_partial(ctx, &mut checkpoints, source_index).await;
						}
						return Err(JobError::Interrupted.into());
					}
					Err(StreamError::Protocol { code, message }) => {
						return Err(anyhow::anyhow!(
							"Failed to bind download manifest ({:?}): {}",
							code,
							message
						));
					}
					Err(StreamError::Transient { err, .. }) => {
						if retry_idx < TRANSIENT_RETRY_DELAYS.len() {
							let delay = TRANSIENT_RETRY_DELAYS[retry_idx];
							retry_idx += 1;
							tokio::select! {
								_ = tokio::time::sleep(delay) => continue,
								kind = ctx.wait_interrupt_kind() => {
									if is_cancel(kind) {
										remove_entry_and_partial(ctx, &mut checkpoints, source_index).await;
									}
									return Err(JobError::Interrupted.into());
								}
							}
						}
						return Err(err);
					}
				};

			let partial_path = staging_partial_path(&final_dest_path, ctx.id.0, source_index);
			let entry = DownloadStagingCheckpoint {
				staging_id: Uuid::new_v4(),
				job_id: ctx.id.0,
				source_index,
				source_device_id,
				source_id: manifest.source_id,
				rel_segments: manifest.rel_segments.clone(),
				source_path_display: normalized_source_path.display().to_string(),
				expected_version: manifest.source_version,
				expected_len: manifest.file_len,
				expected_blake3: manifest.blake3_full,
				modified_secs: manifest.modified_secs,
				modified_nanos: manifest.modified_nanos,
				destination_path: final_dest_path.clone(),
				partial_path,
				verified_bytes: 0,
				verified_prefix_blake3: *blake3::hash(b"").as_bytes(),
				overwrite,
				state: DownloadStageState::Downloading,
			};
			checkpoints.entries.insert(source_index, entry);
			save_checkpoints(ctx, &checkpoints).await?;

			if notify_observer(
				ctx.id.0,
				DownloadLifecycleHook::ManifestBound {
					job_id: ctx.id.0,
					source_index,
					expected_len: manifest.file_len,
				},
			) == HookAction::AbortProcessSimulated
			{
				return Err(anyhow::anyhow!("simulated crash after ManifestBound"));
			}
		}

		// Ensure parent dir exists right before staging partial writes.
		if let Some(parent) = final_dest_path.parent() {
			fs::create_dir_all(parent).await?;
		}

		// Execute range stream from verified offset.
		let entry_snapshot = checkpoints.entries.get(&source_index).unwrap().clone();
		match stream_into_staging(
			ctx,
			&connection,
			&mut checkpoints,
			source_index,
			&entry_snapshot,
			require_checksum,
			progress_callback,
		)
		.await
		{
			Ok(Some(verified_len)) => {
				return finish_verified_commit(
					ctx,
					&mut checkpoints,
					source_index,
					preserve_timestamps,
					progress_callback,
					verified_len,
				)
				.await;
			}
			Ok(None) => {
				// Simulated crash injected cleanly via observer hook; abort without finishing.
				return Err(anyhow::anyhow!("simulated crash during resumable download"));
			}
			Err(StreamError::Interrupted(kind)) => {
				if is_cancel(kind) {
					remove_entry_and_partial(ctx, &mut checkpoints, source_index).await;
				}
				return Err(JobError::Interrupted.into());
			}
			Err(StreamError::Protocol { code, message }) => {
				// Permanent source-identity mismatch or auth denial: discard obsolete V1 partial so
				// mismatched bytes can never be reused or committed, while keeping destination untouched.
				if matches!(
					code,
					DownloadErrorCode::SourceChanged | DownloadErrorCode::NotFound
				) {
					remove_entry_and_partial(ctx, &mut checkpoints, source_index).await;
				}
				return Err(anyhow::anyhow!(
					"Download aborted by peer ({:?}): {}",
					code,
					message
				));
			}
			Err(StreamError::Transient { err, made_progress }) => {
				if made_progress {
					retry_idx = 0;
				}
				if retry_idx < TRANSIENT_RETRY_DELAYS.len() {
					let delay = TRANSIENT_RETRY_DELAYS[retry_idx];
					retry_idx += 1;
					ctx.log(format!(
						"Download stream interrupted ({}); resuming from verified checkpoint in {:?}",
						err, delay
					));
					tokio::select! {
						_ = tokio::time::sleep(delay) => continue,
						kind = ctx.wait_interrupt_kind() => {
							if is_cancel(kind) {
								remove_entry_and_partial(ctx, &mut checkpoints, source_index).await;
							}
							return Err(JobError::Interrupted.into());
						}
					}
				}
				return Err(err);
			}
		}
	}
}

fn is_cancel(kind: InterruptionKind) -> bool {
	matches!(kind, InterruptionKind::Cancel)
}

enum ConnectAttemptError {
	Interrupted(InterruptionKind),
	UnsupportedProtocol,
	Transient(anyhow::Error),
}

enum StreamError {
	Interrupted(InterruptionKind),
	Protocol {
		code: DownloadErrorCode,
		message: String,
	},
	Transient {
		err: anyhow::Error,
		made_progress: bool,
	},
}

async fn wait_for_networking(ctx: &JobContext<'_>) -> anyhow::Result<Arc<NetworkingService>> {
	if let Some(net) = ctx.networking_service() {
		if net.endpoint().is_some() {
			return Ok(net);
		}
	}
	if let Some(net) = ctx.library.core_context().get_networking().await {
		if net.endpoint().is_some() {
			return Ok(net);
		}
	}

	let data_dir = ctx.library.core_context().data_dir.clone();
	let networking_enabled = tokio::task::spawn_blocking(move || {
		crate::config::AppConfig::load_from(&data_dir)
			.map(|c| c.services.networking_enabled)
			.unwrap_or(true)
	})
	.await
	.unwrap_or(true);
	if !networking_enabled {
		return Err(anyhow::anyhow!("Networking service not available"));
	}

	let deadline = tokio::time::Instant::now() + NETWORK_STARTUP_WAIT;
	loop {
		if let Some(net) = ctx.library.core_context().get_networking().await {
			if net.endpoint().is_some() {
				return Ok(net);
			}
		}
		if tokio::time::Instant::now() >= deadline {
			return Err(anyhow::anyhow!("Networking service not available"));
		}
		tokio::select! {
			_ = tokio::time::sleep(Duration::from_millis(50)) => {}
			kind = ctx.wait_interrupt_kind() => {
				let _ = kind;
				return Err(JobError::Interrupted.into());
			}
		}
	}
}

async fn is_device_paired(networking: &NetworkingService, device_id: Uuid) -> bool {
	let registry = networking.device_registry();
	let reg = registry.read().await;
	matches!(
		reg.get_device_state(device_id),
		Some(
			DeviceState::Paired { .. }
				| DeviceState::Connected { .. }
				| DeviceState::Disconnected { .. }
		)
	)
}

async fn verify_paired_peer_and_node(
	networking: &NetworkingService,
	device_id: Uuid,
) -> anyhow::Result<EndpointId> {
	let registry = networking.device_registry();
	let reg = registry.read().await;
	let is_paired = matches!(
		reg.get_device_state(device_id),
		Some(
			DeviceState::Paired { .. }
				| DeviceState::Connected { .. }
				| DeviceState::Disconnected { .. }
		)
	);
	if !is_paired {
		return Err(anyhow::anyhow!(
			"Source device {} is not paired or access has been revoked",
			device_id
		));
	}
	reg.get_node_by_device(device_id).ok_or_else(|| {
		anyhow::anyhow!(
			"Could not resolve network node ID for paired device {}",
			device_id
		)
	})
}

fn initial_connect_retry_delay(attempt: u32) -> Duration {
	let exponent = attempt.min(3);
	(Duration::from_millis(200) * (1 << exponent)).min(INITIAL_CONNECT_BACKOFF_CAP)
}

async fn connect_download_alpn(
	ctx: &JobContext<'_>,
	endpoint: &Endpoint,
	node_id: EndpointId,
) -> Result<iroh::endpoint::Connection, ConnectAttemptError> {
	let addr = match crate::service::network::core::configured_relay_url() {
		Some(url) => EndpointAddr::new(node_id).with_relay_url(url),
		None => EndpointAddr::new(node_id),
	};
	let connect_res = tokio::select! {
		res = tokio::time::timeout(CONNECT_TIMEOUT, endpoint.connect(addr.clone(), DOWNLOAD_ALPN)) => res,
		kind = ctx.wait_interrupt_kind() => {
			return Err(ConnectAttemptError::Interrupted(kind));
		}
	};

	match connect_res {
		Ok(Ok(conn)) => Ok(conn),
		Ok(Err(err)) => {
			let msg = err.to_string().to_ascii_lowercase();
			let explicit_alpn_reject = msg.contains("application protocol")
				|| msg.contains("no_application_protocol")
				|| msg.contains("alpn");
			if explicit_alpn_reject {
				return Err(ConnectAttemptError::UnsupportedProtocol);
			}
			// Definitive fallback probe: if legacy /1 ALPN succeeds while DOWNLOAD_ALPN failed,
			// the peer is reachable and simply predates spacedrive/download/1.
			let probe_res = tokio::select! {
				res = tokio::time::timeout(Duration::from_secs(2), endpoint.connect(addr, FILE_TRANSFER_ALPN)) => res,
				kind = ctx.wait_interrupt_kind() => {
					return Err(ConnectAttemptError::Interrupted(kind));
				}
			};
			if let Ok(Ok(legacy_conn)) = probe_res {
				legacy_conn.close(0u32.into(), b"capability-probe");
				return Err(ConnectAttemptError::UnsupportedProtocol);
			}
			Err(ConnectAttemptError::Transient(anyhow::anyhow!(
				"connect failed: {err}"
			)))
		}
		Err(_) => Err(ConnectAttemptError::Transient(anyhow::anyhow!(
			"connect timed out after {:?}",
			CONNECT_TIMEOUT
		))),
	}
}

async fn fetch_manifest(
	ctx: &JobContext<'_>,
	conn: &iroh::endpoint::Connection,
	source_path: &Path,
	expected_device_id: Uuid,
) -> Result<SourceFileManifest, StreamError> {
	let (mut send, mut recv) = conn.open_bi().await.map_err(|e| StreamError::Transient {
		err: anyhow::anyhow!("open_bi failed: {e}"),
		made_progress: false,
	})?;

	let req = DownloadRequest::OpenManifest {
		target: DownloadTarget::Path {
			path: source_path.to_path_buf(),
		},
	};
	let _ = write_frame(&mut send, &req).await;
	let _ = send.finish();

	let resp = tokio::select! {
		res = tokio::time::timeout(STREAM_READ_TIMEOUT, read_frame::<_, DownloadResponse>(&mut recv, MAX_RESPONSE_FRAME)) => {
			match res {
				Ok(Ok(r)) => r,
				Ok(Err(e)) => return Err(StreamError::Transient { err: anyhow::anyhow!("manifest read failed: {e}"), made_progress: false }),
				Err(_) => return Err(StreamError::Transient { err: anyhow::anyhow!("manifest read timed out"), made_progress: false }),
			}
		}
		kind = ctx.wait_interrupt_kind() => {
			return Err(StreamError::Interrupted(kind));
		}
	};

	match resp {
		DownloadResponse::Manifest(manifest) => {
			if manifest.source_device_id != expected_device_id {
				return Err(StreamError::Protocol {
					code: DownloadErrorCode::Unauthorized,
					message: format!(
						"peer device mismatch: expected {}, got {}",
						expected_device_id, manifest.source_device_id
					),
				});
			}
			Ok(manifest)
		}
		DownloadResponse::Error { code, message } => Err(StreamError::Protocol { code, message }),
		other => Err(StreamError::Protocol {
			code: DownloadErrorCode::InvalidRequest,
			message: format!("unexpected manifest response: {other:?}"),
		}),
	}
}

async fn stream_into_staging<'a>(
	ctx: &JobContext<'a>,
	conn: &iroh::endpoint::Connection,
	checkpoints: &mut FileCopyDownloadCheckpoints,
	source_index: usize,
	entry: &DownloadStagingCheckpoint,
	require_checksum: bool,
	progress_callback: Option<&ProgressCallback<'a>>,
) -> Result<Option<u64>, StreamError> {
	let resume_offset = entry.verified_bytes;
	if let Some(cb) = progress_callback {
		cb(resume_offset, entry.expected_len);
	}

	let (mut send, mut recv) = conn.open_bi().await.map_err(|e| StreamError::Transient {
		err: anyhow::anyhow!("open_bi failed: {e}"),
		made_progress: false,
	})?;

	let req = DownloadRequest::FetchRangeStream {
		source_id: entry.source_id,
		rel_segments: entry.rel_segments.clone(),
		expected_version: entry.expected_version,
		expected_len: entry.expected_len,
		expected_blake3: entry.expected_blake3,
		offset: resume_offset,
		prefix_blake3: (resume_offset > 0).then_some(entry.verified_prefix_blake3),
	};
	let _ = write_frame(&mut send, &req).await;
	let _ = send.finish();

	let header = tokio::select! {
		res = tokio::time::timeout(STREAM_READ_TIMEOUT, read_frame::<_, DownloadResponse>(&mut recv, MAX_RESPONSE_FRAME)) => {
			match res {
				Ok(Ok(r)) => r,
				Ok(Err(e)) => return Err(StreamError::Transient { err: anyhow::anyhow!("stream header failed: {e}"), made_progress: false }),
				Err(_) => return Err(StreamError::Transient { err: anyhow::anyhow!("stream header timed out"), made_progress: false }),
			}
		}
		kind = ctx.wait_interrupt_kind() => {
			return Err(StreamError::Interrupted(kind));
		}
	};

	match header {
		DownloadResponse::StreamHeader {
			start_offset,
			total_len,
			..
		} => {
			if start_offset != resume_offset || total_len != entry.expected_len {
				return Err(StreamError::Protocol {
					code: DownloadErrorCode::SourceChanged,
					message: format!(
						"stream header mismatch: expected start={} len={}, got start={} len={}",
						resume_offset, entry.expected_len, start_offset, total_len
					),
				});
			}
		}
		DownloadResponse::Error { code, message } => {
			return Err(StreamError::Protocol { code, message });
		}
		other => {
			return Err(StreamError::Protocol {
				code: DownloadErrorCode::InvalidRequest,
				message: format!("unexpected range response: {other:?}"),
			});
		}
	}

	if resume_offset > 0 {
		info!(
			job_id = %ctx.id.0,
			source_index,
			resume_offset,
			total_len = entry.expected_len,
			"DOWNLOAD_RESUMED from verified offset"
		);
		ctx.log(format!(
			"DOWNLOAD_RESUMED source_index={} offset={} total={}",
			source_index, resume_offset, entry.expected_len
		));
	}

	let (mut partial_file, mut full_hasher) = open_partial_at_verified_offset(
		&entry.partial_path,
		resume_offset,
		entry.verified_prefix_blake3,
	)
	.await
	.map_err(|e| StreamError::Protocol {
		code: DownloadErrorCode::Internal,
		message: e.to_string(),
	})?;

	let mut cur_offset = resume_offset;
	let mut last_persisted_offset = resume_offset;
	let mut eos_received = false;

	loop {
		let frame_res = tokio::select! {
			res = tokio::time::timeout(STREAM_READ_TIMEOUT, read_frame::<_, DownloadStreamFrame>(&mut recv, MAX_RESPONSE_FRAME)) => res,
			kind = ctx.wait_interrupt_kind() => {
				if !is_cancel(kind) {
					let _ = flush_and_checkpoint_partial(
						ctx,
						&mut partial_file,
						&full_hasher,
						checkpoints,
						source_index,
						cur_offset,
					).await;
				}
				return Err(StreamError::Interrupted(kind));
			}
		};

		let frame = match frame_res {
			Ok(Ok(f)) => f,
			Ok(Err(err)) => {
				let _ = flush_and_checkpoint_partial(
					ctx,
					&mut partial_file,
					&full_hasher,
					checkpoints,
					source_index,
					cur_offset,
				)
				.await;
				return Err(StreamError::Transient {
					err: anyhow::anyhow!(
						"download stream interrupted at {cur_offset}/{} bytes: {err}",
						entry.expected_len
					),
					made_progress: cur_offset > resume_offset,
				});
			}
			Err(_) => {
				let _ = flush_and_checkpoint_partial(
					ctx,
					&mut partial_file,
					&full_hasher,
					checkpoints,
					source_index,
					cur_offset,
				)
				.await;
				return Err(StreamError::Transient {
					err: anyhow::anyhow!(
						"download stream timed out at {cur_offset}/{} bytes",
						entry.expected_len
					),
					made_progress: cur_offset > resume_offset,
				});
			}
		};

		match frame {
			DownloadStreamFrame::Chunk {
				offset,
				data,
				chunk_blake3,
			} => {
				if offset != cur_offset {
					return Err(StreamError::Protocol {
						code: DownloadErrorCode::SourceChanged,
						message: format!(
							"out-of-order chunk offset: expected {cur_offset}, got {offset}"
						),
					});
				}
				if cur_offset
					.checked_add(data.len() as u64)
					.is_none_or(|end| end > entry.expected_len)
				{
					return Err(StreamError::Protocol {
						code: DownloadErrorCode::SourceChanged,
						message: "peer sent chunk past bound file length".to_string(),
					});
				}
				if *blake3::hash(&data).as_bytes() != chunk_blake3 {
					return Err(StreamError::Transient {
						err: anyhow::anyhow!("chunk checksum mismatch at offset {cur_offset}"),
						made_progress: cur_offset > resume_offset,
					});
				}

				partial_file
					.write_all(&data)
					.await
					.map_err(|e| StreamError::Protocol {
						code: DownloadErrorCode::Internal,
						message: format!("failed writing staged partial: {e}"),
					})?;
				full_hasher.update(&data);
				cur_offset += data.len() as u64;

				if let Some(cb) = progress_callback {
					cb(cur_offset, entry.expected_len);
				}

				if cur_offset.saturating_sub(last_persisted_offset) >= CHECKPOINT_INTERVAL_BYTES {
					flush_and_checkpoint_partial(
						ctx,
						&mut partial_file,
						&full_hasher,
						checkpoints,
						source_index,
						cur_offset,
					)
					.await
					.map_err(|e| StreamError::Protocol {
						code: DownloadErrorCode::Internal,
						message: format!("checkpoint persist failed: {e}"),
					})?;
					last_persisted_offset = cur_offset;

					if notify_observer(
						ctx.id.0,
						DownloadLifecycleHook::ChunkPersisted {
							job_id: ctx.id.0,
							source_index,
							verified_bytes: cur_offset,
							total_len: entry.expected_len,
						},
					) == HookAction::AbortProcessSimulated
					{
						return Ok(None);
					}
				}
			}
			DownloadStreamFrame::EndOfStream {
				expected_blake3,
				total_len,
			} => {
				if cur_offset != entry.expected_len || total_len != entry.expected_len {
					return Err(StreamError::Protocol {
						code: DownloadErrorCode::SourceChanged,
						message: format!(
							"length mismatch at EOF: received {cur_offset}, expected {}",
							entry.expected_len
						),
					});
				}
				if expected_blake3 != entry.expected_blake3 {
					return Err(StreamError::Protocol {
						code: DownloadErrorCode::SourceChanged,
						message: "EOF digest does not match bound manifest digest".to_string(),
					});
				}
				let _ = require_checksum; // Resumable downloads always enforce mandatory full BLAKE3 verification.
				let stream_digest = *full_hasher.finalize().as_bytes();
				if stream_digest != entry.expected_blake3 {
					return Err(StreamError::Protocol {
						code: DownloadErrorCode::SourceChanged,
						message: "stream BLAKE3 digest mismatch against bound manifest".to_string(),
					});
				}
				eos_received = true;
				break;
			}
			DownloadStreamFrame::Aborted { code, message } => {
				if !code.is_permanent_for_checkpoint() {
					let _ = flush_and_checkpoint_partial(
						ctx,
						&mut partial_file,
						&full_hasher,
						checkpoints,
						source_index,
						cur_offset,
					)
					.await;
				}
				return Err(StreamError::Protocol { code, message });
			}
		}
	}

	if !eos_received {
		return Err(StreamError::Transient {
			err: anyhow::anyhow!("download stream closed without EndOfStream"),
			made_progress: cur_offset > resume_offset,
		});
	}

	partial_file
		.flush()
		.await
		.map_err(|e| StreamError::Protocol {
			code: DownloadErrorCode::Internal,
			message: e.to_string(),
		})?;
	partial_file
		.sync_all()
		.await
		.map_err(|e| StreamError::Protocol {
			code: DownloadErrorCode::Internal,
			message: e.to_string(),
		})?;
	drop(partial_file);

	// Independently verify the staged file on disk before marking ReadyToCommit.
	let partial_path_verify = entry.partial_path.clone();
	let expected_len = entry.expected_len;
	let expected_blake3 = entry.expected_blake3;
	let disk_ok = tokio::task::spawn_blocking(move || {
		verify_partial_file_prefix_sync(&partial_path_verify, expected_len, expected_blake3, true)
	})
	.await
	.map_err(|e| StreamError::Protocol {
		code: DownloadErrorCode::Internal,
		message: e.to_string(),
	})?
	.map_err(|e| StreamError::Protocol {
		code: DownloadErrorCode::Internal,
		message: e.to_string(),
	})?;

	if !disk_ok {
		return Err(StreamError::Protocol {
			code: DownloadErrorCode::SourceChanged,
			message: "staged partial file failed mandatory full-file BLAKE3 verification"
				.to_string(),
		});
	}

	if let Some(cp) = checkpoints.entries.get_mut(&source_index) {
		cp.verified_bytes = expected_len;
		cp.verified_prefix_blake3 = expected_blake3;
		cp.state = DownloadStageState::VerifiedReadyToCommit;
	}
	save_checkpoints(ctx, checkpoints)
		.await
		.map_err(|e| StreamError::Protocol {
			code: DownloadErrorCode::Internal,
			message: e.to_string(),
		})?;

	Ok(Some(expected_len))
}

async fn finish_verified_commit<'a>(
	ctx: &JobContext<'a>,
	checkpoints: &mut FileCopyDownloadCheckpoints,
	source_index: usize,
	preserve_timestamps: bool,
	progress_callback: Option<&ProgressCallback<'a>>,
	expected_len: u64,
) -> anyhow::Result<u64> {
	let entry = checkpoints
		.entries
		.get(&source_index)
		.cloned()
		.ok_or_else(|| anyhow::anyhow!("missing checkpoint before atomic commit"))?;

	if notify_observer(
		ctx.id.0,
		DownloadLifecycleHook::BeforeAtomicCommit {
			job_id: ctx.id.0,
			source_index,
			partial_path: entry.partial_path.clone(),
			destination_path: entry.destination_path.clone(),
		},
	) == HookAction::AbortProcessSimulated
	{
		return Err(anyhow::anyhow!("simulated crash BeforeAtomicCommit"));
	}

	commit_staged_file(&entry, preserve_timestamps).await?;

	if notify_observer(
		ctx.id.0,
		DownloadLifecycleHook::AfterAtomicCommitBeforeCleanup {
			job_id: ctx.id.0,
			source_index,
			destination_path: entry.destination_path.clone(),
		},
	) == HookAction::AbortProcessSimulated
	{
		return Err(anyhow::anyhow!(
			"simulated crash AfterAtomicCommitBeforeCleanup"
		));
	}

	checkpoints.entries.remove(&source_index);
	save_checkpoints(ctx, checkpoints).await?;

	if let Some(cb) = progress_callback {
		cb(expected_len, u64::MAX);
	}
	info!(
		job_id = %ctx.id.0,
		dest = %entry.destination_path.display(),
		bytes = expected_len,
		"Verified peer download atomically published"
	);
	Ok(expected_len)
}

async fn try_recover_verified_commit<'a>(
	ctx: &JobContext<'a>,
	checkpoints: &mut FileCopyDownloadCheckpoints,
	source_index: usize,
	entry: &DownloadStagingCheckpoint,
	preserve_timestamps: bool,
	progress_callback: Option<&ProgressCallback<'a>>,
) -> anyhow::Result<Option<u64>> {
	if fs::try_exists(&entry.partial_path).await.unwrap_or(false) {
		let p = entry.partial_path.clone();
		let expected_len = entry.expected_len;
		let expected_blake3 = entry.expected_blake3;
		let valid = tokio::task::spawn_blocking(move || {
			verify_partial_file_prefix_sync(&p, expected_len, expected_blake3, true)
		})
		.await
		.unwrap_or(Ok(false))
		.unwrap_or(false);

		if valid {
			if entry.expected_len > 0 {
				if let Some(cb) = progress_callback {
					cb(entry.expected_len, entry.expected_len);
				}
			}
			let committed = finish_verified_commit(
				ctx,
				checkpoints,
				source_index,
				preserve_timestamps,
				progress_callback,
				entry.expected_len,
			)
			.await?;
			return Ok(Some(committed));
		}

		// Staged partial was corrupted after verification; drop and re-download cleanly.
		let _ = fs::remove_file(&entry.partial_path).await;
		if let Some(cp) = checkpoints.entries.get_mut(&source_index) {
			cp.verified_bytes = 0;
			cp.verified_prefix_blake3 = *blake3::hash(b"").as_bytes();
			cp.state = DownloadStageState::Downloading;
		}
		save_checkpoints(ctx, checkpoints).await?;
		return Ok(None);
	}

	// Partial is gone; check whether atomic publish already landed before crash.
	if fs::try_exists(&entry.destination_path)
		.await
		.unwrap_or(false)
	{
		let d = entry.destination_path.clone();
		let expected_len = entry.expected_len;
		let expected_blake3 = entry.expected_blake3;
		let valid = tokio::task::spawn_blocking(move || {
			verify_partial_file_prefix_sync(&d, expected_len, expected_blake3, true)
		})
		.await
		.unwrap_or(Ok(false))
		.unwrap_or(false);
		if valid {
			checkpoints.entries.remove(&source_index);
			save_checkpoints(ctx, checkpoints).await?;
			if let Some(cb) = progress_callback {
				cb(expected_len, u64::MAX);
			}
			info!(
				job_id = %ctx.id.0,
				dest = %entry.destination_path.display(),
				"Idempotently recovered already-committed download"
			);
			return Ok(Some(expected_len));
		}
		checkpoints.entries.remove(&source_index);
		save_checkpoints(ctx, checkpoints).await?;
		return Err(anyhow::anyhow!(
			"Destination {} exists with mismatched content after interrupted publish; preserving existing file",
			entry.destination_path.display()
		));
	}

	// Neither partial nor destination exists: reset checkpoint cleanly for fresh download.
	if let Some(cp) = checkpoints.entries.get_mut(&source_index) {
		cp.verified_bytes = 0;
		cp.verified_prefix_blake3 = *blake3::hash(b"").as_bytes();
		cp.state = DownloadStageState::Downloading;
	}
	save_checkpoints(ctx, checkpoints).await?;
	Ok(None)
}

async fn repair_or_reset_partial(
	ctx: &JobContext<'_>,
	cp: &mut DownloadStagingCheckpoint,
) -> anyhow::Result<()> {
	if cp.verified_bytes == 0 || cp.verified_bytes > cp.expected_len {
		if cp.verified_bytes > cp.expected_len {
			let _ = fs::remove_file(&cp.partial_path).await;
		}
		cp.verified_bytes = 0;
		cp.verified_prefix_blake3 = *blake3::hash(b"").as_bytes();
		return Ok(());
	}

	let partial_path = cp.partial_path.clone();
	let expected_bytes = cp.verified_bytes;
	let expected_hash = cp.verified_prefix_blake3;
	let outcome = tokio::task::spawn_blocking(move || -> anyhow::Result<u64> {
		let Ok(meta) = std::fs::symlink_metadata(&partial_path) else {
			return Ok(0);
		};
		if !meta.is_file() || meta.len() < expected_bytes {
			let _ = std::fs::remove_file(&partial_path);
			return Ok(0);
		}
		if !verify_partial_file_prefix_sync(&partial_path, expected_bytes, expected_hash, false)? {
			let _ = std::fs::remove_file(&partial_path);
			return Ok(0);
		}
		if meta.len() > expected_bytes {
			// Drop trailing bytes written after the last synced checkpoint.
			let file = std::fs::OpenOptions::new()
				.write(true)
				.open(&partial_path)?;
			file.set_len(expected_bytes)?;
			file.sync_data()?;
		}
		Ok(expected_bytes)
	})
	.await??;

	if outcome != cp.verified_bytes {
		ctx.log(format!(
			"Staged partial {} failed recovery check; resetting resume offset from {} to 0",
			cp.partial_path.display(),
			cp.verified_bytes
		));
		cp.verified_bytes = 0;
		cp.verified_prefix_blake3 = *blake3::hash(b"").as_bytes();
	}
	Ok(())
}

fn verify_partial_file_prefix_sync(
	path: &Path,
	expected_len: u64,
	expected_hash: [u8; 32],
	require_exact_len: bool,
) -> anyhow::Result<bool> {
	use std::io::Read;
	let Ok(meta) = std::fs::symlink_metadata(path) else {
		return Ok(false);
	};
	if !meta.is_file() {
		return Ok(false);
	}
	if require_exact_len {
		if meta.len() != expected_len {
			return Ok(false);
		}
	} else if meta.len() < expected_len {
		return Ok(false);
	}

	let mut file = std::fs::File::open(path)?;
	let mut hasher = blake3::Hasher::new();
	let mut remaining = expected_len;
	let mut buf = vec![0u8; 256 * 1024];
	while remaining > 0 {
		let want = (remaining as usize).min(buf.len());
		let n = file.read(&mut buf[..want])?;
		if n == 0 {
			return Ok(false);
		}
		hasher.update(&buf[..n]);
		remaining -= n as u64;
	}
	Ok(*hasher.finalize().as_bytes() == expected_hash)
}

async fn open_partial_at_verified_offset(
	partial_path: &Path,
	resume_offset: u64,
	expected_prefix: [u8; 32],
) -> anyhow::Result<(fs::File, blake3::Hasher)> {
	if resume_offset == 0 {
		let file = fs::OpenOptions::new()
			.create(true)
			.truncate(true)
			.read(true)
			.write(true)
			.open(partial_path)
			.await?;
		return Ok((file, blake3::Hasher::new()));
	}

	let path_clone = partial_path.to_path_buf();
	let hasher = tokio::task::spawn_blocking(move || -> anyhow::Result<blake3::Hasher> {
		use std::io::Read;
		let mut f = std::fs::File::open(&path_clone)?;
		let mut h = blake3::Hasher::new();
		let mut remaining = resume_offset;
		let mut buf = vec![0u8; 256 * 1024];
		while remaining > 0 {
			let want = (remaining as usize).min(buf.len());
			let n = f.read(&mut buf[..want])?;
			if n == 0 {
				anyhow::bail!("partial file truncated while seeding resume hasher");
			}
			h.update(&buf[..n]);
			remaining -= n as u64;
		}
		if *h.clone().finalize().as_bytes() != expected_prefix {
			anyhow::bail!("partial file failed prefix integrity verification");
		}
		Ok(h)
	})
	.await??;

	let mut file = fs::OpenOptions::new()
		.read(true)
		.write(true)
		.open(partial_path)
		.await?;
	file.seek(std::io::SeekFrom::Start(resume_offset)).await?;
	Ok((file, hasher))
}

async fn flush_and_checkpoint_partial(
	ctx: &JobContext<'_>,
	partial_file: &mut fs::File,
	full_hasher: &blake3::Hasher,
	checkpoints: &mut FileCopyDownloadCheckpoints,
	source_index: usize,
	verified_bytes: u64,
) -> anyhow::Result<()> {
	partial_file.flush().await?;
	partial_file.sync_data().await?;
	let digest = *full_hasher.clone().finalize().as_bytes();
	if let Some(cp) = checkpoints.entries.get_mut(&source_index) {
		cp.verified_bytes = verified_bytes;
		cp.verified_prefix_blake3 = digest;
	}
	save_checkpoints(ctx, checkpoints).await?;
	Ok(())
}

async fn remove_entry_and_partial(
	ctx: &JobContext<'_>,
	checkpoints: &mut FileCopyDownloadCheckpoints,
	source_index: usize,
) {
	if let Some(entry) = checkpoints.entries.remove(&source_index) {
		let _ = fs::remove_file(&entry.partial_path).await;
	}
	let _ = save_checkpoints(ctx, checkpoints).await;
}

async fn commit_staged_file(
	entry: &DownloadStagingCheckpoint,
	preserve_timestamps: bool,
) -> anyhow::Result<()> {
	if let (true, Some(secs)) = (preserve_timestamps, entry.modified_secs) {
		let nanos = entry.modified_nanos.unwrap_or(0);
		let mtime = UNIX_EPOCH + Duration::new(secs, nanos);
		let p = entry.partial_path.clone();
		let _ = tokio::task::spawn_blocking(move || {
			if let Ok(file) = std::fs::OpenOptions::new().write(true).open(&p) {
				let _ = file.set_modified(mtime);
			}
		})
		.await;
	}

	let from = entry.partial_path.clone();
	let to = entry.destination_path.clone();
	let overwrite = entry.overwrite;

	tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
		if let Ok(meta) = std::fs::symlink_metadata(&to) {
			if meta.is_dir() {
				anyhow::bail!("a folder is in the way of {}", to.display());
			}
			if !overwrite {
				return Err(std::io::Error::new(
					std::io::ErrorKind::AlreadyExists,
					format!("{} exists", to.display()),
				)
				.into());
			}
		}

		if overwrite {
			std::fs::rename(&from, &to)?;
		} else {
			rename_noreplace(&from, &to)?;
		}

		#[cfg(unix)]
		if let Some(parent) = to.parent() {
			if let Ok(dir) = std::fs::File::open(parent) {
				let _ = dir.sync_all();
			}
		}
		Ok(())
	})
	.await??;

	Ok(())
}

async fn resolve_dest_file_path(dest_input: &Path, source_path: &Path) -> anyhow::Result<PathBuf> {
	if let Some(parent) = dest_input.parent() {
		fs::create_dir_all(parent).await?;
	}
	if dest_input.is_dir() || dest_input.to_string_lossy().ends_with('/') {
		fs::create_dir_all(dest_input).await?;
		let safe_name = source_path
			.file_name()
			.map(|n| n.to_string_lossy().to_string())
			.filter(|s| !s.is_empty() && s != "." && s != "..")
			.unwrap_or_else(|| "unnamed_file".to_string());
		Ok(dest_input.join(safe_name))
	} else {
		Ok(dest_input.to_path_buf())
	}
}
