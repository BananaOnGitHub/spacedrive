//! Remote operation dispatch between paired devices.
//!
//! Carries one Wire method call — the same `{method, library_id, payload}`
//! envelope the local daemon socket speaks — to a paired device, executes it
//! there through the same operation registries, and returns the JSON result.
//! This is what lets a client say `--device titan` and have the op run where
//! the data lives.
//!
//! One request per bidirectional stream, `[u32 BE length][rmp_serde]` frames,
//! mirroring the byterange protocol. Only paired devices are served: pairing
//! is the trust boundary, and a paired device already reads source bytes over
//! byterange, so operating the daemon is the same trust tier made explicit.
//!
//! Pairing does not lend a device this one's agent grants. The ops that
//! mint, extend or revoke a grant, and the ones that write through one, are
//! refused from a peer: a paired device that could mint a read-write grant
//! here could write anything the grant gate is meant to bound. The agent
//! write ops are allowed only for a device the owner opted in, and grant
//! minting never is. See [`peer_access`].

use crate::context::CoreContext;
use crate::infra::wire::registry::op_name;
use crate::service::network::core::REMOTE_OPS_ALPN;
use crate::service::network::device::registry::DeviceRegistry;
use async_trait::async_trait;
use iroh::EndpointId;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::RwLock;
use uuid::Uuid;

pub const REMOTE_OPS_PROTOCOL_NAME: &str = "remote_ops";

/// Requests are method names and inputs; responses are whole query results.
/// A source listing with hundreds of rows fits easily, a runaway frame does
/// not.
const MAX_FRAME: u32 = 16 * 1024 * 1024;

#[derive(Debug, Serialize, Deserialize)]
pub enum RemoteOpRequest {
	/// One Wire method call, answered by one `Ok` or `Err` frame.
	Call {
		method: String,
		/// A library on the *serving* device. `None` lets the server resolve
		/// its own open library, since a caller cannot know a peer's library
		/// ids without asking first.
		library_id: Option<Uuid>,
		payload: serde_json::Value,
	},
	/// The serving device's log bus, streamed as `Log` frames until either
	/// side drops the stream. The filter runs on the serving side so quiet
	/// subscriptions cost no transfer.
	SubscribeLogs {
		filter: Option<crate::infra::daemon::types::LogFilter>,
	},
}

#[derive(Debug, Serialize, Deserialize)]
pub enum RemoteOpResponse {
	Ok(serde_json::Value),
	Err(String),
	Log(crate::infra::event::log_emitter::LogMessage),
}

async fn write_frame<W, T>(stream: &mut W, msg: &T) -> anyhow::Result<()>
where
	W: AsyncWrite + Unpin,
	T: Serialize,
{
	let payload = rmp_serde::to_vec(msg)?;
	if payload.len() as u32 > MAX_FRAME {
		anyhow::bail!("frame of {} bytes exceeds limit", payload.len());
	}
	stream.write_u32(payload.len() as u32).await?;
	stream.write_all(&payload).await?;
	Ok(())
}

async fn read_frame<R, T>(stream: &mut R) -> anyhow::Result<T>
where
	R: AsyncRead + Unpin,
	T: for<'de> Deserialize<'de>,
{
	let len = stream.read_u32().await?;
	if len > MAX_FRAME {
		anyhow::bail!("frame of {len} bytes exceeds limit");
	}
	let mut buf = vec![0u8; len as usize];
	stream.read_exact(&mut buf).await?;
	Ok(rmp_serde::from_slice(&buf)?)
}

/// Execute one operation on a paired device and return its JSON result.
pub async fn call(
	context: &Arc<CoreContext>,
	device_id: Uuid,
	method: &str,
	library_id: Option<Uuid>,
	payload: serde_json::Value,
) -> anyhow::Result<serde_json::Value> {
	let networking = context
		.networking
		.read()
		.await
		.clone()
		.ok_or_else(|| anyhow::anyhow!("networking service not available"))?;

	let node_id = {
		let registry = networking.device_registry();
		let registry = registry.read().await;
		registry
			.get_node_by_device(device_id)
			.ok_or_else(|| anyhow::anyhow!("device {device_id} is not connected"))?
	};
	let endpoint = networking
		.endpoint()
		.ok_or_else(|| anyhow::anyhow!("networking endpoint not available"))?
		.clone();

	let connection = endpoint
		.connect(iroh::EndpointAddr::new(node_id), REMOTE_OPS_ALPN)
		.await
		.map_err(|e| anyhow::anyhow!("connect failed: {e}"))?;
	let (mut send, mut recv) = connection
		.open_bi()
		.await
		.map_err(|e| anyhow::anyhow!("open_bi failed: {e}"))?;

	write_frame(
		&mut send,
		&RemoteOpRequest::Call {
			method: method.to_string(),
			library_id,
			payload,
		},
	)
	.await?;
	let _ = send.finish();

	match read_frame(&mut recv).await? {
		RemoteOpResponse::Ok(value) => Ok(value),
		RemoteOpResponse::Err(err) => Err(anyhow::anyhow!("{err}")),
		RemoteOpResponse::Log(_) => Err(anyhow::anyhow!("unexpected log frame for a call")),
	}
}

/// A paired device's live log stream. Dropping it closes the stream and the
/// serving side's forwarding task with it.
pub struct RemoteLogStream {
	recv: iroh::endpoint::RecvStream,
	// Keeps the connection and our half-closed send side alive for the
	// stream's lifetime.
	_connection: iroh::endpoint::Connection,
}

impl RemoteLogStream {
	/// The next log message, or `None` once the serving side closes.
	pub async fn next(&mut self) -> Option<crate::infra::event::log_emitter::LogMessage> {
		loop {
			match read_frame(&mut self.recv).await {
				Ok(RemoteOpResponse::Log(msg)) => return Some(msg),
				Ok(RemoteOpResponse::Err(err)) => {
					tracing::warn!("remote log stream refused: {err}");
					return None;
				}
				Ok(RemoteOpResponse::Ok(_)) => continue,
				Err(_) => return None,
			}
		}
	}
}

/// Subscribe to a paired device's logs, filtered on the serving side.
pub async fn subscribe_logs(
	context: &Arc<CoreContext>,
	device_id: Uuid,
	filter: Option<crate::infra::daemon::types::LogFilter>,
) -> anyhow::Result<RemoteLogStream> {
	let networking = context
		.networking
		.read()
		.await
		.clone()
		.ok_or_else(|| anyhow::anyhow!("networking service not available"))?;

	let node_id = {
		let registry = networking.device_registry();
		let registry = registry.read().await;
		registry
			.get_node_by_device(device_id)
			.ok_or_else(|| anyhow::anyhow!("device {device_id} is not connected"))?
	};
	let endpoint = networking
		.endpoint()
		.ok_or_else(|| anyhow::anyhow!("networking endpoint not available"))?
		.clone();

	let connection = endpoint
		.connect(iroh::EndpointAddr::new(node_id), REMOTE_OPS_ALPN)
		.await
		.map_err(|e| anyhow::anyhow!("connect failed: {e}"))?;
	let (mut send, recv) = connection
		.open_bi()
		.await
		.map_err(|e| anyhow::anyhow!("open_bi failed: {e}"))?;

	write_frame(&mut send, &RemoteOpRequest::SubscribeLogs { filter }).await?;
	let _ = send.finish();

	Ok(RemoteLogStream {
		recv,
		_connection: connection,
	})
}

/// How a paired device's call to one method is treated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerAccess {
	/// Permitted for `GrantOnly` and `LegacyTrusted` peers (must validate a bearer grant).
	GrantEnumeration,
	/// Legacy paired-device op permitted only when opted into `LegacyTrusted`.
	LegacyTrusted,
	/// Runs only for a `LegacyTrusted` device whose owner turned on remote agent writes.
	AgentWrite,
	/// Never runs from a peer.
	Refused,
}

/// Ops that write through an agent grant. They still need a valid
/// read-write grant token, and run from a peer only when that device is
/// opted into both `LegacyTrusted` and `allow_remote_agent_writes`.
pub const PEER_AGENT_WRITES: &[&str] = &[
	"agent.write_file",
	"agent.make_dir",
	"agent.move",
	"agent.delete",
];

/// Ops a peer may never call regardless of data-access mode.
pub const PEER_REFUSED: &[&str] = &[
	"grants.create",
	"grants.extend",
	"grants.revoke",
	"files.undo",
	"spaces.restore",
	"network.device.agent_writes",
	"network.device.data_access",
	"network.device.data_access.get",
];

/// Reads permitted for `GrantOnly` paired peers (explicitly grant-authorized enumeration only).
pub const PEER_GRANT_READS: &[&str] = &["agent.enumerate_directory"];

/// Ops under these prefixes act for a registered client on this device or
/// manage those clients or transfer plans, so none of them runs for a peer.
pub const PEER_CLOSED_PREFIXES: &[&str] = &["clients.", "bindings.", "transfer_plans."];

/// Every op under these prefixes must be explicitly classified below.
pub const PEER_GUARDED_PREFIXES: &[&str] = &["agent.", "grants."];

/// Explicit closed-world inventory of legacy operations allowed only for
/// `LegacyTrusted` peers. Any newly registered operation outside these lists
/// defaults to [`PeerAccess::Refused`] and trips the route-coverage test.
pub const PEER_LEGACY_TRUSTED_OPS: &[&str] = &[
	"adapters.config",
	"adapters.list",
	"adapters.update",
	"actors.list",
	"actors.me",
	"agent.stat",
	"ai.cloud_caption.configure",
	"ai.models.delete",
	"ai.models.download",
	"ai.providers.list",
	"backup.cloud.credentials.list",
	"backup.cloud.credentials.mint",
	"backup.cloud.drives.create",
	"backup.cloud.drives.delete",
	"backup.cloud.drives.detach",
	"backup.cloud.drives.list",
	"backup.cloud.keys.answer",
	"backup.cloud.keys.finish",
	"backup.cloud.keys.pending",
	"backup.cloud.keys.request",
	"backup.cloud.remove_device",
	"backup.cloud.sign_in.poll",
	"backup.cloud.sign_in.start",
	"backup.cloud.sign_out",
	"backup.cloud.status",
	"backup.create",
	"backup.devices.approve",
	"backup.devices.finish_attach",
	"backup.devices.join",
	"backup.devices.list",
	"backup.devices.repair",
	"backup.devices.revoke",
	"backup.devices.rotate",
	"backup.gc",
	"backup.gc.configure",
	"backup.read.list",
	"backup.read.stat",
	"backup.restore",
	"backup.run",
	"backup.status",
	"cli.install",
	"cli.status",
	"cli.uninstall",
	"config.app.get",
	"config.app.update",
	"config.library.get",
	"config.library.update",
	"core.events.list",
	"core.index_reset",
	"core.index_status",
	"core.reset",
	"core.status",
	"decisions.backend.configure",
	"decisions.get",
	"decisions.run",
	"decisions.schemas.list",
	"device.update",
	"devices.list",
	"extensions.list",
	"extensions.models",
	"extensions.run_job",
	"files.alternate_instances",
	"files.archive",
	"files.by_id",
	"files.by_path",
	"files.by_tag",
	"files.collection_listing",
	"files.content_kind_stats",
	"files.copy",
	"files.createFolder",
	"files.delete",
	"files.directory_listing",
	"files.duplicates",
	"files.extract",
	"files.flatten",
	"files.link",
	"files.local_path",
	"files.media_listing",
	"files.merge",
	"files.organize",
	"files.rename",
	"files.rename_batch",
	"files.set_attributes",
	"files.sidecars",
	"files.size_tree",
	"files.stream_url",
	"files.trash_empty",
	"files.trash_list",
	"grants.audit",
	"grants.list",
	"grants.setup",
	"indexing.start",
	"indexing.startup",
	"jobs.active",
	"jobs.cancel",
	"jobs.get_copy_metadata",
	"jobs.info",
	"jobs.journal",
	"jobs.list",
	"jobs.pause",
	"jobs.remote.all_devices",
	"jobs.remote.for_device",
	"jobs.resume",
	"layouts.add_group",
	"layouts.add_item",
	"layouts.create",
	"layouts.delete",
	"layouts.delete_group",
	"layouts.delete_item",
	"layouts.get",
	"layouts.get_sidebar",
	"layouts.list",
	"layouts.reorder_groups",
	"layouts.reorder_items",
	"layouts.update",
	"layouts.update_group",
	"libraries.backup",
	"libraries.backup.verify",
	"libraries.create",
	"libraries.delete",
	"libraries.info",
	"libraries.list",
	"libraries.open",
	"libraries.rename",
	"libraries.restore",
	"media.footage.capabilities",
	"media.footage.export",
	"media.footage.run",
	"media.footage.status",
	"media.footage.summaries",
	"media.sidecars",
	#[cfg(feature = "footage-clips")]
	"media.clips.search",
	#[cfg(feature = "footage-clips")]
	"media.footage.read",
	#[cfg(feature = "footage-clips")]
	"media.timeline.export",
	#[cfg(feature = "video-proxies")]
	"media.proxies.generate",
	#[cfg(feature = "video-shots")]
	"media.shots.detect",
	#[cfg(feature = "video-shots")]
	"media.shots.list",
	#[cfg(feature = "speech-to-text")]
	"media.transcribe",
	"models.whisper.delete",
	"models.whisper.download",
	"models.whisper.list",
	"mounts.cache_clear",
	"mounts.cache_status",
	"mounts.fuse_list",
	"mounts.fuse_mount",
	"mounts.fuse_unmount",
	"mounts.nfs_list",
	"mounts.nfs_mount",
	"mounts.nfs_unmount",
	"mounts.read_trace",
	"mounts.replication_set_paused",
	"mounts.replication_status",
	"mounts.status",
	"mounts.sync_peers",
	"mounts.trace_set",
	"navigation.focus",
	"navigation.set_focus",
	"network.device.revoke",
	"network.devices.list",
	"network.pair.cancel",
	"network.pair.confirmProxy",
	"network.pair.generate",
	"network.pair.join",
	"network.pair.status",
	"network.pair.vouch",
	"network.pair.vouching_session",
	"network.spacedrop.send",
	"network.start",
	"network.status",
	"network.stop",
	"network.sync_setup",
	"network.sync_setup.discover",
	"paths.compare",
	"paths.context",
	"paths.system_folders",
	"probe.preflight",
	"processes.leases",
	"processes.list",
	"processes.logs",
	"processes.register",
	"processes.start",
	"processes.stop",
	"redundancy.summary",
	"search.content",
	"search.content.rebuild",
	"search.files",
	"search.grep",
	"search.media",
	"search.semantic",
	"search.semantic.status",
	"sources.assertions.merge",
	"sources.create",
	"sources.delete",
	"sources.freeze",
	"sources.get",
	"sources.list",
	"sources.list_items",
	"sources.list_records",
	"sources.media_listing",
	"sources.relocate",
	"sources.search",
	"sources.sync",
	"sources.track",
	"sources.update",
	"sources.validate_path",
	"sources.verify",
	"spaces.changes",
	"spaces.copy_in",
	"spaces.create",
	"spaces.delete",
	"spaces.export",
	"spaces.get",
	"spaces.history",
	"spaces.history.purge",
	"spaces.import",
	"spaces.list",
	"spaces.provenance",
	"spaces.snapshot.create",
	"spaces.snapshot.delete",
	"spaces.snapshot.list",
	"spaces.update",
	"sync.activity",
	"sync.eventLog",
	"sync.metrics",
	"sync.partners",
	"tags.ancestors",
	"tags.apply",
	"tags.by_id",
	"tags.children",
	"tags.create",
	"tags.delete",
	"tags.search",
	"tags.unapply",
	"test.ping",
	"thumbs.generate",
	"thumbs.request",
	"thumbstrips.request",
	"tools.install",
	"tools.list",
	"volumes.add_cloud",
	"volumes.eject",
	"volumes.index",
	"volumes.list",
	"volumes.refresh",
	"volumes.remove_cloud",
	"volumes.speed_test",
	"volumes.track",
	"volumes.untrack",
	"worktree.snapshot.flush",
	"worktree.snapshot.status",
];

/// Classify a wire method for a call from a paired device.
///
/// Closed-world: only `query:agent.enumerate_directory` is open to `GrantOnly`
/// peers. Every other operation must appear in an explicit category above, and
/// unknown methods always fail closed to [`PeerAccess::Refused`].
pub fn peer_access(method: &str) -> PeerAccess {
	let name = op_name(method);
	let preflight = method.starts_with("validate:") || method.starts_with("preview:");
	if PEER_CLOSED_PREFIXES
		.iter()
		.any(|prefix| name.starts_with(prefix))
	{
		return PeerAccess::Refused;
	}
	if PEER_REFUSED.contains(&name) {
		return PeerAccess::Refused;
	}
	if method == "query:agent.enumerate_directory" {
		return PeerAccess::GrantEnumeration;
	}
	if PEER_GRANT_READS.contains(&name) {
		// Non-query variants on enumeration (such as validate/preview/action) fail closed.
		return PeerAccess::Refused;
	}
	if !preflight && method.starts_with("action:") && PEER_AGENT_WRITES.contains(&name) {
		return PeerAccess::AgentWrite;
	}
	if PEER_LEGACY_TRUSTED_OPS.contains(&name) {
		return PeerAccess::LegacyTrusted;
	}
	PeerAccess::Refused
}

pub struct RemoteOpsProtocolHandler {
	context: Arc<CoreContext>,
	device_registry: Arc<RwLock<DeviceRegistry>>,
	enumeration_replies: tokio::sync::Semaphore,
}

impl RemoteOpsProtocolHandler {
	pub fn new(context: Arc<CoreContext>, device_registry: Arc<RwLock<DeviceRegistry>>) -> Self {
		Self {
			context,
			device_registry,
			enumeration_replies: tokio::sync::Semaphore::new(8),
		}
	}

	async fn policy_controller(
		&self,
	) -> Arc<crate::service::network::device::PeerDataAccessController> {
		self.device_registry
			.read()
			.await
			.policy_controller()
			.clone()
	}

	/// Answer one call from the paired device `device_id`: enforce centralized
	/// peer data-access policy, or run it as that device.
	pub async fn respond_call(
		&self,
		device_id: Uuid,
		method: String,
		library_id: Option<Uuid>,
		payload: serde_json::Value,
	) -> RemoteOpResponse {
		self.respond_call_verified(device_id, None, method, library_id, payload)
			.await
	}

	async fn respond_call_verified(
		&self,
		device_id: Uuid,
		expected_node_id: Option<EndpointId>,
		method: String,
		library_id: Option<Uuid>,
		payload: serde_json::Value,
	) -> RemoteOpResponse {
		let access = peer_access(&method);
		if access == PeerAccess::Refused {
			tracing::info!(%device_id, method, "remote_ops: refused closed method from peer");
			return RemoteOpResponse::Err(format!("{method} is not allowed from a peer"));
		}

		let policy = self.policy_controller().await;

		let lease = match access {
			PeerAccess::Refused => unreachable!(),
			PeerAccess::GrantEnumeration => {
				if library_id.is_none() {
					return RemoteOpResponse::Err("explicit serving library required".into());
				}
				let eval_res = match expected_node_id {
					Some(ep) => policy.evaluate_for_node(&self.device_registry, ep).await,
					None => policy.evaluate_for_device(device_id).await,
				};
				if let Err(err) = eval_res {
					tracing::info!(%device_id, method, error = %err, "remote_ops: refused grant enumeration");
					return RemoteOpResponse::Err(format!(
						"{method} is not allowed from a peer: {err}"
					));
				}
				None
			}
			PeerAccess::LegacyTrusted | PeerAccess::AgentWrite => {
				if access == PeerAccess::AgentWrite {
					let persistence = self.device_registry.read().await.persistence();
					let allowed = match persistence.remote_agent_writes_allowed(device_id).await {
						Ok(allowed) => allowed,
						Err(err) => {
							tracing::warn!(
								%device_id,
								"remote_ops: could not read the agent write opt-in: {err}"
							);
							false
						}
					};
					if !allowed {
						tracing::info!(%device_id, method, "remote_ops: refused agent write without opt-in");
						return RemoteOpResponse::Err(format!(
							"{method} is not allowed from a peer"
						));
					}
				}

				let lease_res = match expected_node_id {
					Some(ep) => {
						policy
							.begin_legacy_operation_for_node(&self.device_registry, ep)
							.await
					}
					None => policy.begin_legacy_operation_for_device(device_id).await,
				};
				match lease_res {
					Ok(lease) => Some(lease),
					Err(err) => {
						tracing::info!(
							%device_id,
							method,
							error = %err,
							"remote_ops: denied legacy operation for restricted peer"
						);
						return RemoteOpResponse::Err(format!(
							"{method} requires legacy_trusted peer access: {err}"
						));
					}
				}
			}
		};

		// A caller that names no library means "your library": resolve the
		// first open one so library ops work without the caller learning the
		// serving device's library ids first. Core ops ignore the value.
		let library_id = match library_id {
			Some(id) => Some(id),
			None => self
				.context
				.libraries()
				.await
				.get_open_libraries()
				.await
				.first()
				.map(|library| library.id()),
		};

		let exec = crate::infra::daemon::rpc::execute_json_operation_with_context(
			&method,
			library_id,
			payload,
			&self.context,
			crate::infra::api::Caller::Peer(device_id),
			None,
		);

		let result = if let Some(lease) = lease {
			let cancel = lease.cancel_token().clone();
			tokio::select! {
				biased;
				_ = cancel.cancelled() => Err("legacy peer access revoked".to_string()),
				res = exec => res,
			}
		} else {
			exec.await
		};

		match result {
			Ok(value) => RemoteOpResponse::Ok(value),
			Err(err) => RemoteOpResponse::Err(err),
		}
	}

	/// Forward the log bus onto the stream until the subscriber leaves or legacy access is revoked.
	async fn stream_logs<W: AsyncWrite + Send + Unpin>(
		&self,
		send: &mut W,
		filter: Option<crate::infra::daemon::types::LogFilter>,
		lease: &crate::service::network::device::LegacyOperationLease,
	) -> anyhow::Result<()> {
		let Some(bus) = crate::infra::event::log_emitter::global_log_bus() else {
			write_frame(send, &RemoteOpResponse::Err("log bus not available".into())).await?;
			return Ok(());
		};

		let mut subscriber = bus.subscribe();
		let cancel = lease.cancel_token();
		loop {
			tokio::select! {
				biased;
				_ = cancel.cancelled() => {
					let _ = write_frame(
						send,
						&RemoteOpResponse::Err("legacy peer access revoked".into()),
					)
					.await;
					let _ = send.flush().await;
					return Ok(());
				}
				recv_res = subscriber.recv() => match recv_res {
					Ok(msg) => {
						if filter.as_ref().is_some_and(|f| !f.matches(&msg)) {
							continue;
						}
						// A write failure is the subscriber leaving; that ends
						// the forwarding, not an error worth reporting.
						if write_frame(send, &RemoteOpResponse::Log(msg))
							.await
							.is_err()
						{
							return Ok(());
						}
						let _ = send.flush().await;
					}
					Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
					Err(tokio::sync::broadcast::error::RecvError::Closed) => return Ok(()),
				}
			}
		}
	}
}

#[async_trait]
impl super::ProtocolHandler for RemoteOpsProtocolHandler {
	fn protocol_name(&self) -> &str {
		REMOTE_OPS_PROTOCOL_NAME
	}

	async fn handle_stream(
		&self,
		mut send: Box<dyn AsyncWrite + Send + Unpin>,
		mut recv: Box<dyn AsyncRead + Send + Unpin>,
		remote_node_id: EndpointId,
	) {
		let policy = self.policy_controller().await;
		let evaluated = match policy
			.evaluate_for_node(&self.device_registry, remote_node_id)
			.await
		{
			Ok(ev) => ev,
			Err(err) => {
				let _ = write_frame(
					&mut send,
					&RemoteOpResponse::Err(format!("device not authorized: {err}")),
				)
				.await;
				return;
			}
		};
		let device_id = evaluated.device_id;

		let request: RemoteOpRequest = match read_frame(&mut recv).await {
			Ok(request) => request,
			Err(err) => {
				tracing::debug!("remote_ops: bad request frame: {err}");
				return;
			}
		};

		match request {
			RemoteOpRequest::Call {
				method,
				library_id,
				payload,
			} => {
				let enumeration = op_name(&method) == "agent.enumerate_directory";
				let closing = enumeration
					&& payload
						.get("command")
						.and_then(|value| value.get("kind"))
						.and_then(|value| value.as_str())
						== Some("close");
				let _reply_slot = if enumeration && !closing {
					match self.enumeration_replies.try_acquire() {
						Ok(slot) => Some(slot),
						Err(_) => {
							let _ = tokio::time::timeout(
								std::time::Duration::from_secs(1),
								write_frame(
									&mut send,
									&RemoteOpResponse::Err("enumeration reply limit".into()),
								),
							)
							.await;
							return;
						}
					}
				} else {
					None
				};
				tracing::info!("remote_ops: {method} from device {device_id}");
				let mut response = self
					.respond_call_verified(
						device_id,
						Some(remote_node_id),
						method,
						library_id,
						payload,
					)
					.await;
				if enumeration
					&& rmp_serde::to_vec(&response).map_or(true, |bytes| bytes.len() > 512 * 1024)
				{
					response = RemoteOpResponse::Err("enumeration response limit".into());
				}
				let write = async {
					write_frame(&mut send, &response).await?;
					send.flush().await?;
					anyhow::Ok(())
				};
				let result = if enumeration {
					tokio::time::timeout(std::time::Duration::from_secs(30), write)
						.await
						.unwrap_or_else(|_| Err(anyhow::anyhow!("enumeration reply timed out")))
				} else {
					write.await
				};
				if let Err(err) = result {
					tracing::debug!("remote_ops: response failed: {err}");
				}
			}
			RemoteOpRequest::SubscribeLogs { filter } => {
				let lease = match policy
					.begin_legacy_operation_for_node(&self.device_registry, remote_node_id)
					.await
				{
					Ok(lease) => lease,
					Err(err) => {
						let _ = write_frame(
							&mut send,
							&RemoteOpResponse::Err(format!(
								"log subscription requires legacy_trusted peer access: {err}"
							)),
						)
						.await;
						let _ = send.flush().await;
						return;
					}
				};
				tracing::info!("remote_ops: log subscription from device {device_id}");
				if let Err(err) = self.stream_logs(&mut send, filter, &lease).await {
					tracing::debug!("remote_ops: log stream failed: {err}");
				}
			}
		}
	}

	fn as_any(&self) -> &dyn std::any::Any {
		self
	}

	async fn handle_request(
		&self,
		_from_device: Uuid,
		_request_data: Vec<u8>,
	) -> crate::service::network::Result<Vec<u8>> {
		Err(crate::service::network::NetworkingError::Protocol(
			"remote_ops is stream-only".into(),
		))
	}

	async fn handle_response(
		&self,
		_from_device: Uuid,
		_from_node: EndpointId,
		_response_data: Vec<u8>,
	) -> crate::service::network::Result<()> {
		Ok(())
	}

	async fn handle_event(
		&self,
		_event: super::ProtocolEvent,
	) -> crate::service::network::Result<()> {
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::infra::wire::registry::{
		CORE_ACTIONS, CORE_QUERIES, LIBRARY_ACTIONS, LIBRARY_PREVIEWS, LIBRARY_QUERIES,
		LIBRARY_VALIDATES,
	};

	fn registered() -> Vec<&'static str> {
		LIBRARY_ACTIONS
			.keys()
			.chain(CORE_ACTIONS.keys())
			.chain(LIBRARY_QUERIES.keys())
			.chain(CORE_QUERIES.keys())
			.chain(LIBRARY_VALIDATES.keys())
			.chain(LIBRARY_PREVIEWS.keys())
			.copied()
			.collect()
	}

	#[test]
	fn grant_and_write_ops_are_closed_to_peers() {
		for name in PEER_REFUSED {
			let method = format!("action:{name}.input");
			assert_eq!(peer_access(&method), PeerAccess::Refused, "{method}");
			let validate = format!("validate:{name}");
			assert_eq!(peer_access(&validate), PeerAccess::Refused, "{validate}");
		}
		for name in PEER_AGENT_WRITES {
			let method = format!("action:{name}.input");
			assert_eq!(peer_access(&method), PeerAccess::AgentWrite, "{method}");
		}
		assert_eq!(
			peer_access("action:agent.new_write.input"),
			PeerAccess::Refused
		);
		assert_eq!(peer_access("query:grants.unlisted"), PeerAccess::Refused);
		assert_eq!(peer_access("query:unknown.new_op"), PeerAccess::Refused);
		assert_eq!(peer_access("query:clients.list"), PeerAccess::Refused);
		assert_eq!(
			peer_access("action:clients.prompts.decide.input"),
			PeerAccess::Refused
		);
		assert_eq!(
			peer_access("action:bindings.declare.input"),
			PeerAccess::Refused
		);
		assert_eq!(
			peer_access("query:agent.enumerate_directory"),
			PeerAccess::GrantEnumeration
		);
		assert_eq!(
			peer_access("validate:agent.enumerate_directory"),
			PeerAccess::Refused
		);
	}

	#[test]
	fn legacy_ops_require_legacy_trust_rather_than_open() {
		for method in [
			"query:grants.list",
			"query:grants.audit",
			"query:grants.setup",
			"query:agent.stat",
			"action:files.copy.input",
			"validate:files.copy",
			"preview:files.copy",
			"query:core.status",
			"query:search.grep",
		] {
			assert_eq!(peer_access(method), PeerAccess::LegacyTrusted, "{method}");
		}
		assert_eq!(peer_access("validate:files.undo"), PeerAccess::Refused);
	}

	/// Route-coverage gate: fails whenever any Wire action, query, validate, or
	/// preview method is registered without an explicit classification for peers.
	#[test]
	fn every_registered_wire_method_is_explicitly_classified() {
		let mut seen = std::collections::HashSet::new();
		for name in PEER_REFUSED
			.iter()
			.chain(PEER_AGENT_WRITES)
			.chain(PEER_GRANT_READS)
			.chain(PEER_LEGACY_TRUSTED_OPS)
		{
			assert!(
				seen.insert(*name),
				"{name} appears in multiple peer classes"
			);
		}

		for method in registered() {
			let name = op_name(method);
			let closed_prefix = PEER_CLOSED_PREFIXES
				.iter()
				.any(|prefix| name.starts_with(prefix));
			assert!(
				closed_prefix || seen.contains(name),
				"wire method {method} ({name}) has no explicit peer policy in remote_ops.rs"
			);
		}
	}

	/// Fails when a listed op is renamed or removed, so the lists cannot drift.
	#[test]
	fn every_listed_op_is_registered() {
		let names: std::collections::HashSet<&str> =
			registered().into_iter().map(op_name).collect();
		let missing: Vec<&str> = PEER_REFUSED
			.iter()
			.chain(PEER_AGENT_WRITES)
			.chain(PEER_GRANT_READS)
			.chain(PEER_LEGACY_TRUSTED_OPS)
			.copied()
			.filter(|name| !names.contains(name))
			.collect();
		assert!(
			missing.is_empty(),
			"ops listed in remote_ops.rs but not registered: {:?}",
			missing
		);
	}

	/// Route-coverage gate across all registered networking ALPN protocols.
	#[test]
	fn every_registered_alpn_has_explicit_peer_policy() {
		use crate::service::network::core::{
			AlpnPeerPolicy, BYTERANGE_ALPN, DOWNLOAD_ALPN, FILE_TRANSFER_ALPN, JOB_ACTIVITY_ALPN,
			MESSAGING_ALPN, PAIRING_ALPN, REGISTERED_ALPN_POLICIES, REMOTE_OPS_ALPN, SYNC_ALPN,
		};

		let expected = [
			PAIRING_ALPN,
			FILE_TRANSFER_ALPN,
			MESSAGING_ALPN,
			SYNC_ALPN,
			JOB_ACTIVITY_ALPN,
			BYTERANGE_ALPN,
			DOWNLOAD_ALPN,
			REMOTE_OPS_ALPN,
		];
		for alpn in expected {
			assert!(
				REGISTERED_ALPN_POLICIES.iter().any(|(a, _)| *a == alpn),
				"ALPN {:?} missing from REGISTERED_ALPN_POLICIES",
				String::from_utf8_lossy(alpn)
			);
		}
		assert_eq!(REGISTERED_ALPN_POLICIES.len(), expected.len());
		for (alpn, policy) in REGISTERED_ALPN_POLICIES {
			match *alpn {
				PAIRING_ALPN => assert_eq!(*policy, AlpnPeerPolicy::PairingOpen),
				REMOTE_OPS_ALPN => assert_eq!(*policy, AlpnPeerPolicy::ControlAndPerOpPolicy),
				MESSAGING_ALPN => assert_eq!(*policy, AlpnPeerPolicy::ControlAndLegacyData),
				_ => assert_eq!(*policy, AlpnPeerPolicy::LegacyTrustedOnly),
			}
		}
	}
}
