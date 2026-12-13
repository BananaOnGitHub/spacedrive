//! Owner-side peer data-access policy and live enforcement coordination.
//!
//! Paired devices default to [`PeerDataAccessMode::GrantOnly`]. A paired peer
//! may retain legacy tokenless data access only when the owner explicitly opts
//! that device into [`PeerDataAccessMode::LegacyTrusted`], bound to the peer's
//! device UUID, live authenticated Iroh `EndpointId`, and current pairing
//! incarnation.
//!
//! Admission and active-operation registration share one synchronous critical
//! section per coordinator instance, while downgrades close QUIC connections
//! and drain active legacy operations without holding global locks across I/O.

use std::{
	collections::{HashMap, HashSet},
	sync::{
		atomic::{AtomicBool, Ordering},
		Arc, Mutex,
	},
};

use chrono::{DateTime, Utc};
use iroh::{
	endpoint::{Connection, VarInt},
	EndpointId,
};
use serde::{Deserialize, Serialize};
use specta::Type;
use tokio::sync::{watch, Mutex as AsyncMutex, RwLock};
use tracing::{debug, info, warn};
use uuid::Uuid;

use super::{
	persistence::{DevicePersistence, PersistedPairedDevice},
	registry::DeviceRegistry,
	DeviceState, TrustLevel,
};
use crate::crypto::key_manager::KeyManager;
use crate::service::network::core::{
	BYTERANGE_ALPN, DOWNLOAD_ALPN, FILE_TRANSFER_ALPN, JOB_ACTIVITY_ALPN, SYNC_ALPN,
};

/// Close code sent on legacy ALPN connections when a peer is downgraded to grant-only.
const DOWNGRADE_CLOSE_CODE: u32 = 4030;
const DOWNGRADE_CLOSE_REASON: &[u8] = b"peer data access downgraded to grant_only";

/// Owner-side data-access classification for a paired device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type, Default)]
#[serde(rename_all = "snake_case")]
pub enum PeerDataAccessMode {
	/// Strict default: peer may use pairing/control traffic and explicitly
	/// supported grant-authorized enumeration, while all legacy tokenless data
	/// reads/writes, transfers, sync, and automatic egress are denied.
	#[default]
	GrantOnly,
	/// Explicit owner opt-in retaining legacy paired-device data access, bound
	/// to the authenticated device UUID, Iroh `EndpointId`, and pairing
	/// incarnation.
	LegacyTrusted,
}

/// Persisted owner opt-in record stored inside [`PersistedPairedDevice`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedPeerDataAccess {
	/// Classification explicitly chosen by the owner.
	#[serde(default)]
	pub mode: PeerDataAccessMode,
	/// Canonical Iroh `EndpointId` bound when this classification was set.
	pub endpoint_id: String,
	/// Pairing incarnation bound when this classification was set.
	pub pairing_incarnation: Uuid,
	/// Timestamp when the owner last changed this classification.
	pub updated_at: DateTime<Utc>,
}

/// Effective peer data-access classification reported to local owner callers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub struct PeerDataAccessStatus {
	pub device_id: Uuid,
	pub mode: PeerDataAccessMode,
	pub endpoint_id: Option<String>,
	pub pairing_incarnation: Option<Uuid>,
	pub updated_at: Option<DateTime<Utc>>,
	pub legacy_trusted_bound: bool,
}

/// Evaluated peer identity and policy mode for an incoming or outgoing check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerEvaluatedPolicy {
	pub device_id: Uuid,
	pub endpoint_id: Option<EndpointId>,
	pub pairing_incarnation: Uuid,
	pub mode: PeerDataAccessMode,
}

/// Reason a peer data-access check refused an operation.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PeerDataAccessError {
	#[error("peer {0} is not paired")]
	DeviceNotPaired(Uuid),
	#[error("unauthenticated or unpaired peer endpoint {0}")]
	EndpointNotPaired(EndpointId),
	#[error("peer {0} is blocked")]
	DeviceBlocked(Uuid),
	#[error("peer {device_id} is restricted to grant-only data access")]
	GrantOnlyRequired { device_id: Uuid },
	#[error("peer {device_id} endpoint or pairing incarnation mismatch")]
	IdentityMismatch { device_id: Uuid },
	#[error("peer data-access persistence failed: {0}")]
	Persistence(String),
	#[error("peer data-access internal error: {0}")]
	Internal(String),
}

/// Cooperative cancellation signal held by every admitted legacy operation.
#[derive(Clone, Debug)]
pub struct LegacyCancelToken {
	cancelled: Arc<AtomicBool>,
	tx: Arc<watch::Sender<bool>>,
}

impl LegacyCancelToken {
	pub fn new() -> Self {
		let (tx, _rx) = watch::channel(false);
		Self {
			cancelled: Arc::new(AtomicBool::new(false)),
			tx: Arc::new(tx),
		}
	}

	pub fn cancel(&self) {
		self.cancelled.store(true, Ordering::Release);
		let _ = self.tx.send(true);
	}

	pub fn is_cancelled(&self) -> bool {
		self.cancelled.load(Ordering::Acquire)
	}

	pub async fn cancelled(&self) {
		let mut rx = self.tx.subscribe();
		if *rx.borrow() || self.is_cancelled() {
			return;
		}
		while rx.changed().await.is_ok() {
			if *rx.borrow() || self.is_cancelled() {
				return;
			}
		}
	}
}

impl Default for LegacyCancelToken {
	fn default() -> Self {
		Self::new()
	}
}

struct ActiveOpGuard {
	device_id: Uuid,
	op_id: u64,
	done_tx: Option<watch::Sender<bool>>,
	runtime: Arc<Mutex<PolicyRuntimeState>>,
}

impl Drop for ActiveOpGuard {
	fn drop(&mut self) {
		{
			let mut guard = self
				.runtime
				.lock()
				.unwrap_or_else(|poisoned| poisoned.into_inner());
			if let Some(entry) = guard.peers.get_mut(&self.device_id) {
				entry.active_ops.remove(&self.op_id);
			}
		}
		if let Some(tx) = self.done_tx.take() {
			let _ = tx.send(true);
		}
	}
}

/// RAII lease representing an admitted legacy data operation.
///
/// Releasing the lease signals completion to any concurrent downgrade drain.
pub struct LegacyOperationLease {
	pub device_id: Uuid,
	pub endpoint_id: EndpointId,
	pub pairing_incarnation: Uuid,
	cancel_token: LegacyCancelToken,
	_guard: ActiveOpGuard,
}

impl LegacyOperationLease {
	pub fn cancel_token(&self) -> &LegacyCancelToken {
		&self.cancel_token
	}

	pub fn is_cancelled(&self) -> bool {
		self.cancel_token.is_cancelled()
	}
}

struct RuntimePeerEntry {
	endpoint_id: Option<EndpointId>,
	pairing_incarnation: Uuid,
	blocked: bool,
	/// Active downgrade count; admission stays closed until persistence confirms GrantOnly.
	revoking_count: u32,
	/// Set fail-closed if a downgrade failed to persist to disk.
	forced_grant_only: bool,
	cancel_token: LegacyCancelToken,
	active_ops: HashMap<u64, watch::Receiver<bool>>,
}

impl RuntimePeerEntry {
	fn new(endpoint_id: Option<EndpointId>, pairing_incarnation: Uuid, blocked: bool) -> Self {
		Self {
			endpoint_id,
			pairing_incarnation,
			blocked,
			revoking_count: 0,
			forced_grant_only: false,
			cancel_token: LegacyCancelToken::new(),
			active_ops: HashMap::new(),
		}
	}

	fn is_closed_for_legacy(&self) -> bool {
		self.blocked || self.revoking_count > 0 || self.forced_grant_only
	}
}

struct PolicyRuntimeState {
	epoch: u64,
	next_op_id: u64,
	peers: HashMap<Uuid, RuntimePeerEntry>,
	node_to_device: HashMap<EndpointId, Uuid>,
	active_connections: Option<Arc<RwLock<HashMap<(EndpointId, Vec<u8>), Connection>>>>,
}

impl PolicyRuntimeState {
	fn new() -> Self {
		Self {
			epoch: 0,
			next_op_id: 1,
			peers: HashMap::new(),
			node_to_device: HashMap::new(),
			active_connections: None,
		}
	}

	fn revoke_active_sync(
		&mut self,
		device_id: Uuid,
		close_endpoint: Option<EndpointId>,
	) -> (
		HashSet<EndpointId>,
		Vec<watch::Receiver<bool>>,
		Option<Arc<RwLock<HashMap<(EndpointId, Vec<u8>), Connection>>>>,
	) {
		self.epoch = self.epoch.wrapping_add(1);
		let mut endpoints = HashSet::new();
		if let Some(ep) = close_endpoint {
			endpoints.insert(ep);
		}
		for (ep, mapped_id) in &self.node_to_device {
			if *mapped_id == device_id {
				endpoints.insert(*ep);
			}
		}

		let waiters = if let Some(entry) = self.peers.get_mut(&device_id) {
			if let Some(ep) = entry.endpoint_id {
				endpoints.insert(ep);
			}
			entry.revoking_count = entry.revoking_count.saturating_add(1);
			let old_token = std::mem::replace(&mut entry.cancel_token, LegacyCancelToken::new());
			old_token.cancel();
			entry.active_ops.values().cloned().collect()
		} else {
			let mut entry = RuntimePeerEntry::new(close_endpoint, Uuid::nil(), false);
			entry.revoking_count = 1;
			entry.cancel_token.cancel();
			self.peers.insert(device_id, entry);
			Vec::new()
		};

		(endpoints, waiters, self.active_connections.clone())
	}
}

/// Centralized owner-side peer data-access policy coordinator.
pub struct PeerDataAccessController {
	persistence: DevicePersistence,
	runtime: Arc<Mutex<PolicyRuntimeState>>,
	transition_lock: AsyncMutex<()>,
}

impl PeerDataAccessController {
	pub fn new(key_manager: Arc<KeyManager>) -> Self {
		Self {
			persistence: DevicePersistence::new(key_manager),
			runtime: Arc::new(Mutex::new(PolicyRuntimeState::new())),
			transition_lock: AsyncMutex::new(()),
		}
	}

	pub fn persistence(&self) -> &DevicePersistence {
		&self.persistence
	}

	/// Attach the shared active QUIC connection map so downgrades immediately
	/// close legacy-only ALPN connections for affected endpoints.
	pub fn attach_active_connections(
		&self,
		active_connections: Arc<RwLock<HashMap<(EndpointId, Vec<u8>), Connection>>>,
	) {
		let mut guard = self
			.runtime
			.lock()
			.unwrap_or_else(|poisoned| poisoned.into_inner());
		guard.active_connections = Some(active_connections);
	}

	/// Synchronize runtime metadata from a loaded [`PersistedPairedDevice`].
	pub fn sync_from_persisted(&self, persisted: &PersistedPairedDevice) {
		let device_id = persisted.device_info.device_id;
		let endpoint_id = persisted
			.device_info
			.network_fingerprint
			.node_id
			.parse::<EndpointId>()
			.ok();
		let blocked = persisted.trust_level == TrustLevel::Blocked;
		let is_legacy =
			evaluate_persisted_status(persisted).mode == PeerDataAccessMode::LegacyTrusted;

		let mut guard = self
			.runtime
			.lock()
			.unwrap_or_else(|poisoned| poisoned.into_inner());
		guard.epoch = guard.epoch.wrapping_add(1);
		if let Some(ep) = endpoint_id {
			guard.node_to_device.insert(ep, device_id);
		}
		if let Some(entry) = guard.peers.get_mut(&device_id) {
			entry.endpoint_id = endpoint_id;
			entry.pairing_incarnation = persisted.pairing_incarnation;
			entry.blocked = blocked;
			entry.forced_grant_only = false;
			if !is_legacy || blocked {
				let old_token =
					std::mem::replace(&mut entry.cancel_token, LegacyCancelToken::new());
				old_token.cancel();
			}
		} else {
			let entry = RuntimePeerEntry::new(endpoint_id, persisted.pairing_incarnation, blocked);
			guard.peers.insert(device_id, entry);
		}
	}

	/// Synchronous hook for `DeviceRegistry::complete_pairing` when re-pairing an
	/// existing device: closes legacy admission and cancels previous tokens
	/// without blocking on I/O while registry locks are held.
	pub fn on_repair_sync(
		&self,
		device_id: Uuid,
		new_endpoint_id: Option<EndpointId>,
		new_incarnation: Uuid,
		blocked: bool,
	) -> (
		HashSet<EndpointId>,
		Vec<watch::Receiver<bool>>,
		Option<Arc<RwLock<HashMap<(EndpointId, Vec<u8>), Connection>>>>,
	) {
		let mut guard = self
			.runtime
			.lock()
			.unwrap_or_else(|poisoned| poisoned.into_inner());
		let (mut endpoints, waiters, conns) = guard.revoke_active_sync(device_id, None);
		if let Some(ep) = new_endpoint_id {
			// Retain mapping to device_id but close any legacy streams opened on old session.
			endpoints.insert(ep);
			guard.node_to_device.insert(ep, device_id);
		}
		if let Some(entry) = guard.peers.get_mut(&device_id) {
			entry.endpoint_id = new_endpoint_id;
			entry.pairing_incarnation = new_incarnation;
			entry.blocked = blocked;
			entry.revoking_count = entry.revoking_count.saturating_sub(1);
			entry.forced_grant_only = false;
		}
		(endpoints, waiters, conns)
	}

	/// Synchronous hook for `DeviceRegistry::remove_device` before dropping a peer.
	pub fn on_remove_sync(
		&self,
		device_id: Uuid,
	) -> (
		HashSet<EndpointId>,
		Vec<watch::Receiver<bool>>,
		Option<Arc<RwLock<HashMap<(EndpointId, Vec<u8>), Connection>>>>,
	) {
		let mut guard = self
			.runtime
			.lock()
			.unwrap_or_else(|poisoned| poisoned.into_inner());
		let (endpoints, waiters, conns) = guard.revoke_active_sync(device_id, None);
		if let Some(entry) = guard.peers.get_mut(&device_id) {
			entry.revoking_count = entry.revoking_count.saturating_sub(1);
		}
		guard.node_to_device.retain(|_, id| *id != device_id);
		(endpoints, waiters, conns)
	}

	/// Close legacy-only ALPN QUIC connections and await active legacy operation drain.
	pub async fn close_and_drain(
		endpoints: HashSet<EndpointId>,
		waiters: Vec<watch::Receiver<bool>>,
		active_connections: Option<Arc<RwLock<HashMap<(EndpointId, Vec<u8>), Connection>>>>,
	) {
		if let Some(conns) = active_connections {
			if !endpoints.is_empty() {
				let to_close = {
					let mut map = conns.write().await;
					let mut drained = Vec::new();
					for ep in &endpoints {
						for alpn in [
							DOWNLOAD_ALPN,
							FILE_TRANSFER_ALPN,
							BYTERANGE_ALPN,
							SYNC_ALPN,
							JOB_ACTIVITY_ALPN,
						] {
							if let Some(conn) = map.remove(&(*ep, alpn.to_vec())) {
								drained.push(conn);
							}
						}
					}
					drained
				};
				for conn in to_close {
					conn.close(
						VarInt::from_u32(DOWNGRADE_CLOSE_CODE),
						DOWNGRADE_CLOSE_REASON,
					);
				}
			}
		}

		for mut rx in waiters {
			if !*rx.borrow() {
				let _ = rx.wait_for(|done| *done).await;
			}
		}
	}

	/// Evaluate policy status directly from persistence for owner inspection.
	/// Missing, unreadable, or mismatched records always return [`PeerDataAccessMode::GrantOnly`].
	pub async fn status_for_device(&self, device_id: Uuid) -> PeerDataAccessStatus {
		match self.persistence.get_paired_device_strict(device_id).await {
			Ok(Some(persisted)) => evaluate_persisted_status(&persisted),
			Ok(None) | Err(_) => PeerDataAccessStatus {
				device_id,
				mode: PeerDataAccessMode::GrantOnly,
				endpoint_id: None,
				pairing_incarnation: None,
				updated_at: None,
				legacy_trusted_bound: false,
			},
		}
	}

	/// Evaluate a peer authenticated over Iroh QUIC by `remote_node_id`.
	///
	/// Refuses unknown, unpaired, pairing-in-progress, revoked, endpoint-mismatched,
	/// or blocked peers. Returns `GrantOnly` whenever persisted policy is missing,
	/// unreadable, nil-incarnation, or bound to a different endpoint or incarnation.
	pub async fn evaluate_for_node(
		&self,
		registry: &Arc<RwLock<DeviceRegistry>>,
		remote_node_id: EndpointId,
	) -> Result<PeerEvaluatedPolicy, PeerDataAccessError> {
		let (device_id, reg_node_id) = {
			let reg = registry.read().await;
			let device_id = reg
				.get_device_by_node(remote_node_id)
				.ok_or(PeerDataAccessError::EndpointNotPaired(remote_node_id))?;
			let state = reg
				.get_device_state(device_id)
				.ok_or(PeerDataAccessError::DeviceNotPaired(device_id))?;
			match state {
				DeviceState::Paired { info, .. }
				| DeviceState::Connected { info, .. }
				| DeviceState::Disconnected { info, .. } => {
					(device_id, info.network_fingerprint.node_id.clone())
				}
				DeviceState::Discovered { .. } | DeviceState::Pairing { .. } => {
					return Err(PeerDataAccessError::DeviceNotPaired(device_id));
				}
			}
		};

		let _ = (reg_node_id == remote_node_id.to_string())
			.then_some(())
			.ok_or(PeerDataAccessError::IdentityMismatch { device_id })?;

		self.evaluate_verified_peer(device_id, Some(remote_node_id))
			.await
	}

	/// Evaluate policy by resolved peer UUID (used when an internal RPC/test dispatch
	/// passes `Caller::Peer(device_id)` or an outbound transfer targets a device UUID).
	pub async fn evaluate_for_device(
		&self,
		device_id: Uuid,
	) -> Result<PeerEvaluatedPolicy, PeerDataAccessError> {
		self.evaluate_verified_peer(device_id, None).await
	}

	async fn evaluate_verified_peer(
		&self,
		device_id: Uuid,
		expected_endpoint: Option<EndpointId>,
	) -> Result<PeerEvaluatedPolicy, PeerDataAccessError> {
		let persisted = match self.persistence.get_paired_device_strict(device_id).await {
			Ok(Some(p)) => p,
			Ok(None) => return Err(PeerDataAccessError::DeviceNotPaired(device_id)),
			Err(err) => {
				warn!(%device_id, error = %err, "unreadable paired-device policy, failing closed to grant_only");
				return Ok(PeerEvaluatedPolicy {
					device_id,
					endpoint_id: expected_endpoint,
					pairing_incarnation: Uuid::nil(),
					mode: PeerDataAccessMode::GrantOnly,
				});
			}
		};

		if persisted.trust_level == TrustLevel::Blocked {
			return Err(PeerDataAccessError::DeviceBlocked(device_id));
		}

		let parsed_ep = persisted
			.device_info
			.network_fingerprint
			.node_id
			.parse::<EndpointId>()
			.ok();

		if let Some(expected) = expected_endpoint {
			if parsed_ep != Some(expected) {
				return Ok(PeerEvaluatedPolicy {
					device_id,
					endpoint_id: Some(expected),
					pairing_incarnation: persisted.pairing_incarnation,
					mode: PeerDataAccessMode::GrantOnly,
				});
			}
		}

		let status = evaluate_persisted_status(&persisted);

		let runtime_closed = {
			let guard = self
				.runtime
				.lock()
				.unwrap_or_else(|poisoned| poisoned.into_inner());
			guard.peers.get(&device_id).is_some_and(|e| {
				e.is_closed_for_legacy()
					|| (!e.pairing_incarnation.is_nil()
						&& e.pairing_incarnation != persisted.pairing_incarnation)
			})
		};

		let effective_mode = if runtime_closed {
			PeerDataAccessMode::GrantOnly
		} else {
			status.mode
		};

		Ok(PeerEvaluatedPolicy {
			device_id,
			endpoint_id: parsed_ep.or(expected_endpoint),
			pairing_incarnation: persisted.pairing_incarnation,
			mode: effective_mode,
		})
	}

	/// Admit a legacy data operation for a live authenticated Iroh peer and register
	/// an active lease tied to that peer's endpoint and pairing incarnation.
	pub async fn begin_legacy_operation_for_node(
		&self,
		registry: &Arc<RwLock<DeviceRegistry>>,
		remote_node_id: EndpointId,
	) -> Result<LegacyOperationLease, PeerDataAccessError> {
		let evaluated = self.evaluate_for_node(registry, remote_node_id).await?;
		self.admit_legacy_lease(evaluated.device_id, Some(remote_node_id))
			.await
	}

	/// Admit a legacy data operation by peer device UUID (for outbound egress to a
	/// peer or direct peer dispatch after peer UUID validation).
	pub async fn begin_legacy_operation_for_device(
		&self,
		device_id: Uuid,
	) -> Result<LegacyOperationLease, PeerDataAccessError> {
		self.admit_legacy_lease(device_id, None).await
	}

	async fn admit_legacy_lease(
		&self,
		device_id: Uuid,
		expected_endpoint: Option<EndpointId>,
	) -> Result<LegacyOperationLease, PeerDataAccessError> {
		for _attempt in 0..3 {
			let epoch_before = {
				let guard = self
					.runtime
					.lock()
					.unwrap_or_else(|poisoned| poisoned.into_inner());
				if let Some(entry) = guard.peers.get(&device_id) {
					if entry.blocked {
						return Err(PeerDataAccessError::DeviceBlocked(device_id));
					}
					if entry.is_closed_for_legacy() {
						return Err(PeerDataAccessError::GrantOnlyRequired { device_id });
					}
				}
				guard.epoch
			};

			let persisted = match self.persistence.get_paired_device_strict(device_id).await {
				Ok(Some(p)) => p,
				Ok(None) => return Err(PeerDataAccessError::DeviceNotPaired(device_id)),
				Err(err) => {
					warn!(%device_id, error = %err, "unreadable paired-device policy on legacy admission, failing closed");
					return Err(PeerDataAccessError::GrantOnlyRequired { device_id });
				}
			};

			if persisted.trust_level == TrustLevel::Blocked {
				return Err(PeerDataAccessError::DeviceBlocked(device_id));
			}

			let status = evaluate_persisted_status(&persisted);
			if status.mode != PeerDataAccessMode::LegacyTrusted || !status.legacy_trusted_bound {
				return Err(PeerDataAccessError::GrantOnlyRequired { device_id });
			}

			let endpoint_id = persisted
				.device_info
				.network_fingerprint
				.node_id
				.parse::<EndpointId>()
				.map_err(|_| PeerDataAccessError::IdentityMismatch { device_id })?;

			if let Some(expected) = expected_endpoint {
				if expected != endpoint_id {
					return Err(PeerDataAccessError::IdentityMismatch { device_id });
				}
			}

			let mut guard = self
				.runtime
				.lock()
				.unwrap_or_else(|poisoned| poisoned.into_inner());

			if guard.epoch != epoch_before {
				// Policy or pairing transitioned concurrently while persistence was read.
				if let Some(entry) = guard.peers.get(&device_id) {
					if entry.blocked {
						return Err(PeerDataAccessError::DeviceBlocked(device_id));
					}
					if entry.is_closed_for_legacy() {
						return Err(PeerDataAccessError::GrantOnlyRequired { device_id });
					}
				}
				continue;
			}

			let op_id = guard.next_op_id;
			guard.next_op_id = guard.next_op_id.wrapping_add(1).max(1);
			guard.node_to_device.insert(endpoint_id, device_id);

			let entry = guard.peers.entry(device_id).or_insert_with(|| {
				RuntimePeerEntry::new(Some(endpoint_id), persisted.pairing_incarnation, false)
			});

			if entry.blocked {
				return Err(PeerDataAccessError::DeviceBlocked(device_id));
			}
			if entry.is_closed_for_legacy() {
				return Err(PeerDataAccessError::GrantOnlyRequired { device_id });
			}

			if entry.endpoint_id != Some(endpoint_id)
				|| (!entry.pairing_incarnation.is_nil()
					&& entry.pairing_incarnation != persisted.pairing_incarnation)
			{
				return Err(PeerDataAccessError::IdentityMismatch { device_id });
			}
			entry.endpoint_id = Some(endpoint_id);
			entry.pairing_incarnation = persisted.pairing_incarnation;

			let (done_tx, done_rx) = watch::channel(false);
			entry.active_ops.insert(op_id, done_rx);
			let cancel_token = entry.cancel_token.clone();

			return Ok(LegacyOperationLease {
				device_id,
				endpoint_id,
				pairing_incarnation: persisted.pairing_incarnation,
				cancel_token,
				_guard: ActiveOpGuard {
					device_id,
					op_id,
					done_tx: Some(done_tx),
					runtime: self.runtime.clone(),
				},
			});
		}

		Err(PeerDataAccessError::GrantOnlyRequired { device_id })
	}

	/// Change a paired peer's owner-local data-access policy.
	///
	/// Downgrading from [`PeerDataAccessMode::LegacyTrusted`] to
	/// [`PeerDataAccessMode::GrantOnly`] closes admission immediately, cancels
	/// active legacy operations, closes legacy-only QUIC connections, persists
	/// the updated policy, and drains in-flight work before returning.
	pub async fn set_mode(
		&self,
		device_id: Uuid,
		mode: PeerDataAccessMode,
	) -> Result<PeerDataAccessStatus, PeerDataAccessError> {
		let _transition = self.transition_lock.lock().await;

		match mode {
			PeerDataAccessMode::GrantOnly => {
				let (endpoints, waiters, conns) = {
					let mut guard = self
						.runtime
						.lock()
						.unwrap_or_else(|poisoned| poisoned.into_inner());
					guard.revoke_active_sync(device_id, None)
				};

				let persist_res = self
					.persistence
					.set_peer_data_access(device_id, PeerDataAccessMode::GrantOnly)
					.await;

				let persisted = match persist_res {
					Ok(Some(p)) => p,
					Ok(None) => {
						{
							let mut guard = self
								.runtime
								.lock()
								.unwrap_or_else(|poisoned| poisoned.into_inner());
							if let Some(entry) = guard.peers.get_mut(&device_id) {
								entry.revoking_count = entry.revoking_count.saturating_sub(1);
							}
						}
						Self::close_and_drain(endpoints, waiters, conns).await;
						return Err(PeerDataAccessError::DeviceNotPaired(device_id));
					}
					Err(e) => {
						{
							let mut guard = self
								.runtime
								.lock()
								.unwrap_or_else(|poisoned| poisoned.into_inner());
							if let Some(entry) = guard.peers.get_mut(&device_id) {
								entry.revoking_count = entry.revoking_count.saturating_sub(1);
								entry.forced_grant_only = true;
							}
						}
						Self::close_and_drain(endpoints, waiters, conns).await;
						return Err(PeerDataAccessError::Persistence(e.to_string()));
					}
				};

				Self::close_and_drain(endpoints, waiters, conns).await;

				let endpoint_id = persisted
					.device_info
					.network_fingerprint
					.node_id
					.parse::<EndpointId>()
					.ok();
				{
					let mut guard = self
						.runtime
						.lock()
						.unwrap_or_else(|poisoned| poisoned.into_inner());
					guard.epoch = guard.epoch.wrapping_add(1);
					if let Some(ep) = endpoint_id {
						guard.node_to_device.insert(ep, device_id);
					}
					if let Some(entry) = guard.peers.get_mut(&device_id) {
						entry.endpoint_id = endpoint_id;
						entry.pairing_incarnation = persisted.pairing_incarnation;
						entry.blocked = persisted.trust_level == TrustLevel::Blocked;
						entry.revoking_count = entry.revoking_count.saturating_sub(1);
						entry.forced_grant_only = false;
					}
				}

				info!(%device_id, "peer data access restricted to grant_only");
				Ok(evaluate_persisted_status(&persisted))
			}
			PeerDataAccessMode::LegacyTrusted => {
				let persisted = self
					.persistence
					.set_peer_data_access(device_id, PeerDataAccessMode::LegacyTrusted)
					.await
					.map_err(|e| PeerDataAccessError::Persistence(e.to_string()))?
					.ok_or(PeerDataAccessError::DeviceNotPaired(device_id))?;

				if persisted.trust_level == TrustLevel::Blocked {
					return Err(PeerDataAccessError::DeviceBlocked(device_id));
				}

				let endpoint_id = persisted
					.device_info
					.network_fingerprint
					.node_id
					.parse::<EndpointId>()
					.map_err(|_| PeerDataAccessError::IdentityMismatch { device_id })?;

				{
					let mut guard = self
						.runtime
						.lock()
						.unwrap_or_else(|poisoned| poisoned.into_inner());
					guard.epoch = guard.epoch.wrapping_add(1);
					guard.node_to_device.insert(endpoint_id, device_id);
					let entry = guard.peers.entry(device_id).or_insert_with(|| {
						RuntimePeerEntry::new(
							Some(endpoint_id),
							persisted.pairing_incarnation,
							false,
						)
					});
					entry.endpoint_id = Some(endpoint_id);
					entry.pairing_incarnation = persisted.pairing_incarnation;
					entry.blocked = false;
					entry.forced_grant_only = false;
					entry.cancel_token = LegacyCancelToken::new();
				}

				info!(
					%device_id,
					%endpoint_id,
					incarnation = %persisted.pairing_incarnation,
					"peer data access opted into legacy_trusted"
				);
				Ok(evaluate_persisted_status(&persisted))
			}
		}
	}

	/// Close admission and drain all active legacy operations after a peer is
	/// revoked, blocked, or re-paired.
	pub async fn close_and_drain_for_device(
		&self,
		device_id: Uuid,
		extra_endpoint: Option<EndpointId>,
	) {
		let _transition = self.transition_lock.lock().await;
		let (endpoints, waiters, conns) = {
			let mut guard = self
				.runtime
				.lock()
				.unwrap_or_else(|poisoned| poisoned.into_inner());
			let res = guard.revoke_active_sync(device_id, extra_endpoint);
			if let Some(entry) = guard.peers.get_mut(&device_id) {
				entry.revoking_count = entry.revoking_count.saturating_sub(1);
			}
			res
		};
		debug!(
			%device_id,
			endpoints = endpoints.len(),
			waiters = waiters.len(),
			"draining legacy peer operations"
		);
		Self::close_and_drain(endpoints, waiters, conns).await;
	}

	/// Number of currently active tracked legacy operations for `device_id`.
	pub fn active_operation_count(&self, device_id: Uuid) -> usize {
		self.runtime
			.lock()
			.unwrap_or_else(|poisoned| poisoned.into_inner())
			.peers
			.get(&device_id)
			.map_or(0, |entry| entry.active_ops.len())
	}
}

/// Pure fail-closed evaluation of a [`PersistedPairedDevice`] record.
pub fn evaluate_persisted_status(persisted: &PersistedPairedDevice) -> PeerDataAccessStatus {
	let device_id = persisted.device_info.device_id;
	let parsed_endpoint = persisted
		.device_info
		.network_fingerprint
		.node_id
		.parse::<EndpointId>()
		.ok();
	let incarnation = persisted.pairing_incarnation;

	let Some(binding) = persisted.data_access.as_ref() else {
		return PeerDataAccessStatus {
			device_id,
			mode: PeerDataAccessMode::GrantOnly,
			endpoint_id: parsed_endpoint.map(|ep| ep.to_string()),
			pairing_incarnation: (!incarnation.is_nil()).then_some(incarnation),
			updated_at: None,
			legacy_trusted_bound: false,
		};
	};

	let valid_endpoint = parsed_endpoint.is_some()
		&& binding.endpoint_id == persisted.device_info.network_fingerprint.node_id;
	let valid_incarnation = !incarnation.is_nil() && binding.pairing_incarnation == incarnation;
	let not_blocked = persisted.trust_level != TrustLevel::Blocked;

	let bound_legacy = binding.mode == PeerDataAccessMode::LegacyTrusted
		&& valid_endpoint
		&& valid_incarnation
		&& not_blocked;

	PeerDataAccessStatus {
		device_id,
		mode: if bound_legacy {
			PeerDataAccessMode::LegacyTrusted
		} else {
			PeerDataAccessMode::GrantOnly
		},
		endpoint_id: parsed_endpoint.map(|ep| ep.to_string()),
		pairing_incarnation: (!incarnation.is_nil()).then_some(incarnation),
		updated_at: Some(binding.updated_at),
		legacy_trusted_bound: bound_legacy,
	}
}
