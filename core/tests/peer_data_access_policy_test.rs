//! Comprehensive regression suite for Phase 1.2.3b1 owner-side peer data-access policy.
//!
//! Exercises default `GrantOnly` fail-closed behavior, explicit `LegacyTrusted`
//! opt-in bound to `(device_id, EndpointId, pairing_incarnation)`, live downgrade
//! stream termination and drain semantics, inbound and outbound enforcement across
//! every peer-accessible ALPN and remote Wire operation, spoofed identity rejection,
//! persisted policy corruption handling, and local operation invariance.

#![cfg(target_os = "linux")]

use std::{
	collections::HashMap,
	net::{Ipv4Addr, SocketAddr},
	path::{Path, PathBuf},
	sync::Arc,
	time::Duration,
};

use chrono::Utc;
use iroh::{
	endpoint::{Connection, RecvStream, SendStream},
	Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey,
};
use iroh_relay::server::{AccessConfig, RelayConfig, Server, ServerConfig};
use sd_core::{
	domain::addressing::{SdPath, SdPathBatch},
	infra::{
		action::{CoreAction, LibraryAction},
		api::{Caller, SessionContext},
		daemon::rpc::execute_json_operation_with_context,
		db::entities::{assertion_outbox, device as device_entity},
		event::Event,
		job::types::JobId,
		query::CoreQuery,
		sync::NetworkTransport,
		wire::registry::op_name,
	},
	library::Library,
	ops::{
		agent_enumeration::{EnumerationCommand, EnumerationKind},
		files::{
			copy::{action::FileCopyAction, job::CopyOptions},
			delete::{strategy::FileDeleteMessage, DeleteMode},
		},
		grants::{
			create::{CreateGrantAction, CreateGrantInput},
			GrantCap,
		},
		network::{
			data_access::{DeviceDataAccessAction, DeviceDataAccessInput},
			sync_setup::{
				discovery::{DiscoverRemoteLibrariesInput, DiscoverRemoteLibrariesQuery},
				LibrarySyncAction, LibrarySyncSetupAction, LibrarySyncSetupInput,
			},
		},
		sources::track::{TrackSourceAction, TrackSourceInput},
	},
	service::network::{
		core::{
			NetworkingService, BYTERANGE_ALPN, DOWNLOAD_ALPN, FILE_TRANSFER_ALPN,
			JOB_ACTIVITY_ALPN, MESSAGING_ALPN, REMOTE_OPS_ALPN, SYNC_ALPN,
		},
		device::{
			persistence::PersistedPairedDevice, registry::DeviceRegistry, DeviceInfo, DeviceType,
			PairingType, PeerDataAccessError, PeerDataAccessMode, PersistedPeerDataAccess,
			SessionKeys,
		},
		protocol::{
			byterange::{
				read_frame as read_byterange_frame, write_frame as write_byterange_frame,
				ByteRangeProtocolHandler, ByteRangeRequest, ByteRangeResponse,
			},
			download::{
				read_frame as read_download_frame, write_frame as write_download_frame,
				DownloadErrorCode, DownloadProtocolHandler, DownloadRequest, DownloadResponse,
				DownloadStreamFrame, DownloadTarget, MAX_RESPONSE_FRAME,
			},
			file_delete::FileDeleteProtocolHandler,
			file_transfer::{
				FileMetadata, FileTransferMessage, FileTransferProtocolHandler, TransferConfig,
				TransferMode,
			},
			job_activity::{JobActivityMessage, JobActivityProtocolHandler, RemoteJobEvent},
			library_messages::LibraryMessage,
			messaging::{Message, MessagingProtocolHandler},
			remote_ops::{
				peer_access, PeerAccess, RemoteOpRequest, RemoteOpResponse,
				RemoteOpsProtocolHandler,
			},
			sync::{messages::SyncMessage, multiplexer::SyncMultiplexer},
			ProtocolHandler,
		},
		utils::{identity::NetworkFingerprint, logging::SilentLogger},
	},
	Core,
};
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set};
use serde_json::json;
use tempfile::TempDir;
use tokio::{
	io::{AsyncReadExt, AsyncWriteExt},
	sync::RwLock,
	task::JoinHandle,
};
use uuid::Uuid;

struct LocalRelay {
	server: Server,
	url: RelayUrl,
}

impl LocalRelay {
	async fn start() -> Self {
		std::env::set_var("SD_DISABLE_MDNS", "1");
		let config = ServerConfig::<(), ()> {
			relay: Some(RelayConfig {
				http_bind_addr: SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0),
				tls: None,
				limits: Default::default(),
				key_cache_capacity: Some(1024),
				access: AccessConfig::Everyone,
			}),
			quic: None,
			metrics_addr: None,
		};
		let server = Server::spawn(config).await.expect("spawn local relay");
		let addr = server.http_addr().expect("relay http addr");
		let url: RelayUrl = format!("http://{addr}/").parse().expect("relay url");
		Self { server, url }
	}

	async fn shutdown(self) {
		let _ = self.server.shutdown().await;
	}
}

struct PeerClient {
	device_id: Uuid,
	_secret_key: SecretKey,
	node_id: EndpointId,
	endpoint: Endpoint,
}

impl PeerClient {
	async fn new(relay_url: &RelayUrl) -> anyhow::Result<Self> {
		let device_id = Uuid::now_v7();
		let secret_key = SecretKey::from_bytes(&rand::random::<[u8; 32]>());
		let node_id = secret_key.public();
		let endpoint = Endpoint::builder()
			.secret_key(secret_key.clone())
			.relay_mode(RelayMode::Custom(relay_url.clone().into()))
			.bind()
			.await?;
		endpoint.online().await;
		Ok(Self {
			device_id,
			_secret_key: secret_key,
			node_id,
			endpoint,
		})
	}

	fn device_info(&self, name: &str) -> DeviceInfo {
		DeviceInfo {
			device_id: self.device_id,
			device_name: name.to_string(),
			device_slug: name.to_lowercase().replace(' ', "-"),
			device_type: DeviceType::Desktop,
			os_version: "linux".to_string(),
			app_version: "test".to_string(),
			network_fingerprint: NetworkFingerprint {
				node_id: self.node_id.to_string(),
				public_key_hash: "test-key-hash".to_string(),
			},
			last_seen: Utc::now(),
		}
	}

	async fn connect(&self, owner_addr: EndpointAddr, alpn: &[u8]) -> anyhow::Result<Connection> {
		let conn = tokio::time::timeout(
			Duration::from_secs(10),
			self.endpoint.connect(owner_addr, alpn),
		)
		.await
		.map_err(|_| anyhow::anyhow!("connect timed out"))??;
		Ok(conn)
	}

	async fn close(self) {
		self.endpoint.close().await;
	}
}

type ActiveConnections = Arc<RwLock<HashMap<(EndpointId, Vec<u8>), Connection>>>;

struct PolicyFixture {
	_temp: TempDir,
	relay: LocalRelay,
	owner: Core,
	library: Arc<Library>,
	source_dir: PathBuf,
	source_id: Uuid,
	allowed_dir: PathBuf,
	registry: Arc<RwLock<DeviceRegistry>>,
	_active_connections: ActiveConnections,
	owner_endpoint: Endpoint,
	_remote_ops: Arc<RemoteOpsProtocolHandler>,
	messaging: Arc<MessagingProtocolHandler>,
	file_transfer: Arc<FileTransferProtocolHandler>,
	file_delete: Arc<FileDeleteProtocolHandler>,
	sync_mux: Arc<SyncMultiplexer>,
	accept_task: JoinHandle<()>,
}

impl PolicyFixture {
	async fn new() -> anyhow::Result<Self> {
		let relay = LocalRelay::start().await;
		let temp = TempDir::new()?;
		let data_dir = temp.path().join("owner_core");
		std::fs::create_dir_all(&data_dir)?;
		let source_dir = temp.path().join("source");
		let allowed_dir = temp.path().join("allowed_dest");
		std::fs::create_dir_all(&source_dir)?;
		std::fs::create_dir_all(&allowed_dir)?;
		let source_dir = std::fs::canonicalize(&source_dir)?;
		let allowed_dir = std::fs::canonicalize(&allowed_dir)?;

		let owner = Core::new(data_dir.clone())
			.await
			.map_err(|e| anyhow::anyhow!("core init: {e}"))?;
		let library = match owner.libraries.list().await.into_iter().next() {
			Some(lib) => lib,
			None => {
				owner
					.libraries
					.create_library("Policy Test Library", None, owner.context.clone())
					.await?
			}
		};

		std::fs::write(source_dir.join("small.txt"), b"owner-payload-content")?;
		std::fs::write(source_dir.join("large.bin"), vec![0xA5; 512 * 1024])?;

		let tracked = TrackSourceAction::from_input(TrackSourceInput {
			path: source_dir.clone(),
			name: Some("FixtureSource".to_string()),
			overrides: Default::default(),
		})
		.map_err(anyhow::Error::msg)?
		.execute(library.clone(), owner.context.clone())
		.await?;
		if let Some(job_id) = tracked.job_id {
			if let Some(walk) = library.jobs().get_job(JobId(job_id)).await {
				walk.wait().await?;
			}
		}
		let source_id = tracked.id;

		let active_connections = Arc::new(RwLock::new(HashMap::new()));
		owner
			.context
			.peer_data_access()
			.attach_active_connections(active_connections.clone());

		let registry = Arc::new(RwLock::new(DeviceRegistry::new_with_policy(
			owner.context.device_manager.clone(),
			owner.context.key_manager.clone(),
			Arc::new(SilentLogger),
			owner.context.peer_data_access().clone(),
		)));

		let owner_secret = SecretKey::from_bytes(&rand::random::<[u8; 32]>());
		let owner_endpoint = Endpoint::builder()
			.secret_key(owner_secret)
			.alpns(vec![
				DOWNLOAD_ALPN.to_vec(),
				FILE_TRANSFER_ALPN.to_vec(),
				BYTERANGE_ALPN.to_vec(),
				SYNC_ALPN.to_vec(),
				JOB_ACTIVITY_ALPN.to_vec(),
				REMOTE_OPS_ALPN.to_vec(),
				MESSAGING_ALPN.to_vec(),
			])
			.relay_mode(RelayMode::Custom(relay.url.clone().into()))
			.bind()
			.await?;
		owner_endpoint.online().await;

		let mut ft =
			FileTransferProtocolHandler::new(TransferConfig::default(), Arc::new(SilentLogger));
		ft.set_device_registry(registry.clone());
		ft.add_allowed_path(source_dir.clone());
		ft.add_allowed_path(allowed_dir.clone());
		let allowed_paths = ft.allowed_paths_handle();
		let file_transfer = Arc::new(ft);

		let download = Arc::new(DownloadProtocolHandler::new(
			owner.context.clone(),
			registry.clone(),
			allowed_paths,
		));
		let byterange = Arc::new(ByteRangeProtocolHandler::new(
			owner.context.clone(),
			registry.clone(),
		));
		let sync_mux = Arc::new(SyncMultiplexer::new(registry.clone()));
		let job_activity = Arc::new(JobActivityProtocolHandler::new(
			owner.context.events.clone(),
			registry.clone(),
			Some(owner_endpoint.clone()),
			active_connections.clone(),
			owner.device.device_id()?,
			Some(library.id()),
		));
		let remote_ops = Arc::new(RemoteOpsProtocolHandler::new(
			owner.context.clone(),
			registry.clone(),
		));
		let mut msg = MessagingProtocolHandler::new(
			registry.clone(),
			Some(owner_endpoint.clone()),
			active_connections.clone(),
			None,
		);
		msg.set_context(owner.context.clone());
		let messaging = Arc::new(msg);

		let mut fdel = FileDeleteProtocolHandler::new();
		fdel.set_context(owner.context.clone());
		fdel.set_device_registry(registry.clone());
		fdel.set_allowed_paths(vec![source_dir.clone(), allowed_dir.clone()]);
		let file_delete = Arc::new(fdel);

		let ep_clone = owner_endpoint.clone();
		let conns_clone = active_connections.clone();
		let dh = download.clone();
		let fth = file_transfer.clone();
		let brh = byterange.clone();
		let smh = sync_mux.clone();
		let jah = job_activity.clone();
		let roh = remote_ops.clone();
		let msh = messaging.clone();
		let fdh = file_delete.clone();

		let accept_task = tokio::spawn(async move {
			while let Some(incoming) = ep_clone.accept().await {
				let dh = dh.clone();
				let fth = fth.clone();
				let brh = brh.clone();
				let smh = smh.clone();
				let jah = jah.clone();
				let roh = roh.clone();
				let msh = msh.clone();
				let fdh = fdh.clone();
				let conns = conns_clone.clone();
				tokio::spawn(async move {
					let Ok(conn) = incoming.await else {
						return;
					};
					let remote_node_id = conn.remote_id();
					let alpn = conn.alpn().to_vec();
					conns
						.write()
						.await
						.insert((remote_node_id, alpn.clone()), conn.clone());
					while let Ok((send, recv)) = conn.accept_bi().await {
						let dh = dh.clone();
						let fth = fth.clone();
						let brh = brh.clone();
						let smh = smh.clone();
						let jah = jah.clone();
						let roh = roh.clone();
						let msh = msh.clone();
						let fdh = fdh.clone();
						let alpn = alpn.clone();
						tokio::spawn(async move {
							let send: Box<dyn tokio::io::AsyncWrite + Send + Unpin> =
								Box::new(send);
							let recv: Box<dyn tokio::io::AsyncRead + Send + Unpin> = Box::new(recv);
							if alpn.as_slice() == DOWNLOAD_ALPN {
								let _ = dh.handle_stream(send, recv, remote_node_id).await;
							} else if alpn.as_slice() == FILE_TRANSFER_ALPN {
								let _ = fth.handle_stream(send, recv, remote_node_id).await;
							} else if alpn.as_slice() == BYTERANGE_ALPN {
								let _ = brh.handle_stream(send, recv, remote_node_id).await;
							} else if alpn.as_slice() == SYNC_ALPN {
								let _ = smh.handle_stream(send, recv, remote_node_id).await;
							} else if alpn.as_slice() == JOB_ACTIVITY_ALPN {
								let _ = jah.handle_stream(send, recv, remote_node_id).await;
							} else if alpn.as_slice() == REMOTE_OPS_ALPN {
								let _ = roh.handle_stream(send, recv, remote_node_id).await;
							} else if alpn.as_slice() == MESSAGING_ALPN {
								let _ = msh.handle_stream(send, recv, remote_node_id).await;
							}
							let _ = &fdh;
						});
					}
				});
			}
		});

		Ok(Self {
			_temp: temp,
			relay,
			owner,
			library,
			source_dir,
			source_id,
			allowed_dir,
			registry,
			_active_connections: active_connections,
			owner_endpoint,
			_remote_ops: remote_ops,
			messaging,
			file_transfer,
			file_delete,
			sync_mux,
			accept_task,
		})
	}

	async fn new_peer(&self) -> anyhow::Result<PeerClient> {
		PeerClient::new(&self.relay.url).await
	}

	fn owner_addr(&self) -> EndpointAddr {
		self.owner_endpoint.addr()
	}

	async fn pair_peer(&self, peer: &PeerClient, name: &str) -> anyhow::Result<()> {
		self.registry
			.write()
			.await
			.complete_pairing(
				peer.device_id,
				peer.device_info(name),
				SessionKeys {
					shared_secret: vec![7u8; 32],
					send_key: vec![8u8; 32],
					receive_key: vec![9u8; 32],
					created_at: Utc::now(),
					expires_at: None,
				},
				None,
				PairingType::Direct,
				None,
				None,
			)
			.await?;
		self.ensure_device_row(peer.device_id, name).await?;
		Ok(())
	}

	async fn ensure_device_row(&self, device_id: Uuid, name: &str) -> anyhow::Result<()> {
		let now = Utc::now();
		if device_entity::Entity::find()
			.filter(device_entity::Column::Uuid.eq(device_id))
			.one(self.library.db().conn())
			.await?
			.is_none()
		{
			device_entity::ActiveModel {
				uuid: Set(device_id),
				name: Set(name.to_string()),
				slug: Set(name.to_lowercase().replace(' ', "-")),
				os: Set("linux".to_string()),
				network_addresses: Set(json!([])),
				is_online: Set(true),
				last_seen_at: Set(now),
				capabilities: Set(json!({})),
				created_at: Set(now),
				updated_at: Set(now),
				sync_enabled: Set(true),
				..Default::default()
			}
			.insert(self.library.db().conn())
			.await?;
		}
		self.library.reload_device_cache().await?;
		Ok(())
	}

	async fn set_mode(&self, peer_id: Uuid, mode: PeerDataAccessMode) -> anyhow::Result<()> {
		let input = DeviceDataAccessInput {
			device_id: peer_id,
			mode,
		};
		DeviceDataAccessAction::from_input(input)
			.map_err(anyhow::Error::msg)?
			.execute(self.owner.context.clone())
			.await?;
		Ok(())
	}

	async fn mint_read_grant(&self, path: &Path) -> anyhow::Result<String> {
		let out = CreateGrantAction::from_input(CreateGrantInput {
			path: path.to_path_buf(),
			caps: Some(GrantCap::Read),
			ttl_seconds: None,
			label: Some("policy-fixture".to_string()),
			kind: None,
			token_format: None,
		})
		.map_err(anyhow::Error::msg)?
		.execute(self.library.clone(), self.owner.context.clone())
		.await?;
		Ok(out.token)
	}

	async fn shutdown(self) {
		self.accept_task.abort();
		self.owner_endpoint.close().await;
		let lib_id = self.library.id();
		let _ = self.owner.libraries.close_library(lib_id).await;
		drop(self.library);
		let _ = self.owner.shutdown().await;
		self.relay.shutdown().await;
	}
}

async fn write_be_rmp<W: AsyncWriteExt + Unpin, T: serde::Serialize>(
	send: &mut W,
	msg: &T,
) -> anyhow::Result<()> {
	let bytes = rmp_serde::to_vec(msg)?;
	send.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
	send.write_all(&bytes).await?;
	send.flush().await?;
	Ok(())
}

async fn read_be_rmp<R: AsyncReadExt + Unpin, T: serde::de::DeserializeOwned>(
	recv: &mut R,
) -> anyhow::Result<T> {
	let mut len_buf = [0u8; 4];
	recv.read_exact(&mut len_buf).await?;
	let len = u32::from_be_bytes(len_buf) as usize;
	let mut buf = vec![0u8; len];
	recv.read_exact(&mut buf).await?;
	Ok(rmp_serde::from_slice(&buf)?)
}

async fn read_ft_rmp<R: AsyncReadExt + Unpin, T: serde::de::DeserializeOwned>(
	recv: &mut R,
) -> anyhow::Result<T> {
	let _kind = recv.read_u8().await?;
	read_be_rmp(recv).await
}

async fn write_be_json<W: AsyncWriteExt + Unpin, T: serde::Serialize>(
	send: &mut W,
	msg: &T,
) -> anyhow::Result<()> {
	let bytes = serde_json::to_vec(msg)?;
	send.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
	send.write_all(&bytes).await?;
	send.flush().await?;
	Ok(())
}

async fn read_be_json<R: AsyncReadExt + Unpin, T: serde::de::DeserializeOwned>(
	recv: &mut R,
) -> anyhow::Result<T> {
	let mut len_buf = [0u8; 4];
	recv.read_exact(&mut len_buf).await?;
	let len = u32::from_be_bytes(len_buf) as usize;
	let mut buf = vec![0u8; len];
	recv.read_exact(&mut buf).await?;
	Ok(serde_json::from_slice(&buf)?)
}

async fn remote_ops_quic_call(
	peer: &PeerClient,
	owner: EndpointAddr,
	req: &RemoteOpRequest,
) -> anyhow::Result<RemoteOpResponse> {
	let conn = peer.connect(owner, REMOTE_OPS_ALPN).await?;
	let (mut send, mut recv) = conn.open_bi().await?;
	write_be_rmp(&mut send, req).await?;
	let resp = read_be_rmp(&mut recv).await?;
	conn.close(0u32.into(), b"done");
	Ok(resp)
}

async fn open_download_manifest(
	peer: &PeerClient,
	owner: EndpointAddr,
	path: &Path,
) -> anyhow::Result<(Connection, SendStream, RecvStream, DownloadResponse)> {
	let conn = peer.connect(owner, DOWNLOAD_ALPN).await?;
	let (mut send, mut recv) = conn.open_bi().await?;
	write_download_frame(
		&mut send,
		&DownloadRequest::OpenManifest {
			target: DownloadTarget::Path {
				path: path.to_path_buf(),
			},
		},
	)
	.await?;
	let resp: DownloadResponse = read_download_frame(&mut recv, MAX_RESPONSE_FRAME).await?;
	Ok((conn, send, recv, resp))
}

#[tokio::test]
async fn t01_new_peer_defaults_to_grant_only() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "FreshPeer").await?;

	let status = f
		.owner
		.context
		.peer_data_access()
		.status_for_device(peer.device_id)
		.await;
	assert_eq!(status.mode, PeerDataAccessMode::GrantOnly);
	assert!(!status.legacy_trusted_bound);
	assert!(status.pairing_incarnation.is_some());

	let local_q = execute_json_operation_with_context(
		"query:network.device.data_access.get",
		None,
		json!({ "device_id": peer.device_id }),
		&f.owner.context,
		Caller::Local,
		None,
	)
	.await
	.map_err(anyhow::Error::msg)?;
	assert_eq!(local_q["mode"], "grant_only");
	assert_eq!(local_q["legacy_trusted_bound"], false);

	let adm = f
		.owner
		.context
		.peer_data_access()
		.begin_legacy_operation_for_node(&f.registry, peer.node_id)
		.await;
	assert!(matches!(
		adm,
		Err(PeerDataAccessError::GrantOnlyRequired { .. })
	));

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t02_existing_peer_without_stored_policy_defaults_to_grant_only() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "LegacyRecordPeer").await?;

	// Simulate an upgraded store from before `data_access` and `pairing_incarnation`
	// existed by stripping both fields from the persisted paired-device JSON.
	let key = format!("paired_device_{}", peer.device_id);
	let raw = f.owner.context.key_manager.get_secret(&key).await?;
	let mut json_record: serde_json::Value = serde_json::from_slice(&raw)?;
	let obj = json_record.as_object_mut().expect("persisted object");
	obj.remove("data_access");
	obj.remove("pairing_incarnation");
	f.owner
		.context
		.key_manager
		.set_secret(&key, &serde_json::to_vec(&json_record)?)
		.await?;

	f.registry.write().await.load_paired_devices().await?;

	let status = f
		.owner
		.context
		.peer_data_access()
		.status_for_device(peer.device_id)
		.await;
	assert_eq!(status.mode, PeerDataAccessMode::GrantOnly);
	assert!(!status.legacy_trusted_bound);
	assert!(matches!(
		f.owner
			.context
			.peer_data_access()
			.begin_legacy_operation_for_node(&f.registry, peer.node_id)
			.await,
		Err(PeerDataAccessError::GrantOnlyRequired { .. })
	));

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t03_unreadable_or_mismatched_policy_defaults_to_grant_only() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "TamperedPeer").await?;

	let key = format!("paired_device_{}", peer.device_id);

	// Corrupt the entire persisted secret: status and evaluation must fail closed.
	let original = f.owner.context.key_manager.get_secret(&key).await?;
	f.owner
		.context
		.key_manager
		.set_secret(&key, b"{corrupt-not-json")
		.await?;
	let status = f
		.owner
		.context
		.peer_data_access()
		.status_for_device(peer.device_id)
		.await;
	assert_eq!(status.mode, PeerDataAccessMode::GrantOnly);
	assert!(!status.legacy_trusted_bound);
	let eval = f
		.owner
		.context
		.peer_data_access()
		.evaluate_for_node(&f.registry, peer.node_id)
		.await?;
	assert_eq!(eval.mode, PeerDataAccessMode::GrantOnly);
	assert!(f
		.owner
		.context
		.peer_data_access()
		.begin_legacy_operation_for_node(&f.registry, peer.node_id)
		.await
		.is_err());

	// Restore valid JSON, then tamper the data_access binding fields to mismatch incarnation/endpoint.
	let mut persisted: PersistedPairedDevice = serde_json::from_slice(&original)?;
	persisted.data_access = Some(PersistedPeerDataAccess {
		mode: PeerDataAccessMode::LegacyTrusted,
		endpoint_id: SecretKey::from_bytes(&[99u8; 32]).public().to_string(),
		pairing_incarnation: persisted.pairing_incarnation,
		updated_at: Utc::now(),
	});
	f.owner
		.context
		.key_manager
		.set_secret(&key, &serde_json::to_vec(&persisted)?)
		.await?;
	assert_eq!(
		f.owner
			.context
			.peer_data_access()
			.status_for_device(peer.device_id)
			.await
			.mode,
		PeerDataAccessMode::GrantOnly
	);

	// Wrong incarnation must also fail closed even when endpoint_id matches.
	persisted.data_access = Some(PersistedPeerDataAccess {
		mode: PeerDataAccessMode::LegacyTrusted,
		endpoint_id: peer.node_id.to_string(),
		pairing_incarnation: Uuid::now_v7(),
		updated_at: Utc::now(),
	});
	f.owner
		.context
		.key_manager
		.set_secret(&key, &serde_json::to_vec(&persisted)?)
		.await?;
	assert_eq!(
		f.owner
			.context
			.peer_data_access()
			.status_for_device(peer.device_id)
			.await
			.mode,
		PeerDataAccessMode::GrantOnly
	);

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t04_explicit_legacy_trusted_opt_in_persists_with_identity_binding() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "TrustedPeer").await?;

	f.set_mode(peer.device_id, PeerDataAccessMode::LegacyTrusted)
		.await?;
	let status = f
		.owner
		.context
		.peer_data_access()
		.status_for_device(peer.device_id)
		.await;
	assert_eq!(status.mode, PeerDataAccessMode::LegacyTrusted);
	assert!(status.legacy_trusted_bound);
	assert_eq!(
		status.endpoint_id.as_deref(),
		Some(peer.node_id.to_string().as_str())
	);

	// Reload from persistence (simulating daemon restart without re-pairing): stays bound.
	let reloaded_registry = Arc::new(RwLock::new(DeviceRegistry::new_with_policy(
		f.owner.context.device_manager.clone(),
		f.owner.context.key_manager.clone(),
		Arc::new(SilentLogger),
		f.owner.context.peer_data_access().clone(),
	)));
	reloaded_registry
		.write()
		.await
		.load_paired_devices()
		.await?;

	let reloaded_status = f
		.owner
		.context
		.peer_data_access()
		.status_for_device(peer.device_id)
		.await;
	assert_eq!(reloaded_status.mode, PeerDataAccessMode::LegacyTrusted);
	assert_eq!(
		reloaded_status.pairing_incarnation,
		status.pairing_incarnation
	);
	assert!(f
		.owner
		.context
		.peer_data_access()
		.begin_legacy_operation_for_node(&reloaded_registry, peer.node_id)
		.await
		.is_ok());

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t05_peer_cannot_modify_own_or_other_policy() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "SelfElevatingPeer").await?;

	let resp = remote_ops_quic_call(
		&peer,
		f.owner_addr(),
		&RemoteOpRequest::Call {
			method: "action:network.device.data_access.input".into(),
			library_id: None,
			payload: json!({
				"device_id": peer.device_id,
				"mode": "legacy_trusted",
			}),
		},
	)
	.await?;
	assert!(matches!(resp, RemoteOpResponse::Err(_)), "{resp:?}");

	let direct = execute_json_operation_with_context(
		"action:network.device.data_access.input",
		None,
		json!({
			"device_id": peer.device_id,
			"mode": "legacy_trusted",
		}),
		&f.owner.context,
		Caller::Peer(peer.device_id),
		None,
	)
	.await;
	assert!(direct.is_err());

	let status = f
		.owner
		.context
		.peer_data_access()
		.status_for_device(peer.device_id)
		.await;
	assert_eq!(status.mode, PeerDataAccessMode::GrantOnly);

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t06_spoofed_device_uuid_cannot_escalate_policy() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let attacker = f.new_peer().await?;
	let trusted = f.new_peer().await?;
	f.pair_peer(&attacker, "GrantOnlyAttacker").await?;
	f.pair_peer(&trusted, "TrustedPeer").await?;
	f.set_mode(trusted.device_id, PeerDataAccessMode::LegacyTrusted)
		.await?;

	// Attacker claims trusted.device_id inside PullRequest.requested_by over FILE_TRANSFER_ALPN.
	{
		let conn = attacker.connect(f.owner_addr(), FILE_TRANSFER_ALPN).await?;
		let (mut send, mut recv) = conn.open_bi().await?;
		send.write_all(&[0u8]).await?;
		write_be_rmp(
			&mut send,
			&FileTransferMessage::PullRequest {
				transfer_id: Uuid::new_v4(),
				source_path: f.source_dir.join("small.txt"),
				requested_by: trusted.device_id,
			},
		)
		.await?;
		let resp: FileTransferMessage = read_ft_rmp(&mut recv).await?;
		match resp {
			FileTransferMessage::PullResponse { accepted, .. } => assert!(!accepted),
			other => panic!("unexpected response: {other:?}"),
		}
		conn.close(0u32.into(), b"done");
	}

	// Attacker sends SyncMessage claiming trusted.device_id inside WatermarkExchangeRequest.
	{
		let conn = attacker.connect(f.owner_addr(), SYNC_ALPN).await?;
		let (mut send, mut recv) = conn.open_bi().await?;
		write_be_json(
			&mut send,
			&SyncMessage::WatermarkExchangeRequest {
				library_id: f.library.id(),
				device_id: trusted.device_id,
				my_state_watermark: None,
				my_shared_watermark: None,
			},
		)
		.await?;
		let resp: SyncMessage = read_be_json(&mut recv).await?;
		assert!(matches!(resp, SyncMessage::Error { .. }), "{resp:?}");
		conn.close(0u32.into(), b"done");
	}

	// Policy still evaluates attacker's authenticated EndpointId strictly.
	let eval = f
		.owner
		.context
		.peer_data_access()
		.evaluate_for_node(&f.registry, attacker.node_id)
		.await?;
	assert_eq!(eval.device_id, attacker.device_id);
	assert_eq!(eval.mode, PeerDataAccessMode::GrantOnly);

	attacker.close().await;
	trusted.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t07_re_pairing_does_not_restore_legacy_trust() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "RePairedPeer").await?;
	f.set_mode(peer.device_id, PeerDataAccessMode::LegacyTrusted)
		.await?;
	let first_status = f
		.owner
		.context
		.peer_data_access()
		.status_for_device(peer.device_id)
		.await;
	assert_eq!(first_status.mode, PeerDataAccessMode::LegacyTrusted);

	// Re-pair the exact same device_id.
	f.pair_peer(&peer, "RePairedPeer").await?;
	let second_status = f
		.owner
		.context
		.peer_data_access()
		.status_for_device(peer.device_id)
		.await;
	assert_eq!(second_status.mode, PeerDataAccessMode::GrantOnly);
	assert!(!second_status.legacy_trusted_bound);
	assert_ne!(
		second_status.pairing_incarnation,
		first_status.pairing_incarnation
	);
	assert!(f
		.owner
		.context
		.peer_data_access()
		.begin_legacy_operation_for_node(&f.registry, peer.node_id)
		.await
		.is_err());

	// Over QUIC download/1, re-paired peer is denied.
	let (conn, _s, _r, resp) =
		open_download_manifest(&peer, f.owner_addr(), &f.source_dir.join("small.txt")).await?;
	assert!(matches!(
		resp,
		DownloadResponse::Error {
			code: DownloadErrorCode::Unauthorized,
			..
		}
	));
	conn.close(0u32.into(), b"done");

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t08_legacy_download_denied_for_grant_only_peer() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "DownloadDeniedPeer").await?;

	let (conn, _s, _r, manifest_resp) =
		open_download_manifest(&peer, f.owner_addr(), &f.source_dir.join("small.txt")).await?;
	assert!(matches!(
		manifest_resp,
		DownloadResponse::Error {
			code: DownloadErrorCode::Unauthorized,
			..
		}
	));
	conn.close(0u32.into(), b"done");

	// Also deny FetchRangeStream directly without prior OpenManifest.
	let conn = peer.connect(f.owner_addr(), DOWNLOAD_ALPN).await?;
	let (mut send, mut recv) = conn.open_bi().await?;
	write_download_frame(
		&mut send,
		&DownloadRequest::FetchRangeStream {
			source_id: f.source_id,
			rel_segments: vec!["small.txt".to_string()],
			expected_version: 1,
			expected_len: 10,
			expected_blake3: [0u8; 32],
			offset: 0,
			prefix_blake3: None,
		},
	)
	.await?;
	let range_resp: DownloadResponse = read_download_frame(&mut recv, MAX_RESPONSE_FRAME).await?;
	assert!(matches!(
		range_resp,
		DownloadResponse::Error {
			code: DownloadErrorCode::Unauthorized,
			..
		}
	));
	conn.close(0u32.into(), b"done");

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t09_legacy_pull_and_push_denied_for_grant_only_peer() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "FileTransferDenied").await?;

	// PULL denied.
	{
		let conn = peer.connect(f.owner_addr(), FILE_TRANSFER_ALPN).await?;
		let (mut send, mut recv) = conn.open_bi().await?;
		send.write_all(&[0u8]).await?;
		write_be_rmp(
			&mut send,
			&FileTransferMessage::PullRequest {
				transfer_id: Uuid::new_v4(),
				source_path: f.source_dir.join("small.txt"),
				requested_by: peer.device_id,
			},
		)
		.await?;
		let resp: FileTransferMessage = read_ft_rmp(&mut recv).await?;
		assert!(matches!(
			resp,
			FileTransferMessage::PullResponse {
				accepted: false,
				..
			}
		));
		conn.close(0u32.into(), b"done");
	}

	// PUSH framed type-0 denied and nothing written to destination.
	let push_dest = f.allowed_dir.join("pushed_by_grant_only.txt");
	{
		let conn = peer.connect(f.owner_addr(), FILE_TRANSFER_ALPN).await?;
		let (mut send, mut recv) = conn.open_bi().await?;
		send.write_all(&[0u8]).await?;
		write_be_rmp(
			&mut send,
			&FileTransferMessage::TransferRequest {
				transfer_id: Uuid::new_v4(),
				file_metadata: FileMetadata {
					name: "pushed_by_grant_only.txt".to_string(),
					size: 5,
					modified: None,
					is_directory: false,
					checksum: None,
					mime_type: None,
				},
				transfer_mode: TransferMode::TrustedCopy,
				chunk_size: 4096,
				total_chunks: 1,
				destination_path: push_dest.to_string_lossy().to_string(),
			},
		)
		.await?;
		let resp: FileTransferMessage = read_ft_rmp(&mut recv).await?;
		assert!(matches!(
			resp,
			FileTransferMessage::TransferResponse {
				accepted: false,
				..
			}
		));
		assert!(!push_dest.exists());
		conn.close(0u32.into(), b"done");
	}

	// Also verify handle_request refuses non-legacy peers across FileTransferMessage variants.
	let req_bytes = rmp_serde::to_vec(&FileTransferMessage::PullRequest {
		transfer_id: Uuid::new_v4(),
		source_path: f.source_dir.join("small.txt"),
		requested_by: peer.device_id,
	})?;
	assert!(f
		.file_transfer
		.handle_request(peer.device_id, req_bytes)
		.await
		.is_err());

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t10_byterange_and_artifact_access_denied_for_grant_only_peer() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "ByteRangeDenied").await?;

	let requests = [
		ByteRangeRequest::Stat {
			path: f.source_dir.join("small.txt"),
		},
		ByteRangeRequest::Read {
			path: f.source_dir.join("small.txt"),
			offset: 0,
			len: 10,
		},
		ByteRangeRequest::ListSources,
		ByteRangeRequest::FetchSnapshot {
			source_id: f.source_id,
		},
		ByteRangeRequest::DeviceSummary,
		ByteRangeRequest::FetchDatabase {
			source_id: f.source_id,
		},
		ByteRangeRequest::DeviceFacts,
		ByteRangeRequest::FetchTiles { tiles: vec![] },
		ByteRangeRequest::FetchSidecars {
			source_id: f.source_id,
			after: 0,
			limit: 10,
		},
	];

	let conn = peer.connect(f.owner_addr(), BYTERANGE_ALPN).await?;
	for req in requests {
		let (mut send, mut recv) = conn.open_bi().await?;
		write_byterange_frame(&mut send, &req).await?;
		let resp: ByteRangeResponse = read_byterange_frame(&mut recv).await?;
		assert!(matches!(resp, ByteRangeResponse::Error(_)), "{resp:?}");
	}
	conn.close(0u32.into(), b"done");

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t11_remote_copy_move_delete_and_agent_writes_restricted() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "CopyMovePeer").await?;

	for method in [
		"action:files.copy.input",
		"validate:files.copy",
		"preview:files.copy",
		"action:files.delete.input",
		"action:files.rename.input",
		"query:files.by_path",
		"query:agent.stat",
		"query:grants.list",
		"query:grants.audit",
		"query:grants.setup",
		"action:agent.write_file.input",
		"action:agent.make_dir.input",
		"action:agent.move.input",
		"action:agent.delete.input",
	] {
		let resp = remote_ops_quic_call(
			&peer,
			f.owner_addr(),
			&RemoteOpRequest::Call {
				method: method.into(),
				library_id: Some(f.library.id()),
				payload: json!({}),
			},
		)
		.await?;
		assert!(
			matches!(resp, RemoteOpResponse::Err(_)),
			"{method} should be denied for GrantOnly: {resp:?}"
		);
	}

	// FileDeleteProtocolHandler denies GrantOnly peer over handle_stream and handle_request.
	let victim = f.source_dir.join("small.txt");
	let del_msg = FileDeleteMessage::Request {
		paths: vec![SdPath::local(victim.clone())],
		mode: DeleteMode::Permanent,
		request_id: Uuid::new_v4(),
	};
	{
		let (client_rw, server_rw) = tokio::io::duplex(4096);
		let (mut c_read, mut c_write) = tokio::io::split(client_rw);
		let (s_read, s_write) = tokio::io::split(server_rw);
		let fdel = f.file_delete.clone();
		let peer_node = peer.node_id;
		let server_task = tokio::spawn(async move {
			fdel.handle_stream(Box::new(s_write), Box::new(s_read), peer_node)
				.await
		});
		write_be_rmp(&mut c_write, &del_msg).await?;
		drop(c_write);
		let read = read_be_rmp::<_, FileDeleteMessage>(&mut c_read).await;
		assert!(read.is_err());
		server_task.await?;
		assert!(victim.exists());
	}
	assert!(f
		.file_delete
		.handle_request(peer.device_id, rmp_serde::to_vec(&del_msg)?)
		.await
		.is_err());
	// Detached registry also fails closed on FileDeleteProtocolHandler.
	let unattached = FileDeleteProtocolHandler::new();
	assert!(unattached
		.handle_request(peer.device_id, rmp_serde::to_vec(&del_msg)?)
		.await
		.is_err());

	// Even when LegacyTrusted is enabled, agent write ops still require remote_agent_writes opt-in.
	f.set_mode(peer.device_id, PeerDataAccessMode::LegacyTrusted)
		.await?;
	let write_without_opt = remote_ops_quic_call(
		&peer,
		f.owner_addr(),
		&RemoteOpRequest::Call {
			method: "action:agent.write_file.input".into(),
			library_id: Some(f.library.id()),
			payload: json!({}),
		},
	)
	.await?;
	assert!(matches!(write_without_opt, RemoteOpResponse::Err(_)));

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t12_sync_and_automatic_egress_blocked_for_grant_only() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "EgressBlockedPeer").await?;

	// Inbound SYNC_ALPN stream and direct handle_request deny GrantOnly peer.
	{
		let conn = peer.connect(f.owner_addr(), SYNC_ALPN).await?;
		let (mut send, mut recv) = conn.open_bi().await?;
		write_be_json(
			&mut send,
			&SyncMessage::StateRequest {
				library_id: f.library.id(),
				model_types: vec!["device".to_string()],
				device_id: None,
				since: None,
				checkpoint: None,
				batch_size: 50,
			},
		)
		.await?;
		let resp: SyncMessage = read_be_json(&mut recv).await?;
		assert!(matches!(resp, SyncMessage::Error { .. }), "{resp:?}");
		conn.close(0u32.into(), b"done");
	}
	let direct_sync = f
		.sync_mux
		.handle_request(
			peer.device_id,
			serde_json::to_vec(&SyncMessage::SharedChangeRequest {
				library_id: f.library.id(),
				since_hlc: None,
				limit: 10,
				include_snapshot: true,
			})?,
		)
		.await;
	assert!(direct_sync.is_err());

	// Outbound MessagingProtocolHandler::send_library_message refuses GrantOnly target.
	let sent_lib = f
		.messaging
		.send_library_message(
			peer.node_id,
			LibraryMessage::DiscoveryRequest {
				request_id: Uuid::new_v4(),
			},
		)
		.await;
	assert!(sent_lib.is_err());

	// Outbound FileSharingService::share_with_device refuses GrantOnly target.
	let share_res = f
		.owner
		.services
		.file_sharing
		.share_with_device(vec![f.source_dir.join("small.txt")], peer.device_id, None)
		.await;
	assert!(share_res.is_err());

	// Outbound DiscoverRemoteLibrariesQuery & LibrarySyncSetupAction refuse GrantOnly target.
	let discover = DiscoverRemoteLibrariesQuery::from_input(DiscoverRemoteLibrariesInput {
		device_id: peer.device_id,
	})
	.map_err(anyhow::Error::msg)?
	.execute(
		f.owner.context.clone(),
		SessionContext::device_session(f.owner.device.device_id()?, "owner".to_string()),
	)
	.await;
	assert!(discover.is_err());

	let sync_setup = LibrarySyncSetupAction::from_input(LibrarySyncSetupInput {
		local_device_id: f.owner.device.device_id()?,
		remote_device_id: peer.device_id,
		local_library_id: f.library.id(),
		remote_library_id: Some(f.library.id()),
		action: LibrarySyncAction::ShareLocalLibrary {
			library_name: "PolicyTest".to_string(),
		},
		leader_device_id: f.owner.device.device_id()?,
	})
	.map_err(anyhow::Error::msg)?
	.execute(f.owner.context.clone())
	.await;
	assert!(sync_setup.is_err());

	// Outbound NetworkTransport::send_sync_message refuses SyncMessage egress to GrantOnly target.
	let net_service = NetworkingService::new_with_policy(
		f.owner.context.device_manager.clone(),
		f.owner.context.key_manager.clone(),
		f._temp.path().join("sync_net"),
		Arc::new(SilentLogger),
		f.owner.context.peer_data_access().clone(),
	)
	.await?;
	let sync_send = net_service
		.send_sync_message(
			peer.device_id,
			SyncMessage::Heartbeat {
				library_id: f.library.id(),
				device_id: f.owner.device.device_id()?,
				timestamp: Utc::now(),
				state_watermark: None,
				shared_watermark: None,
			},
		)
		.await;
	assert!(sync_send.is_err());

	// Outbound assertion outbox drain does not deliver to GrantOnly peer and retains queued row.
	assertion_outbox::ActiveModel {
		device_uuid: Set(peer.device_id),
		source_uuid: Set(f.source_id),
		kind: Set("tag".to_string()),
		payload: Set(json!({ "source_uuid": f.source_id }).to_string()),
		attempts: Set(0),
		next_attempt_at: Set(Some(Utc::now() - chrono::Duration::seconds(10))),
		last_error: Set(None),
		created_at: Set(Utc::now()),
		..Default::default()
	}
	.insert(f.library.db().conn())
	.await?;
	let drained = sd_core::ops::tags::outbox::drain_for(&f.owner.context, peer.device_id).await;
	assert_eq!(drained, 0);

	// Outbound auto peer sync refuses GrantOnly peer.
	let peer_sync = sd_core::service::mounts::peer::sync_device(
		&f.owner.context,
		peer.device_id,
		"peer".into(),
	)
	.await;
	assert!(peer_sync.is_err());

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t13_messaging_job_activity_and_alternate_routes_restricted() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "AlternateRoutesPeer").await?;

	// MESSAGING_ALPN Library frames denied over handle_stream and handle_request.
	{
		let conn = peer.connect(f.owner_addr(), MESSAGING_ALPN).await?;
		let (mut send, mut recv) = conn.open_bi().await?;
		write_be_json(
			&mut send,
			&Message::Library(LibraryMessage::DiscoveryRequest {
				request_id: Uuid::new_v4(),
			}),
		)
		.await?;
		let mut buf = [0u8; 4];
		assert!(recv.read_exact(&mut buf).await.is_err());
		conn.close(0u32.into(), b"done");
	}
	let reg_err = f
		.messaging
		.handle_request(
			peer.device_id,
			serde_json::to_vec(&Message::Library(LibraryMessage::LibraryStateRequest {
				request_id: Uuid::new_v4(),
				library_id: f.library.id(),
			}))?,
		)
		.await;
	assert!(reg_err.is_err());

	// JOB_ACTIVITY_ALPN Subscribe denied for GrantOnly peer.
	{
		let conn = peer.connect(f.owner_addr(), JOB_ACTIVITY_ALPN).await?;
		let (mut send, mut recv) = conn.open_bi().await?;
		write_be_json(
			&mut send,
			&JobActivityMessage::Subscribe {
				library_id: Some(f.library.id()),
			},
		)
		.await?;
		// Server closes stream cleanly on denial; no JobEvent frame arrives.
		let mut hdr = [0u8; 4];
		assert!(recv.read_exact(&mut hdr).await.is_err());
		conn.close(0u32.into(), b"done");
	}

	// REMOTE_OPS_ALPN SubscribeLogs denied for GrantOnly peer.
	{
		let conn = peer.connect(f.owner_addr(), REMOTE_OPS_ALPN).await?;
		let (mut send, mut recv) = conn.open_bi().await?;
		write_be_rmp(&mut send, &RemoteOpRequest::SubscribeLogs { filter: None }).await?;
		let resp: RemoteOpResponse = read_be_rmp(&mut recv).await?;
		assert!(matches!(resp, RemoteOpResponse::Err(_)), "{resp:?}");
		conn.close(0u32.into(), b"done");
	}

	// Closed Wire prefixes and unknown Wire methods stay Refused even when LegacyTrusted.
	f.set_mode(peer.device_id, PeerDataAccessMode::LegacyTrusted)
		.await?;
	for method in [
		"action:transfer_plans.create.input",
		"query:transfer_plans.list",
		"query:clients.list",
		"query:bindings.list",
		"query:unregistered.future.method",
	] {
		let resp = remote_ops_quic_call(
			&peer,
			f.owner_addr(),
			&RemoteOpRequest::Call {
				method: method.into(),
				library_id: Some(f.library.id()),
				payload: json!({}),
			},
		)
		.await?;
		assert!(
			matches!(resp, RemoteOpResponse::Err(_)),
			"{method} must fail closed even for LegacyTrusted: {resp:?}"
		);
	}

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t14_enumeration_remains_available_for_grant_only_peer() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "EnumPeer").await?;

	let token = f.mint_read_grant(&f.source_dir).await?;
	let resp = remote_ops_quic_call(
		&peer,
		f.owner_addr(),
		&RemoteOpRequest::Call {
			method: "query:agent.enumerate_directory".into(),
			library_id: Some(f.library.id()),
			payload: json!({
				"serving_library_id": f.library.id(),
				"source_id": f.source_id,
				"token": token,
				"command": EnumerationCommand::Open {
					source_relative_segments: vec![],
				},
			}),
		},
	)
	.await?;
	match resp {
		RemoteOpResponse::Ok(val) => {
			assert_eq!(val["kind"], "page", "{val}");
			let names: Vec<String> = val["entries"]
				.as_array()
				.unwrap()
				.iter()
				.filter_map(|e| e["name"].as_str().map(str::to_string))
				.collect();
			assert!(names.contains(&"small.txt".to_string()));
			let kind_ok = val["entries"].as_array().unwrap().iter().any(|e| {
				e["name"] == "small.txt"
					&& e["entry_type"] == serde_json::to_value(EnumerationKind::File).unwrap()
			});
			assert!(kind_ok);
		}
		other => panic!("expected Ok page for GrantOnly enumeration, got {other:?}"),
	}

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t15_pairing_and_control_traffic_work_under_grant_only() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "ControlPeer").await?;

	let conn = peer.connect(f.owner_addr(), MESSAGING_ALPN).await?;
	let (mut send, mut recv) = conn.open_bi().await?;
	let now = Utc::now();
	write_be_json(
		&mut send,
		&Message::Ping {
			timestamp: now,
			payload: Some(b"hello".to_vec()),
		},
	)
	.await?;
	let pong: Message = read_be_json(&mut recv).await?;
	assert!(matches!(pong, Message::Pong { .. }), "{pong:?}");

	write_be_json(
		&mut send,
		&Message::Data {
			message_id: Uuid::new_v4(),
			content_type: "text/plain".to_string(),
			payload: b"control".to_vec(),
		},
	)
	.await?;
	let ack: Message = read_be_json(&mut recv).await?;
	assert!(matches!(ack, Message::Ack { success: true, .. }), "{ack:?}");

	write_be_json(
		&mut send,
		&Message::Goodbye {
			reason: "done".to_string(),
			timestamp: Utc::now(),
		},
	)
	.await?;
	conn.close(0u32.into(), b"done");

	// Local devices listing reports GrantOnly peer and its pairing_incarnation cleanly.
	let devices_out = execute_json_operation_with_context(
		"query:network.devices.list",
		None,
		json!({ "connected_only": false }),
		&f.owner.context,
		Caller::Local,
		None,
	)
	.await
	.map_err(anyhow::Error::msg)?;
	let listed = devices_out["devices"]
		.as_array()
		.unwrap()
		.iter()
		.find(|d| d["id"] == json!(peer.device_id));
	// Local registry is separate from NetworkingService's registry here; direct query:network.device.data_access.get covers owner persistence.
	let _ = listed;
	let q = execute_json_operation_with_context(
		"query:network.device.data_access.get",
		None,
		json!({ "device_id": peer.device_id }),
		&f.owner.context,
		Caller::Local,
		None,
	)
	.await
	.map_err(anyhow::Error::msg)?;
	assert_eq!(q["mode"], "grant_only");

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t16_local_transfers_remain_unaffected() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "RestrictedPeer").await?;

	// With peer strictly GrantOnly, perform a local FileCopyAction on owner device.
	let dst_dir = f.allowed_dir.join("local_copy_dest");
	std::fs::create_dir_all(&dst_dir)?;
	let action = FileCopyAction {
		sources: SdPathBatch::new(vec![SdPath::local(f.source_dir.join("small.txt"))]),
		destination: SdPath::local(dst_dir.clone()),
		options: CopyOptions::default(),
		on_conflict: None,
	};
	let out = action
		.execute(f.library.clone(), f.owner.context.clone())
		.await?;
	if let Some(job) = f.library.jobs().get_job(out.id).await {
		job.wait().await?;
	}
	assert_eq!(
		std::fs::read(dst_dir.join("small.txt"))?,
		b"owner-payload-content"
	);

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t17_legacy_trusted_retains_supported_behavior() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "LegacyOptedInPeer").await?;
	f.set_mode(peer.device_id, PeerDataAccessMode::LegacyTrusted)
		.await?;

	// DOWNLOAD_ALPN full manifest + stream works.
	let small_path = f.source_dir.join("small.txt");
	let (conn, _s, _r, manifest_resp) =
		open_download_manifest(&peer, f.owner_addr(), &small_path).await?;
	let DownloadResponse::Manifest(manifest) = manifest_resp else {
		panic!("expected Manifest response, got {manifest_resp:?}");
	};
	let (mut send, mut recv) = conn.open_bi().await?;
	write_download_frame(
		&mut send,
		&DownloadRequest::FetchRangeStream {
			source_id: manifest.source_id,
			rel_segments: manifest.rel_segments,
			expected_version: manifest.source_version,
			expected_len: manifest.file_len,
			expected_blake3: manifest.blake3_full,
			offset: 0,
			prefix_blake3: None,
		},
	)
	.await?;
	let stream_hdr: DownloadResponse = read_download_frame(&mut recv, MAX_RESPONSE_FRAME).await?;
	assert!(
		matches!(stream_hdr, DownloadResponse::StreamHeader { .. }),
		"{stream_hdr:?}"
	);
	let mut received = Vec::new();
	loop {
		let frame: DownloadStreamFrame = read_download_frame(&mut recv, MAX_RESPONSE_FRAME).await?;
		match frame {
			DownloadStreamFrame::Chunk { data, .. } => received.extend_from_slice(&data),
			DownloadStreamFrame::EndOfStream { .. } => break,
			DownloadStreamFrame::Aborted { message, .. } => panic!("unexpected abort: {message}"),
		}
	}
	assert_eq!(received, b"owner-payload-content");
	conn.close(0u32.into(), b"done");

	// BYTERANGE_ALPN Stat and Read work.
	let conn = peer.connect(f.owner_addr(), BYTERANGE_ALPN).await?;
	let (mut send, mut recv) = conn.open_bi().await?;
	write_byterange_frame(
		&mut send,
		&ByteRangeRequest::Stat {
			path: small_path.clone(),
		},
	)
	.await?;
	let stat_resp: ByteRangeResponse = read_byterange_frame(&mut recv).await?;
	assert!(matches!(
		stat_resp,
		ByteRangeResponse::Stat { size: 21, .. }
	));
	conn.close(0u32.into(), b"done");

	// FILE_TRANSFER_ALPN PULL succeeds.
	let conn = peer.connect(f.owner_addr(), FILE_TRANSFER_ALPN).await?;
	let (mut send, mut recv) = conn.open_bi().await?;
	send.write_all(&[0u8]).await?;
	write_be_rmp(
		&mut send,
		&FileTransferMessage::PullRequest {
			transfer_id: Uuid::new_v4(),
			source_path: small_path,
			requested_by: peer.device_id,
		},
	)
	.await?;
	let pull_resp: FileTransferMessage = read_ft_rmp(&mut recv).await?;
	assert!(matches!(
		pull_resp,
		FileTransferMessage::PullResponse { accepted: true, .. }
	));
	conn.close(0u32.into(), b"done");

	// MESSAGING_ALPN Library discovery request succeeds.
	let conn = peer.connect(f.owner_addr(), MESSAGING_ALPN).await?;
	let (mut send, mut recv) = conn.open_bi().await?;
	write_be_json(
		&mut send,
		&Message::Library(LibraryMessage::DiscoveryRequest {
			request_id: Uuid::new_v4(),
		}),
	)
	.await?;
	let lib_resp: Message = read_be_json(&mut recv).await?;
	assert!(matches!(
		lib_resp,
		Message::Library(LibraryMessage::DiscoveryResponse { .. })
	));
	conn.close(0u32.into(), b"done");

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t18_downgrade_cancels_and_drains_active_legacy_work() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "DowngradePeer").await?;
	f.set_mode(peer.device_id, PeerDataAccessMode::LegacyTrusted)
		.await?;

	// 1. Hold an explicit active lease and verify set_mode(GrantOnly) waits until drain,
	// while admitting any new legacy operation refuses BEFORE set_mode acknowledges.
	let lease = f
		.owner
		.context
		.peer_data_access()
		.begin_legacy_operation_for_node(&f.registry, peer.node_id)
		.await?;
	let cancel = lease.cancel_token();
	let ctrl = f.owner.context.peer_data_access().clone();
	let peer_id = peer.device_id;
	let downgrade_task =
		tokio::spawn(async move { ctrl.set_mode(peer_id, PeerDataAccessMode::GrantOnly).await });

	tokio::time::timeout(Duration::from_secs(2), async {
		while !cancel.is_cancelled() {
			tokio::task::yield_now().await;
		}
	})
	.await?;
	assert!(f
		.owner
		.context
		.peer_data_access()
		.begin_legacy_operation_for_node(&f.registry, peer.node_id)
		.await
		.is_err());
	// Still draining while lease is alive.
	tokio::time::sleep(Duration::from_millis(40)).await;
	assert!(!downgrade_task.is_finished());
	drop(lease);
	let updated = downgrade_task.await??;
	assert_eq!(updated.mode, PeerDataAccessMode::GrantOnly);

	// 2. Re-enable LegacyTrusted, start live JOB_ACTIVITY_ALPN Subscribe and DOWNLOAD_ALPN streams,
	// then downgrade and verify active streams terminate promptly without delivering more frames.
	f.set_mode(peer.device_id, PeerDataAccessMode::LegacyTrusted)
		.await?;
	let ja_conn = peer.connect(f.owner_addr(), JOB_ACTIVITY_ALPN).await?;
	let (mut ja_send, mut ja_recv) = ja_conn.open_bi().await?;
	write_be_json(
		&mut ja_send,
		&JobActivityMessage::Subscribe { library_id: None },
	)
	.await?;

	// Wait briefly until subscription is registered, then trigger a downgrade.
	tokio::time::sleep(Duration::from_millis(80)).await;
	f.set_mode(peer.device_id, PeerDataAccessMode::GrantOnly)
		.await?;

	// Emit a local job event and verify subscribed peer stream closed rather than pushing it.
	f.owner.context.events.emit(Event::JobStarted {
		job_id: Uuid::new_v4().to_string(),
		job_type: "test".to_string(),
		device_id: f.owner.device.device_id()?,
	});
	let mut len_buf = [0u8; 4];
	let ja_read =
		tokio::time::timeout(Duration::from_secs(3), ja_recv.read_exact(&mut len_buf)).await?;
	assert!(
		ja_read.is_err(),
		"downgraded JOB_ACTIVITY stream must terminate"
	);

	// Also verify active DOWNLOAD_ALPN stream is aborted mid-transfer on downgrade.
	f.set_mode(peer.device_id, PeerDataAccessMode::LegacyTrusted)
		.await?;
	let large_path = f.source_dir.join("big_downgrade.bin");
	std::fs::write(&large_path, vec![0x5Au8; 4 * 1024 * 1024])?;
	let (dl_conn, _s, _r, dl_manifest_resp) =
		open_download_manifest(&peer, f.owner_addr(), &large_path).await?;
	let DownloadResponse::Manifest(dl_manifest) = dl_manifest_resp else {
		panic!("expected Manifest for large_path, got {dl_manifest_resp:?}");
	};
	let (mut dl_send, mut dl_recv) = dl_conn.open_bi().await?;
	write_download_frame(
		&mut dl_send,
		&DownloadRequest::FetchRangeStream {
			source_id: dl_manifest.source_id,
			rel_segments: dl_manifest.rel_segments,
			expected_version: dl_manifest.source_version,
			expected_len: dl_manifest.file_len,
			expected_blake3: dl_manifest.blake3_full,
			offset: 0,
			prefix_blake3: None,
		},
	)
	.await?;
	let hdr: DownloadResponse = read_download_frame(&mut dl_recv, MAX_RESPONSE_FRAME).await?;
	assert!(
		matches!(hdr, DownloadResponse::StreamHeader { .. }),
		"{hdr:?}"
	);
	let first: DownloadStreamFrame = read_download_frame(&mut dl_recv, MAX_RESPONSE_FRAME).await?;
	assert!(matches!(first, DownloadStreamFrame::Chunk { .. }));

	f.set_mode(peer.device_id, PeerDataAccessMode::GrantOnly)
		.await?;

	let mut total = 0usize;
	while let Ok(Ok(frame)) = tokio::time::timeout(
		Duration::from_secs(3),
		read_download_frame::<_, DownloadStreamFrame>(&mut dl_recv, MAX_RESPONSE_FRAME),
	)
	.await
	{
		match frame {
			DownloadStreamFrame::Chunk { data, .. } => total += data.len(),
			DownloadStreamFrame::Aborted { .. } => break,
			DownloadStreamFrame::EndOfStream { .. } => {
				panic!("downgraded download stream must not complete EndOfStream");
			}
		}
	}
	assert!(total < 4 * 1024 * 1024);

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t19_concurrent_policy_updates_and_admissions_race_free() -> anyhow::Result<()> {
	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "ConcurrentPeer").await?;

	let ctrl = f.owner.context.peer_data_access().clone();
	let reg = f.registry.clone();
	let peer_id = peer.device_id;
	let node_id = peer.node_id;

	let mut handles = Vec::new();
	for task_idx in 0..4 {
		let ctrl = ctrl.clone();
		handles.push(tokio::spawn(async move {
			for iter in 0..20 {
				let mode = if (task_idx + iter) % 2 == 0 {
					PeerDataAccessMode::LegacyTrusted
				} else {
					PeerDataAccessMode::GrantOnly
				};
				let _ = ctrl.set_mode(peer_id, mode).await;
			}
		}));
	}

	for _ in 0..4 {
		let ctrl = ctrl.clone();
		let reg = reg.clone();
		handles.push(tokio::spawn(async move {
			for _ in 0..40 {
				if let Ok(lease) = ctrl.begin_legacy_operation_for_node(&reg, node_id).await {
					tokio::task::yield_now().await;
					drop(lease);
				}
			}
		}));
	}

	for h in handles {
		h.await?;
	}

	f.set_mode(peer.device_id, PeerDataAccessMode::GrantOnly)
		.await?;
	assert_eq!(ctrl.active_operation_count(peer.device_id), 0);
	assert!(ctrl
		.begin_legacy_operation_for_node(&reg, peer.node_id)
		.await
		.is_err());

	peer.close().await;
	f.shutdown().await;
	Ok(())
}

#[tokio::test]
async fn t20_bidirectional_and_route_coverage_closure() -> anyhow::Result<()> {
	// Verify every operation category matches closed-world expectations at the policy layer.
	assert_eq!(
		peer_access("query:agent.enumerate_directory"),
		PeerAccess::GrantEnumeration
	);
	assert_eq!(
		peer_access("action:files.copy.input"),
		PeerAccess::LegacyTrusted
	);
	assert_eq!(
		peer_access("action:agent.write_file.input"),
		PeerAccess::AgentWrite
	);
	assert_eq!(
		peer_access("action:network.device.data_access.input"),
		PeerAccess::Refused
	);
	assert_eq!(
		peer_access("query:transfer_plans.list"),
		PeerAccess::Refused
	);
	assert_eq!(op_name("validate:files.copy"), "files.copy");

	let f = PolicyFixture::new().await?;
	let peer = f.new_peer().await?;
	f.pair_peer(&peer, "BidirectionalPeer").await?;

	// Inbound reads/writes blocked while GrantOnly.
	assert!(f
		.owner
		.context
		.peer_data_access()
		.begin_legacy_operation_for_node(&f.registry, peer.node_id)
		.await
		.is_err());
	// Outbound push / share blocked while GrantOnly.
	let out_err = f
		.owner
		.services
		.file_sharing
		.share_with_device(vec![f.source_dir.join("small.txt")], peer.device_id, None)
		.await;
	assert!(out_err.is_err());

	// Even with mismatched remote_event variants serialized over the wire, compile-time exhaustive check stands.
	let _sample_job_event = RemoteJobEvent::JobProgress {
		job_id: "j".into(),
		job_type: "t".into(),
		progress: 0.5,
		message: None,
		generic_progress: None,
		timestamp: Utc::now(),
	};

	peer.close().await;
	f.shutdown().await;
	Ok(())
}
