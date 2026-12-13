//! Regression suite for Phase 1.1 reliable resumable peer downloads.

use std::{
	net::{Ipv4Addr, SocketAddr},
	path::{Path, PathBuf},
	sync::{
		atomic::{AtomicUsize, Ordering},
		Arc, Mutex as StdMutex, OnceLock,
	},
	time::Duration,
};

use iroh::{
	endpoint::Incoming, Endpoint, EndpointAddr, EndpointId, RelayMode, RelayUrl, SecretKey,
};
use iroh_relay::server::{AccessConfig, RelayConfig, Server, ServerConfig};
use sd_core::{
	config::AppConfig,
	context::CoreContext,
	crypto::key_manager::KeyManager,
	device::DeviceManager,
	domain::addressing::SdPath,
	infra::{
		db::entities::device as device_entity,
		event::EventBus,
		job::{
			database::{checkpoint as checkpoint_entity, init_database, jobs as job_entity},
			types::{JobInfo, JobStatus},
		},
	},
	library::LibraryManager,
	ops::files::copy::{
		action::FileConflictResolution,
		job::{CopyOptions, FileCopyJob},
		resumable_download::{
			register_download_observer, staging_partial_path, unregister_download_observer,
			DownloadLifecycleHook, DownloadObserver, DownloadStageState,
			FileCopyDownloadCheckpoints, HookAction,
		},
	},
	service::network::{
		core::{DOWNLOAD_ALPN, FILE_TRANSFER_ALPN},
		device::{
			DeviceInfo, DeviceRegistry, DeviceType, PairingType, PeerDataAccessMode, SessionKeys,
		},
		protocol::{
			download::{
				read_frame, write_frame, DownloadErrorCode, DownloadProtocolHandler,
				DownloadRequest, DownloadResponse, DownloadStreamFrame, DownloadTarget,
				MAX_REQUEST_FRAME, MAX_RESPONSE_FRAME,
			},
			file_transfer::FileTransferProtocolHandler,
			ProtocolHandler,
		},
		utils::{identity::NetworkFingerprint, logging::SilentLogger},
	},
	volume::{VolumeDetectionConfig, VolumeManager},
	Core,
};
use sea_orm::{
	ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseBackend, EntityTrait, QueryFilter, Set,
	Statement,
};
use tempfile::TempDir;
use tokio::{
	sync::{watch, RwLock},
	task::JoinHandle,
};
use uuid::Uuid;

const RELAY_URL_ENV: &str = "SD_RELAY_URL";
const DISABLE_MDNS_ENV: &str = "SD_DISABLE_MDNS";

static TEST_SERIAL_LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();

async fn serial_guard() -> tokio::sync::MutexGuard<'static, ()> {
	TEST_SERIAL_LOCK
		.get_or_init(|| tokio::sync::Mutex::new(()))
		.lock()
		.await
}

struct LocalRelay {
	server: Server,
	url: RelayUrl,
}

impl LocalRelay {
	async fn start() -> Self {
		std::env::set_var(DISABLE_MDNS_ENV, "1");
		let config = ServerConfig::<(), ()> {
			relay: Some(RelayConfig {
				http_bind_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
				tls: None,
				limits: Default::default(),
				key_cache_capacity: Some(1024),
				access: AccessConfig::Everyone,
			}),
			quic: None,
			metrics_addr: None,
		};
		let server = Server::spawn(config).await.expect("spawn local iroh relay");
		let addr = server.http_addr().expect("relay http addr");
		let url: RelayUrl = format!("http://{addr}")
			.parse()
			.expect("valid local relay url");
		std::env::set_var(RELAY_URL_ENV, url.to_string());
		Self { server, url }
	}

	async fn shutdown(self) {
		std::env::remove_var(RELAY_URL_ENV);
		std::env::remove_var(DISABLE_MDNS_ENV);
		let _ = self.server.shutdown().await;
	}
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PeerProtocolMode {
	ResumableDownload,
	LegacyV1Only,
}

#[derive(Clone)]
struct Signal {
	tx: Arc<watch::Sender<bool>>,
	_keepalive: Arc<watch::Receiver<bool>>,
}

impl Signal {
	fn new() -> Self {
		let (tx, rx) = watch::channel(false);
		Self {
			tx: Arc::new(tx),
			_keepalive: Arc::new(rx),
		}
	}

	fn set(&self) {
		let _ = self.tx.send(true);
	}

	async fn wait(&self, msg: &str) {
		let mut rx = self.tx.subscribe();
		tokio::time::timeout(Duration::from_secs(15), rx.wait_for(|v| *v))
			.await
			.expect(msg)
			.expect("signal channel closed");
	}
}

#[derive(Clone)]
struct StreamGate {
	stall_after_chunks: usize,
	drop_stream_instead_of_wait: bool,
	wait_before_drop: Option<Signal>,
	remaining_triggers: Arc<AtomicUsize>,
	stalled: Signal,
	release: Signal,
}

#[derive(Clone, Default)]
struct PeerFaultConfig {
	/// Pause before returning the first `OpenManifest` response so tests can bind an observer to `job_id`.
	hold_first_manifest: Option<(Signal, Signal, Arc<AtomicUsize>)>,
	/// Pause before answering a `FetchRangeStream` request (used to inspect resumed job state mid-flight).
	hold_next_stream: Option<(Signal, Signal, Arc<AtomicUsize>)>,
	/// Pause or reset inside `FetchRangeStream` after `stall_after_chunks` chunk frames.
	gate_on_stream: Option<StreamGate>,
	/// Flip bytes inside `EndOfStream.expected_blake3`.
	tamper_eos_checksum: bool,
	/// Zero out `EndOfStream.expected_blake3` (`[0u8; 32]`).
	zero_eos_checksum: bool,
	/// Flip bytes inside `Manifest.blake3_full`.
	tamper_manifest_checksum: bool,
}

struct TestRemotePeer {
	_dir: TempDir,
	source_dir: PathBuf,
	device_id: Uuid,
	device_slug: String,
	secret_key: SecretKey,
	node_id: EndpointId,
	registry: Arc<RwLock<DeviceRegistry>>,
	download_handler: Arc<DownloadProtocolHandler>,
	legacy_handler: Arc<FileTransferProtocolHandler>,
	recorded_offsets: Arc<StdMutex<Vec<u64>>>,
	fault: Arc<RwLock<PeerFaultConfig>>,
	endpoint: Option<Endpoint>,
	accept_task: Option<JoinHandle<()>>,
}

impl TestRemotePeer {
	async fn new(slug: &str, relay_url: RelayUrl, mode: PeerProtocolMode) -> Self {
		let dir = TempDir::new().expect("remote peer tempdir");
		let data_dir = dir.path().join("data");
		let source_dir = dir.path().join("source");
		std::fs::create_dir_all(&data_dir).unwrap();
		std::fs::create_dir_all(&source_dir).unwrap();

		let events = Arc::new(EventBus::new(64));
		let key_manager = Arc::new(KeyManager::new(data_dir.clone()).unwrap());
		let device_manager =
			Arc::new(DeviceManager::init(&data_dir, key_manager.clone(), None).unwrap());
		let device_id = device_manager.device_id().unwrap();
		let volume_manager = Arc::new(VolumeManager::new(
			device_id,
			VolumeDetectionConfig::default(),
			events.clone(),
		));
		let library_manager = Arc::new(LibraryManager::new_with_dir(
			data_dir.join("libraries"),
			events.clone(),
			volume_manager.clone(),
			device_manager.clone(),
		));
		let context = Arc::new(CoreContext::new(
			events,
			device_manager.clone(),
			Some(library_manager),
			volume_manager,
			key_manager.clone(),
			data_dir,
		));
		let registry = Arc::new(RwLock::new(DeviceRegistry::new_with_policy(
			device_manager,
			key_manager,
			Arc::new(SilentLogger),
			context.peer_data_access().clone(),
		)));
		let mut legacy_handler = FileTransferProtocolHandler::new_default(Arc::new(SilentLogger));
		legacy_handler.set_device_registry(registry.clone());
		legacy_handler.add_allowed_path(source_dir.clone());
		let allowed_paths = legacy_handler.allowed_paths_handle();
		let legacy_handler = Arc::new(legacy_handler);
		let download_handler = Arc::new(DownloadProtocolHandler::new(
			context,
			registry.clone(),
			allowed_paths,
		));

		let secret_bytes = blake3::hash(device_id.as_bytes());
		let secret_key = SecretKey::from_bytes(secret_bytes.as_bytes());
		let node_id = secret_key.public();

		let mut peer = Self {
			_dir: dir,
			source_dir,
			device_id,
			device_slug: slug.to_string(),
			secret_key,
			node_id,
			registry,
			download_handler,
			legacy_handler,
			recorded_offsets: Arc::new(StdMutex::new(Vec::new())),
			fault: Arc::new(RwLock::new(PeerFaultConfig::default())),
			endpoint: None,
			accept_task: None,
		};
		peer.start(relay_url, mode).await;
		peer
	}

	async fn start(&mut self, relay_url: RelayUrl, mode: PeerProtocolMode) {
		self.stop().await;
		let alpns = match mode {
			PeerProtocolMode::ResumableDownload => {
				vec![DOWNLOAD_ALPN.to_vec(), FILE_TRANSFER_ALPN.to_vec()]
			}
			PeerProtocolMode::LegacyV1Only => vec![FILE_TRANSFER_ALPN.to_vec()],
		};
		let endpoint = Endpoint::builder()
			.secret_key(self.secret_key.clone())
			.alpns(alpns)
			.relay_mode(RelayMode::Custom(relay_url.into()))
			.bind()
			.await
			.expect("bind remote peer endpoint");
		endpoint.online().await;

		let ep_clone = endpoint.clone();
		let download_handler = self.download_handler.clone();
		let legacy_handler = self.legacy_handler.clone();
		let offsets = self.recorded_offsets.clone();
		let fault = self.fault.clone();

		let accept_task = tokio::spawn(async move {
			while let Some(incoming) = ep_clone.accept().await {
				let dh = download_handler.clone();
				let lh = legacy_handler.clone();
				let offs = offsets.clone();
				let flt = fault.clone();
				tokio::spawn(async move {
					handle_remote_incoming(incoming, dh, lh, offs, flt).await;
				});
			}
		});

		self.endpoint = Some(endpoint);
		self.accept_task = Some(accept_task);
	}

	async fn stop(&mut self) {
		if let Some(task) = self.accept_task.take() {
			task.abort();
		}
		if let Some(ep) = self.endpoint.take() {
			ep.close().await;
		}
	}

	fn write_file(&self, rel: &str, data: &[u8]) -> PathBuf {
		let path = self.source_dir.join(rel);
		if let Some(parent) = path.parent() {
			std::fs::create_dir_all(parent).unwrap();
		}
		std::fs::write(&path, data).unwrap();
		path
	}

	async fn pair_with_receiver(&self, core: &Core, library_id: Uuid) {
		let receiver_device_id = core.device.device_id().expect("receiver device id");
		let networking = core
			.services
			.networking
			.as_ref()
			.expect("receiver networking");
		let receiver_ep = networking.endpoint().expect("receiver iroh endpoint");
		let receiver_node_id = receiver_ep.id();

		self.registry
			.write()
			.await
			.complete_pairing(
				receiver_device_id,
				DeviceInfo {
					device_id: receiver_device_id,
					device_name: "Receiver Node".to_string(),
					device_slug: "receiver-node".to_string(),
					device_type: DeviceType::Desktop,
					os_version: "linux".to_string(),
					app_version: "2.0.0".to_string(),
					network_fingerprint: NetworkFingerprint {
						node_id: receiver_node_id.to_string(),
						public_key_hash: "receiver-hash".to_string(),
					},
					last_seen: chrono::Utc::now(),
				},
				SessionKeys {
					shared_secret: vec![1u8; 32],
					send_key: vec![2u8; 32],
					receive_key: vec![3u8; 32],
					created_at: chrono::Utc::now(),
					expires_at: None,
				},
				None,
				PairingType::Direct,
				None,
				None,
			)
			.await
			.expect("pair receiver on sender");
		let sender_policy = self.registry.read().await.policy_controller().clone();
		sender_policy
			.set_mode(receiver_device_id, PeerDataAccessMode::LegacyTrusted)
			.await
			.expect("opt receiver into legacy_trusted");

		networking
			.device_registry()
			.write()
			.await
			.complete_pairing(
				self.device_id,
				DeviceInfo {
					device_id: self.device_id,
					device_name: "Sender Node".to_string(),
					device_slug: self.device_slug.clone(),
					device_type: DeviceType::Desktop,
					os_version: "linux".to_string(),
					app_version: "2.0.0".to_string(),
					network_fingerprint: NetworkFingerprint {
						node_id: self.node_id.to_string(),
						public_key_hash: "sender-hash".to_string(),
					},
					last_seen: chrono::Utc::now(),
				},
				SessionKeys {
					shared_secret: vec![1u8; 32],
					send_key: vec![3u8; 32],
					receive_key: vec![2u8; 32],
					created_at: chrono::Utc::now(),
					expires_at: None,
				},
				None,
				PairingType::Direct,
				None,
				None,
			)
			.await
			.expect("pair sender on receiver");
		core.context
			.peer_data_access()
			.set_mode(self.device_id, PeerDataAccessMode::LegacyTrusted)
			.await
			.expect("opt sender into legacy_trusted");

		let lib = core
			.libraries
			.get_library(library_id)
			.await
			.expect("receiver library");
		let existing = device_entity::Entity::find()
			.filter(device_entity::Column::Uuid.eq(self.device_id))
			.one(lib.db().conn())
			.await
			.ok()
			.flatten();
		if existing.is_none() {
			let now = chrono::Utc::now();
			let row = device_entity::ActiveModel {
				uuid: Set(self.device_id),
				name: Set("Sender Node".to_string()),
				slug: Set(self.device_slug.clone()),
				os: Set("linux".to_string()),
				os_version: Set(None),
				hardware_model: Set(None),
				cpu_model: Set(None),
				cpu_architecture: Set(None),
				cpu_cores_physical: Set(None),
				cpu_cores_logical: Set(None),
				cpu_frequency_mhz: Set(None),
				memory_total_bytes: Set(None),
				form_factor: Set(None),
				manufacturer: Set(None),
				gpu_models: Set(None),
				boot_disk_type: Set(None),
				boot_disk_capacity_bytes: Set(None),
				swap_total_bytes: Set(None),
				network_addresses: Set(serde_json::json!([])),
				is_online: Set(true),
				last_seen_at: Set(now),
				capabilities: Set(serde_json::json!({})),
				created_at: Set(now),
				updated_at: Set(now),
				sync_enabled: Set(true),
				..Default::default()
			};
			let _ = row.insert(lib.db().conn()).await;
		}
		lib.reload_device_cache()
			.await
			.expect("reload device cache");
	}

	async fn revoke_receiver(&self, receiver_device_id: Uuid) {
		self.registry
			.write()
			.await
			.remove_device(receiver_device_id)
			.expect("remove receiver device");
	}

	fn offsets(&self) -> Vec<u64> {
		self.recorded_offsets.lock().unwrap().clone()
	}

	fn clear_offsets(&self) {
		self.recorded_offsets.lock().unwrap().clear();
	}
}

async fn handle_remote_incoming(
	incoming: Incoming,
	download_handler: Arc<DownloadProtocolHandler>,
	legacy_handler: Arc<FileTransferProtocolHandler>,
	recorded_offsets: Arc<StdMutex<Vec<u64>>>,
	fault: Arc<RwLock<PeerFaultConfig>>,
) {
	let Ok(conn) = incoming.await else {
		return;
	};
	let remote_node_id = conn.remote_id();
	let alpn = conn.alpn().to_vec();

	while let Ok((quic_send, quic_recv)) = conn.accept_bi().await {
		if alpn.as_slice() == FILE_TRANSFER_ALPN {
			let lh = legacy_handler.clone();
			tokio::spawn(async move {
				let _ = lh
					.handle_stream(Box::new(quic_send), Box::new(quic_recv), remote_node_id)
					.await;
			});
			continue;
		}
		if alpn.as_slice() == DOWNLOAD_ALPN {
			let dh = download_handler.clone();
			let offs = recorded_offsets.clone();
			let flt = fault.clone();
			tokio::spawn(async move {
				handle_download_bi(quic_send, quic_recv, remote_node_id, dh, offs, flt).await;
			});
		}
	}
}

async fn handle_download_bi(
	mut quic_send: iroh::endpoint::SendStream,
	mut quic_recv: iroh::endpoint::RecvStream,
	remote_node_id: EndpointId,
	handler: Arc<DownloadProtocolHandler>,
	recorded_offsets: Arc<StdMutex<Vec<u64>>>,
	fault: Arc<RwLock<PeerFaultConfig>>,
) {
	let Ok(req) = read_frame::<_, DownloadRequest>(&mut quic_recv, MAX_REQUEST_FRAME).await else {
		return;
	};
	let is_manifest_req = matches!(&req, DownloadRequest::OpenManifest { .. });
	let is_stream_req = matches!(&req, DownloadRequest::FetchRangeStream { .. });
	if let DownloadRequest::FetchRangeStream { offset, .. } = &req {
		recorded_offsets.lock().unwrap().push(*offset);
	}

	let flt = fault.read().await.clone();
	if is_manifest_req {
		if let Some((reached, release, remaining)) = &flt.hold_first_manifest {
			let fire = remaining
				.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
					if v > 0 {
						Some(v - 1)
					} else {
						None
					}
				})
				.is_ok();
			if fire {
				reached.set();
				release.wait("hold_first_manifest release").await;
			}
		}
	}
	if is_stream_req {
		if let Some((reached, release, remaining)) = &flt.hold_next_stream {
			let fire = remaining
				.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
					if v > 0 {
						Some(v - 1)
					} else {
						None
					}
				})
				.is_ok();
			if fire {
				reached.set();
				release.wait("hold_next_stream release").await;
			}
		}
	}

	let (mut client_to_handler, handler_recv) = tokio::io::duplex(256 * 1024);
	let (handler_send, mut handler_to_client) = tokio::io::duplex(512 * 1024);

	let write_req = tokio::spawn(async move {
		let _ = write_frame(&mut client_to_handler, &req).await;
		drop(client_to_handler);
	});
	let run_handler = tokio::spawn(async move {
		let _ = handler
			.handle_stream(
				Box::new(handler_send),
				Box::new(handler_recv),
				remote_node_id,
			)
			.await;
	});

	let Ok(mut resp) =
		read_frame::<_, DownloadResponse>(&mut handler_to_client, MAX_RESPONSE_FRAME).await
	else {
		let _ = run_handler.await;
		let _ = write_req.await;
		return;
	};
	if flt.tamper_manifest_checksum {
		if let DownloadResponse::Manifest(ref mut m) = resp {
			m.blake3_full[0] ^= 0xFF;
		}
	}
	let stream_started = matches!(resp, DownloadResponse::StreamHeader { .. });
	if write_frame(&mut quic_send, &resp).await.is_err() {
		let _ = run_handler.await;
		let _ = write_req.await;
		return;
	}

	if is_stream_req && stream_started {
		let mut chunk_count = 0usize;
		while let Ok(mut frame) =
			read_frame::<_, DownloadStreamFrame>(&mut handler_to_client, MAX_RESPONSE_FRAME).await
		{
			if let DownloadStreamFrame::EndOfStream {
				ref mut expected_blake3,
				..
			} = frame
			{
				if flt.zero_eos_checksum {
					*expected_blake3 = [0u8; 32];
				} else if flt.tamper_eos_checksum {
					expected_blake3[0] ^= 0xFF;
				}
			}

			let is_chunk = matches!(frame, DownloadStreamFrame::Chunk { .. });
			if write_frame(&mut quic_send, &frame).await.is_err() {
				break;
			}
			if is_chunk {
				chunk_count += 1;
				if let Some(ref gate) = flt.gate_on_stream {
					if chunk_count == gate.stall_after_chunks {
						let should_fire = gate
							.remaining_triggers
							.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
								if v > 0 {
									Some(v - 1)
								} else {
									None
								}
							})
							.is_ok();
						if should_fire {
							if let Some(ref pre_drop) = gate.wait_before_drop {
								pre_drop.wait("wait_before_drop").await;
							}
							gate.stalled.set();
							if gate.drop_stream_instead_of_wait {
								let _ = quic_send.reset(99u32.into());
								break;
							}
							gate.release.wait("stream gate release").await;
						}
					}
				}
			}
		}
	}

	let _ = quic_send.finish();
	let _ = run_handler.await;
	let _ = write_req.await;
}

struct ReceiverNode {
	_dir: TempDir,
	data_dir: PathBuf,
	dest_dir: PathBuf,
	library_dir: PathBuf,
	core: Option<Core>,
	library_id: Uuid,
}

impl ReceiverNode {
	async fn start(relay_url: &RelayUrl) -> Self {
		let dir = TempDir::new().expect("receiver tempdir");
		let data_dir = dir.path().join("core_data");
		let dest_dir = dir.path().join("downloads");
		std::fs::create_dir_all(&data_dir).unwrap();
		std::fs::create_dir_all(&dest_dir).unwrap();

		let core = init_receiver_core(&data_dir, relay_url).await;
		let lib = core
			.libraries
			.create_library("TestLib".to_string(), None, core.context.clone())
			.await
			.expect("create library");
		let library_id = lib.id();
		let library_dir = lib.path().to_path_buf();

		Self {
			_dir: dir,
			data_dir,
			dest_dir,
			library_dir,
			core: Some(core),
			library_id,
		}
	}

	fn core(&self) -> &Core {
		self.core.as_ref().expect("core running")
	}

	fn slug(&self) -> String {
		let id = self.core().device.device_id().expect("device id");
		self.core()
			.device
			.get_device_slug(id)
			.expect("receiver device slug")
	}

	async fn library(&self) -> Arc<sd_core::library::Library> {
		self.core()
			.libraries
			.get_library(self.library_id)
			.await
			.expect("library exists")
	}

	fn jobs_db_path(&self) -> PathBuf {
		self.library_dir.join("jobs.db")
	}

	async fn shutdown_core(&mut self) {
		if let Some(core) = self.core.take() {
			let _ = core.shutdown().await;
		}
	}

	async fn simulate_crash_restart(&mut self, relay_url: &RelayUrl, interrupted_job_id: Uuid) {
		self.shutdown_core().await;
		// Restore DB row to `running` without terminal markers as left by SIGKILL.
		let db = init_database(&self.jobs_db_path())
			.await
			.expect("open jobs db");
		let res = db
			.execute(Statement::from_sql_and_values(
				DatabaseBackend::Sqlite,
				"UPDATE jobs SET status = 'running', completed_at = NULL, error_message = NULL WHERE id = ?",
				vec![interrupted_job_id.to_string().into()],
			))
			.await
			.expect("reset crashed job row to running");
		assert_eq!(
			res.rows_affected(),
			1,
			"expected existing job row in {}",
			self.jobs_db_path().display()
		);
		drop(db);

		let core = init_receiver_core(&self.data_dir, relay_url).await;
		if core.libraries.get_library(self.library_id).await.is_none() {
			core.libraries
				.open_library(&self.library_dir, core.context.clone())
				.await
				.expect("open library on restart");
		}
		self.core = Some(core);
	}
}

async fn init_receiver_core(data_dir: &Path, relay_url: &RelayUrl) -> Core {
	std::env::set_var(RELAY_URL_ENV, relay_url.to_string());
	std::env::set_var(DISABLE_MDNS_ENV, "1");
	let cfg = AppConfig::load_or_create(&data_dir.to_path_buf()).unwrap();
	let mut core = Core::new_with_config(data_dir.to_path_buf(), Some(cfg), None)
		.await
		.expect("init receiver Core");
	core.init_networking().await.expect("init networking");
	if let Some(net) = core.services.networking.as_ref() {
		if let Some(ep) = net.endpoint() {
			ep.online().await;
		}
	}
	core
}

async fn dispatch_remote_pull(
	receiver: &ReceiverNode,
	sender: &TestRemotePeer,
	remote_path: &Path,
	dest_path: &Path,
	conflict_resolution: Option<FileConflictResolution>,
) -> Uuid {
	let lib = receiver.library().await;
	let src = SdPath::Physical {
		device_slug: sender.device_slug.clone(),
		path: remote_path.to_path_buf(),
	};
	let dst = SdPath::Physical {
		device_slug: receiver.slug(),
		path: dest_path.to_path_buf(),
	};
	let options = CopyOptions {
		overwrite: matches!(conflict_resolution, Some(FileConflictResolution::Overwrite)),
		verify_checksum: false,
		preserve_timestamps: true,
		delete_after_copy: false,
		move_mode: None,
		copy_method: Default::default(),
		conflict_resolution,
	};
	let job = FileCopyJob::from_paths(vec![src], dst).with_options(options);
	let handle = lib
		.jobs()
		.dispatch(job)
		.await
		.expect("dispatch FileCopyJob");
	handle.id().0
}

async fn dispatch_observed_pull(
	receiver: &ReceiverNode,
	sender: &TestRemotePeer,
	remote_path: &Path,
	dest_path: &Path,
	conflict_resolution: Option<FileConflictResolution>,
	recorder: Arc<HookRecorder>,
) -> Uuid {
	let manifest_reached = Signal::new();
	let manifest_release = Signal::new();
	{
		let mut flt = sender.fault.write().await;
		flt.hold_first_manifest = Some((
			manifest_reached.clone(),
			manifest_release.clone(),
			Arc::new(AtomicUsize::new(1)),
		));
	}
	let job_id = dispatch_remote_pull(
		receiver,
		sender,
		remote_path,
		dest_path,
		conflict_resolution,
	)
	.await;
	register_download_observer(job_id, recorder);
	manifest_reached.wait("OpenManifest reached peer").await;
	manifest_release.set();
	job_id
}

async fn wait_job_terminal(receiver: &ReceiverNode, job_id: Uuid, timeout: Duration) -> JobInfo {
	let lib = receiver.library().await;
	let deadline = tokio::time::Instant::now() + timeout;
	loop {
		if let Some(info) = lib.jobs().get_job_info(job_id.into()).await.ok().flatten() {
			if matches!(
				info.status,
				JobStatus::Completed | JobStatus::Failed | JobStatus::Cancelled
			) {
				return info;
			}
		}
		if tokio::time::Instant::now() >= deadline {
			let cur = lib.jobs().get_job_info(job_id.into()).await.ok().flatten();
			panic!("timed out waiting for job {job_id} terminal status; last={cur:?}");
		}
		tokio::time::sleep(Duration::from_millis(25)).await;
	}
}

async fn wait_job_status(
	receiver: &ReceiverNode,
	job_id: Uuid,
	want: JobStatus,
	timeout: Duration,
) -> JobInfo {
	let lib = receiver.library().await;
	let deadline = tokio::time::Instant::now() + timeout;
	loop {
		if let Some(info) = lib.jobs().get_job_info(job_id.into()).await.ok().flatten() {
			if info.status == want {
				return info;
			}
		}
		if tokio::time::Instant::now() >= deadline {
			let cur = lib.jobs().get_job_info(job_id.into()).await.ok().flatten();
			panic!("timed out waiting for job {job_id} status {want:?}; last={cur:?}");
		}
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
}

async fn read_checkpoint(jobs_db_path: &Path, job_id: Uuid) -> Option<FileCopyDownloadCheckpoints> {
	let db = init_database(jobs_db_path)
		.await
		.expect("read_checkpoint init_database");
	let model = checkpoint_entity::Entity::find_by_id(job_id.to_string())
		.one(&db)
		.await
		.expect("read_checkpoint query")?;
	Some(
		rmp_serde::from_slice::<FileCopyDownloadCheckpoints>(&model.checkpoint_data)
			.expect("decode FileCopyDownloadCheckpoints"),
	)
}

async fn write_checkpoint(jobs_db_path: &Path, job_id: Uuid, cp: &FileCopyDownloadCheckpoints) {
	let db = init_database(jobs_db_path).await.expect("open jobs db");
	let raw = rmp_serde::to_vec(cp).expect("encode checkpoint");
	if let Some(existing) = checkpoint_entity::Entity::find_by_id(job_id.to_string())
		.one(&db)
		.await
		.expect("find checkpoint")
	{
		let mut am: checkpoint_entity::ActiveModel = existing.into();
		am.checkpoint_data = Set(raw);
		am.created_at = Set(chrono::Utc::now());
		am.update(&db).await.expect("update checkpoint");
	} else {
		let am = checkpoint_entity::ActiveModel {
			job_id: Set(job_id.to_string()),
			checkpoint_data: Set(raw),
			created_at: Set(chrono::Utc::now()),
		};
		am.insert(&db).await.expect("insert checkpoint");
	}
}

fn deterministic_bytes(len: usize, seed: u8) -> Vec<u8> {
	let mut out = vec![0u8; len];
	for (i, b) in out.iter_mut().enumerate() {
		*b = seed.wrapping_add(((i * 31) ^ (i >> 7)) as u8);
	}
	out
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AbortTarget {
	ManifestBound,
	ChunkPersistedMin,
	BeforeAtomicCommit,
	AfterAtomicCommitBeforeCleanup,
}

#[derive(Clone)]
struct HookRecorder {
	chunk_persisted_signal: Signal,
	manifest_bound_signal: Signal,
	min_chunk_bytes: u64,
	abort_on: Arc<StdMutex<Option<AbortTarget>>>,
	on_manifest_bound: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl HookRecorder {
	fn new(min_chunk_bytes: u64) -> Self {
		Self {
			chunk_persisted_signal: Signal::new(),
			manifest_bound_signal: Signal::new(),
			min_chunk_bytes,
			abort_on: Arc::new(StdMutex::new(None)),
			on_manifest_bound: None,
		}
	}
}

impl DownloadObserver for HookRecorder {
	fn on_event(&self, event: DownloadLifecycleHook) -> HookAction {
		match event {
			DownloadLifecycleHook::ManifestBound { .. } => {
				if let Some(ref cb) = self.on_manifest_bound {
					cb();
				}
				self.manifest_bound_signal.set();
				let should_abort = {
					let mut g = self.abort_on.lock().unwrap();
					if *g == Some(AbortTarget::ManifestBound) {
						*g = None;
						true
					} else {
						false
					}
				};
				if should_abort {
					return HookAction::AbortProcessSimulated;
				}
			}
			DownloadLifecycleHook::ChunkPersisted { verified_bytes, .. } => {
				if verified_bytes >= self.min_chunk_bytes {
					self.chunk_persisted_signal.set();
					let should_abort = {
						let mut g = self.abort_on.lock().unwrap();
						if *g == Some(AbortTarget::ChunkPersistedMin) {
							*g = None;
							true
						} else {
							false
						}
					};
					if should_abort {
						return HookAction::AbortProcessSimulated;
					}
				}
			}
			DownloadLifecycleHook::BeforeAtomicCommit { .. } => {
				let should_abort = {
					let mut g = self.abort_on.lock().unwrap();
					if *g == Some(AbortTarget::BeforeAtomicCommit) {
						*g = None;
						true
					} else {
						false
					}
				};
				if should_abort {
					return HookAction::AbortProcessSimulated;
				}
			}
			DownloadLifecycleHook::AfterAtomicCommitBeforeCleanup { .. } => {
				let should_abort = {
					let mut g = self.abort_on.lock().unwrap();
					if *g == Some(AbortTarget::AfterAtomicCommitBeforeCleanup) {
						*g = None;
						true
					} else {
						false
					}
				};
				if should_abort {
					return HookAction::AbortProcessSimulated;
				}
			}
		}
		HookAction::Continue
	}
}

#[tokio::test]
async fn t01_t02_t03_t04_verified_normal_zero_and_large_downloads() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t1",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	// Test 2: normal verified remote download
	let normal_data = deterministic_bytes(600 * 1024, 0x11);
	let normal_src = sender.write_file("normal.bin", &normal_data);
	let normal_dest = receiver.dest_dir.join("normal.bin");
	let job_normal =
		dispatch_remote_pull(&receiver, &sender, &normal_src, &normal_dest, None).await;
	let info = wait_job_terminal(&receiver, job_normal, Duration::from_secs(20)).await;
	assert_eq!(info.status, JobStatus::Completed);
	assert!((info.progress - 1.0).abs() < 1e-4);
	assert!(info.error_message.is_none());
	assert_eq!(std::fs::read(&normal_dest).unwrap(), normal_data);
	assert!(!staging_partial_path(&normal_dest, job_normal, 0).exists());
	assert!(read_checkpoint(&receiver.jobs_db_path(), job_normal)
		.await
		.is_none());

	// Test 3: zero-length file download
	let zero_src = sender.write_file("empty.bin", b"");
	let zero_dest = receiver.dest_dir.join("empty.bin");
	let job_zero = dispatch_remote_pull(&receiver, &sender, &zero_src, &zero_dest, None).await;
	let info_zero = wait_job_terminal(&receiver, job_zero, Duration::from_secs(15)).await;
	assert_eq!(info_zero.status, JobStatus::Completed);
	assert_eq!(std::fs::read(&zero_dest).unwrap(), b"");
	assert!(!staging_partial_path(&zero_dest, job_zero, 0).exists());

	// Test 4: large multi-MiB file download spanning several 1 MiB checkpoints
	let large_data = deterministic_bytes(5 * 1024 * 1024 + 137, 0x37);
	let large_src = sender.write_file("large.bin", &large_data);
	let large_dest = receiver.dest_dir.join("large.bin");
	let job_large = dispatch_remote_pull(&receiver, &sender, &large_src, &large_dest, None).await;
	let info_large = wait_job_terminal(&receiver, job_large, Duration::from_secs(30)).await;
	assert_eq!(info_large.status, JobStatus::Completed);
	assert_eq!(
		blake3::hash(&std::fs::read(&large_dest).unwrap()),
		blake3::hash(&large_data)
	);
	assert!(!staging_partial_path(&large_dest, job_large, 0).exists());

	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t01_interrupted_resumable_pull_never_reports_false_success() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t1b",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	let data = deterministic_bytes(4 * 1024 * 1024, 0x19);
	let src = sender.write_file("interrupted.bin", &data);
	let dest = receiver.dest_dir.join("interrupted.bin");

	let recorder = Arc::new(HookRecorder::new(1024 * 1024));
	*recorder.abort_on.lock().unwrap() = Some(AbortTarget::ChunkPersistedMin);
	let job_id =
		dispatch_observed_pull(&receiver, &sender, &src, &dest, None, recorder.clone()).await;

	let info = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
	assert_ne!(
		info.status,
		JobStatus::Completed,
		"aborted resumable pull must never report Completed"
	);
	assert_eq!(info.status, JobStatus::Failed);
	assert!(info.error_message.is_some());
	assert!(
		!dest.exists(),
		"partial download must not publish destination"
	);

	unregister_download_observer(job_id);
	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t05_network_interruption_resumes_from_nonzero_offset() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t5",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	let data = deterministic_bytes(4 * 1024 * 1024, 0x55);
	let src = sender.write_file("netdrop.bin", &data);
	let dest = receiver.dest_dir.join("netdrop.bin");

	let recorder = Arc::new(HookRecorder::new(1024 * 1024));
	let persisted = recorder.chunk_persisted_signal.clone();
	let stalled = Signal::new();
	{
		let mut f = sender.fault.write().await;
		f.gate_on_stream = Some(StreamGate {
			stall_after_chunks: 6,
			drop_stream_instead_of_wait: true,
			wait_before_drop: Some(persisted),
			remaining_triggers: Arc::new(AtomicUsize::new(1)),
			stalled: stalled.clone(),
			release: Signal::new(),
		});
	}

	let job_id = dispatch_observed_pull(&receiver, &sender, &src, &dest, None, recorder).await;
	stalled.wait("first stream reached stall chunk").await;
	let info = wait_job_terminal(&receiver, job_id, Duration::from_secs(30)).await;
	assert_eq!(info.status, JobStatus::Completed);
	assert_eq!(
		blake3::hash(&std::fs::read(&dest).unwrap()),
		blake3::hash(&data)
	);

	let offsets = sender.offsets();
	assert!(
		offsets.len() >= 2,
		"expected initial + resumed stream attempts, got {offsets:?}"
	);
	assert_eq!(offsets[0], 0);
	assert!(
		offsets[1] >= 1024 * 1024,
		"resumed attempt must start at verified nonzero offset >= 1 MiB, got {offsets:?}"
	);
	assert!(!staging_partial_path(&dest, job_id, 0).exists());

	unregister_download_observer(job_id);
	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t06_t18_explicit_pause_and_resume_preserves_progress_and_staging() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t6",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	let data = deterministic_bytes(4 * 1024 * 1024, 0x66);
	let src = sender.write_file("pause.bin", &data);
	let dest = receiver.dest_dir.join("pause.bin");

	let stalled = Signal::new();
	let release = Signal::new();
	{
		let mut f = sender.fault.write().await;
		f.gate_on_stream = Some(StreamGate {
			stall_after_chunks: 5,
			drop_stream_instead_of_wait: false,
			wait_before_drop: None,
			remaining_triggers: Arc::new(AtomicUsize::new(1)),
			stalled: stalled.clone(),
			release: release.clone(),
		});
	}

	let recorder = Arc::new(HookRecorder::new(1024 * 1024));
	let persisted = recorder.chunk_persisted_signal.clone();
	let job_id = dispatch_observed_pull(&receiver, &sender, &src, &dest, None, recorder).await;

	persisted.wait("checkpoint persisted").await;
	stalled.wait("stream stalled before completion").await;

	let lib = receiver.library().await;
	let t0 = tokio::time::Instant::now();
	lib.jobs()
		.pause_job(job_id.into())
		.await
		.expect("pause job");
	let paused_info =
		wait_job_status(&receiver, job_id, JobStatus::Paused, Duration::from_secs(5)).await;
	assert!(t0.elapsed() < Duration::from_secs(5));
	assert!(
		paused_info.progress > 0.0,
		"paused job must retain non-zero progress, got {}",
		paused_info.progress
	);

	let partial = staging_partial_path(&dest, job_id, 0);
	assert!(
		partial.exists(),
		"paused download must keep .sdpart staging"
	);
	assert!(!dest.exists(), "destination must not exist while paused");

	let cp = read_checkpoint(&receiver.jobs_db_path(), job_id)
		.await
		.expect("checkpoint stored on pause");
	let entry = cp.entries.get(&0).expect("entry 0");
	assert!(entry.verified_bytes >= 1024 * 1024);
	assert_eq!(entry.state, DownloadStageState::Downloading);

	release.set();
	lib.jobs()
		.resume_job(job_id.into())
		.await
		.expect("resume job");
	let final_info = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
	assert_eq!(final_info.status, JobStatus::Completed);
	assert!((final_info.progress - 1.0).abs() < 1e-4);
	assert_eq!(std::fs::read(&dest).unwrap(), data);
	assert!(!partial.exists());

	let offsets = sender.offsets();
	assert_eq!(offsets.len(), 2);
	assert_eq!(offsets[0], 0);
	assert!(offsets[1] >= 1024 * 1024);

	unregister_download_observer(job_id);
	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t07_t18_forced_receiver_termination_and_restart_resumes_nonzero() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t7",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	let data = deterministic_bytes(5 * 1024 * 1024, 0x77);
	let src = sender.write_file("crash.bin", &data);
	let dest = receiver.dest_dir.join("crash.bin");

	let recorder = Arc::new(HookRecorder::new(2 * 1024 * 1024));
	*recorder.abort_on.lock().unwrap() = Some(AbortTarget::ChunkPersistedMin);
	let job_id = dispatch_observed_pull(&receiver, &sender, &src, &dest, None, recorder).await;

	let aborted_info = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
	assert_eq!(aborted_info.status, JobStatus::Failed);
	let partial = staging_partial_path(&dest, job_id, 0);
	assert!(partial.exists());
	let cp = read_checkpoint(&receiver.jobs_db_path(), job_id)
		.await
		.expect("checkpoint persisted before simulated crash");
	assert!(cp.entries.get(&0).unwrap().verified_bytes >= 2 * 1024 * 1024);

	unregister_download_observer(job_id);
	sender.clear_offsets();

	// Hold FetchRangeStream on restart so we can inspect nonzero progress right when resumed job dials peer.
	let hold_reached = Signal::new();
	let hold_release = Signal::new();
	{
		let mut flt = sender.fault.write().await;
		flt.hold_next_stream = Some((
			hold_reached.clone(),
			hold_release.clone(),
			Arc::new(AtomicUsize::new(1)),
		));
	}

	receiver.simulate_crash_restart(&relay.url, job_id).await;
	hold_reached.wait("restarted receiver contacted peer").await;

	let lib = receiver.library().await;
	let resumed_info = lib
		.jobs()
		.get_job_info(job_id.into())
		.await
		.expect("get_job_info")
		.expect("job present after restart");
	assert!(
		resumed_info.progress > 0.2,
		"restarted job must preserve non-zero persisted progress instead of resetting to 0.0, got {}",
		resumed_info.progress
	);

	hold_release.set();
	let final_info = wait_job_terminal(&receiver, job_id, Duration::from_secs(30)).await;
	assert_eq!(final_info.status, JobStatus::Completed);
	assert!((final_info.progress - 1.0).abs() < 1e-4);
	assert_eq!(
		blake3::hash(&std::fs::read(&dest).unwrap()),
		blake3::hash(&data)
	);
	assert!(!partial.exists());

	let offsets = sender.offsets();
	assert_eq!(offsets.len(), 1);
	assert!(
		offsets[0] >= 2 * 1024 * 1024,
		"restarted pull must resume from >= 2 MiB, got {offsets:?}"
	);

	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t19_resumed_download_survives_delayed_peer_availability() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t19",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	let data = deterministic_bytes(5 * 1024 * 1024, 0xC7);
	let src = sender.write_file("delayed_peer.bin", &data);
	let dest = receiver.dest_dir.join("delayed_peer.bin");

	let recorder = Arc::new(HookRecorder::new(2 * 1024 * 1024));
	*recorder.abort_on.lock().unwrap() = Some(AbortTarget::ChunkPersistedMin);
	let job_id = dispatch_observed_pull(&receiver, &sender, &src, &dest, None, recorder).await;
	let aborted = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
	assert_eq!(aborted.status, JobStatus::Failed);
	let partial = staging_partial_path(&dest, job_id, 0);
	assert!(partial.exists());
	unregister_download_observer(job_id);

	// The peer stays away across the receiver restart, past the old
	// single-retry window, then returns with the durable partial intact.
	sender.stop().await;
	receiver.simulate_crash_restart(&relay.url, job_id).await;
	tokio::time::sleep(Duration::from_secs(15)).await;

	let lib = receiver.library().await;
	let waiting = lib
		.jobs()
		.get_job_info(job_id.into())
		.await
		.expect("get_job_info")
		.expect("resumed job present");
	assert!(
		!waiting.status.is_terminal(),
		"resumed job must keep retrying while the peer is temporarily unavailable, got {:?}",
		waiting.status
	);
	assert!(
		read_checkpoint(&receiver.jobs_db_path(), job_id)
			.await
			.is_some(),
		"checkpoint must survive while the job waits for its peer"
	);

	sender
		.start(relay.url.clone(), PeerProtocolMode::ResumableDownload)
		.await;
	let final_info = wait_job_terminal(&receiver, job_id, Duration::from_secs(90)).await;
	assert_eq!(final_info.status, JobStatus::Completed);
	assert_eq!(
		blake3::hash(&std::fs::read(&dest).unwrap()),
		blake3::hash(&data)
	);
	assert!(!partial.exists());
	assert!(
		sender
			.offsets()
			.iter()
			.any(|offset| *offset >= 2 * 1024 * 1024),
		"resumed transfer must continue from the durable partial, got {:?}",
		sender.offsets()
	);

	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t20_cancel_while_waiting_for_unavailable_peer() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t20",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	let data = deterministic_bytes(5 * 1024 * 1024, 0xD3);
	let src = sender.write_file("cancel_wait.bin", &data);
	let dest = receiver.dest_dir.join("cancel_wait.bin");

	let recorder = Arc::new(HookRecorder::new(2 * 1024 * 1024));
	*recorder.abort_on.lock().unwrap() = Some(AbortTarget::ChunkPersistedMin);
	let job_id = dispatch_observed_pull(&receiver, &sender, &src, &dest, None, recorder).await;
	let aborted = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
	assert_eq!(aborted.status, JobStatus::Failed);
	let partial = staging_partial_path(&dest, job_id, 0);
	assert!(partial.exists());
	unregister_download_observer(job_id);

	sender.stop().await;
	receiver.simulate_crash_restart(&relay.url, job_id).await;
	wait_job_status(
		&receiver,
		job_id,
		JobStatus::Running,
		Duration::from_secs(10),
	)
	.await;

	// Let the first dial fail so cancellation lands while the resumed job is
	// waiting to retry an unavailable peer.
	tokio::time::sleep(Duration::from_secs(6)).await;
	let lib = receiver.library().await;
	let waiting = lib
		.jobs()
		.get_job_info(job_id.into())
		.await
		.expect("get_job_info")
		.expect("resumed job present");
	assert!(
		!waiting.status.is_terminal(),
		"job must still be waiting for the peer, got {:?}",
		waiting.status
	);
	assert!(partial.exists());

	lib.jobs()
		.cancel_job(job_id.into())
		.await
		.expect("cancel waiting job");
	let cancelled = wait_job_status(
		&receiver,
		job_id,
		JobStatus::Cancelled,
		Duration::from_secs(5),
	)
	.await;
	assert_eq!(cancelled.status, JobStatus::Cancelled);
	assert!(
		!dest.exists(),
		"cancelled pull must not publish destination"
	);
	assert!(
		!partial.exists(),
		"cancellation while waiting must remove .sdpart staging"
	);
	assert!(
		read_checkpoint(&receiver.jobs_db_path(), job_id)
			.await
			.is_none(),
		"cancellation while waiting must delete the checkpoint"
	);

	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t08_corrupted_truncated_oversized_and_mismatched_partial_recovery() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t8",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	let data = deterministic_bytes(3 * 1024 * 1024, 0x88);
	let src = sender.write_file("repair.bin", &data);

	// Subcase A: corrupt prefix bytes in .sdpart -> resets to offset 0 and finishes intact
	{
		let dest = receiver.dest_dir.join("repair_corrupt.bin");
		let recorder = Arc::new(HookRecorder::new(1024 * 1024));
		*recorder.abort_on.lock().unwrap() = Some(AbortTarget::ChunkPersistedMin);
		let job_id = dispatch_observed_pull(&receiver, &sender, &src, &dest, None, recorder).await;
		let _ = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
		unregister_download_observer(job_id);

		let partial = staging_partial_path(&dest, job_id, 0);
		let mut bytes = std::fs::read(&partial).unwrap();
		bytes[42] ^= 0xFF;
		std::fs::write(&partial, bytes).unwrap();

		sender.clear_offsets();
		receiver.simulate_crash_restart(&relay.url, job_id).await;
		let info = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
		assert_eq!(info.status, JobStatus::Completed);
		assert_eq!(sender.offsets().first().copied(), Some(0));
		assert_eq!(
			blake3::hash(&std::fs::read(&dest).unwrap()),
			blake3::hash(&data)
		);
	}

	// Subcase B: truncated .sdpart below verified_bytes -> resets to 0 and finishes intact
	{
		let dest = receiver.dest_dir.join("repair_trunc.bin");
		let recorder = Arc::new(HookRecorder::new(1024 * 1024));
		*recorder.abort_on.lock().unwrap() = Some(AbortTarget::ChunkPersistedMin);
		let job_id = dispatch_observed_pull(&receiver, &sender, &src, &dest, None, recorder).await;
		let _ = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
		unregister_download_observer(job_id);

		let partial = staging_partial_path(&dest, job_id, 0);
		let f = std::fs::OpenOptions::new()
			.write(true)
			.open(&partial)
			.unwrap();
		f.set_len(512 * 1024).unwrap();

		sender.clear_offsets();
		receiver.simulate_crash_restart(&relay.url, job_id).await;
		let info = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
		assert_eq!(info.status, JobStatus::Completed);
		assert_eq!(sender.offsets().first().copied(), Some(0));
		assert_eq!(
			blake3::hash(&std::fs::read(&dest).unwrap()),
			blake3::hash(&data)
		);
	}

	// Subcase C: oversized trailing garbage beyond verified_bytes -> truncates tail & resumes nonzero!
	{
		let dest = receiver.dest_dir.join("repair_oversized.bin");
		let recorder = Arc::new(HookRecorder::new(1024 * 1024));
		*recorder.abort_on.lock().unwrap() = Some(AbortTarget::ChunkPersistedMin);
		let job_id = dispatch_observed_pull(&receiver, &sender, &src, &dest, None, recorder).await;
		let _ = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
		unregister_download_observer(job_id);

		let cp = read_checkpoint(&receiver.jobs_db_path(), job_id)
			.await
			.unwrap();
		let verified = cp.entries.get(&0).unwrap().verified_bytes;
		let partial = staging_partial_path(&dest, job_id, 0);
		let mut bytes = std::fs::read(&partial).unwrap();
		bytes.truncate(verified as usize);
		bytes.extend_from_slice(&vec![0xAA; 128 * 1024]);
		std::fs::write(&partial, bytes).unwrap();

		sender.clear_offsets();
		receiver.simulate_crash_restart(&relay.url, job_id).await;
		let info = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
		assert_eq!(info.status, JobStatus::Completed);
		assert!(
			sender.offsets().first().copied().unwrap_or(0) >= verified,
			"valid prefix with oversized uncommitted tail should resume from {verified}, got {:?}",
			sender.offsets()
		);
		assert_eq!(
			blake3::hash(&std::fs::read(&dest).unwrap()),
			blake3::hash(&data)
		);
	}

	// Subcase D: mismatched checkpoint binding (different job_id/destination in checkpoint) -> resets cleanly
	{
		let dest = receiver.dest_dir.join("repair_mismatch.bin");
		let recorder = Arc::new(HookRecorder::new(1024 * 1024));
		*recorder.abort_on.lock().unwrap() = Some(AbortTarget::ChunkPersistedMin);
		let job_id = dispatch_observed_pull(&receiver, &sender, &src, &dest, None, recorder).await;
		let _ = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
		unregister_download_observer(job_id);

		receiver.shutdown_core().await;
		let mut cp = read_checkpoint(&receiver.jobs_db_path(), job_id)
			.await
			.unwrap();
		let wrong_dest = receiver.dest_dir.join("other_dest.bin");
		if let Some(entry) = cp.entries.get_mut(&0) {
			entry.destination_path = wrong_dest.clone();
		}
		write_checkpoint(&receiver.jobs_db_path(), job_id, &cp).await;
		let reloaded = read_checkpoint(&receiver.jobs_db_path(), job_id)
			.await
			.unwrap();
		assert_eq!(
			reloaded.entries.get(&0).unwrap().destination_path,
			wrong_dest
		);

		sender.clear_offsets();
		receiver.simulate_crash_restart(&relay.url, job_id).await;
		let info = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
		assert_eq!(info.status, JobStatus::Completed);
		assert_eq!(sender.offsets().first().copied(), Some(0));
		assert_eq!(
			blake3::hash(&std::fs::read(&dest).unwrap()),
			blake3::hash(&data)
		);
	}

	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t09_source_replacement_between_attempts_fails_without_mixed_bytes() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t9",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	let v1 = deterministic_bytes(3 * 1024 * 1024, 0x91);
	let v2 = deterministic_bytes(3 * 1024 * 1024, 0x92);
	let src = sender.write_file("replaceable.bin", &v1);
	let dest = receiver.dest_dir.join("replaceable.bin");
	std::fs::write(&dest, b"preexisting-user-content").unwrap();

	let recorder = Arc::new(HookRecorder::new(1024 * 1024));
	*recorder.abort_on.lock().unwrap() = Some(AbortTarget::ChunkPersistedMin);
	let job_id = dispatch_observed_pull(
		&receiver,
		&sender,
		&src,
		&dest,
		Some(FileConflictResolution::Overwrite),
		recorder,
	)
	.await;
	let _ = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
	unregister_download_observer(job_id);

	let partial = staging_partial_path(&dest, job_id, 0);
	assert!(partial.exists());

	// Replace source file atomically on sender with V2.
	let tmp_v2 = sender.source_dir.join("replaceable.bin.tmp");
	std::fs::write(&tmp_v2, &v2).unwrap();
	std::fs::rename(&tmp_v2, &src).unwrap();

	receiver.simulate_crash_restart(&relay.url, job_id).await;
	let failed_info = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
	assert_eq!(failed_info.status, JobStatus::Failed);
	assert!(failed_info.error_message.is_some());
	assert!(
		!partial.exists(),
		"obsolete V1 staging file must be deleted on SourceChanged"
	);
	assert_eq!(
		std::fs::read(&dest).unwrap(),
		b"preexisting-user-content",
		"pre-existing destination must survive failed source-replacement resume"
	);

	// Fresh download succeeds cleanly with V2.
	let fresh_job = dispatch_remote_pull(
		&receiver,
		&sender,
		&src,
		&dest,
		Some(FileConflictResolution::Overwrite),
	)
	.await;
	let ok_info = wait_job_terminal(&receiver, fresh_job, Duration::from_secs(20)).await;
	assert_eq!(ok_info.status, JobStatus::Completed);
	assert_eq!(
		blake3::hash(&std::fs::read(&dest).unwrap()),
		blake3::hash(&v2)
	);

	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t10_concurrent_in_place_source_modification_aborts_cleanly() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t10",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	let orig = deterministic_bytes(2 * 1024 * 1024, 0xA0);
	let src = sender.write_file("inplace.bin", &orig);
	let orig_mtime = std::fs::metadata(&src).unwrap().modified().unwrap();
	let dest = receiver.dest_dir.join("inplace.bin");

	let src_clone = src.clone();
	let recorder = Arc::new(HookRecorder {
		chunk_persisted_signal: Signal::new(),
		manifest_bound_signal: Signal::new(),
		min_chunk_bytes: u64::MAX,
		abort_on: Arc::new(StdMutex::new(None)),
		on_manifest_bound: Some(Arc::new(move || {
			// Rewrite trailing bytes in place while keeping identical file length and mtime.
			use std::io::{Seek, SeekFrom, Write};
			let mut f = std::fs::OpenOptions::new()
				.write(true)
				.open(&src_clone)
				.unwrap();
			f.seek(SeekFrom::Start(512 * 1024)).unwrap();
			let patch = vec![0xEE; 64 * 1024];
			f.write_all(&patch).unwrap();
			f.sync_all().unwrap();
			let _ = f.set_modified(orig_mtime);
		})),
	});

	let job_id = dispatch_observed_pull(&receiver, &sender, &src, &dest, None, recorder).await;
	let info = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
	assert_eq!(info.status, JobStatus::Failed);
	assert!(
		!dest.exists(),
		"in-place mutated file must never be published"
	);

	unregister_download_observer(job_id);
	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t11_t13_missing_or_incorrect_checksum_preserves_existing_destination() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t11",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	let data = deterministic_bytes(512 * 1024, 0xB1);
	let src = sender.write_file("checksum_bad.bin", &data);
	let dest = receiver.dest_dir.join("existing.bin");
	std::fs::write(&dest, b"keep-my-existing-file-safe").unwrap();

	// Subcase A: tampered EndOfStream checksum
	sender.fault.write().await.tamper_eos_checksum = true;
	let job1 = dispatch_remote_pull(
		&receiver,
		&sender,
		&src,
		&dest,
		Some(FileConflictResolution::Overwrite),
	)
	.await;
	let info1 = wait_job_terminal(&receiver, job1, Duration::from_secs(20)).await;
	assert_eq!(info1.status, JobStatus::Failed);
	assert_eq!(std::fs::read(&dest).unwrap(), b"keep-my-existing-file-safe");

	// Subcase B: missing/zero EndOfStream checksum
	{
		let mut f = sender.fault.write().await;
		f.tamper_eos_checksum = false;
		f.zero_eos_checksum = true;
	}
	let job2 = dispatch_remote_pull(
		&receiver,
		&sender,
		&src,
		&dest,
		Some(FileConflictResolution::Overwrite),
	)
	.await;
	let info2 = wait_job_terminal(&receiver, job2, Duration::from_secs(20)).await;
	assert_eq!(info2.status, JobStatus::Failed);
	assert_eq!(std::fs::read(&dest).unwrap(), b"keep-my-existing-file-safe");

	// Subcase C: incorrect Manifest checksum
	{
		let mut f = sender.fault.write().await;
		f.zero_eos_checksum = false;
		f.tamper_manifest_checksum = true;
	}
	let job3 = dispatch_remote_pull(
		&receiver,
		&sender,
		&src,
		&dest,
		Some(FileConflictResolution::Overwrite),
	)
	.await;
	let info3 = wait_job_terminal(&receiver, job3, Duration::from_secs(20)).await;
	assert_eq!(info3.status, JobStatus::Failed);
	assert_eq!(std::fs::read(&dest).unwrap(), b"keep-my-existing-file-safe");

	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t12_t18_explicit_cancellation_and_staging_cleanup() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t12",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	let data = deterministic_bytes(4 * 1024 * 1024, 0xC2);
	let src = sender.write_file("cancel.bin", &data);
	let dest = receiver.dest_dir.join("cancel_dest.bin");
	std::fs::write(&dest, b"preexisting-dest-intact").unwrap();

	let stalled = Signal::new();
	let release = Signal::new();
	{
		let mut f = sender.fault.write().await;
		f.gate_on_stream = Some(StreamGate {
			stall_after_chunks: 5,
			drop_stream_instead_of_wait: false,
			wait_before_drop: None,
			remaining_triggers: Arc::new(AtomicUsize::new(1)),
			stalled: stalled.clone(),
			release: release.clone(),
		});
	}

	let recorder = Arc::new(HookRecorder::new(1024 * 1024));
	let persisted = recorder.chunk_persisted_signal.clone();
	let job_active = dispatch_observed_pull(
		&receiver,
		&sender,
		&src,
		&dest,
		Some(FileConflictResolution::Overwrite),
		recorder,
	)
	.await;
	persisted.wait("persisted >= 1 MiB").await;
	stalled.wait("stalled mid-stream").await;

	let partial_active = staging_partial_path(&dest, job_active, 0);
	assert!(partial_active.exists());

	let lib = receiver.library().await;
	lib.jobs()
		.cancel_job(job_active.into())
		.await
		.expect("cancel active job");
	let cancelled_info = wait_job_status(
		&receiver,
		job_active,
		JobStatus::Cancelled,
		Duration::from_secs(5),
	)
	.await;
	assert_eq!(cancelled_info.status, JobStatus::Cancelled);
	release.set();

	assert!(
		!partial_active.exists(),
		"cancelling active download must remove .sdpart staging"
	);
	assert_eq!(std::fs::read(&dest).unwrap(), b"preexisting-dest-intact");
	unregister_download_observer(job_active);

	// Second subcase: cancel while already Paused
	let stalled2 = Signal::new();
	let release2 = Signal::new();
	{
		let mut f = sender.fault.write().await;
		f.gate_on_stream = Some(StreamGate {
			stall_after_chunks: 5,
			drop_stream_instead_of_wait: false,
			wait_before_drop: None,
			remaining_triggers: Arc::new(AtomicUsize::new(1)),
			stalled: stalled2.clone(),
			release: release2.clone(),
		});
	}
	let recorder2 = Arc::new(HookRecorder::new(1024 * 1024));
	let persisted2 = recorder2.chunk_persisted_signal.clone();
	let job_paused = dispatch_observed_pull(
		&receiver,
		&sender,
		&src,
		&receiver.dest_dir.join("cancel_paused.bin"),
		None,
		recorder2,
	)
	.await;
	persisted2
		.wait("persisted >= 1 MiB for paused cancel")
		.await;
	stalled2.wait("stalled").await;
	lib.jobs().pause_job(job_paused.into()).await.unwrap();
	let _ = wait_job_status(
		&receiver,
		job_paused,
		JobStatus::Paused,
		Duration::from_secs(5),
	)
	.await;
	release2.set();

	let partial_paused =
		staging_partial_path(&receiver.dest_dir.join("cancel_paused.bin"), job_paused, 0);
	assert!(partial_paused.exists());

	lib.jobs().cancel_job(job_paused.into()).await.unwrap();
	let cancelled_paused = wait_job_status(
		&receiver,
		job_paused,
		JobStatus::Cancelled,
		Duration::from_secs(5),
	)
	.await;
	assert_eq!(cancelled_paused.status, JobStatus::Cancelled);
	assert!(
		!partial_paused.exists(),
		"cancelling paused download must delete .sdpart staging"
	);
	assert!(
		read_checkpoint(&receiver.jobs_db_path(), job_paused)
			.await
			.is_none(),
		"cancelled job checkpoint must be deleted"
	);

	unregister_download_observer(job_paused);
	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t14_unauthorized_peer_and_revoked_access_refused() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t14",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;

	let data = deterministic_bytes(3 * 1024 * 1024, 0xD4);
	let src = sender.write_file("secret.bin", &data);

	// Subcase A: unpaired endpoint tries OpenManifest directly over DOWNLOAD_ALPN -> Unauthorized
	let receiver_ep = receiver
		.core()
		.services
		.networking
		.as_ref()
		.unwrap()
		.endpoint()
		.unwrap()
		.clone();
	let addr = EndpointAddr::new(sender.node_id).with_relay_url(relay.url.clone());
	let conn = receiver_ep
		.connect(addr, DOWNLOAD_ALPN)
		.await
		.expect("connect");
	let (mut s, mut r) = conn.open_bi().await.expect("open_bi");
	write_frame(
		&mut s,
		&DownloadRequest::OpenManifest {
			target: DownloadTarget::Path { path: src.clone() },
		},
	)
	.await
	.unwrap();
	let resp: DownloadResponse = read_frame(&mut r, MAX_RESPONSE_FRAME).await.unwrap();
	assert!(matches!(
		resp,
		DownloadResponse::Error {
			code: DownloadErrorCode::Unauthorized,
			..
		}
	));
	conn.close(0u32.into(), b"done");

	// Subcase B: paired peer downloads >= 1 MiB, pauses, gets revoked -> resume fails Unauthorized
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;
	let dest = receiver.dest_dir.join("revoked.bin");
	let stalled = Signal::new();
	let release = Signal::new();
	{
		let mut f = sender.fault.write().await;
		f.gate_on_stream = Some(StreamGate {
			stall_after_chunks: 5,
			drop_stream_instead_of_wait: false,
			wait_before_drop: None,
			remaining_triggers: Arc::new(AtomicUsize::new(1)),
			stalled: stalled.clone(),
			release: release.clone(),
		});
	}
	let recorder = Arc::new(HookRecorder::new(1024 * 1024));
	let persisted = recorder.chunk_persisted_signal.clone();
	let job_id = dispatch_observed_pull(&receiver, &sender, &src, &dest, None, recorder).await;
	persisted.wait("revoked test persisted >= 1 MiB").await;
	stalled.wait("revoked test stalled").await;

	let lib = receiver.library().await;
	lib.jobs().pause_job(job_id.into()).await.unwrap();
	let _ = wait_job_status(&receiver, job_id, JobStatus::Paused, Duration::from_secs(5)).await;
	release.set();

	// Revoke receiver access on sender before resuming.
	let recv_id = receiver.core().device.device_id().unwrap();
	sender.revoke_receiver(recv_id).await;
	sender.clear_offsets();

	lib.jobs().resume_job(job_id.into()).await.unwrap();
	let failed = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
	assert_eq!(failed.status, JobStatus::Failed);
	assert!(!dest.exists());

	unregister_download_observer(job_id);
	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t15_path_traversal_and_symlink_containment_enforced() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t15",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	// Create sensitive file outside sender.source_dir + symlink escape inside source_dir.
	let outside_secret = sender._dir.path().join("outside_secret.txt");
	std::fs::write(&outside_secret, b"top-secret").unwrap();
	let symlink_escape = sender.source_dir.join("escape_link.txt");
	#[cfg(unix)]
	std::os::unix::fs::symlink(&outside_secret, &symlink_escape).unwrap();

	let receiver_ep = receiver
		.core()
		.services
		.networking
		.as_ref()
		.unwrap()
		.endpoint()
		.unwrap()
		.clone();
	let addr = EndpointAddr::new(sender.node_id).with_relay_url(relay.url.clone());
	let conn = receiver_ep
		.connect(addr, DOWNLOAD_ALPN)
		.await
		.expect("connect");

	let traversal_targets = vec![
		sender.source_dir.join("../outside_secret.txt"),
		sender.source_dir.join("sub/../../outside_secret.txt"),
		outside_secret.clone(),
		symlink_escape.clone(),
	];
	for bad_path in traversal_targets {
		let (mut s, mut r) = conn.open_bi().await.unwrap();
		write_frame(
			&mut s,
			&DownloadRequest::OpenManifest {
				target: DownloadTarget::Path {
					path: bad_path.clone(),
				},
			},
		)
		.await
		.unwrap();
		let resp: DownloadResponse = read_frame(&mut r, MAX_RESPONSE_FRAME).await.unwrap();
		assert!(
			matches!(
				resp,
				DownloadResponse::Error {
					code: DownloadErrorCode::AccessDenied | DownloadErrorCode::InvalidRequest,
					..
				}
			),
			"expected containment refusal for {:?}, got {resp:?}",
			bad_path
		);
	}
	conn.close(0u32.into(), b"done");

	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t16_older_peer_capability_negotiation_and_no_silent_downgrade() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t16",
		relay.url.clone(),
		PeerProtocolMode::LegacyV1Only,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	let data = deterministic_bytes(512 * 1024, 0xE6);
	let src = sender.write_file("legacy.bin", &data);
	let dest = receiver.dest_dir.join("legacy.bin");

	let job_id = dispatch_remote_pull(&receiver, &sender, &src, &dest, None).await;
	let info = wait_job_terminal(&receiver, job_id, Duration::from_secs(20)).await;
	assert_eq!(info.status, JobStatus::Completed);
	assert_eq!(std::fs::read(&dest).unwrap(), data);

	// Subcase B: once a resumable checkpoint with verified_bytes > 0 exists, refuse silent /1 downgrade.
	let mut upgraded_sender = TestRemotePeer::new(
		"sender-t16b",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	upgraded_sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;
	let data2 = deterministic_bytes(3 * 1024 * 1024, 0xE7);
	let src2 = upgraded_sender.write_file("downgrade.bin", &data2);
	let dest2 = receiver.dest_dir.join("downgrade.bin");

	let recorder = Arc::new(HookRecorder::new(1024 * 1024));
	*recorder.abort_on.lock().unwrap() = Some(AbortTarget::ChunkPersistedMin);
	let job2 =
		dispatch_observed_pull(&receiver, &upgraded_sender, &src2, &dest2, None, recorder).await;
	let _ = wait_job_terminal(&receiver, job2, Duration::from_secs(20)).await;
	unregister_download_observer(job2);

	// Restart remote peer in LegacyV1Only mode (rejecting DOWNLOAD_ALPN).
	upgraded_sender
		.start(relay.url.clone(), PeerProtocolMode::LegacyV1Only)
		.await;
	receiver.simulate_crash_restart(&relay.url, job2).await;
	let failed_downgrade = wait_job_terminal(&receiver, job2, Duration::from_secs(20)).await;
	assert_eq!(
		failed_downgrade.status,
		JobStatus::Failed,
		"resumable transfer with persisted offset must refuse silent legacy /1 downgrade"
	);
	assert!(!dest2.exists());

	upgraded_sender.stop().await;
	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}

#[tokio::test]
async fn t17_crash_during_final_publication_and_repeated_recovery() {
	let _guard = serial_guard().await;
	let relay = LocalRelay::start().await;
	let mut receiver = ReceiverNode::start(&relay.url).await;
	let mut sender = TestRemotePeer::new(
		"sender-t17",
		relay.url.clone(),
		PeerProtocolMode::ResumableDownload,
	)
	.await;
	sender
		.pair_with_receiver(receiver.core(), receiver.library_id)
		.await;

	// Subcase A: crash at BeforeAtomicCommit -> recovers atomically even with sender offline!
	let data_a = deterministic_bytes(768 * 1024, 0xF1);
	let src_a = sender.write_file("pub_a.bin", &data_a);
	let dest_a = receiver.dest_dir.join("pub_a.bin");
	let rec_a = Arc::new(HookRecorder::new(u64::MAX));
	*rec_a.abort_on.lock().unwrap() = Some(AbortTarget::BeforeAtomicCommit);
	let job_a = dispatch_observed_pull(&receiver, &sender, &src_a, &dest_a, None, rec_a).await;
	let _ = wait_job_terminal(&receiver, job_a, Duration::from_secs(20)).await;
	unregister_download_observer(job_a);
	assert!(!dest_a.exists());
	let cp_a = read_checkpoint(&receiver.jobs_db_path(), job_a)
		.await
		.unwrap();
	assert_eq!(
		cp_a.entries.get(&0).unwrap().state,
		DownloadStageState::VerifiedReadyToCommit
	);

	// Take sender offline completely to prove recovery uses local verified staging only.
	sender.stop().await;
	receiver.simulate_crash_restart(&relay.url, job_a).await;
	let done_a = wait_job_terminal(&receiver, job_a, Duration::from_secs(20)).await;
	assert_eq!(done_a.status, JobStatus::Completed);
	assert_eq!(std::fs::read(&dest_a).unwrap(), data_a);
	assert!(!staging_partial_path(&dest_a, job_a, 0).exists());

	// Restart sender for Subcase B: crash at AfterAtomicCommitBeforeCleanup -> repeated idempotent recovery
	sender
		.start(relay.url.clone(), PeerProtocolMode::ResumableDownload)
		.await;
	let data_b = deterministic_bytes(640 * 1024, 0xF2);
	let src_b = sender.write_file("pub_b.bin", &data_b);
	let dest_b = receiver.dest_dir.join("pub_b.bin");
	let rec_b = Arc::new(HookRecorder::new(u64::MAX));
	*rec_b.abort_on.lock().unwrap() = Some(AbortTarget::AfterAtomicCommitBeforeCleanup);
	let job_b = dispatch_observed_pull(&receiver, &sender, &src_b, &dest_b, None, rec_b).await;
	let _ = wait_job_terminal(&receiver, job_b, Duration::from_secs(20)).await;
	unregister_download_observer(job_b);

	// Atomic rename already published dest_b, while checkpoint still exists.
	assert_eq!(std::fs::read(&dest_b).unwrap(), data_b);
	assert!(!staging_partial_path(&dest_b, job_b, 0).exists());
	let pre_cleanup_cp = read_checkpoint(&receiver.jobs_db_path(), job_b)
		.await
		.expect("checkpoint retained when crash happened before cleanup");
	let pre_cleanup_state = {
		let db = init_database(&receiver.jobs_db_path()).await.unwrap();
		job_entity::Entity::find_by_id(job_b.to_string())
			.one(&db)
			.await
			.unwrap()
			.unwrap()
			.state
	};

	sender.stop().await;
	sender.clear_offsets();

	// Recovery pass 1
	receiver.simulate_crash_restart(&relay.url, job_b).await;
	let done_b1 = wait_job_terminal(&receiver, job_b, Duration::from_secs(20)).await;
	assert_eq!(done_b1.status, JobStatus::Completed);
	assert_eq!(std::fs::read(&dest_b).unwrap(), data_b);
	assert!(read_checkpoint(&receiver.jobs_db_path(), job_b)
		.await
		.is_none());

	// Replay recovery pass 2 by restoring pre-cleanup state and checkpoint over already-published dest_b.
	receiver.shutdown_core().await;
	write_checkpoint(&receiver.jobs_db_path(), job_b, &pre_cleanup_cp).await;
	{
		let db = init_database(&receiver.jobs_db_path()).await.unwrap();
		let row = job_entity::Entity::find_by_id(job_b.to_string())
			.one(&db)
			.await
			.unwrap()
			.unwrap();
		let mut am: job_entity::ActiveModel = row.into();
		am.state = Set(pre_cleanup_state);
		am.update(&db).await.unwrap();
	}
	receiver.simulate_crash_restart(&relay.url, job_b).await;
	let done_b2 = wait_job_terminal(&receiver, job_b, Duration::from_secs(20)).await;
	assert_eq!(done_b2.status, JobStatus::Completed);
	assert_eq!(std::fs::read(&dest_b).unwrap(), data_b);
	assert!(read_checkpoint(&receiver.jobs_db_path(), job_b)
		.await
		.is_none());
	assert!(
		sender.offsets().is_empty(),
		"post-commit recovery must not re-fetch"
	);

	sender.stop().await;
	receiver.shutdown_core().await;
	relay.shutdown().await;
}
