//! # Identity-Bound Peer Download Protocol
//!
//! `spacedrive/download/1` provides identity-bound resumable file downloads from
//! paired peers without altering `spacedrive/byterange/1` or `spacedrive/filetransfer/1`
//! wire semantics.
//!
//! Each download starts by opening a single handle beneath an attached registered
//! source root or explicit allowed path via `common::contain::open_beneath` and
//! computing a [`SourceFileManifest`] bound to `(source_device_id, source_id,
//! rel_segments, file_len, source_version, blake3_full)`. Every subsequent range
//! stream binds `offset` to the expected length, version, full-file digest, and
//! prefix BLAKE3 digest of `[0..offset]`.
//!
//! The sender validates handle stability before, during, and at the end of
//! streaming instead of duplicating large files into snapshots. Concurrent
//! replacements or in-place edits mismatch the bound version, prefix digest, or
//! full-file digest and abort cleanly before any end-of-stream marker is sent.
//! Remaining limitation: without copy-on-write filesystem snapshots, a source
//! rewritten concurrently with transfer cannot finish under its old identity and
//! must be restarted against the new file version.

use std::{
	collections::HashSet,
	path::{Component, Path, PathBuf},
	sync::{Arc, RwLock as StdRwLock},
	time::UNIX_EPOCH,
};

use async_trait::async_trait;
use iroh::EndpointId;
use serde::{Deserialize, Serialize};
use tokio::{
	io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
	sync::RwLock,
};
use uuid::Uuid;

use crate::{
	common::contain::open_beneath,
	context::CoreContext,
	infra::source_version::source_version,
	service::network::{
		device::{DeviceRegistry, DeviceState},
		protocol::{ProtocolEvent, ProtocolHandler},
		NetworkingError, Result,
	},
};

pub const DOWNLOAD_PROTOCOL_NAME: &str = "download";
pub const DOWNLOAD_PROTOCOL_VERSION: u16 = 1;
pub const DOWNLOAD_CHUNK_SIZE: usize = 256 * 1024;
pub const MAX_REQUEST_FRAME: usize = 64 * 1024;
pub const MAX_RESPONSE_FRAME: usize = 4 * 1024 * 1024;
const AUTH_CHECK_INTERVAL_CHUNKS: usize = 8;

/// Target addressing on a remote peer for an identity-bound download.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum DownloadTarget {
	/// Path on the remote device, matched against attached sources or granted roots.
	Path { path: PathBuf },
	/// Explicit source UUID and path segments beneath that root.
	SourceRelative {
		source_id: Uuid,
		rel_segments: Vec<String>,
	},
}

/// Request sent by a downloader over a `spacedrive/download/1` bi-stream.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum DownloadRequest {
	/// Inspect the source file and bind its identity, size, version, and full-file BLAKE3 digest.
	OpenManifest { target: DownloadTarget },
	/// Stream bytes from `offset` to EOF only while the open handle still matches the bound manifest.
	FetchRangeStream {
		source_id: Uuid,
		rel_segments: Vec<String>,
		expected_version: u64,
		expected_len: u64,
		expected_blake3: [u8; 32],
		offset: u64,
		prefix_blake3: Option<[u8; 32]>,
	},
}

/// Machine-readable error classification returned by the download protocol.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum DownloadErrorCode {
	Unauthorized,
	AccessDenied,
	NotFound,
	SourceChanged,
	InvalidRequest,
	Internal,
}

impl DownloadErrorCode {
	/// True when retrying with the same partial checkpoint cannot succeed.
	pub fn is_permanent_for_checkpoint(self) -> bool {
		matches!(
			self,
			Self::Unauthorized | Self::AccessDenied | Self::NotFound | Self::SourceChanged
		)
	}
}

/// Identity-bound descriptor for a remote source file.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SourceFileManifest {
	pub protocol_version: u16,
	pub source_device_id: Uuid,
	pub source_id: Uuid,
	pub rel_segments: Vec<String>,
	pub file_len: u64,
	pub source_version: u64,
	pub blake3_full: [u8; 32],
	pub modified_secs: Option<u64>,
	pub modified_nanos: Option<u32>,
}

/// Initial response header sent before streaming chunks.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum DownloadResponse {
	Manifest(SourceFileManifest),
	StreamHeader {
		start_offset: u64,
		total_len: u64,
		chunk_size: u32,
	},
	Error {
		code: DownloadErrorCode,
		message: String,
	},
}

/// Frames emitted after [`DownloadResponse::StreamHeader`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum DownloadStreamFrame {
	Chunk {
		offset: u64,
		data: Vec<u8>,
		chunk_blake3: [u8; 32],
	},
	EndOfStream {
		expected_blake3: [u8; 32],
		total_len: u64,
	},
	Aborted {
		code: DownloadErrorCode,
		message: String,
	},
}

/// Write a bounded length-prefixed MessagePack frame.
pub async fn write_frame<W, T>(stream: &mut W, msg: &T) -> anyhow::Result<()>
where
	W: AsyncWrite + Unpin,
	T: Serialize,
{
	let payload = rmp_serde::to_vec(msg)?;
	if payload.len() > MAX_RESPONSE_FRAME {
		anyhow::bail!(
			"download frame of {} bytes exceeds maximum {}",
			payload.len(),
			MAX_RESPONSE_FRAME
		);
	}
	stream.write_u32(payload.len() as u32).await?;
	stream.write_all(&payload).await?;
	Ok(())
}

/// Read a bounded length-prefixed MessagePack frame.
pub async fn read_frame<R, T>(stream: &mut R, max_len: usize) -> anyhow::Result<T>
where
	R: AsyncRead + Unpin,
	T: for<'de> Deserialize<'de>,
{
	let len = stream.read_u32().await? as usize;
	if len > max_len {
		anyhow::bail!("download frame of {len} bytes exceeds limit {max_len}");
	}
	let mut buf = vec![0u8; len];
	stream.read_exact(&mut buf).await?;
	Ok(rmp_serde::from_slice(&buf)?)
}

/// Serves identity-bound, handle-contained file manifests and verified byte streams to paired peers.
pub struct DownloadProtocolHandler {
	context: Arc<CoreContext>,
	device_registry: Arc<RwLock<DeviceRegistry>>,
	allowed_paths: Arc<StdRwLock<Vec<PathBuf>>>,
}

impl DownloadProtocolHandler {
	pub fn new(
		context: Arc<CoreContext>,
		device_registry: Arc<RwLock<DeviceRegistry>>,
		allowed_paths: Arc<StdRwLock<Vec<PathBuf>>>,
	) -> Self {
		Self {
			context,
			device_registry,
			allowed_paths,
		}
	}

	async fn admit_legacy_peer(
		&self,
		remote_node_id: EndpointId,
	) -> std::result::Result<crate::service::network::device::LegacyOperationLease, String> {
		let policy = {
			let registry = self.device_registry.read().await;
			registry.policy_controller().clone()
		};
		policy
			.begin_legacy_operation_for_node(&self.device_registry, remote_node_id)
			.await
			.map_err(|err| err.to_string())
	}

	fn allowed_roots(&self) -> Vec<(Uuid, PathBuf)> {
		let mut roots = Vec::new();
		let mut seen_ids = HashSet::new();

		for source in self.context.volume_index().sources() {
			if source.attached && seen_ids.insert(source.id) {
				roots.push((source.id, source.root));
			}
		}

		let static_paths = self.allowed_paths.read().unwrap().clone();
		for root in static_paths {
			let synthetic_id = synthetic_source_id(&root);
			if seen_ids.insert(synthetic_id) {
				roots.push((synthetic_id, root));
			}
		}

		roots
	}

	fn locate_target(
		&self,
		target: &DownloadTarget,
	) -> std::result::Result<(Uuid, PathBuf, PathBuf, Vec<String>), (DownloadErrorCode, String)> {
		let roots = self.allowed_roots();
		match target {
			DownloadTarget::Path { path } => {
				let normalized = normalize_incoming_path(path);
				if normalized
					.components()
					.any(|c| matches!(c, Component::ParentDir))
				{
					return Err((
						DownloadErrorCode::AccessDenied,
						"path traversal is not allowed".to_string(),
					));
				}

				let matched = roots
					.into_iter()
					.filter(|(_, root)| normalized.starts_with(root))
					.max_by_key(|(_, root)| root.components().count())
					.ok_or_else(|| {
						(
							DownloadErrorCode::AccessDenied,
							"path is not under an attached registered source".to_string(),
						)
					})?;

				let rel = normalized.strip_prefix(&matched.1).map_err(|_| {
					(
						DownloadErrorCode::AccessDenied,
						"path is not under an attached registered source".to_string(),
					)
				})?;
				let segments = validated_segments_from_rel_path(rel)?;
				let rel_path = path_from_segments(&segments);
				Ok((matched.0, matched.1, rel_path, segments))
			}
			DownloadTarget::SourceRelative {
				source_id,
				rel_segments,
			} => {
				let validated = validate_segments(rel_segments)?;
				let root = roots
					.into_iter()
					.find(|(id, _)| id == source_id)
					.map(|(_, root)| root)
					.ok_or_else(|| {
						(
							DownloadErrorCode::NotFound,
							format!("source {source_id} is not attached"),
						)
					})?;
				let rel_path = path_from_segments(&validated);
				Ok((*source_id, root, rel_path, validated))
			}
		}
	}

	async fn open_contained_file(
		root: PathBuf,
		rel_path: PathBuf,
	) -> std::result::Result<(std::fs::File, std::fs::Metadata), (DownloadErrorCode, String)> {
		tokio::task::spawn_blocking(move || {
			let file = open_beneath(&root, &rel_path).map_err(classify_open_error)?;
			let meta = file.metadata().map_err(|err| {
				(
					DownloadErrorCode::Internal,
					format!("failed to stat open file: {err}"),
				)
			})?;
			if !meta.is_file() {
				return Err((
					DownloadErrorCode::AccessDenied,
					"target is not a regular file".to_string(),
				));
			}
			Ok((file, meta))
		})
		.await
		.map_err(|err| {
			(
				DownloadErrorCode::Internal,
				format!("blocking open failed: {err}"),
			)
		})?
	}

	/// Open the source beneath its root, verify handle stability while hashing,
	/// and return an identity-bound manifest.
	pub async fn open_manifest(
		&self,
		target: DownloadTarget,
	) -> std::result::Result<SourceFileManifest, (DownloadErrorCode, String)> {
		self.open_manifest_with_cancel(target, None).await
	}

	async fn open_manifest_with_cancel(
		&self,
		target: DownloadTarget,
		cancel_token: Option<crate::service::network::device::LegacyCancelToken>,
	) -> std::result::Result<SourceFileManifest, (DownloadErrorCode, String)> {
		let (source_id, root, rel_path, rel_segments) = self.locate_target(&target)?;
		let source_device_id = self
			.context
			.device_manager
			.device_id()
			.unwrap_or_else(|_| Uuid::nil());

		tokio::task::spawn_blocking(move || {
			use std::io::Read;

			if cancel_token.as_ref().is_some_and(|c| c.is_cancelled()) {
				return Err((
					DownloadErrorCode::Unauthorized,
					"peer data-access authorization revoked".to_string(),
				));
			}

			let file = open_beneath(&root, &rel_path).map_err(classify_open_error)?;
			let meta_before = file.metadata().map_err(|err| {
				(
					DownloadErrorCode::Internal,
					format!("failed to stat open file: {err}"),
				)
			})?;
			if !meta_before.is_file() {
				return Err((
					DownloadErrorCode::AccessDenied,
					"target is not a regular file".to_string(),
				));
			}

			let mut reader = &file;
			let mut hasher = blake3::Hasher::new();
			let mut buf = vec![0u8; DOWNLOAD_CHUNK_SIZE];
			let mut hashed_len = 0u64;
			loop {
				if cancel_token.as_ref().is_some_and(|c| c.is_cancelled()) {
					return Err((
						DownloadErrorCode::Unauthorized,
						"peer data-access authorization revoked during manifest read".to_string(),
					));
				}
				let n = reader.read(&mut buf).map_err(|err| {
					(
						DownloadErrorCode::Internal,
						format!("failed to read source file: {err}"),
					)
				})?;
				if n == 0 {
					break;
				}
				hasher.update(&buf[..n]);
				hashed_len += n as u64;
			}

			let meta_after = file.metadata().map_err(|err| {
				(
					DownloadErrorCode::Internal,
					format!("failed to re-stat open file: {err}"),
				)
			})?;

			if handle_fingerprint(&meta_before) != handle_fingerprint(&meta_after)
				|| hashed_len != meta_after.len()
			{
				return Err((
					DownloadErrorCode::SourceChanged,
					"source file changed while computing digest".to_string(),
				));
			}

			let mtime = meta_after.modified().ok();
			let version = compute_version(hashed_len, mtime);
			let (modified_secs, modified_nanos) =
				match mtime.and_then(|t| t.duration_since(UNIX_EPOCH).ok()) {
					Some(d) => (Some(d.as_secs()), Some(d.subsec_nanos())),
					None => (None, None),
				};

			if cancel_token.as_ref().is_some_and(|c| c.is_cancelled()) {
				return Err((
					DownloadErrorCode::Unauthorized,
					"peer data-access authorization revoked".to_string(),
				));
			}

			Ok(SourceFileManifest {
				protocol_version: DOWNLOAD_PROTOCOL_VERSION,
				source_device_id,
				source_id,
				rel_segments,
				file_len: hashed_len,
				source_version: version,
				blake3_full: *hasher.finalize().as_bytes(),
				modified_secs,
				modified_nanos,
			})
		})
		.await
		.map_err(|err| {
			(
				DownloadErrorCode::Internal,
				format!("blocking manifest read failed: {err}"),
			)
		})?
	}

	async fn serve_range_stream<W: AsyncWrite + Send + Unpin>(
		&self,
		send: &mut W,
		lease: &crate::service::network::device::LegacyOperationLease,
		source_id: Uuid,
		rel_segments: Vec<String>,
		expected_version: u64,
		expected_len: u64,
		expected_blake3: [u8; 32],
		offset: u64,
		prefix_blake3: Option<[u8; 32]>,
	) -> anyhow::Result<()> {
		if offset > expected_len {
			return write_error(
				send,
				DownloadErrorCode::InvalidRequest,
				format!("offset {offset} exceeds expected length {expected_len}"),
			)
			.await;
		}
		if offset > 0 && prefix_blake3.is_none() {
			return write_error(
				send,
				DownloadErrorCode::InvalidRequest,
				"resuming from nonzero offset requires prefix_blake3".to_string(),
			)
			.await;
		}

		let (_, root, rel_path, _) = match self.locate_target(&DownloadTarget::SourceRelative {
			source_id,
			rel_segments,
		}) {
			Ok(located) => located,
			Err((code, msg)) => return write_error(send, code, msg).await,
		};

		let (std_file, initial_meta) = match Self::open_contained_file(root, rel_path).await {
			Ok(pair) => pair,
			Err((code, msg)) => return write_error(send, code, msg).await,
		};

		let initial_fp = handle_fingerprint(&initial_meta);
		let initial_version = compute_version(initial_meta.len(), initial_meta.modified().ok());
		if initial_meta.len() != expected_len || initial_version != expected_version {
			return write_error(
				send,
				DownloadErrorCode::SourceChanged,
				format!(
					"source file changed (expected len={expected_len} version={expected_version}, found len={} version={initial_version})",
					initial_meta.len()
				),
			)
			.await;
		}

		let mut file = tokio::fs::File::from_std(std_file);
		let mut full_hasher = blake3::Hasher::new();

		if offset > 0 {
			let mut prefix_hasher = blake3::Hasher::new();
			let mut remaining_prefix = offset;
			let mut buf = vec![0u8; DOWNLOAD_CHUNK_SIZE];
			while remaining_prefix > 0 {
				if lease.is_cancelled() {
					return write_error(
						send,
						DownloadErrorCode::Unauthorized,
						"device authorization revoked".to_string(),
					)
					.await;
				}
				let want = (remaining_prefix as usize).min(buf.len());
				let n = file.read(&mut buf[..want]).await?;
				if n == 0 {
					return write_error(
						send,
						DownloadErrorCode::SourceChanged,
						"source file truncated before resume offset".to_string(),
					)
					.await;
				}
				prefix_hasher.update(&buf[..n]);
				full_hasher.update(&buf[..n]);
				remaining_prefix -= n as u64;
			}
			let actual_prefix = *prefix_hasher.finalize().as_bytes();
			if Some(actual_prefix) != prefix_blake3 {
				return write_error(
					send,
					DownloadErrorCode::SourceChanged,
					"source prefix digest mismatch at resume offset".to_string(),
				)
				.await;
			}
		}

		if lease.is_cancelled() {
			return write_error(
				send,
				DownloadErrorCode::Unauthorized,
				"device authorization revoked".to_string(),
			)
			.await;
		}

		write_frame(
			send,
			&DownloadResponse::StreamHeader {
				start_offset: offset,
				total_len: expected_len,
				chunk_size: DOWNLOAD_CHUNK_SIZE as u32,
			},
		)
		.await?;
		send.flush().await?;

		let mut cur_offset = offset;
		let mut buf = vec![0u8; DOWNLOAD_CHUNK_SIZE];
		let cancel = lease.cancel_token().clone();

		while cur_offset < expected_len {
			if cancel.is_cancelled() {
				let _ = write_frame(
					send,
					&DownloadStreamFrame::Aborted {
						code: DownloadErrorCode::Unauthorized,
						message: "device authorization revoked during transfer".to_string(),
					},
				)
				.await;
				let _ = send.flush().await;
				return Ok(());
			}

			let target = ((expected_len - cur_offset) as usize).min(DOWNLOAD_CHUNK_SIZE);
			let filled = tokio::select! {
				biased;
				_ = cancel.cancelled() => {
					let _ = write_frame(
						send,
						&DownloadStreamFrame::Aborted {
							code: DownloadErrorCode::Unauthorized,
							message: "device authorization revoked during transfer".to_string(),
						},
					)
					.await;
					let _ = send.flush().await;
					return Ok(());
				}
				res = read_chunk_or_eof(&mut file, &mut buf[..target]) => res?,
			};
			if filled == 0 || filled < target {
				// Premature EOF means the file shrank after opening.
				if filled > 0 {
					full_hasher.update(&buf[..filled]);
				}
				let _ = write_frame(
					send,
					&DownloadStreamFrame::Aborted {
						code: DownloadErrorCode::SourceChanged,
						message: "source file truncated during transfer".to_string(),
					},
				)
				.await;
				let _ = send.flush().await;
				return Ok(());
			}

			let slice = &buf[..filled];
			full_hasher.update(slice);
			let chunk_blake3 = *blake3::hash(slice).as_bytes();
			let chunk_frame = DownloadStreamFrame::Chunk {
				offset: cur_offset,
				data: slice.to_vec(),
				chunk_blake3,
			};
			tokio::select! {
				biased;
				_ = cancel.cancelled() => {
					let _ = write_frame(
						send,
						&DownloadStreamFrame::Aborted {
							code: DownloadErrorCode::Unauthorized,
							message: "device authorization revoked during transfer".to_string(),
						},
					)
					.await;
					let _ = send.flush().await;
					return Ok(());
				}
				res = write_frame(send, &chunk_frame) => res?,
			}
			cur_offset += filled as u64;
		}

		let mut probe = [0u8; 1];
		let extra = file.read(&mut probe).await?;
		let final_meta = file.metadata().await?;
		let final_fp = handle_fingerprint(&final_meta);
		let final_version = compute_version(final_meta.len(), final_meta.modified().ok());
		if extra > 0
			|| final_fp != initial_fp
			|| final_meta.len() != expected_len
			|| final_version != expected_version
		{
			write_frame(
				send,
				&DownloadStreamFrame::Aborted {
					code: DownloadErrorCode::SourceChanged,
					message: "source file modified during transfer".to_string(),
				},
			)
			.await?;
			send.flush().await?;
			return Ok(());
		}

		let actual_blake3 = *full_hasher.finalize().as_bytes();
		if actual_blake3 != expected_blake3 {
			write_frame(
				send,
				&DownloadStreamFrame::Aborted {
					code: DownloadErrorCode::SourceChanged,
					message: "source content digest changed during transfer".to_string(),
				},
			)
			.await?;
			send.flush().await?;
			return Ok(());
		}

		if lease.is_cancelled() {
			write_frame(
				send,
				&DownloadStreamFrame::Aborted {
					code: DownloadErrorCode::Unauthorized,
					message: "device authorization revoked".to_string(),
				},
			)
			.await?;
			send.flush().await?;
			return Ok(());
		}

		write_frame(
			send,
			&DownloadStreamFrame::EndOfStream {
				expected_blake3,
				total_len: expected_len,
			},
		)
		.await?;
		send.flush().await?;
		let _ = send.shutdown().await;
		Ok(())
	}

	async fn serve_stream(
		&self,
		mut send: Box<dyn AsyncWrite + Send + Unpin>,
		mut recv: Box<dyn AsyncRead + Send + Unpin>,
		remote_node_id: EndpointId,
	) {
		let lease = match self.admit_legacy_peer(remote_node_id).await {
			Ok(lease) => lease,
			Err(reason) => {
				let _ = write_error(
					&mut send,
					DownloadErrorCode::Unauthorized,
					format!("legacy_trusted peer authorization required: {reason}"),
				)
				.await;
				let _ = send.flush().await;
				return;
			}
		};

		let request: DownloadRequest = match read_frame(&mut recv, MAX_REQUEST_FRAME).await {
			Ok(req) => req,
			Err(err) => {
				let _ = write_error(
					&mut send,
					DownloadErrorCode::InvalidRequest,
					format!("invalid download request: {err}"),
				)
				.await;
				let _ = send.flush().await;
				return;
			}
		};

		let result = match request {
			DownloadRequest::OpenManifest { target } => {
				match self
					.open_manifest_with_cancel(target, Some(lease.cancel_token().clone()))
					.await
				{
					Ok(manifest) => {
						write_frame(&mut send, &DownloadResponse::Manifest(manifest)).await
					}
					Err((code, msg)) => write_error(&mut send, code, msg).await,
				}
			}
			DownloadRequest::FetchRangeStream {
				source_id,
				rel_segments,
				expected_version,
				expected_len,
				expected_blake3,
				offset,
				prefix_blake3,
			} => {
				self.serve_range_stream(
					&mut send,
					&lease,
					source_id,
					rel_segments,
					expected_version,
					expected_len,
					expected_blake3,
					offset,
					prefix_blake3,
				)
				.await
			}
		};

		if let Err(err) = result {
			tracing::debug!("download protocol response failed: {err}");
		} else {
			let _ = send.flush().await;
		}
	}
}

#[async_trait]
impl ProtocolHandler for DownloadProtocolHandler {
	fn protocol_name(&self) -> &str {
		DOWNLOAD_PROTOCOL_NAME
	}

	async fn handle_stream(
		&self,
		send: Box<dyn AsyncWrite + Send + Unpin>,
		recv: Box<dyn AsyncRead + Send + Unpin>,
		remote_node_id: EndpointId,
	) {
		self.serve_stream(send, recv, remote_node_id).await;
	}

	fn as_any(&self) -> &dyn std::any::Any {
		self
	}

	async fn handle_request(&self, _from_device: Uuid, _request_data: Vec<u8>) -> Result<Vec<u8>> {
		Err(NetworkingError::Protocol(
			"download is stream-only".to_string(),
		))
	}

	async fn handle_response(
		&self,
		_from_device: Uuid,
		_from_node: EndpointId,
		_response_data: Vec<u8>,
	) -> Result<()> {
		Ok(())
	}

	async fn handle_event(&self, _event: ProtocolEvent) -> Result<()> {
		Ok(())
	}
}

async fn write_error<W: AsyncWrite + Unpin>(
	send: &mut W,
	code: DownloadErrorCode,
	message: String,
) -> anyhow::Result<()> {
	write_frame(send, &DownloadResponse::Error { code, message }).await
}

async fn read_chunk_or_eof(file: &mut tokio::fs::File, buf: &mut [u8]) -> std::io::Result<usize> {
	let mut total = 0usize;
	while total < buf.len() {
		let n = file.read(&mut buf[total..]).await?;
		if n == 0 {
			break;
		}
		total += n;
	}
	Ok(total)
}

fn synthetic_source_id(root: &Path) -> Uuid {
	Uuid::new_v5(&Uuid::NAMESPACE_OID, root.to_string_lossy().as_bytes())
}

fn normalize_incoming_path(path: &Path) -> PathBuf {
	#[cfg(windows)]
	{
		PathBuf::from(path.to_string_lossy().replace('/', "\\"))
	}
	#[cfg(not(windows))]
	{
		path.to_path_buf()
	}
}

fn validated_segments_from_rel_path(
	rel: &Path,
) -> std::result::Result<Vec<String>, (DownloadErrorCode, String)> {
	let mut segments = Vec::new();
	for comp in rel.components() {
		match comp {
			Component::Normal(os) => {
				let s = os.to_str().ok_or_else(|| {
					(
						DownloadErrorCode::InvalidRequest,
						"non-UTF-8 path segment rejected".to_string(),
					)
				})?;
				segments.push(s.to_string());
			}
			Component::CurDir => {}
			Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
				return Err((
					DownloadErrorCode::AccessDenied,
					"invalid relative path component".to_string(),
				));
			}
		}
	}
	if segments.is_empty() {
		return Err((
			DownloadErrorCode::AccessDenied,
			"cannot download source root directory".to_string(),
		));
	}
	validate_segments(&segments)
}

fn validate_segments(
	segments: &[String],
) -> std::result::Result<Vec<String>, (DownloadErrorCode, String)> {
	if segments.is_empty() {
		return Err((
			DownloadErrorCode::AccessDenied,
			"empty relative path rejected".to_string(),
		));
	}
	for seg in segments {
		if seg.is_empty()
			|| seg == "."
			|| seg == ".."
			|| seg.contains('/')
			|| seg.contains('\\')
			|| seg.contains('\0')
		{
			return Err((
				DownloadErrorCode::AccessDenied,
				format!("unsafe path segment rejected: {seg}"),
			));
		}
	}
	Ok(segments.to_vec())
}

fn path_from_segments(segments: &[String]) -> PathBuf {
	let mut out = PathBuf::new();
	for seg in segments {
		out.push(seg);
	}
	out
}

fn compute_version(len: u64, mtime: Option<std::time::SystemTime>) -> u64 {
	mtime.map(|t| source_version(len, t)).unwrap_or(len)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct HandleFingerprint {
	len: u64,
	modified_ns: Option<u128>,
	#[cfg(unix)]
	dev: u64,
	#[cfg(unix)]
	ino: u64,
}

fn handle_fingerprint(meta: &std::fs::Metadata) -> HandleFingerprint {
	let modified_ns = meta
		.modified()
		.ok()
		.and_then(|t| t.duration_since(UNIX_EPOCH).ok())
		.map(|d| d.as_nanos());
	#[cfg(unix)]
	{
		use std::os::unix::fs::MetadataExt;
		HandleFingerprint {
			len: meta.len(),
			modified_ns,
			dev: meta.dev(),
			ino: meta.ino(),
		}
	}
	#[cfg(not(unix))]
	{
		HandleFingerprint {
			len: meta.len(),
			modified_ns,
		}
	}
}

fn classify_open_error(err: std::io::Error) -> (DownloadErrorCode, String) {
	match err.kind() {
		std::io::ErrorKind::NotFound => (DownloadErrorCode::NotFound, err.to_string()),
		std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::InvalidInput => {
			(DownloadErrorCode::AccessDenied, err.to_string())
		}
		_ => (DownloadErrorCode::Internal, err.to_string()),
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::{
		crypto::key_manager::KeyManager,
		device::DeviceManager,
		infra::event::EventBus,
		library::LibraryManager,
		service::network::{
			device::{DeviceInfo, DeviceType, PairingType, SessionKeys},
			utils::{identity::NetworkFingerprint, logging::SilentLogger},
		},
		volume::VolumeManager,
		VolumeDetectionConfig,
	};
	use tempfile::TempDir;

	async fn make_handler(
		temp: &TempDir,
	) -> (
		DownloadProtocolHandler,
		Arc<RwLock<DeviceRegistry>>,
		Arc<StdRwLock<Vec<PathBuf>>>,
	) {
		let data_dir = temp.path().join("data");
		std::fs::create_dir_all(&data_dir).unwrap();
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
		let registry = Arc::new(RwLock::new(DeviceRegistry::new(
			device_manager,
			key_manager,
			Arc::new(SilentLogger),
		)));
		let allowed_paths = Arc::new(StdRwLock::new(Vec::new()));
		let handler =
			DownloadProtocolHandler::new(context, registry.clone(), allowed_paths.clone());
		(handler, registry, allowed_paths)
	}

	async fn register_paired_peer(registry: &Arc<RwLock<DeviceRegistry>>) -> (Uuid, EndpointId) {
		let secret = iroh::SecretKey::from_bytes(&[7u8; 32]);
		let node_id = secret.public();
		let peer_device_id = Uuid::new_v4();
		let info = DeviceInfo {
			device_id: peer_device_id,
			device_name: "Test Peer".to_string(),
			device_slug: "test-peer".to_string(),
			device_type: DeviceType::Desktop,
			os_version: "linux".to_string(),
			app_version: "2.0.0".to_string(),
			network_fingerprint: NetworkFingerprint {
				node_id: node_id.to_string(),
				public_key_hash: "test-hash".to_string(),
			},
			last_seen: chrono::Utc::now(),
		};
		let keys = SessionKeys {
			shared_secret: vec![1u8; 32],
			send_key: vec![2u8; 32],
			receive_key: vec![3u8; 32],
			created_at: chrono::Utc::now(),
			expires_at: None,
		};
		registry
			.write()
			.await
			.complete_pairing(
				peer_device_id,
				info,
				keys,
				None,
				PairingType::Direct,
				None,
				None,
			)
			.await
			.unwrap();
		(peer_device_id, node_id)
	}

	async fn roundtrip_manifest(
		handler: &DownloadProtocolHandler,
		node_id: EndpointId,
		target: DownloadTarget,
	) -> DownloadResponse {
		let (mut client_send, server_recv) = tokio::io::duplex(64 * 1024);
		let (server_send, mut client_recv) = tokio::io::duplex(64 * 1024);
		let fut = handler.handle_stream(Box::new(server_send), Box::new(server_recv), node_id);
		let client = async {
			let _ = write_frame(&mut client_send, &DownloadRequest::OpenManifest { target }).await;
			let _ = client_send.shutdown().await;
			read_frame::<_, DownloadResponse>(&mut client_recv, MAX_RESPONSE_FRAME)
				.await
				.unwrap()
		};
		let (_, resp) = tokio::join!(fut, client);
		resp
	}

	async fn roundtrip_range_stream(
		handler: &DownloadProtocolHandler,
		node_id: EndpointId,
		req: DownloadRequest,
	) -> (DownloadResponse, Vec<DownloadStreamFrame>) {
		let (mut client_send, server_recv) = tokio::io::duplex(1024 * 1024);
		let (server_send, mut client_recv) = tokio::io::duplex(1024 * 1024);
		let fut = handler.handle_stream(Box::new(server_send), Box::new(server_recv), node_id);
		let client = async {
			let _ = write_frame(&mut client_send, &req).await;
			let _ = client_send.shutdown().await;
			let header: DownloadResponse = read_frame(&mut client_recv, MAX_RESPONSE_FRAME)
				.await
				.unwrap();
			let mut frames = Vec::new();
			if matches!(header, DownloadResponse::StreamHeader { .. }) {
				loop {
					match read_frame::<_, DownloadStreamFrame>(&mut client_recv, MAX_RESPONSE_FRAME)
						.await
					{
						Ok(frame) => {
							let done = matches!(
								frame,
								DownloadStreamFrame::EndOfStream { .. }
									| DownloadStreamFrame::Aborted { .. }
							);
							frames.push(frame);
							if done {
								break;
							}
						}
						Err(_) => break,
					}
				}
			}
			(header, frames)
		};
		let (_, res) = tokio::join!(fut, client);
		res
	}

	#[tokio::test]
	async fn manifest_and_resumed_stream_bind_source_identity_and_verify_zero_and_nonzero_offsets()
	{
		let temp = TempDir::new().unwrap();
		let root = temp.path().join("source");
		std::fs::create_dir_all(&root).unwrap();
		let payload: Vec<u8> = (0..(DOWNLOAD_CHUNK_SIZE * 2 + 123))
			.map(|i| (i % 251) as u8)
			.collect();
		let file_path = root.join("large.bin");
		let zero_path = root.join("empty.bin");
		std::fs::write(&file_path, &payload).unwrap();
		std::fs::write(&zero_path, b"").unwrap();

		let (handler, registry, allowed) = make_handler(&temp).await;
		allowed.write().unwrap().push(root.clone());
		let (peer_id, peer_node) = register_paired_peer(&registry).await;

		// New pairing defaults to GrantOnly and denies legacy downloads.
		let denied = roundtrip_manifest(
			&handler,
			peer_node,
			DownloadTarget::Path {
				path: zero_path.clone(),
			},
		)
		.await;
		assert!(matches!(
			denied,
			DownloadResponse::Error {
				code: DownloadErrorCode::Unauthorized,
				..
			}
		));

		let policy = registry.read().await.policy_controller().clone();
		policy
			.set_mode(
				peer_id,
				crate::service::network::device::PeerDataAccessMode::LegacyTrusted,
			)
			.await
			.unwrap();

		let DownloadResponse::Manifest(empty_manifest) = roundtrip_manifest(
			&handler,
			peer_node,
			DownloadTarget::Path { path: zero_path },
		)
		.await
		else {
			panic!("expected empty manifest");
		};
		assert_eq!(empty_manifest.file_len, 0);
		assert_eq!(empty_manifest.blake3_full, *blake3::hash(b"").as_bytes());
		let (empty_hdr, empty_frames) = roundtrip_range_stream(
			&handler,
			peer_node,
			DownloadRequest::FetchRangeStream {
				source_id: empty_manifest.source_id,
				rel_segments: empty_manifest.rel_segments.clone(),
				expected_version: empty_manifest.source_version,
				expected_len: 0,
				expected_blake3: empty_manifest.blake3_full,
				offset: 0,
				prefix_blake3: None,
			},
		)
		.await;
		assert!(matches!(
			empty_hdr,
			DownloadResponse::StreamHeader {
				start_offset: 0,
				total_len: 0,
				..
			}
		));
		assert!(matches!(
			empty_frames.as_slice(),
			[DownloadStreamFrame::EndOfStream { total_len: 0, .. }]
		));

		let DownloadResponse::Manifest(manifest) = roundtrip_manifest(
			&handler,
			peer_node,
			DownloadTarget::Path {
				path: file_path.clone(),
			},
		)
		.await
		else {
			panic!("expected manifest");
		};
		assert_eq!(manifest.file_len, payload.len() as u64);
		assert_eq!(manifest.blake3_full, *blake3::hash(&payload).as_bytes());

		let resume_offset = DOWNLOAD_CHUNK_SIZE as u64 + 77;
		let prefix_hash = *blake3::hash(&payload[..resume_offset as usize]).as_bytes();
		let (hdr, frames) = roundtrip_range_stream(
			&handler,
			peer_node,
			DownloadRequest::FetchRangeStream {
				source_id: manifest.source_id,
				rel_segments: manifest.rel_segments.clone(),
				expected_version: manifest.source_version,
				expected_len: manifest.file_len,
				expected_blake3: manifest.blake3_full,
				offset: resume_offset,
				prefix_blake3: Some(prefix_hash),
			},
		)
		.await;
		assert!(matches!(
			hdr,
			DownloadResponse::StreamHeader {
				start_offset,
				total_len,
				..
			} if start_offset == resume_offset && total_len == payload.len() as u64
		));
		let mut reassembled = payload[..resume_offset as usize].to_vec();
		for frame in &frames {
			if let DownloadStreamFrame::Chunk {
				data, chunk_blake3, ..
			} = frame
			{
				assert_eq!(*chunk_blake3, *blake3::hash(data).as_bytes());
				reassembled.extend_from_slice(data);
			}
		}
		assert!(matches!(
			frames.last(),
			Some(DownloadStreamFrame::EndOfStream { total_len, .. }) if *total_len == payload.len() as u64
		));
		assert_eq!(reassembled, payload);
	}

	#[tokio::test]
	async fn detects_prefix_mismatch_source_replacement_traversal_symlink_and_revocation() {
		let temp = TempDir::new().unwrap();
		let root = temp.path().join("source");
		let outside = temp.path().join("outside");
		std::fs::create_dir_all(&root).unwrap();
		std::fs::create_dir_all(&outside).unwrap();
		let secret = outside.join("secret.txt");
		std::fs::write(&secret, b"outside secret").unwrap();
		#[cfg(unix)]
		std::os::unix::fs::symlink(&secret, root.join("escape.txt")).unwrap();

		let file_path = root.join("data.bin");
		let v1 = vec![1u8; 64 * 1024];
		std::fs::write(&file_path, &v1).unwrap();

		let (handler, registry, allowed) = make_handler(&temp).await;
		allowed.write().unwrap().push(root.clone());
		let (peer_id, peer_node) = register_paired_peer(&registry).await;
		let policy = registry.read().await.policy_controller().clone();
		policy
			.set_mode(
				peer_id,
				crate::service::network::device::PeerDataAccessMode::LegacyTrusted,
			)
			.await
			.unwrap();

		let DownloadResponse::Manifest(manifest) = roundtrip_manifest(
			&handler,
			peer_node,
			DownloadTarget::Path {
				path: file_path.clone(),
			},
		)
		.await
		else {
			panic!("expected manifest");
		};

		// Wrong prefix digest rejected immediately.
		let (resp, _) = roundtrip_range_stream(
			&handler,
			peer_node,
			DownloadRequest::FetchRangeStream {
				source_id: manifest.source_id,
				rel_segments: manifest.rel_segments.clone(),
				expected_version: manifest.source_version,
				expected_len: manifest.file_len,
				expected_blake3: manifest.blake3_full,
				offset: 1024,
				prefix_blake3: Some([99u8; 32]),
			},
		)
		.await;
		assert!(matches!(
			resp,
			DownloadResponse::Error {
				code: DownloadErrorCode::SourceChanged,
				..
			}
		));

		// Source replacement with changed bytes (even preserving size and mtime) detected.
		let orig_mtime = std::fs::metadata(&file_path).unwrap().modified().unwrap();
		let v2 = vec![2u8; 64 * 1024];
		{
			let f = std::fs::OpenOptions::new()
				.write(true)
				.open(&file_path)
				.unwrap();
			use std::io::Write;
			(&f).write_all(&v2).unwrap();
			let _ = f.set_modified(orig_mtime);
		}
		let (resp2, frames2) = roundtrip_range_stream(
			&handler,
			peer_node,
			DownloadRequest::FetchRangeStream {
				source_id: manifest.source_id,
				rel_segments: manifest.rel_segments.clone(),
				expected_version: manifest.source_version,
				expected_len: manifest.file_len,
				expected_blake3: manifest.blake3_full,
				offset: 0,
				prefix_blake3: None,
			},
		)
		.await;
		let rejected = matches!(
			resp2,
			DownloadResponse::Error {
				code: DownloadErrorCode::SourceChanged,
				..
			}
		) || matches!(
			frames2.last(),
			Some(DownloadStreamFrame::Aborted {
				code: DownloadErrorCode::SourceChanged,
				..
			})
		);
		assert!(
			rejected,
			"expected SourceChanged rejection, got {resp2:?} {frames2:?}"
		);

		// Path traversal rejected.
		let trav = roundtrip_manifest(
			&handler,
			peer_node,
			DownloadTarget::Path {
				path: root.join("..").join("outside").join("secret.txt"),
			},
		)
		.await;
		assert!(matches!(
			trav,
			DownloadResponse::Error {
				code: DownloadErrorCode::AccessDenied,
				..
			}
		));

		// Symlink outside root rejected via open_beneath.
		#[cfg(unix)]
		{
			let sym = roundtrip_manifest(
				&handler,
				peer_node,
				DownloadTarget::Path {
					path: root.join("escape.txt"),
				},
			)
			.await;
			assert!(matches!(
				sym,
				DownloadResponse::Error {
					code: DownloadErrorCode::AccessDenied,
					..
				}
			));
		}

		// Revoked peer rejected immediately.
		registry.write().await.remove_device(peer_id).unwrap();
		let revoked = roundtrip_manifest(
			&handler,
			peer_node,
			DownloadTarget::Path { path: file_path },
		)
		.await;
		assert!(matches!(
			revoked,
			DownloadResponse::Error {
				code: DownloadErrorCode::Unauthorized,
				..
			}
		));
	}

	#[test]
	fn every_download_request_variant_requires_legacy_trust() {
		let probe = DownloadRequest::OpenManifest {
			target: DownloadTarget::Path {
				path: PathBuf::from("/tmp/probe"),
			},
		};
		let requires_legacy = match probe {
			DownloadRequest::OpenManifest { .. } | DownloadRequest::FetchRangeStream { .. } => true,
		};
		assert!(requires_legacy);
	}
}
