//! # Live directory pages
//!
//! A peer must supply an owner-issued read credential for each bounded page.
//! Sessions hold native iterators, never replica membership or transfer plans.

use std::{
	collections::HashMap,
	fmt,
	path::{Path, PathBuf},
	sync::{
		atomic::{AtomicBool, Ordering},
		Arc,
	},
	time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use specta::Type;
use tokio::sync::{Mutex, Semaphore};
use uuid::Uuid;

use crate::{
	common::contain::{self, enumeration::DirectoryIterator},
	context::CoreContext,
	infra::{
		api::SessionContext,
		query::{LibraryQuery, QueryResult},
	},
	ops::grants::{self, audit, Access, GrantCap, GrantError},
	service::network::device::persistence::{DevicePersistence, TrustLevel},
};

const PAGE_ENTRIES: usize = 256;
const PAGE_BYTES: usize = 512 * 1024;
const MAX_SEGMENTS: usize = 128;
const MAX_PATH_BYTES: usize = 32 * 1024;
const IDLE: Duration = Duration::from_secs(60);
const DEADLINE: Duration = Duration::from_secs(30);
const MAX_SESSIONS: usize = 64;
const PER_PEER: usize = 4;
const WORKERS: usize = 4;

#[derive(Clone, Serialize, Deserialize, Type)]
#[serde(deny_unknown_fields)]
pub struct EnumerateDirectoryInput {
	pub serving_library_id: Uuid,
	pub source_id: Uuid,
	#[serde(default)]
	pub token: String,
	pub command: EnumerationCommand,
}

impl fmt::Debug for EnumerateDirectoryInput {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("EnumerateDirectoryInput")
			.field("serving_library_id", &self.serving_library_id)
			.field("source_id", &self.source_id)
			.field("token", &"[REDACTED]")
			.finish_non_exhaustive()
	}
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum EnumerationCommand {
	Open {
		source_relative_segments: Vec<String>,
	},
	Next {
		cursor: String,
		page_number: u64,
	},
	Close {
		cursor: String,
	},
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Type)]
pub enum EnumerationError {
	Unauthorized,
	AccessDenied,
	InvalidRequest,
	InvalidCursor,
	CursorExpired,
	Busy,
	ResourceLimit,
	SourceUnavailable,
	SourceChanged,
	FilesystemBoundary,
	NestedSourceBoundary,
	SymlinkTraversal,
	NotFound,
	NotDirectory,
	Unsupported,
	Cancelled,
	TimedOut,
	Io,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EnumerateDirectoryOutput {
	Page(DirectoryPage),
	Closed,
	Error { code: EnumerationError },
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct DirectoryPage {
	pub version: u16,
	pub source_device_id: Uuid,
	pub serving_library_id: Uuid,
	pub source_id: Uuid,
	pub source_relative_segments: Vec<String>,
	pub directory_binding: String,
	pub entries: Vec<EnumerationEntry>,
	pub cursor: String,
	pub page_number: u64,
	pub end_of_directory: bool,
	pub incomplete: bool,
	pub consistency: EnumerationConsistency,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub enum EnumerationConsistency {
	LiveNonSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum EnumerationEntry {
	Observed {
		name: String,
		entry_type: EnumerationKind,
		size: u64,
		modified_seconds: i64,
		modified_nanoseconds: u32,
		object_hint: String,
		traversal: Traversal,
	},
	Issue {
		name: Option<String>,
		code: EntryIssue,
	},
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub enum EnumerationKind {
	File,
	Directory,
	Symlink,
	Other,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Type)]
pub enum Traversal {
	Allowed,
	SymlinkBlocked,
	NestedSourceBoundary,
	FilesystemBoundary,
	BoundaryUnknown,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub enum EntryIssue {
	GoneDuringRead,
	PermissionDenied,
	InvalidNameEncoding,
	UnsupportedName,
	BoundaryUnknown,
	Io,
}

pub struct EnumerateDirectoryQuery {
	input: EnumerateDirectoryInput,
}

impl LibraryQuery for EnumerateDirectoryQuery {
	type Input = EnumerateDirectoryInput;
	type Output = EnumerateDirectoryOutput;

	fn from_input(input: Self::Input) -> QueryResult<Self> {
		Ok(Self { input })
	}

	async fn execute(
		self,
		context: Arc<CoreContext>,
		session: SessionContext,
	) -> QueryResult<Self::Output> {
		if serde_json::to_vec(&self.input).map_or(true, |bytes| bytes.len() > 64 * 1024) {
			return Ok(failure(EnumerationError::InvalidRequest));
		}
		let Some(peer) = session.caller.peer() else {
			return Ok(failure(EnumerationError::Unauthorized));
		};
		if session.current_library_id != Some(self.input.serving_library_id) {
			return Ok(failure(EnumerationError::AccessDenied));
		}
		Ok(context
			.directory_enumerations
			.clone()
			.call(context, peer, self.input)
			.await)
	}
}

crate::register_library_query!(EnumerateDirectoryQuery, "agent.enumerate_directory");

/// Ask an owner over existing remote ops; never substitute a replica on old peers.
pub async fn enumerate_on_peer(
	context: &Arc<CoreContext>,
	device: Uuid,
	input: EnumerateDirectoryInput,
) -> anyhow::Result<EnumerateDirectoryOutput> {
	let result = crate::service::network::protocol::remote_ops::call(
		context,
		device,
		"query:agent.enumerate_directory",
		Some(input.serving_library_id),
		serde_json::to_value(&input)?,
	)
	.await;
	let value = match result {
		Ok(value) => value,
		Err(error) if old_peer_error(&error.to_string()) => {
			return Ok(failure(EnumerationError::Unsupported))
		}
		Err(error) => return Err(error),
	};
	let output: EnumerateDirectoryOutput = serde_json::from_value(value)?;
	if let EnumerateDirectoryOutput::Page(page) = &output {
		anyhow::ensure!(
			page.version == 1
				&& page.source_device_id == device
				&& page.source_id == input.source_id
				&& page.serving_library_id == input.serving_library_id,
			"enumeration response identity mismatch"
		);
		anyhow::ensure!(
			page.entries.len() <= PAGE_ENTRIES && serde_json::to_vec(&output)?.len() <= PAGE_BYTES,
			"enumeration response exceeds limits"
		);
		relative(&page.source_relative_segments)
			.map_err(|_| anyhow::anyhow!("invalid response path"))?;
		for entry in &page.entries {
			if let EnumerationEntry::Observed { name, .. } = entry {
				relative(std::slice::from_ref(name))
					.map_err(|_| anyhow::anyhow!("invalid response name"))?;
			}
		}
	}
	Ok(output)
}

fn old_peer_error(message: &str) -> bool {
	matches!(
		message,
		"Unknown method: query:agent.enumerate_directory"
			| "query:agent.enumerate_directory is not allowed from a peer"
	)
}

fn failure(code: EnumerationError) -> EnumerateDirectoryOutput {
	EnumerateDirectoryOutput::Error { code }
}
type Result<T> = std::result::Result<T, EnumerationError>;

fn io_error(error: std::io::Error) -> EnumerationError {
	#[cfg(target_os = "linux")]
	match error.raw_os_error() {
		Some(libc::ELOOP) => return EnumerationError::SymlinkTraversal,
		Some(libc::EXDEV) => return EnumerationError::FilesystemBoundary,
		_ => {}
	}
	use std::io::ErrorKind;
	match error.kind() {
		ErrorKind::NotFound => EnumerationError::NotFound,
		ErrorKind::NotADirectory => EnumerationError::NotDirectory,
		ErrorKind::PermissionDenied => EnumerationError::AccessDenied,
		ErrorKind::Unsupported => EnumerationError::Unsupported,
		ErrorKind::InvalidData => EnumerationError::SourceChanged,
		ErrorKind::InvalidInput => EnumerationError::InvalidRequest,
		_ => EnumerationError::Io,
	}
}

fn grant_error(error: GrantError) -> EnumerationError {
	match error {
		GrantError::UnknownToken | GrantError::Expired | GrantError::Revoked => {
			EnumerationError::Unauthorized
		}
		_ => EnumerationError::AccessDenied,
	}
}

fn relative(segments: &[String]) -> Result<PathBuf> {
	if segments.len() > MAX_SEGMENTS
		|| segments.iter().map(String::len).sum::<usize>() > MAX_PATH_BYTES
		|| segments.iter().any(|s| {
			s.is_empty()
				|| s == "." || s == ".."
				|| s.contains(['/', '\\', '\0', ':'])
				|| s.len() > 255
		}) {
		return Err(EnumerationError::InvalidRequest);
	}
	Ok(segments.iter().collect())
}

struct CursorState {
	iterator: Option<DirectoryIterator>,
	replay: Option<DirectoryPage>,
	touched: Instant,
	incomplete: bool,
	pending: Option<EnumerationEntry>,
}

struct Session {
	peer: Uuid,
	library: Uuid,
	source: Uuid,
	grant: Uuid,
	root: PathBuf,
	segments: Vec<String>,
	closed: AtomicBool,
	operation: Arc<Mutex<()>>,
	state: Arc<Mutex<CursorState>>,
}

/// Ephemeral per-daemon state; a new context gives every old cursor a new epoch.
pub(crate) struct EnumerationSessions {
	epoch: Uuid,
	key: [u8; 32],
	sessions: parking_lot::Mutex<HashMap<Uuid, Arc<Session>>>,
	workers: Arc<Semaphore>,
	reaper_started: AtomicBool,
}

impl Default for EnumerationSessions {
	fn default() -> Self {
		Self {
			epoch: Uuid::new_v4(),
			key: rand::random(),
			sessions: parking_lot::Mutex::new(HashMap::new()),
			workers: Arc::new(Semaphore::new(WORKERS)),
			reaper_started: AtomicBool::new(false),
		}
	}
}

struct CancelOnDrop(Arc<AtomicBool>);
impl Drop for CancelOnDrop {
	fn drop(&mut self) {
		self.0.store(true, Ordering::Release);
	}
}

impl EnumerationSessions {
	fn start_reaper(self: &Arc<Self>) {
		if self.reaper_started.swap(true, Ordering::AcqRel) {
			return;
		}
		let weak = Arc::downgrade(self);
		tokio::spawn(async move {
			loop {
				tokio::time::sleep(Duration::from_secs(1)).await;
				let Some(manager) = weak.upgrade() else {
					return;
				};
				manager.reap();
			}
		});
	}

	fn reap(&self) {
		self.sessions.lock().retain(|_, session| {
			let Ok(_operation) = session.operation.try_lock() else {
				return true;
			};
			let Ok(state) = session.state.try_lock() else {
				return true;
			};
			!session.closed.load(Ordering::Acquire) && state.touched.elapsed() < IDLE
		});
	}

	fn tag(&self, peer: Uuid, library: Uuid, source: Uuid, id: Uuid) -> String {
		let mut hash = blake3::Hasher::new_keyed(&self.key);
		for word in [self.epoch, peer, library, source, id] {
			hash.update(word.as_bytes());
		}
		hash.finalize().to_hex().to_string()
	}

	fn cursor(&self, session: &Session, id: Uuid) -> String {
		format!(
			"{}.{}.{}",
			self.epoch,
			id,
			self.tag(session.peer, session.library, session.source, id)
		)
	}

	fn parse(&self, input: &EnumerateDirectoryInput, peer: Uuid, cursor: &str) -> Result<Uuid> {
		if cursor.len() > 160 {
			return Err(EnumerationError::InvalidCursor);
		}
		let words: Vec<_> = cursor.split('.').collect();
		if words.len() != 3 {
			return Err(EnumerationError::InvalidCursor);
		}
		let epoch = Uuid::parse_str(words[0]).map_err(|_| EnumerationError::InvalidCursor)?;
		let id = Uuid::parse_str(words[1]).map_err(|_| EnumerationError::InvalidCursor)?;
		if epoch != self.epoch {
			return Err(EnumerationError::CursorExpired);
		}
		// Hash equality is checked without early-exit comparison of the MAC.
		let expected = self.tag(peer, input.serving_library_id, input.source_id, id);
		if words[2].len() != expected.len()
			|| words[2]
				.bytes()
				.zip(expected.bytes())
				.fold(0u8, |diff, (a, b)| diff | (a ^ b))
				!= 0
		{
			return Err(EnumerationError::InvalidCursor);
		}
		Ok(id)
	}

	async fn call(
		self: Arc<Self>,
		context: Arc<CoreContext>,
		peer: Uuid,
		input: EnumerateDirectoryInput,
	) -> EnumerateDirectoryOutput {
		self.start_reaper();
		if let EnumerationCommand::Close { cursor } = &input.command {
			return match self.parse(&input, peer, cursor) {
				Ok(id) => {
					if let Some(session) = self.sessions.lock().get(&id) {
						session.closed.store(true, Ordering::Release);
					}
					self.reap();
					EnumerateDirectoryOutput::Closed
				}
				Err(code) => failure(code),
			};
		}
		let Ok(permit) = self.workers.clone().try_acquire_owned() else {
			return failure(EnumerationError::ResourceLimit);
		};
		let cancel = Arc::new(AtomicBool::new(false));
		let _cancel_on_drop = CancelOnDrop(cancel.clone());
		// A timed-out caller cannot free the worker slot while filesystem work is blocked.
		let work = tokio::spawn(async move {
			let _permit = permit;
			let result = self.run(&context, peer, &input, cancel).await;
			if result.as_ref().err().is_some_and(|error| {
				!matches!(
					error,
					EnumerationError::Busy | EnumerationError::InvalidCursor
				)
			}) {
				if let EnumerationCommand::Next { cursor, .. } = &input.command {
					if let Ok(id) = self.parse(&input, peer, cursor) {
						if let Some(session) = self.sessions.lock().get(&id) {
							session.closed.store(true, Ordering::Release);
						}
					}
				}
			}
			self.reap();
			result.unwrap_or_else(failure)
		});
		match tokio::time::timeout(DEADLINE, work).await {
			Ok(Ok(output)) => output,
			Ok(Err(_)) => failure(EnumerationError::Io),
			Err(_) => failure(EnumerationError::TimedOut),
		}
	}

	async fn run(
		self: &Arc<Self>,
		context: &Arc<CoreContext>,
		peer: Uuid,
		input: &EnumerateDirectoryInput,
		cancel: Arc<AtomicBool>,
	) -> Result<EnumerateDirectoryOutput> {
		check_peer(context, peer).await?;
		if input.token.len() > 4096 {
			return Err(EnumerationError::InvalidRequest);
		}
		match &input.command {
			EnumerationCommand::Close { cursor } => {
				let id = self.parse(input, peer, cursor)?;
				if let Some(session) = self.sessions.lock().get(&id) {
					session.closed.store(true, Ordering::Release);
				}
				return Ok(EnumerateDirectoryOutput::Closed);
			}
			EnumerationCommand::Next { cursor, .. } => {
				self.parse(input, peer, cursor)?;
			}
			EnumerationCommand::Open { .. } => {}
		}
		let library = context
			.get_library(input.serving_library_id)
			.await
			.ok_or(EnumerationError::AccessDenied)?;
		let source = live_source(context, input.serving_library_id, input.source_id).await?;
		let (id, session, guard, _operation) = match &input.command {
			EnumerationCommand::Open {
				source_relative_segments,
			} => {
				let rel = relative(source_relative_segments)?;
				let authorized =
					authorize(context, &library, input, peer, &source.root.join(&rel)).await?;
				self.reap();
				let session = Arc::new(Session {
					peer,
					library: input.serving_library_id,
					source: input.source_id,
					grant: authorized.scope.grant_id,
					root: source.root.clone(),
					segments: source_relative_segments.clone(),
					closed: AtomicBool::new(false),
					operation: Arc::new(Mutex::new(())),
					state: Arc::new(Mutex::new(CursorState {
						iterator: None,
						replay: None,
						touched: Instant::now(),
						incomplete: false,
						pending: None,
					})),
				});
				let guard = session
					.state
					.clone()
					.try_lock_owned()
					.map_err(|_| EnumerationError::Busy)?;
				let operation = session
					.operation
					.clone()
					.try_lock_owned()
					.map_err(|_| EnumerationError::Busy)?;
				let id = Uuid::new_v4();
				{
					let mut sessions = self.sessions.lock();
					if sessions.len() >= MAX_SESSIONS
						|| sessions.values().filter(|s| s.peer == peer).count() >= PER_PEER
					{
						return Err(EnumerationError::ResourceLimit);
					}
					sessions.insert(id, session.clone());
				}
				(id, session, guard, operation)
			}
			EnumerationCommand::Next { cursor, .. } => {
				let id = self.parse(input, peer, cursor)?;
				let session = self
					.sessions
					.lock()
					.get(&id)
					.cloned()
					.ok_or(EnumerationError::CursorExpired)?;
				let operation = session
					.operation
					.clone()
					.try_lock_owned()
					.map_err(|_| EnumerationError::Busy)?;
				let guard = session
					.state
					.clone()
					.try_lock_owned()
					.map_err(|_| EnumerationError::Busy)?;
				if session.closed.load(Ordering::Acquire) || guard.touched.elapsed() >= IDLE {
					return Err(EnumerationError::CursorExpired);
				}
				(id, session, guard, operation)
			}
			EnumerationCommand::Close { .. } => unreachable!(),
		};
		let outcome = async {
			let rel = relative(&session.segments)?;
			if session.root != source.root {
				return Err(EnumerationError::SourceChanged);
			}
			let authorized =
				authorize(context, &library, input, peer, &source.root.join(&rel)).await?;
			if authorized.scope.grant_id != session.grant {
				return Err(EnumerationError::AccessDenied);
			}
			let requested = match input.command {
				EnumerationCommand::Next { page_number, .. } => page_number,
				_ => 0,
			};
			if let Some(last) = &guard.replay {
				if requested != last.page_number
					&& (last.end_of_directory || requested != last.page_number.saturating_add(1))
				{
					return Err(EnumerationError::InvalidRequest);
				}
			} else if requested != 0 {
				return Err(EnumerationError::InvalidRequest);
			}
			let nested: Vec<_> = context
				.volume_index()
				.sources()
				.into_iter()
				.filter(|s| s.id != input.source_id && s.root.starts_with(&source.root))
				.map(|s| s.root)
				.collect();
			if nested
				.iter()
				.any(|root| source.root.join(&rel).starts_with(root))
			{
				return Err(EnumerationError::NestedSourceBoundary);
			}
			let root = source.root.clone();
			let device = context
				.device_manager
				.device_id()
				.map_err(|_| EnumerationError::Io)?;
			let cursor = self.cursor(&session, id);
			let session_copy = session.clone();
			let cancel_copy = cancel.clone();
			let page = tokio::task::spawn_blocking(move || {
				let mut guard = guard;
				if cancel_copy.load(Ordering::Acquire)
					|| session_copy.closed.load(Ordering::Acquire)
				{
					return Err(EnumerationError::Cancelled);
				}
				if guard.iterator.is_none() {
					guard.iterator =
						Some(contain::Directory::strict_iterator(&root, &rel).map_err(io_error)?);
				}
				guard
					.iterator
					.as_ref()
					.unwrap()
					.validate(&root, &rel)
					.map_err(io_error)?;
				let output = if let Some(last) = guard
					.replay
					.as_ref()
					.filter(|last| last.page_number == requested)
				{
					last.clone()
				} else {
					read_page(
						&mut guard,
						&root,
						&rel,
						&nested,
						DirectoryPage {
							version: 1,
							source_device_id: device,
							serving_library_id: session_copy.library,
							source_id: session_copy.source,
							source_relative_segments: session_copy.segments.clone(),
							directory_binding: String::new(),
							entries: Vec::new(),
							cursor,
							page_number: requested,
							end_of_directory: false,
							incomplete: false,
							consistency: EnumerationConsistency::LiveNonSnapshot,
						},
						&cancel_copy,
						&session_copy.closed,
					)?
				};
				guard
					.iterator
					.as_ref()
					.unwrap()
					.validate(&root, &rel)
					.map_err(io_error)?;
				guard.replay = Some(output.clone());
				guard.touched = Instant::now();
				Ok(output)
			})
			.await
			.map_err(|_| EnumerationError::Io)??;
			check_peer(context, peer).await?;
			let fresh = live_source(context, input.serving_library_id, input.source_id).await?;
			if fresh.root != session.root {
				return Err(EnumerationError::SourceChanged);
			}
			let final_auth = authorize(
				context,
				&library,
				input,
				peer,
				&source.root.join(relative(&session.segments)?),
			)
			.await?;
			if final_auth.scope.grant_id != session.grant {
				return Err(EnumerationError::AccessDenied);
			}
			if cancel.load(Ordering::Acquire) || session.closed.load(Ordering::Acquire) {
				return Err(EnumerationError::Cancelled);
			}
			let bytes = serde_json::to_vec(&page)
				.map_err(|_| EnumerationError::Io)?
				.len();
			audit::finish(
				library.db().conn(),
				final_auth.audit,
				Some(bytes as u64),
				grants::AuditResult::Ok,
				Duration::ZERO,
			)
			.await
			.map_err(|_| EnumerationError::Io)?;
			let state = session.state.clone();
			let root = session.root.clone();
			let relative = relative(&session.segments)?;
			tokio::task::spawn_blocking(move || {
				let guard = state.try_lock().map_err(|_| EnumerationError::Busy)?;
				guard
					.iterator
					.as_ref()
					.ok_or(EnumerationError::CursorExpired)?
					.validate(&root, &relative)
					.map_err(io_error)
			})
			.await
			.map_err(|_| EnumerationError::Io)??;
			if cancel.load(Ordering::Acquire) || session.closed.load(Ordering::Acquire) {
				return Err(EnumerationError::Cancelled);
			}
			Ok(EnumerateDirectoryOutput::Page(page))
		}
		.await;
		if outcome.is_err() || cancel.load(Ordering::Acquire) {
			session.closed.store(true, Ordering::Release);
		}
		outcome
	}
}

async fn check_peer(context: &CoreContext, peer: Uuid) -> Result<()> {
	let device = DevicePersistence::new(context.key_manager.clone())
		.get_paired_device(peer)
		.await
		.map_err(|_| EnumerationError::Unauthorized)?;
	if device.is_some_and(|d| !matches!(d.trust_level, TrustLevel::Blocked)) {
		Ok(())
	} else {
		Err(EnumerationError::Unauthorized)
	}
}

async fn live_source(
	context: &CoreContext,
	library: Uuid,
	source: Uuid,
) -> Result<crate::ops::indexing::volume_index::SourceStatus> {
	let owner = context
		.get_library(library)
		.await
		.ok_or(EnumerationError::AccessDenied)?;
	let row = crate::ops::sources::registry::get(owner.db().conn(), source)
		.await
		.map_err(|_| EnumerationError::AccessDenied)?;
	if row.data_type != crate::ops::sources::registry::FILESYSTEM {
		return Err(EnumerationError::Unsupported);
	}
	context
		.volume_index()
		.sources_of(library)
		.into_iter()
		.find(|s| s.id == source && s.attached && !s.root.as_os_str().is_empty())
		.ok_or(EnumerationError::SourceUnavailable)
}

async fn authorize(
	context: &CoreContext,
	library: &crate::library::Library,
	input: &EnumerateDirectoryInput,
	peer: Uuid,
	path: &Path,
) -> Result<grants::Authorized> {
	let access = Access {
		meta: grants::RequestMeta {
			device: Some(peer),
			..Default::default()
		},
		..Access::new(
			&input.token,
			"agent.enumerate_directory",
			path,
			GrantCap::Read,
		)
	};
	let authorized = grants::authorize_access_in(context, library, &access)
		.await
		.map_err(grant_error)?;
	let record = grants::verified(context, library.id(), &input.token)
		.await
		.map_err(grant_error)?;
	let minted = grants::store::by_id(library.db().conn(), record.grant_id)
		.await
		.map_err(|_| EnumerationError::Io)?
		.ok_or(EnumerationError::AccessDenied)?;
	if record.source_id != input.source_id
		|| minted.created_by
			!= context
				.device_manager
				.device_id()
				.map_err(|_| EnumerationError::Io)?
				.to_string()
	{
		return Err(EnumerationError::AccessDenied);
	}
	Ok(authorized)
}

fn hint(binding: &contain::enumeration::Binding) -> String {
	blake3::hash(format!("{:?}:{:?}:{}", binding.mount, binding.device, binding.inode).as_bytes())
		.to_hex()
		.to_string()
}

fn read_page(
	state: &mut CursorState,
	root: &Path,
	relative: &Path,
	nested: &[PathBuf],
	mut page: DirectoryPage,
	cancel: &AtomicBool,
	closed: &AtomicBool,
) -> Result<DirectoryPage> {
	let iterator = state.iterator.as_mut().unwrap();
	page.directory_binding = hint(iterator.binding());
	let mut encoded_bytes = serde_json::to_vec(&page)
		.map_err(|_| EnumerationError::Io)?
		.len() + 32;
	for _ in 0..PAGE_ENTRIES {
		if cancel.load(Ordering::Acquire) || closed.load(Ordering::Acquire) {
			return Err(EnumerationError::Cancelled);
		}
		let entry = if let Some(entry) = state.pending.take() {
			entry
		} else {
			let Some(name) = iterator.next_name().map_err(io_error)? else {
				page.end_of_directory = true;
				break;
			};
			match name.to_str() {
				None => EnumerationEntry::Issue {
					name: None,
					code: EntryIssue::InvalidNameEncoding,
				},
				Some(name) if name.contains(['\\', ':']) || name.len() > 255 => {
					EnumerationEntry::Issue {
						name: Some(name.to_owned()),
						code: EntryIssue::UnsupportedName,
					}
				}
				Some(text) => match iterator.stat(&name) {
					Ok(observed) => {
						let entry_type = match observed.stat.kind {
							contain::Kind::File => EnumerationKind::File,
							contain::Kind::Dir => EnumerationKind::Directory,
							contain::Kind::Symlink => EnumerationKind::Symlink,
							contain::Kind::Other => EnumerationKind::Other,
						};
						let traversal = if entry_type == EnumerationKind::Symlink {
							Traversal::SymlinkBlocked
						} else if observed.binding.mount != iterator.binding().mount {
							Traversal::FilesystemBoundary
						} else if nested
							.iter()
							.any(|at| *at == root.join(relative).join(&name))
						{
							Traversal::NestedSourceBoundary
						} else {
							Traversal::Allowed
						};
						EnumerationEntry::Observed {
							name: text.to_owned(),
							entry_type,
							size: observed.stat.len,
							modified_seconds: observed.binding.modified.0,
							modified_nanoseconds: observed.binding.modified.1,
							object_hint: hint(&observed.binding),
							traversal,
						}
					}
					Err(error) => EnumerationEntry::Issue {
						name: Some(text.to_owned()),
						code: match error.kind() {
							std::io::ErrorKind::NotFound => EntryIssue::GoneDuringRead,
							std::io::ErrorKind::PermissionDenied => EntryIssue::PermissionDenied,
							std::io::ErrorKind::Unsupported => EntryIssue::BoundaryUnknown,
							_ => EntryIssue::Io,
						},
					},
				},
			}
		};
		let size = serde_json::to_vec(&entry)
			.map_err(|_| EnumerationError::Io)?
			.len() + 1;
		if encoded_bytes + size > PAGE_BYTES {
			if page.entries.is_empty() {
				return Err(EnumerationError::ResourceLimit);
			}
			state.pending = Some(entry);
			break;
		}
		encoded_bytes += size;
		state.incomplete |= matches!(entry, EnumerationEntry::Issue { .. });
		page.entries.push(entry);
	}
	page.incomplete = state.incomplete;
	if serde_json::to_vec(&page)
		.map_err(|_| EnumerationError::Io)?
		.len() + 32
		> PAGE_BYTES
	{
		return Err(EnumerationError::ResourceLimit);
	}
	Ok(page)
}

#[cfg(test)]
mod tests {
	use super::*;

	fn session(peer: Uuid) -> Arc<Session> {
		Arc::new(Session {
			peer,
			library: Uuid::new_v4(),
			source: Uuid::new_v4(),
			grant: Uuid::new_v4(),
			root: PathBuf::new(),
			segments: Vec::new(),
			closed: AtomicBool::new(false),
			operation: Arc::new(Mutex::new(())),
			state: Arc::new(Mutex::new(CursorState {
				iterator: None,
				replay: None,
				touched: Instant::now(),
				incomplete: false,
				pending: None,
			})),
		})
	}

	#[test]
	fn cursor_mac_binds_peer_library_source_and_epoch() {
		let manager = EnumerationSessions::default();
		let peer = Uuid::new_v4();
		let session = session(peer);
		let id = Uuid::new_v4();
		let cursor = manager.cursor(&session, id);
		let mut input = EnumerateDirectoryInput {
			serving_library_id: session.library,
			source_id: session.source,
			token: "secret".into(),
			command: EnumerationCommand::Next {
				cursor: cursor.clone(),
				page_number: 1,
			},
		};
		assert_eq!(manager.parse(&input, peer, &cursor), Ok(id));
		assert_eq!(
			manager.parse(&input, Uuid::new_v4(), &cursor),
			Err(EnumerationError::InvalidCursor)
		);
		input.source_id = Uuid::new_v4();
		assert_eq!(
			manager.parse(&input, peer, &cursor),
			Err(EnumerationError::InvalidCursor)
		);
		input.source_id = session.source;
		input.serving_library_id = Uuid::new_v4();
		assert_eq!(
			manager.parse(&input, peer, &cursor),
			Err(EnumerationError::InvalidCursor)
		);
		assert_eq!(
			EnumerationSessions::default().parse(&input, peer, &cursor),
			Err(EnumerationError::CursorExpired)
		);
		assert!(!format!("{input:?}").contains("secret"));
	}

	#[tokio::test]
	async fn expiry_close_and_busy_work_keep_resource_accounting() {
		let manager = EnumerationSessions::default();
		let s = session(Uuid::new_v4());
		let id = Uuid::new_v4();
		manager.sessions.lock().insert(id, s.clone());
		s.state.lock().await.touched = Instant::now() - IDLE;
		let busy = s.operation.lock().await;
		assert!(
			s.operation.try_lock().is_err(),
			"one outstanding page per cursor"
		);
		manager.reap();
		assert_eq!(
			manager.sessions.lock().len(),
			1,
			"busy work still owns its slot"
		);
		drop(busy);
		manager.reap();
		assert!(manager.sessions.lock().is_empty());
		manager.sessions.lock().insert(id, s.clone());
		s.state.lock().await.touched = Instant::now();
		s.closed.store(true, Ordering::Release);
		manager.reap();
		assert!(manager.sessions.lock().is_empty());
		let cancel = Arc::new(AtomicBool::new(false));
		drop(CancelOnDrop(cancel.clone()));
		assert!(cancel.load(Ordering::Acquire));
	}

	#[test]
	fn paths_are_portable_and_bounded() {
		assert_eq!(relative(&[]).unwrap(), PathBuf::new());
		for bad in ["..", ".", "", "/absolute", "a/b", "a\\b", "C:foo", "\0"] {
			assert!(relative(&[bad.to_string()]).is_err());
		}
		assert!(relative(&vec!["a".to_owned(); 129]).is_err());
		assert!(relative(&vec!["x".repeat(255); 129]).is_err());
		assert!(relative(&["雪".into(), ".hidden".into()]).is_ok());
		assert!(old_peer_error(
			"Unknown method: query:agent.enumerate_directory"
		));
		assert!(old_peer_error(
			"query:agent.enumerate_directory is not allowed from a peer"
		));
		assert!(!old_peer_error("connect failed"));
	}

	#[cfg(target_os = "linux")]
	#[tokio::test]
	async fn concurrent_next_and_close_under_worker_pressure() {
		use crate::{
			infra::action::LibraryAction,
			ops::{
				files::fixture::Fixture,
				grants::create::{CreateGrantAction, CreateGrantInput},
			},
			service::network::device::{DeviceInfo, DeviceType, PairingType, SessionKeys},
			service::network::utils::identity::NetworkFingerprint,
		};
		let fixture = Fixture::new().await;
		let context = fixture.core.context.clone();
		let peer = Uuid::new_v4();
		DevicePersistence::new(context.key_manager.clone())
			.add_paired_device(
				peer,
				DeviceInfo {
					device_id: peer,
					device_name: "test".into(),
					device_slug: "test".into(),
					device_type: DeviceType::Desktop,
					os_version: "test".into(),
					app_version: "test".into(),
					network_fingerprint: NetworkFingerprint {
						node_id: "test".into(),
						public_key_hash: "test".into(),
					},
					last_seen: chrono::Utc::now(),
				},
				SessionKeys::from_shared_secret(vec![1; 32]),
				None,
				PairingType::Direct,
				None,
				None,
			)
			.await
			.unwrap();
		let source = context
			.volume_index()
			.sources_of(fixture.library.id())
			.into_iter()
			.find(|s| s.root == fixture.source)
			.unwrap()
			.id;
		let grant = CreateGrantAction::from_input(CreateGrantInput {
			path: fixture.source.clone(),
			caps: Some(GrantCap::Read),
			ttl_seconds: None,
			label: None,
			kind: None,
			token_format: None,
		})
		.unwrap()
		.execute(fixture.library.clone(), context.clone())
		.await
		.unwrap();
		let mut input = EnumerateDirectoryInput {
			serving_library_id: fixture.library.id(),
			source_id: source,
			token: grant.token,
			command: EnumerationCommand::Open {
				source_relative_segments: Vec::new(),
			},
		};
		let manager = context.directory_enumerations.clone();
		let output = manager
			.clone()
			.call(context.clone(), peer, input.clone())
			.await;
		let EnumerateDirectoryOutput::Page(page) = output else {
			panic!("open failed: {output:?}");
		};
		let id = manager.parse(&input, peer, &page.cursor).unwrap();
		let session = manager.sessions.lock().get(&id).unwrap().clone();
		let held = session.operation.lock().await;
		input.command = EnumerationCommand::Next {
			cursor: page.cursor.clone(),
			page_number: 0,
		};
		let (a, b) = tokio::join!(
			manager.clone().call(context.clone(), peer, input.clone()),
			manager.clone().call(context.clone(), peer, input.clone())
		);
		assert!(matches!(
			a,
			EnumerateDirectoryOutput::Error {
				code: EnumerationError::Busy
			}
		));
		assert!(matches!(
			b,
			EnumerateDirectoryOutput::Error {
				code: EnumerationError::Busy
			}
		));
		drop(held);
		let replay = manager
			.clone()
			.call(context.clone(), peer, input.clone())
			.await;
		assert_eq!(
			serde_json::to_value(replay).unwrap(),
			serde_json::to_value(EnumerateDirectoryOutput::Page(page.clone())).unwrap()
		);
		let permits = manager
			.workers
			.clone()
			.acquire_many_owned(WORKERS as u32)
			.await
			.unwrap();
		input.command = EnumerationCommand::Close {
			cursor: page.cursor.clone(),
		};
		assert!(matches!(
			manager
				.clone()
				.call(context.clone(), peer, input.clone())
				.await,
			EnumerateDirectoryOutput::Closed
		));
		drop(permits);
		assert!(session.closed.load(Ordering::Acquire));
		input.command = EnumerationCommand::Next {
			cursor: page.cursor,
			page_number: 0,
		};
		assert!(matches!(
			manager.call(context, peer, input).await,
			EnumerateDirectoryOutput::Error {
				code: EnumerationError::CursorExpired
			}
		));
	}

	#[cfg(target_os = "linux")]
	#[test]
	fn encoded_page_budget_retains_overflow_and_cancellation_is_explicit() {
		let root = tempfile::tempdir().unwrap();
		for index in 0..256 {
			std::fs::write(
				root.path()
					.join(format!("{}{index:04}", "\u{1}".repeat(240))),
				[],
			)
			.unwrap();
		}
		let mut state = CursorState {
			iterator: Some(
				contain::Directory::strict_iterator(root.path(), Path::new("")).unwrap(),
			),
			replay: None,
			touched: Instant::now(),
			incomplete: false,
			pending: None,
		};
		let base = DirectoryPage {
			version: 1,
			source_device_id: Uuid::new_v4(),
			serving_library_id: Uuid::new_v4(),
			source_id: Uuid::new_v4(),
			source_relative_segments: vec!["\u{1}".repeat(255); 128],
			directory_binding: String::new(),
			entries: Vec::new(),
			cursor: "x".repeat(138),
			page_number: 0,
			end_of_directory: false,
			incomplete: false,
			consistency: EnumerationConsistency::LiveNonSnapshot,
		};
		let cancel = AtomicBool::new(false);
		let closed = AtomicBool::new(false);
		let first = read_page(
			&mut state,
			root.path(),
			Path::new(""),
			&[],
			base.clone(),
			&cancel,
			&closed,
		)
		.unwrap();
		assert!(first.entries.len() < 256);
		assert!(serde_json::to_vec(&first).unwrap().len() <= PAGE_BYTES);
		let second = read_page(
			&mut state,
			root.path(),
			Path::new(""),
			&[],
			base.clone(),
			&cancel,
			&closed,
		)
		.unwrap();
		assert_eq!(first.entries.len() + second.entries.len(), 256);
		assert!(second.end_of_directory);
		cancel.store(true, Ordering::Release);
		assert!(matches!(
			read_page(
				&mut state,
				root.path(),
				Path::new(""),
				&[],
				base,
				&cancel,
				&closed
			),
			Err(EnumerationError::Cancelled)
		));
	}
}
