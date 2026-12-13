//! Live listings use existing owner grants through the remote-ops dispatcher.
#![cfg(target_os = "linux")]
mod helpers;

use std::{path::Path, sync::Arc};

use chrono::Utc;
use helpers::*;
use sd_core::{
	infra::{action::LibraryAction, api::Caller, daemon::rpc::execute_json_operation_with_context},
	ops::grants::{
		create::{CreateGrantAction, CreateGrantInput},
		GrantCap,
	},
	service::network::{
		device::{registry::DeviceRegistry, DeviceInfo, DeviceType, PairingType, SessionKeys},
		protocol::remote_ops::{RemoteOpResponse, RemoteOpsProtocolHandler},
		utils::{identity::NetworkFingerprint, logging::SilentLogger},
	},
};
use sea_orm::{ActiveValue::Set, ColumnTrait, EntityTrait, QueryFilter};
use serde_json::{json, Value};
use tokio::sync::RwLock;
use uuid::Uuid;

async fn fixture() -> anyhow::Result<(IndexingHarness, RemoteOpsProtocolHandler, Uuid)> {
	let harness = IndexingHarnessBuilder::new(format!("agent_enum_{}", Uuid::new_v4().simple()))
		.disable_watcher()
		.build()
		.await?;
	let context = harness.core.context.clone();
	let registry = DeviceRegistry::new_with_policy(
		context.device_manager.clone(),
		context.key_manager.clone(),
		Arc::new(SilentLogger),
		context.peer_data_access().clone(),
	);
	let peer = Uuid::now_v7();
	registry
		.persistence()
		.add_paired_device(
			peer,
			DeviceInfo {
				device_id: peer,
				device_name: "Enumeration peer".into(),
				device_slug: "enumeration-peer".into(),
				device_type: DeviceType::Desktop,
				os_version: "linux".into(),
				app_version: "test".into(),
				network_fingerprint: NetworkFingerprint {
					node_id: "enum-peer".into(),
					public_key_hash: "test".into(),
				},
				last_seen: Utc::now(),
			},
			SessionKeys::from_shared_secret(vec![9; 32]),
			None,
			PairingType::Direct,
			None,
			None,
		)
		.await?;
	Ok((
		harness,
		RemoteOpsProtocolHandler::new(context, Arc::new(RwLock::new(registry))),
		peer,
	))
}

async fn grant(h: &IndexingHarness, root: &Path) -> anyhow::Result<(Uuid, String)> {
	let out = CreateGrantAction::from_input(CreateGrantInput {
		path: root.to_owned(),
		caps: Some(GrantCap::Read),
		ttl_seconds: None,
		label: Some("enumeration test".into()),
		kind: None,
		token_format: None,
	})
	.map_err(anyhow::Error::msg)?
	.execute(h.library.clone(), h.core.context.clone())
	.await?;
	Ok((out.grant.id, out.token))
}

async fn call(
	handler: &RemoteOpsProtocolHandler,
	peer: Uuid,
	library: Uuid,
	source: Uuid,
	token: &str,
	command: Value,
) -> Value {
	let response = handler
		.respond_call(
			peer,
			"query:agent.enumerate_directory".into(),
			Some(library),
			json!({
				"serving_library_id": library, "source_id": source, "token": token, "command": command,
			}),
		)
		.await;
	match response {
		RemoteOpResponse::Ok(value) => value,
		RemoteOpResponse::Err(_) => json!({"rpc_error":true}),
		_ => panic!("operation did not dispatch"),
	}
}

fn open(parts: &[&str]) -> Value {
	json!({"kind":"open", "source_relative_segments":parts})
}
fn next(page: &Value, n: u64) -> Value {
	json!({"kind":"next","cursor":page["cursor"],"page_number":n})
}

#[tokio::test]
async fn live_pages_empty_types_unicode_replay_and_revocation() -> anyhow::Result<()> {
	let (h, handler, peer) = fixture().await?;
	let dir = h.create_test_dir("source").await?;
	std::fs::create_dir_all(dir.path().join("nested/empty"))?;
	std::fs::write(dir.path().join("zero"), [])?;
	let source = dir.track().await?.id;
	let (grant_id, token) = grant(&h, dir.path()).await?;
	let lib = h.library.id();
	// These names deliberately do not require a refreshed source catalog.
	for i in 0..600 {
		std::fs::write(dir.path().join(format!("page-{i:04}")), [])?;
	}
	std::fs::write(dir.path().join(".雪-😀"), [])?;
	let first = call(&handler, peer, lib, source, &token, open(&[])).await;
	assert_eq!(first["kind"], "page");
	assert_eq!(first["entries"].as_array().unwrap().len(), 256);
	let replay = call(&handler, peer, lib, source, &token, next(&first, 0)).await;
	assert_eq!(replay, first);
	let mut names = std::collections::HashSet::new();
	let mut page = first.clone();
	loop {
		for entry in page["entries"].as_array().unwrap() {
			assert!(names.insert(entry["name"].as_str().unwrap().to_string()));
		}
		if page["end_of_directory"] == true {
			break;
		}
		page = call(
			&handler,
			peer,
			lib,
			source,
			&token,
			next(&page, page["page_number"].as_u64().unwrap() + 1),
		)
		.await;
		assert_eq!(page["kind"], "page");
	}
	assert_eq!(names.len(), 603);
	assert!(names.contains(".雪-😀"));
	// Grant-only peers cannot query grant audit history remotely; inspect
	// the owner's local audit log instead.
	let peer_audit = handler
		.respond_call(
			peer,
			"query:grants.audit".into(),
			Some(lib),
			json!({"grant_id":grant_id,"limit":100}),
		)
		.await;
	assert!(
		matches!(peer_audit, RemoteOpResponse::Err(_)),
		"{peer_audit:?}"
	);
	let audit = execute_json_operation_with_context(
		"query:grants.audit",
		Some(lib),
		json!({"grant_id":grant_id,"limit":100}),
		&h.core.context,
		Caller::Local,
		None,
	)
	.await
	.map_err(anyhow::Error::msg)?;
	assert!(audit["entries"]
		.as_array()
		.unwrap()
		.iter()
		.any(|row| row["op"] == "agent.enumerate_directory" && row["peer_device"] == json!(peer)));
	let empty = call(
		&handler,
		peer,
		lib,
		source,
		&token,
		open(&["nested", "empty"]),
	)
	.await;
	assert_eq!(empty["end_of_directory"], true);
	assert_eq!(empty["entries"].as_array().unwrap().len(), 0);
	let missing = call(&handler, peer, lib, source, &token, open(&["missing"])).await;
	assert_eq!(missing["code"], "NotFound");
	let file = call(&handler, peer, lib, source, &token, open(&["zero"])).await;
	assert_eq!(file["code"], "NotDirectory");
	// Close is idempotent without a live credential, but still bound to its peer.
	for _ in 0..2 {
		assert_eq!(
			call(
				&handler,
				peer,
				lib,
				source,
				"",
				json!({"kind":"close","cursor":empty["cursor"]})
			)
			.await["kind"],
			"closed"
		);
	}
	sd_core::ops::grants::store::revoke(h.library.db().conn(), grant_id).await?;
	assert_eq!(
		call(&handler, peer, lib, source, &token, next(&first, 1)).await["code"],
		"Unauthorized"
	);
	Ok(())
}

#[tokio::test]
async fn credentials_names_boundaries_and_replacement_fail_closed() -> anyhow::Result<()> {
	use std::os::unix::{ffi::OsStrExt, fs::symlink};
	let (h, handler, peer) = fixture().await?;
	let dir = h.create_test_dir("source").await?;
	std::fs::create_dir_all(dir.path().join("child"))?;
	std::fs::write(dir.path().join("zero"), [])?;
	let source = dir.track().await?.id;
	let (_, token) = grant(&h, dir.path()).await?;
	let lib = h.library.id();
	assert_eq!(
		call(&handler, Uuid::new_v4(), lib, source, &token, open(&[])).await["rpc_error"],
		true
	);
	for bad in ["", "sdg_invalid"] {
		assert_eq!(
			call(&handler, peer, lib, source, bad, open(&[])).await["code"],
			"Unauthorized"
		);
	}
	assert_eq!(
		call(&handler, peer, lib, Uuid::new_v4(), &token, open(&[])).await["code"],
		"AccessDenied"
	);
	assert_eq!(
		call(&handler, peer, Uuid::new_v4(), source, &token, open(&[])).await["rpc_error"],
		true
	);
	assert_eq!(
		call(&handler, peer, lib, source, &token, open(&[".."])).await["code"],
		"InvalidRequest"
	);
	symlink("child", dir.path().join("inside"))?;
	assert_eq!(
		call(&handler, peer, lib, source, &token, open(&["inside"])).await["kind"],
		"error"
	);
	let nested = h
		.core
		.context
		.volume_index()
		.sources_of(lib)
		.into_iter()
		.find(|s| s.id == source)
		.unwrap()
		.root
		.join("child");
	sd_core::ops::sources::track::track_and_index(
		&h.library,
		&h.core.context,
		nested.clone(),
		None,
		&Default::default(),
	)
	.await?;
	std::fs::write(
		dir.path().join(std::ffi::OsStr::from_bytes(b"bad-\xff")),
		[],
	)?;
	for name in ["literal\\name", "literal:name"] {
		std::fs::write(dir.path().join(name), [])?;
	}
	let page = call(&handler, peer, lib, source, &token, open(&[])).await;
	assert_eq!(page["kind"], "page");
	assert_eq!(page["incomplete"], true);
	assert!(page["entries"]
		.as_array()
		.unwrap()
		.iter()
		.any(|e| e["code"] == "InvalidNameEncoding"));
	for name in ["literal\\name", "literal:name"] {
		assert!(page["entries"]
			.as_array()
			.unwrap()
			.iter()
			.any(|e| e["name"] == name && e["code"] == "UnsupportedName"));
	}
	assert!(page["entries"]
		.as_array()
		.unwrap()
		.iter()
		.any(|e| e["name"] == "child" && e["traversal"] == "NestedSourceBoundary"));
	assert!(page["entries"]
		.as_array()
		.unwrap()
		.iter()
		.any(|e| e["name"] == "inside" && e["traversal"] == "SymlinkBlocked"));
	std::fs::rename(dir.path().join("zero"), dir.path().join("changed"))?;
	assert_eq!(
		call(&handler, peer, lib, source, &token, next(&page, 0)).await["code"],
		"SourceChanged"
	);
	let newpage = call(&handler, peer, lib, source, &token, open(&[])).await;
	std::fs::rename(dir.path(), dir.path().with_extension("old"))?;
	std::fs::create_dir(dir.path())?;
	assert_eq!(
		call(&handler, peer, lib, source, &token, next(&newpage, 0)).await["code"],
		"SourceChanged"
	);
	Ok(())
}

#[tokio::test]
async fn expiration_scope_and_session_quotas() -> anyhow::Result<()> {
	let (h, handler, peer) = fixture().await?;
	let dir = h.create_test_dir("source").await?;
	std::fs::create_dir(dir.path().join("only"))?;
	std::fs::write(dir.path().join("secret"), [])?;
	let source = dir.track().await?.id;
	let (id, token) = grant(&h, &dir.path().join("only")).await?;
	let lib = h.library.id();
	assert_eq!(
		call(&handler, peer, lib, source, &token, open(&[])).await["code"],
		"AccessDenied"
	);
	for _ in 0..4 {
		assert_eq!(
			call(&handler, peer, lib, source, &token, open(&["only"])).await["kind"],
			"page"
		);
	}
	assert_eq!(
		call(&handler, peer, lib, source, &token, open(&["only"])).await["code"],
		"ResourceLimit"
	);
	use sd_core::infra::db::entities::agent_grant;
	agent_grant::Entity::update_many()
		.filter(agent_grant::Column::Uuid.eq(id))
		.set(agent_grant::ActiveModel {
			expires_at: Set(Utc::now() - chrono::Duration::seconds(1)),
			..Default::default()
		})
		.exec(h.library.db().conn())
		.await?;
	assert_eq!(
		call(&handler, peer, lib, source, &token, open(&["only"])).await["code"],
		"Unauthorized"
	);
	h.core.context.volume_index().detach_library(lib);
	assert_eq!(
		call(&handler, peer, lib, source, &token, open(&["only"])).await["code"],
		"SourceUnavailable"
	);
	Ok(())
}
