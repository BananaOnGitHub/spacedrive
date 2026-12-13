//! Persistent transfer plan header row.
//!
//! Stores stable plan identity, grant reference, destination root, policy,
//! aggregate progress/readiness counters, and explicit consistency limits.
//! Bearer credentials and ephemeral cursors are never stored here.

use sea_orm::entity::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "transfer_plans")]
pub struct Model {
	#[sea_orm(primary_key)]
	pub id: i64,
	#[sea_orm(unique)]
	pub uuid: Uuid,
	pub status: String,
	pub source_device_id: Uuid,
	pub serving_library_id: Uuid,
	pub source_id: Uuid,
	pub grant_id: Uuid,
	pub grant_space_id: Option<Uuid>,
	pub grant_expires_at: Option<DateTimeUtc>,
	pub grant_label: Option<String>,
	pub grant_token_format: Option<String>,
	pub destination_device_id: Uuid,
	pub destination_library_id: Uuid,
	pub destination_source_id: Option<Uuid>,
	pub destination_root_path: String,
	pub mapping_policy_json: String,
	pub consistency: String,
	pub snapshot_guaranteed: bool,
	pub content_identity_guaranteed: bool,
	pub payload_authorization_ready: bool,
	pub payload_blocker: Option<String>,
	pub current_pass: i64,
	pub total_roots: i64,
	pub completed_dirs: i64,
	pub pending_dirs: i64,
	pub incomplete_dirs: i64,
	pub planned_files: i64,
	pub planned_dirs: i64,
	pub planned_bytes: i64,
	pub exclusion_count: i64,
	pub blocking_exclusion_count: i64,
	pub conflict_count: i64,
	pub last_error_code: Option<String>,
	pub last_error_message: Option<String>,
	pub created_at: DateTimeUtc,
	pub updated_at: DateTimeUtc,
	pub completed_at: Option<DateTimeUtc>,
	pub cancelled_at: Option<DateTimeUtc>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
