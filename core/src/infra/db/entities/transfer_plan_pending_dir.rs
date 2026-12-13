//! Durable directory traversal work queue and completion tracking.

use sea_orm::entity::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "transfer_plan_pending_dirs")]
pub struct Model {
	#[sea_orm(primary_key)]
	pub id: i64,
	#[sea_orm(unique)]
	pub uuid: Uuid,
	pub plan_id: Uuid,
	pub root_id: Uuid,
	pub discovered_by_attempt_id: Option<Uuid>,
	pub queue_slot: Uuid,
	pub dir_rel_json: String,
	pub dir_rel_key: String,
	pub dest_rel_json: String,
	pub dest_rel_key: String,
	pub depth: i32,
	pub status: String,
	pub plan_pass: i64,
	pub retry_count: i32,
	pub active_attempt_id: Option<Uuid>,
	pub completed_attempt_id: Option<Uuid>,
	pub last_directory_binding: Option<String>,
	pub last_error_code: Option<String>,
	pub last_error_message: Option<String>,
	pub created_at: DateTimeUtc,
	pub updated_at: DateTimeUtc,
	pub completed_at: Option<DateTimeUtc>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
