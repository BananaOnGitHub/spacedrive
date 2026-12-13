//! Discovered planned files and directories within a transfer plan.

use sea_orm::entity::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "transfer_plan_entries")]
pub struct Model {
	#[sea_orm(primary_key)]
	pub id: i64,
	#[sea_orm(unique)]
	pub uuid: Uuid,
	pub plan_id: Uuid,
	pub root_id: Uuid,
	pub attempt_id: Uuid,
	pub plan_pass: i64,
	pub parent_rel_key: String,
	pub source_rel_json: String,
	pub source_rel_key: String,
	pub source_name: String,
	pub dest_rel_json: String,
	pub dest_rel_key: String,
	pub dest_nfc_key: String,
	pub dest_folded_key: String,
	pub dest_parent_folded_key: String,
	pub dest_name: String,
	pub kind: String,
	pub size: i64,
	pub modified_seconds: Option<i64>,
	pub modified_nanoseconds: Option<i32>,
	pub observed_object_hint: Option<String>,
	pub traversal: String,
	pub consistency: String,
	pub state: String,
	pub metadata_changed: bool,
	pub created_at: DateTimeUtc,
	pub updated_at: DateTimeUtc,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
