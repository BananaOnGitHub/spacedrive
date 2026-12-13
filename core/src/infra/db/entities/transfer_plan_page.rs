//! Accepted enumeration page receipts for deduplication and recovery auditing.

use sea_orm::entity::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "transfer_plan_pages")]
pub struct Model {
	#[sea_orm(primary_key)]
	pub id: i64,
	pub plan_id: Uuid,
	pub attempt_id: Uuid,
	pub page_number: i64,
	pub directory_binding: String,
	pub entry_count: i32,
	pub issue_count: i32,
	pub end_of_directory: bool,
	pub incomplete: bool,
	pub consistency: String,
	pub page_digest: String,
	pub received_at: DateTimeUtc,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
