//! Directory enumeration attempts for a transfer plan.
//!
//! Distinguishes initial enumeration from retries and subsequent passes so
//! observations from interrupted or invalidated attempts are never silently merged.

use sea_orm::entity::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "transfer_plan_attempts")]
pub struct Model {
	#[sea_orm(primary_key)]
	pub id: i64,
	#[sea_orm(unique)]
	pub uuid: Uuid,
	pub plan_id: Uuid,
	pub root_id: Uuid,
	pub pending_dir_id: Uuid,
	pub plan_pass: i64,
	pub attempt_number: i32,
	pub dir_rel_json: String,
	pub dir_rel_key: String,
	pub status: String,
	pub consistency: String,
	pub observed_directory_binding: Option<String>,
	pub last_page_number: Option<i64>,
	pub pages_persisted: i64,
	pub entries_observed: i64,
	pub issues_observed: i64,
	pub end_of_directory: bool,
	pub incomplete: bool,
	pub error_code: Option<String>,
	pub error_message: Option<String>,
	pub started_at: DateTimeUtc,
	pub updated_at: DateTimeUtc,
	pub finished_at: Option<DateTimeUtc>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
