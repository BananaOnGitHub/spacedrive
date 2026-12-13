//! Explicit exclusions and enumeration issues recorded on a transfer plan.

use sea_orm::entity::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "transfer_plan_exclusions")]
pub struct Model {
	#[sea_orm(primary_key)]
	pub id: i64,
	#[sea_orm(unique)]
	pub uuid: Uuid,
	pub plan_id: Uuid,
	pub root_id: Option<Uuid>,
	pub attempt_id: Option<Uuid>,
	pub plan_pass: i64,
	pub source_rel_json: String,
	pub source_rel_key: String,
	pub exact_name: Option<String>,
	pub entry_kind: Option<String>,
	pub reason: String,
	pub blocks_readiness: bool,
	pub resolved_by_user: bool,
	pub state: String,
	pub detail: Option<String>,
	pub created_at: DateTimeUtc,
	pub updated_at: DateTimeUtc,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
