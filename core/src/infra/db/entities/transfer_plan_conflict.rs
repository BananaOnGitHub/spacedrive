//! Explicit destination conflicts and invalid destination name violations.

use sea_orm::entity::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "transfer_plan_conflicts")]
pub struct Model {
	#[sea_orm(primary_key)]
	pub id: i64,
	#[sea_orm(unique)]
	pub uuid: Uuid,
	pub plan_id: Uuid,
	pub conflict_key: String,
	pub conflict_kind: String,
	pub primary_entry_id: Option<Uuid>,
	pub conflicting_entry_id: Option<Uuid>,
	pub dest_rel_json: String,
	pub dest_rel_key: String,
	pub dest_folded_key: String,
	pub source_rel_primary_json: Option<String>,
	pub source_rel_conflicting_json: Option<String>,
	pub original_name: String,
	pub conflicting_name: Option<String>,
	pub resolved: bool,
	pub detail: String,
	pub created_at: DateTimeUtc,
	pub updated_at: DateTimeUtc,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
