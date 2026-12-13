//! Selected source-relative roots and their destination prefix mappings.

use sea_orm::entity::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "transfer_plan_roots")]
pub struct Model {
	#[sea_orm(primary_key)]
	pub id: i64,
	#[sea_orm(unique)]
	pub uuid: Uuid,
	pub plan_id: Uuid,
	pub order_index: i32,
	pub source_rel_json: String,
	pub source_rel_key: String,
	pub dest_rel_json: String,
	pub dest_rel_key: String,
	pub dest_nfc_key: String,
	pub dest_folded_key: String,
	pub disposition: String,
	pub collapsed_into_root_id: Option<Uuid>,
	pub created_at: DateTimeUtc,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}
