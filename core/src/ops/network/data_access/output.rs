use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use specta::Type;
use uuid::Uuid;

use crate::service::network::device::{PeerDataAccessMode, PeerDataAccessStatus};

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct DeviceDataAccessOutput {
	pub device_id: Uuid,
	pub mode: PeerDataAccessMode,
	pub endpoint_id: Option<String>,
	pub pairing_incarnation: Option<Uuid>,
	pub updated_at: Option<DateTime<Utc>>,
	pub legacy_trusted_bound: bool,
}

impl From<PeerDataAccessStatus> for DeviceDataAccessOutput {
	fn from(status: PeerDataAccessStatus) -> Self {
		Self {
			device_id: status.device_id,
			mode: status.mode,
			endpoint_id: status.endpoint_id,
			pairing_incarnation: status.pairing_incarnation,
			updated_at: status.updated_at,
			legacy_trusted_bound: status.legacy_trusted_bound,
		}
	}
}
