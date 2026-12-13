use serde::{Deserialize, Serialize};
use specta::Type;
use uuid::Uuid;

use crate::service::network::device::PeerDataAccessMode;

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct DeviceDataAccessInput {
	/// Target paired device UUID.
	pub device_id: Uuid,
	/// Owner-selected data-access classification for this peer.
	pub mode: PeerDataAccessMode,
}

#[derive(Debug, Clone, Serialize, Deserialize, Type)]
pub struct DeviceDataAccessQueryInput {
	/// Paired device UUID to inspect.
	pub device_id: Uuid,
}
