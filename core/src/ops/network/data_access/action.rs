use std::sync::Arc;

use tracing::info;

use super::{DeviceDataAccessInput, DeviceDataAccessOutput, DeviceDataAccessQueryInput};
use crate::{
	context::CoreContext,
	infra::{
		action::{error::ActionError, CoreAction},
		api::Caller,
		query::{CoreQuery, QueryError, QueryResult},
	},
	service::network::device::PeerDataAccessError,
};

/// Change a paired peer's owner-local data-access policy.
///
/// Refused when invoked by any peer over remote ops. Downgrading to
/// `grant_only` closes admission, cancels active legacy operations, closes
/// legacy-only ALPN connections, and drains in-flight work before returning.
pub struct DeviceDataAccessAction {
	input: DeviceDataAccessInput,
}

impl CoreAction for DeviceDataAccessAction {
	type Input = DeviceDataAccessInput;
	type Output = DeviceDataAccessOutput;

	fn from_input(input: Self::Input) -> Result<Self, String> {
		Ok(Self { input })
	}

	async fn execute(self, context: Arc<CoreContext>) -> Result<Self::Output, ActionError> {
		if Caller::current().peer().is_some() {
			return Err(ActionError::PermissionDenied {
				action: self.action_kind().into(),
				reason: "a paired device cannot change its own data-access policy".into(),
			});
		}

		let status = context
			.peer_data_access
			.set_mode(self.input.device_id, self.input.mode)
			.await
			.map_err(|err| match err {
				PeerDataAccessError::DeviceNotPaired(id) => ActionError::DeviceNotFound(id),
				PeerDataAccessError::DeviceBlocked(id) => ActionError::PermissionDenied {
					action: "network.device.data_access".into(),
					reason: format!("device {id} is blocked"),
				},
				PeerDataAccessError::IdentityMismatch { device_id } => ActionError::Validation {
					field: "device_id".into(),
					message: format!(
						"paired device {device_id} lacks a valid Iroh endpoint identity"
					),
				},
				other => ActionError::Internal(other.to_string()),
			})?;

		info!(
			device_id = %status.device_id,
			mode = ?status.mode,
			"updated owner-side peer data-access policy"
		);

		Ok(status.into())
	}

	fn action_kind(&self) -> &'static str {
		"network.device.data_access"
	}
}

crate::register_core_action!(DeviceDataAccessAction, "network.device.data_access");

/// Inspect a paired peer's effective owner-local data-access policy.
///
/// Refused when invoked by any peer over remote ops.
#[derive(Debug, Clone)]
pub struct DeviceDataAccessQuery {
	input: DeviceDataAccessQueryInput,
}

impl CoreQuery for DeviceDataAccessQuery {
	type Input = DeviceDataAccessQueryInput;
	type Output = DeviceDataAccessOutput;

	fn from_input(input: Self::Input) -> QueryResult<Self> {
		Ok(Self { input })
	}

	async fn execute(
		self,
		context: Arc<CoreContext>,
		session: crate::infra::api::SessionContext,
	) -> QueryResult<Self::Output> {
		if session.caller.peer().is_some() || Caller::current().peer().is_some() {
			return Err(QueryError::PermissionDenied {
				query: "network.device.data_access.get".into(),
				reason: "a paired device cannot inspect owner peer data-access policies".into(),
			});
		}

		let status = context
			.peer_data_access
			.status_for_device(self.input.device_id)
			.await;
		Ok(status.into())
	}
}

crate::register_core_query!(DeviceDataAccessQuery, "network.device.data_access.get");
