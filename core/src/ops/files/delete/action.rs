//! File delete action handler

use super::input::{DeleteTargets, FileDeleteInput};
use super::job::{DeleteJob, DeleteMode, DeleteOptions};
use crate::{
	context::CoreContext,
	infra::action::{error::ActionError, LibraryAction},
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileDeleteAction {
	pub targets: DeleteTargets,
	pub options: DeleteOptions,
}

impl LibraryAction for FileDeleteAction {
	type Input = FileDeleteInput;
	type Output = crate::infra::job::handle::JobReceipt;

	fn from_input(input: Self::Input) -> Result<Self, String> {
		input.validate().map_err(|errors| errors.join("; "))?;
		Ok(FileDeleteAction {
			targets: input.targets,
			options: DeleteOptions {
				permanent: input.permanent,
				recursive: input.recursive,
			},
		})
	}

	async fn execute(
		self,
		library: std::sync::Arc<crate::library::Library>,
		context: Arc<CoreContext>,
	) -> Result<Self::Output, ActionError> {
		if let Some(peer_id) = crate::infra::api::Caller::current().peer() {
			let trusted = context
				.peer_data_access
				.evaluate_for_device(peer_id)
				.await
				.is_ok_and(|ev| {
					ev.mode == crate::service::network::device::PeerDataAccessMode::LegacyTrusted
				});
			if !trusted {
				return Err(ActionError::PermissionDenied {
					action: self.action_kind().to_string(),
					reason: "peer is restricted to grant_only data access".to_string(),
				});
			}
		}

		let mode = if self.options.permanent {
			DeleteMode::Permanent
		} else {
			DeleteMode::Trash
		};

		let job_handle = library
			.jobs()
			.dispatch(DeleteJob::new(self.targets, mode))
			.await
			.map_err(ActionError::Job)?;

		Ok(job_handle.into())
	}

	fn action_kind(&self) -> &'static str {
		"files.delete"
	}
}

crate::register_library_action!(FileDeleteAction, "files.delete");
