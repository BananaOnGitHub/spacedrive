//! Enumerator abstraction and deterministic lifecycle observer hooks.
//!
//! Production enumeration calls `agent_enumeration::enumerate_on_peer`.
//! Tests may inject a custom `DirectoryEnumerator` or attach a
//! `PlannerObserver` keyed by `plan_id` for deterministic synchronization.

use std::{
	collections::HashMap,
	sync::{Arc, Mutex, OnceLock},
};

use uuid::Uuid;

use crate::{
	context::CoreContext,
	ops::agent_enumeration::{self, EnumerateDirectoryInput, EnumerateDirectoryOutput},
};

#[async_trait::async_trait]
pub trait DirectoryEnumerator: Send + Sync {
	async fn enumerate(
		&self,
		context: &Arc<CoreContext>,
		input: EnumerateDirectoryInput,
	) -> anyhow::Result<EnumerateDirectoryOutput>;
}

/// Default enumerator invoking `query:agent.enumerate_directory` over remote ops.
pub struct PeerDirectoryEnumerator {
	pub device_id: Uuid,
}

#[async_trait::async_trait]
impl DirectoryEnumerator for PeerDirectoryEnumerator {
	async fn enumerate(
		&self,
		context: &Arc<CoreContext>,
		input: EnumerateDirectoryInput,
	) -> anyhow::Result<EnumerateDirectoryOutput> {
		agent_enumeration::enumerate_on_peer(context, self.device_id, input).await
	}
}

/// Deterministic lifecycle hooks emitted by the transfer planner during enumeration.
#[derive(Debug, Clone)]
pub enum PlannerLifecycleHook {
	DirectoryOpened {
		plan_id: Uuid,
		pending_dir_id: Uuid,
		attempt_id: Uuid,
		dir_segments: Vec<String>,
		page_number: u64,
	},
	PagePersisted {
		plan_id: Uuid,
		pending_dir_id: Uuid,
		attempt_id: Uuid,
		dir_segments: Vec<String>,
		page_number: u64,
		end_of_directory: bool,
	},
	DirectoryCompleted {
		plan_id: Uuid,
		pending_dir_id: Uuid,
		attempt_id: Uuid,
		dir_segments: Vec<String>,
	},
	AttemptInvalidated {
		plan_id: Uuid,
		pending_dir_id: Uuid,
		attempt_id: Uuid,
		dir_segments: Vec<String>,
		reason: String,
	},
}

/// Action returned by a [`PlannerObserver`] at a lifecycle hook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlannerHookAction {
	Continue,
	AbortProcessSimulated,
}

#[async_trait::async_trait]
pub trait PlannerObserver: Send + Sync {
	async fn on_event(&self, event: PlannerLifecycleHook) -> PlannerHookAction;
}

static OBSERVERS: OnceLock<Mutex<HashMap<Uuid, Arc<dyn PlannerObserver>>>> = OnceLock::new();

fn observer_map() -> &'static Mutex<HashMap<Uuid, Arc<dyn PlannerObserver>>> {
	OBSERVERS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn register_planner_observer(plan_id: Uuid, observer: Arc<dyn PlannerObserver>) {
	observer_map().lock().unwrap().insert(plan_id, observer);
}

pub fn unregister_planner_observer(plan_id: Uuid) {
	observer_map().lock().unwrap().remove(&plan_id);
}

pub(crate) async fn notify_observer(
	plan_id: Uuid,
	event: PlannerLifecycleHook,
) -> PlannerHookAction {
	let observer = observer_map().lock().unwrap().get(&plan_id).cloned();
	match observer {
		Some(obs) => obs.on_event(event).await,
		None => PlannerHookAction::Continue,
	}
}
