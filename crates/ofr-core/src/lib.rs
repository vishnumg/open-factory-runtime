//! ofr-core: the runtime for Open Factory Spec factories.
//!
//! A trigger with a target and a prompt starts a task. A task is a root run and
//! its child runs (§5.7). Each run gets a sandbox from the runner adapter and a
//! session from the harness adapter, and everything that happens is recorded
//! in the store and broadcast on the activity stream.
//!
//! This is the first slice of phase 2: manual triggers that target a worker,
//! one harness turn per run, and `spawn_worker` on the control server.
//! Blueprints and gates come next.

pub mod adapters;
mod control;
mod runtime;

pub use adapters::*;
pub use control::CONTROL_SERVER_NAME;
pub use runtime::{Adapters, Runtime, RuntimeConfig, RuntimeError};
