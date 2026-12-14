//! ofr-core: the runtime for Open Factory Spec factories.
//!
//! A trigger with a target and a prompt starts a task. A task is a root run and
//! its child runs (§5.7). Each run gets a sandbox from the runner adapter and a
//! session from the harness adapter, and everything that happens is recorded
//! in the store and broadcast on the activity stream.
//!
//! Manual triggers and automations (§5.4) start tasks at a worker or a
//! blueprint stage. Automations fire on schedules and on events delivered to
//! ofrd's ingress: custom webhooks (§5.6) and GitHub's webhooks. With a
//! blueprint, core walks it (§5.3): the scope's worker names each edge with
//! `finish_stage`, gates pause runs until a person answers, and every stage of
//! another worker is a child run. Without one, workers hand work on with
//! `spawn_worker` (§5.2).

pub mod adapters;
mod automations;
mod blueprint;
mod control;
pub mod ingress;
mod runtime;
mod scope;
pub mod triggers;

pub use adapters::*;
pub use automations::{IngressRequest, IngressResponse, Source, ingress_path};
pub use control::CONTROL_SERVER_NAME;
pub use runtime::{Adapters, EVENT_PAYLOAD, Runtime, RuntimeConfig, RuntimeError};
