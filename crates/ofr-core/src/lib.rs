//! ofr-core: the runtime for Open Factory Spec factories.
//!
//! A trigger with a target and a prompt starts a task. A task is a root run and
//! its child runs (§5.7). Each run gets a sandbox from the runner adapter and a
//! session from the harness adapter, and everything that happens is recorded
//! in the store and broadcast on the activity stream.
//!
//! Manual triggers and automations (§5.4) start tasks at a worker or a
//! blueprint stage. Automations fire on schedules and on events delivered to
//! ofrd's ingress: custom webhooks (§5.6), GitHub's webhooks and Slack's
//! events. A task started from a Slack thread talks there: it posts its
//! questions and result, and takes answers from replies. With a
//! blueprint, core walks it (§5.3): the scope's worker names each edge with
//! `finish_stage`, gates pause runs until a person answers, and every stage of
//! another worker is a child run. Without one, workers hand work on with
//! `spawn_worker` (§5.2).
//!
//! A task the foreman runs, started by hand or in a thread, is a conversation:
//! after each of the foreman's turns it waits for your next message (see `chat`).
//!
//! Its foreman can follow pull requests, and hears when one merges (see `follow`).
//!
//! Scorers judge runs, stage visits and whole tasks in judge runs of their
//! own (see `scoring`, §5.7).
//!
//! Every task can be exported as an OpenTelemetry trace (see `telemetry`).
//!
//! Each task keeps a journal, so a restarted ofrd picks up tasks that were
//! waiting for a person where they were (see `journal`; ofr's choice).

pub mod adapters;
mod automations;
mod benchmarks;
mod blueprint;
mod chat;
mod control;
mod conversation;
mod deliverables;
pub mod egress;
mod files;
mod follow;
mod github;
pub mod identity;
pub mod ingress;
mod journal;
mod limits;
mod lists;
mod past;
mod places;
mod rounds;
mod runtime;
mod scope;
mod scoring;
mod sealed;
mod secrets;
pub mod telemetry;
mod tries;
pub mod triggers;

pub use adapters::*;
pub use automations::{IngressRequest, IngressResponse, LINEAR_PATH, SLACK_PATH, Source, ingress_path};
pub use control::CONTROL_SERVER_NAME;
pub use egress::{Egress, EgressPolicy};
pub use ofr_types::SecretSource;
pub use runtime::{Adapters, EVENT_PAYLOAD, Runtime, RuntimeConfig, RuntimeError};
pub use telemetry::TelemetryConfig;
pub use triggers::LINEAR_COMMENT;
