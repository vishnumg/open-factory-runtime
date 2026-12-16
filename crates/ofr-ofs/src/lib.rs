//! ofr-ofs: the foundation of ofr, a runtime for the
//! [Open Factory Spec](https://github.com/warpdotdev/open-factory-spec).
//!
//! It runs the factory pipeline: **load** a factory tree (§2, §3), **validate**
//! it against the spec's schemas and cross-file rules (§1, §5), and **resolve**
//! each worker and stage into a run spec (§4). Its only I/O is reading the tree.
//!
//! ```no_run
//! let report = ofr_ofs::load(std::path::Path::new("my-factory"))?;
//! for d in &report.diagnostics {
//!     eprintln!("{d}");
//! }
//! if let Some(factory) = report.factory {
//!     let resolved = factory.resolve();
//!     println!("{}", resolved.workers.len());
//! }
//! # Ok::<(), ofr_ofs::LoadError>(())
//! ```

mod diagnostic;
mod frontmatter;
mod init;
mod load;
pub mod model;
mod resolve;
mod rules;
mod schema;
mod yaml;

pub use diagnostic::{Diagnostic, Severity};
pub use init::starter;
pub use load::{Automation, Factory, LoadError, Report, Scorer, Skill, Suite, Worker, load};
pub use resolve::{
    CORRECTNESS, DEFAULT_HARNESS, Execution, KNOWN_HARNESSES, ResolvedFactory, ResolvedHarness, ResolvedRepo,
    ResolvedRunner, RunSpec, StageSpec, parse_model,
};

/// The Open Factory Spec version ofr reads.
pub const SPEC_VERSION: &str = "0.1";

/// The open-factory-spec commit the vendored schemas come from.
pub const SPEC_COMMIT: &str = "a2e08ab586c0c962b19a74cec89781c8bd6f88fa";
