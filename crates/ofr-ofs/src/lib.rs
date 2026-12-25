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
mod unsupported;
mod yaml;

pub use diagnostic::{Diagnostic, Severity};
pub use init::starter;
pub use load::{Automation, Factory, LoadError, Report, Scorer, Skill, Suite, Worker, load};
pub use resolve::{
    CORRECTNESS, DEFAULT_HARNESS, Execution, KNOWN_HARNESSES, ResolvedFactory, ResolvedHarness, ResolvedRepo,
    ResolvedRunner, RunSpec, StageSpec, parse_model,
};

/// A version of the Open Factory Spec that ofr reads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum SpecVersion {
    #[default]
    V0_1,
    /// Without its optional parts: hooks and shared components are refused.
    V0_2_0,
}

impl SpecVersion {
    pub const ALL: [Self; 2] = [Self::V0_1, Self::V0_2_0];

    /// As `schemaVersion` names it.
    pub fn name(self) -> &'static str {
        match self {
            Self::V0_1 => "0.1",
            Self::V0_2_0 => "0.2.0",
        }
    }

    /// The version a `schemaVersion` names, if ofr reads it.
    pub fn named(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|v| v.name() == name)
    }

    /// The open-factory-spec commit its vendored schemas come from.
    pub fn commit(self) -> &'static str {
        match self {
            Self::V0_1 => "a2e08ab586c0c962b19a74cec89781c8bd6f88fa",
            Self::V0_2_0 => "131a6e04ef01c287967a0470a55a9cf48b05b907",
        }
    }
}
