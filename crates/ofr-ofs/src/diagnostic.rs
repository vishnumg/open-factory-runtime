//! Diagnostics: every problem has a file, a line, the rule it breaks and a message.

use std::fmt;
use std::path::PathBuf;

use serde::Serialize;

/// How serious a diagnostic is. Errors come from the spec's MUST rules and its
/// schemas; warnings come from SHOULD rules and files ofr ignores.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Error,
    Warning,
}

/// One problem found in a factory tree.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Diagnostic {
    pub severity: Severity,
    /// Path relative to the factory root, with `/` separators.
    pub file: PathBuf,
    /// 1-based line, when the problem has a position.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
    /// 1-based column, when the problem has a position.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column: Option<usize>,
    /// The rule broken: a spec section such as `§5.2`, or `schema` with the
    /// schema location for JSON Schema errors.
    pub rule: String,
    pub message: String,
    /// An optional suggestion for fixing the problem.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub help: Option<String>,
}

impl Diagnostic {
    pub fn error(file: impl Into<PathBuf>, rule: impl Into<String>, message: impl Into<String>) -> Self {
        Diagnostic {
            severity: Severity::Error,
            file: file.into(),
            line: None,
            column: None,
            rule: rule.into(),
            message: message.into(),
            help: None,
        }
    }

    pub fn warning(file: impl Into<PathBuf>, rule: impl Into<String>, message: impl Into<String>) -> Self {
        Diagnostic {
            severity: Severity::Warning,
            ..Diagnostic::error(file, rule, message)
        }
    }

    pub fn at(mut self, pos: crate::yaml::Pos) -> Self {
        self.line = Some(pos.line);
        self.column = Some(pos.col);
        self
    }

    pub fn help(mut self, help: impl Into<String>) -> Self {
        self.help = Some(help.into());
        self
    }

    pub fn is_error(&self) -> bool {
        self.severity == Severity::Error
    }

    /// `file:line:col`, as editors and terminals link it.
    pub fn location(&self) -> String {
        let file = self.file.display().to_string().replace('\\', "/");
        match (self.line, self.column) {
            (Some(l), Some(c)) => format!("{file}:{l}:{c}"),
            (Some(l), None) => format!("{file}:{l}"),
            _ => file,
        }
    }
}

impl fmt::Display for Diagnostic {
    /// One line per diagnostic, plus a `help:` line when there is one:
    /// `workers/a/worker.md:2:1: error[§5.2]: message`
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sev = match self.severity {
            Severity::Error => "error",
            Severity::Warning => "warning",
        };
        write!(f, "{}: {sev}[{}]: {}", self.location(), self.rule, self.message)?;
        if let Some(h) = &self.help {
            write!(f, "\n  help: {h}")?;
        }
        Ok(())
    }
}
