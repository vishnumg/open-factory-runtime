//! Load: read a factory tree (§2) and its files (§3), and check each file
//! against its schema.

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use indexmap::IndexMap;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::diagnostic::Diagnostic;
use crate::frontmatter;
use crate::model::*;
use crate::schema::{self, Kind};
use crate::yaml::{self, Doc, Pos};
use crate::{SpecVersion, rules, unsupported};

/// Why a tree could not be validated at all (`ofr validate` exits 2).
#[derive(Debug)]
pub enum LoadError {
    /// The path does not exist or is not a directory.
    NotADirectory(PathBuf),
    /// The directory has no `factory.yaml`.
    NoManifest(PathBuf),
    /// `schemaVersion` names a format ofr does not read.
    UnsupportedVersion {
        found: String,
    },
    Io(PathBuf, io::Error),
}

impl fmt::Display for LoadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LoadError::NotADirectory(p) => write!(f, "{} is not a directory", p.display()),
            LoadError::NoManifest(p) => write!(
                f,
                "no factory.yaml in {}; a factory tree is rooted at the directory containing factory.yaml",
                p.display()
            ),
            LoadError::UnsupportedVersion { found } if found == "v1alpha1" => write!(
                f,
                "this is a Warp Factories v1alpha1 definition (schemaVersion: v1alpha1). \
                 ofr reads Open Factory Spec 0.1 and 0.2.0 only; v1alpha1 uses different \
                 spellings (for example FOREMAN and managedSecret where the spec uses \
                 foreman and secret), so set schemaVersion: \"0.2.0\" and convert the files"
            ),
            LoadError::UnsupportedVersion { found } => write!(
                f,
                "schemaVersion {found:?} is not supported; ofr reads Open Factory Spec 0.1 and 0.2.0 only"
            ),
            LoadError::Io(p, e) => write!(f, "could not read {}: {e}", p.display()),
        }
    }
}

impl std::error::Error for LoadError {}

/// A parsed file: its document, the line its YAML starts on, and its body.
#[derive(Debug, Clone)]
pub(crate) struct Source {
    pub doc: Doc,
    pub line_offset: usize,
}

/// A worker: its frontmatter and its prompt (the body of worker.md).
#[derive(Debug, Clone)]
pub struct Worker {
    pub name: String,
    pub file: WorkerFile,
    pub prompt: String,
}

impl Worker {
    pub fn role(&self) -> WorkerRole {
        self.file.worker_role.unwrap_or_default()
    }
}

/// An automation: its frontmatter and its run prompt.
#[derive(Debug, Clone)]
pub struct Automation {
    pub name: String,
    pub file: AutomationFile,
    pub prompt: String,
}

/// A scorer: its frontmatter and its rubric. Keyed by slug; its identity is `name`.
#[derive(Debug, Clone)]
pub struct Scorer {
    pub slug: String,
    pub file: ScorerFile,
    pub rubric: String,
}

/// A benchmark suite and its tasks, keyed by task slug.
#[derive(Debug, Clone)]
pub struct Suite {
    pub slug: String,
    pub file: SuiteFile,
    pub tasks: IndexMap<String, BenchmarkTaskFile>,
}

/// A skill directory (one containing `SKILL.md`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct Skill {
    pub name: String,
    /// Path of the skill directory relative to the factory root.
    pub path: String,
}

/// A loaded factory tree. Every resource that passed its schema is here, typed.
#[derive(Debug, Clone)]
pub struct Factory {
    pub root: PathBuf,
    /// The spec version its `schemaVersion` names.
    pub version: SpecVersion,
    pub manifest: Option<FactoryFile>,
    pub workers: IndexMap<String, Worker>,
    pub automations: IndexMap<String, Automation>,
    pub runners: IndexMap<String, RunnerFile>,
    pub webhooks: IndexMap<String, WebhookFile>,
    pub scorers: IndexMap<String, Scorer>,
    pub suites: IndexMap<String, Suite>,
    /// Factory-wide skills (`skills/**`).
    pub skills: Vec<Skill>,
    /// Worker-scoped skills (`workers/<name>/skills/**`).
    pub worker_skills: HashMap<String, Vec<Skill>>,
    /// Contents of stage prompt files referenced by the blueprint, by path.
    pub stage_files: HashMap<String, String>,
    /// Names present in the tree, including files that failed to parse.
    pub(crate) present: Present,
    pub(crate) sources: HashMap<String, Source>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Present {
    pub workers: BTreeSet<String>,
    pub runners: BTreeSet<String>,
    /// Files that are present but failed to parse or match their schema.
    pub broken: BTreeSet<String>,
}

impl Factory {
    /// Position of `pointer` in `file`, for diagnostics and origins.
    pub(crate) fn pos(&self, file: &str, pointer: &str) -> Pos {
        match self.sources.get(file) {
            Some(s) => {
                let mut p = s.doc.pos(pointer);
                p.line += s.line_offset;
                p
            }
            None => Pos { line: 1, col: 1 },
        }
    }

    /// `file:line` for an origin.
    pub(crate) fn origin(&self, file: &str, pointer: &str) -> String {
        format!("{file}:{}", self.pos(file, pointer).line)
    }

    /// An error at `pointer` in `file`, for checks the runtime adds on top of
    /// the spec's own, such as its event catalogs (§5.4).
    pub fn error_at(&self, file: &str, pointer: &str, rule: &str, message: impl Into<String>) -> Diagnostic {
        Diagnostic::error(file, rule, message).at(self.pos(file, pointer))
    }

    pub fn manifest(&self) -> &FactoryFile {
        self.manifest.as_ref().expect("a valid factory has a manifest")
    }

    /// A YAML file of the tree (or a Markdown file's frontmatter) as parsed,
    /// such as `factory.yaml`, by its path relative to the root.
    pub fn document(&self, file: &str) -> Option<&serde_json::Value> {
        self.sources.get(file).map(|s| &s.doc.value)
    }

    /// The foreman worker (exactly one in a valid factory).
    pub fn foreman(&self) -> Option<&Worker> {
        self.workers.values().find(|w| w.role() == WorkerRole::Foreman)
    }
}

/// The result of loading and validating a factory tree.
#[derive(Debug)]
pub struct Report {
    /// The spec version it was read as.
    pub version: SpecVersion,
    pub diagnostics: Vec<Diagnostic>,
    /// The factory, when it has no errors.
    pub factory: Option<Factory>,
    /// factory.yaml as parsed, also when the factory has errors, unless it is
    /// not YAML.
    pub manifest: Option<serde_json::Value>,
}

impl Report {
    pub fn errors(&self) -> usize {
        self.diagnostics.iter().filter(|d| d.is_error()).count()
    }
    pub fn warnings(&self) -> usize {
        self.diagnostics.len() - self.errors()
    }
}

/// Loads, validates and checks every cross-file rule of the factory rooted at `root`.
pub fn load(root: &Path) -> Result<Report, LoadError> {
    let meta = fs::metadata(root).map_err(|_| LoadError::NotADirectory(root.to_path_buf()))?;
    if !meta.is_dir() {
        return Err(LoadError::NotADirectory(root.to_path_buf()));
    }
    let manifest_path = root.join("factory.yaml");
    match fs::symlink_metadata(&manifest_path) {
        Ok(m) if m.is_file() => {}
        _ => return Err(LoadError::NoManifest(root.to_path_buf())),
    }

    let mut l = Loader {
        root: root.to_path_buf(),
        diags: Vec::new(),
        f: Factory {
            root: root.to_path_buf(),
            version: SpecVersion::default(),
            manifest: None,
            workers: IndexMap::new(),
            automations: IndexMap::new(),
            runners: IndexMap::new(),
            webhooks: IndexMap::new(),
            scorers: IndexMap::new(),
            suites: IndexMap::new(),
            skills: Vec::new(),
            worker_skills: HashMap::new(),
            stage_files: HashMap::new(),
            present: Present::default(),
            sources: HashMap::new(),
        },
    };

    l.manifest()?;
    if l.f.version == SpecVersion::V0_2_0 {
        l.diags.extend(unsupported::folders(root));
    }
    l.workers()?;
    l.automations()?;
    l.yaml_dir("runners", Kind::Runner, |f, name, v| {
        f.runners.insert(name, v);
    })?;
    l.yaml_dir("webhooks", Kind::Webhook, |f, name, v| {
        f.webhooks.insert(name, v);
    })?;
    l.scorers()?;
    l.benchmarks()?;
    l.f.skills = l.skills("skills")?;

    let Loader { mut f, mut diags, .. } = l;
    diags.extend(rules::check(&mut f));
    diags.sort_by(|a, b| (&a.file, a.line, a.column).cmp(&(&b.file, b.line, b.column)));
    let ok = !diags.iter().any(Diagnostic::is_error) && f.manifest.is_some();
    Ok(Report {
        version: f.version,
        manifest: f.document("factory.yaml").cloned(),
        diagnostics: diags,
        factory: ok.then_some(f),
    })
}

struct Loader {
    root: PathBuf,
    diags: Vec<Diagnostic>,
    f: Factory,
}

/// Directory entries sorted by name, with symlinks reported and skipped (§2).
fn entries(dir: &Path, rel: &str, diags: &mut Vec<Diagnostic>) -> Result<Vec<(String, fs::FileType)>, LoadError> {
    let rd = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(LoadError::Io(dir.to_path_buf(), e)),
    };
    let mut out = Vec::new();
    for e in rd {
        let e = e.map_err(|e| LoadError::Io(dir.to_path_buf(), e))?;
        let name = e.file_name().to_string_lossy().into_owned();
        let ft = e.file_type().map_err(|e| LoadError::Io(e_path(dir, &name), e))?;
        if ft.is_symlink() {
            diags.push(Diagnostic::warning(
                join(rel, &name),
                "§2",
                "symlink ignored: symlinks are not followed when reading a factory tree",
            ));
            continue;
        }
        out.push((name, ft));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

fn e_path(dir: &Path, name: &str) -> PathBuf {
    dir.join(name)
}

fn join(rel: &str, name: &str) -> String {
    if rel.is_empty() {
        name.to_string()
    } else {
        format!("{rel}/{name}")
    }
}

impl Loader {
    fn read(&mut self, rel: &str) -> Result<Option<String>, LoadError> {
        let path = self.root.join(rel);
        match fs::read(&path) {
            Ok(bytes) => match String::from_utf8(bytes) {
                Ok(s) => Ok(Some(frontmatter::normalize(&s))),
                Err(_) => {
                    self.diags
                        .push(Diagnostic::error(rel, "§3", "the file is not valid UTF-8"));
                    self.f.present.broken.insert(rel.to_string());
                    Ok(None)
                }
            },
            Err(e) => Err(LoadError::Io(path, e)),
        }
    }

    /// Parses YAML text, reporting a parse error at its position.
    fn parse_yaml(&mut self, rel: &str, text: &str, line_offset: usize) -> Option<Doc> {
        match yaml::parse(text) {
            Ok(doc) => Some(doc),
            Err(e) => {
                let pos = Pos {
                    line: e.pos.line + line_offset,
                    col: e.pos.col,
                };
                self.diags
                    .push(Diagnostic::error(rel, "§3", format!("invalid YAML: {}", e.message)).at(pos));
                self.f.present.broken.insert(rel.to_string());
                None
            }
        }
    }

    /// Schema-checks a document and reads it into its typed form.
    fn typed<T: DeserializeOwned>(
        &mut self,
        kind: Kind,
        rel: &str,
        mut doc: Doc,
        line_offset: usize,
        frontmatter: bool,
    ) -> Option<T> {
        if frontmatter && doc.value.is_null() {
            doc.value = Value::Object(Default::default());
        }
        if !doc.value.is_object() {
            let what = if frontmatter { "the frontmatter" } else { "the file" };
            self.diags.push(
                Diagnostic::error(rel, "§3", format!("{what} must be a YAML mapping")).at(Pos {
                    line: 1 + line_offset,
                    col: 1,
                }),
            );
            self.f.present.broken.insert(rel.to_string());
            return None;
        }
        let version = self.f.version;
        // What ofr cannot do is said once, in its own words.
        let mut errs = match version {
            SpecVersion::V0_1 => vec![],
            SpecVersion::V0_2_0 => unsupported::check(kind, rel, &doc, line_offset),
        };
        if errs.is_empty() {
            errs = schema::check(version, kind, rel, &doc, line_offset);
        }
        let ok = errs.is_empty();
        self.diags.extend(errs);
        let value = doc.value.clone();
        self.f.sources.insert(rel.to_string(), Source { doc, line_offset });
        if !ok {
            self.f.present.broken.insert(rel.to_string());
            return None;
        }
        match serde_json::from_value(value) {
            Ok(v) => Some(v),
            Err(e) => {
                self.diags.push(Diagnostic::error(
                    rel,
                    "schema",
                    format!("could not read the file: {e}"),
                ));
                self.f.present.broken.insert(rel.to_string());
                None
            }
        }
    }

    fn yaml_file<T: DeserializeOwned>(&mut self, kind: Kind, rel: &str) -> Result<Option<T>, LoadError> {
        let Some(text) = self.read(rel)? else { return Ok(None) };
        let Some(doc) = self.parse_yaml(rel, &text, 0) else {
            return Ok(None);
        };
        Ok(self.typed(kind, rel, doc, 0, false))
    }

    /// Reads a Markdown file with frontmatter; returns the typed frontmatter and the body.
    fn md_file<T: DeserializeOwned>(&mut self, kind: Kind, rel: &str) -> Result<Option<(T, String)>, LoadError> {
        let Some(text) = self.read(rel)? else { return Ok(None) };
        let split = match frontmatter::split(&text) {
            Ok(s) => s,
            Err(msg) => {
                self.diags
                    .push(Diagnostic::error(rel, "§3", msg).at(Pos { line: 1, col: 1 }));
                self.f.present.broken.insert(rel.to_string());
                return Ok(None);
            }
        };
        let offset = split.frontmatter_line - 1;
        let body = split.body.to_string();
        let fm = split.frontmatter.to_string();
        let Some(doc) = self.parse_yaml(rel, &fm, offset) else {
            return Ok(None);
        };
        Ok(self.typed::<T>(kind, rel, doc, offset, true).map(|t| (t, body)))
    }

    fn manifest(&mut self) -> Result<(), LoadError> {
        let rel = "factory.yaml";
        let Some(text) = self.read(rel)? else { return Ok(()) };
        let Some(mut doc) = self.parse_yaml(rel, &text, 0) else {
            return Ok(());
        };
        // A different format is not something ofr can validate: stop here.
        if let Some(Value::String(v)) = doc.value.get("schemaVersion") {
            let known = SpecVersion::named(v);
            self.f.version = known.ok_or_else(|| LoadError::UnsupportedVersion { found: v.clone() })?;
        }
        if self.f.version == SpecVersion::V0_2_0
            && doc.value.get("workerDefaults").is_none()
            && doc.rename("agentDefaults", "workerDefaults")
        {
            let old = Diagnostic::warning(rel, "§5.1", "`agentDefaults` is deprecated: name it `workerDefaults`");
            self.diags.push(old.at(doc.pos("/workerDefaults")));
        }
        self.f.manifest = self.typed(Kind::Factory, rel, doc, 0, false);
        Ok(())
    }

    /// For `<dir>/<name>/<file>` resources: yields each name whose file exists,
    /// and warns about directories without it.
    fn named_dirs(&mut self, dir: &str, file: &str) -> Result<Vec<String>, LoadError> {
        let mut out = Vec::new();
        for (name, ft) in entries(&self.root.join(dir), dir, &mut self.diags)? {
            let rel_dir = join(dir, &name);
            if unsupported::folder(self.f.version, &name) {
                continue;
            }
            if !ft.is_dir() {
                self.diags.push(Diagnostic::warning(
                    &rel_dir,
                    "§2",
                    format!("ignored: expected a directory {dir}/<name>/ containing {file}"),
                ));
                continue;
            }
            let has = fs::symlink_metadata(self.root.join(&rel_dir).join(file))
                .map(|m| m.is_file())
                .unwrap_or(false);
            if !has {
                self.diags.push(Diagnostic::warning(
                    &rel_dir,
                    "§2",
                    format!("ignored: no {file} in {rel_dir}/"),
                ));
                continue;
            }
            out.push(name);
        }
        Ok(out)
    }

    fn workers(&mut self) -> Result<(), LoadError> {
        for name in self.named_dirs("workers", "worker.md")? {
            self.f.present.workers.insert(name.clone());
            let rel = format!("workers/{name}/worker.md");
            if let Some((file, prompt)) = self.md_file::<WorkerFile>(Kind::Worker, &rel)? {
                self.f.workers.insert(
                    name.clone(),
                    Worker {
                        name: name.clone(),
                        file,
                        prompt,
                    },
                );
            }
            let skills = self.skills(&format!("workers/{name}/skills"))?;
            if !skills.is_empty() {
                self.f.worker_skills.insert(name, skills);
            }
        }
        Ok(())
    }

    fn automations(&mut self) -> Result<(), LoadError> {
        for name in self.named_dirs("automations", "automation.md")? {
            let rel = format!("automations/{name}/automation.md");
            if let Some((file, prompt)) = self.md_file::<AutomationFile>(Kind::Automation, &rel)? {
                self.f
                    .automations
                    .insert(name.clone(), Automation { name, file, prompt });
            }
        }
        Ok(())
    }

    fn scorers(&mut self) -> Result<(), LoadError> {
        for slug in self.named_dirs("scorers", "scorer.md")? {
            let rel = format!("scorers/{slug}/scorer.md");
            if let Some((file, rubric)) = self.md_file::<ScorerFile>(Kind::Scorer, &rel)? {
                self.f.scorers.insert(slug.clone(), Scorer { slug, file, rubric });
            }
        }
        Ok(())
    }

    /// `runners/<name>.yaml` and `webhooks/<name>.yaml`.
    fn yaml_dir<T: DeserializeOwned>(
        &mut self,
        dir: &str,
        kind: Kind,
        put: impl Fn(&mut Factory, String, T),
    ) -> Result<(), LoadError> {
        for (file, ft) in entries(&self.root.join(dir), dir, &mut self.diags)? {
            let rel = join(dir, &file);
            if unsupported::folder(self.f.version, &file) {
                continue;
            }
            let name = match file.strip_suffix(".yaml") {
                Some(n) if ft.is_file() && !n.is_empty() => n.to_string(),
                _ => {
                    let help = file
                        .strip_suffix(".yml")
                        .map(|n| format!("rename it to {dir}/{n}.yaml"));
                    let mut d = Diagnostic::warning(&rel, "§2", format!("ignored: expected {dir}/<name>.yaml"));
                    d.help = help;
                    self.diags.push(d);
                    continue;
                }
            };
            if dir == "runners" {
                self.f.present.runners.insert(name.clone());
            }
            if let Some(v) = self.yaml_file::<T>(kind, &rel)? {
                put(&mut self.f, name, v);
            }
        }
        Ok(())
    }

    fn benchmarks(&mut self) -> Result<(), LoadError> {
        for slug in self.named_dirs("benchmarks", "suite.yaml")? {
            let rel = format!("benchmarks/{slug}/suite.yaml");
            let suite = self.yaml_file::<SuiteFile>(Kind::BenchmarkSuite, &rel)?;
            let tasks_dir = format!("benchmarks/{slug}/tasks");
            let mut tasks = IndexMap::new();
            let mut task_files = BTreeSet::new();
            for (file, ft) in entries(&self.root.join(&tasks_dir), &tasks_dir, &mut self.diags)? {
                let trel = join(&tasks_dir, &file);
                let Some(tslug) = file.strip_suffix(".yaml").filter(|_| ft.is_file()) else {
                    self.diags.push(Diagnostic::warning(
                        &trel,
                        "§2",
                        format!("ignored: expected {tasks_dir}/<task-slug>.yaml"),
                    ));
                    continue;
                };
                task_files.insert(tslug.to_string());
                if let Some(t) = self.yaml_file::<BenchmarkTaskFile>(Kind::BenchmarkTask, &trel)? {
                    tasks.insert(tslug.to_string(), t);
                }
            }
            if let Some(file) = suite {
                rules::suite_task_files(&self.f, &slug, &file, &task_files, &mut self.diags);
                self.f.suites.insert(slug.clone(), Suite { slug, file, tasks });
            }
        }
        Ok(())
    }

    /// Finds skill directories (those holding a `SKILL.md`) under `dir`.
    fn skills(&mut self, dir: &str) -> Result<Vec<Skill>, LoadError> {
        let mut out = Vec::new();
        let mut stack = vec![dir.to_string()];
        while let Some(d) = stack.pop() {
            for (name, ft) in entries(&self.root.join(&d), &d, &mut self.diags)? {
                let rel = join(&d, &name);
                if ft.is_dir() {
                    stack.push(rel);
                } else if name == "SKILL.md" && d != dir {
                    let skill = d.rsplit('/').next().unwrap_or(&d).to_string();
                    out.push(Skill {
                        name: skill,
                        path: d.clone(),
                    });
                }
            }
        }
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }
}
