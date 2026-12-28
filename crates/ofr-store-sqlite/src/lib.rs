//! ofr-store-sqlite: the store slot on SQLite, with blobs on the local filesystem.
//!
//! A run's state is a row; activity is the append-only history beside it. One
//! connection behind a mutex: ofrd is the only writer, and every statement is short.

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::Context;
use jiff::Timestamp;
use ofr_core::{ActivityFilter, ScheduleKey, ScheduleState, ScoreFilter, Store, TaskFilter};
use ofr_types::{
    Activity, BenchmarkRunId, DeliverableView, DeliveryView, FactorySettings, FactoryView, QuestionView, RunId,
    RunState, RunView, ScoreView, SendMessage, Target, TaskId, TaskView,
};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde_json::Value;

const MIGRATIONS: &[&str] = &[
    r#"
CREATE TABLE factories (
    name TEXT PRIMARY KEY,
    path TEXT NOT NULL,
    view TEXT NOT NULL
);
CREATE TABLE tasks (
    id TEXT PRIMARY KEY,
    hex TEXT NOT NULL,
    factory TEXT NOT NULL,
    target TEXT NOT NULL,
    prompt TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    finished_at TEXT
);
CREATE INDEX tasks_factory ON tasks (factory, created_at);
CREATE TABLE runs (
    id TEXT PRIMARY KEY,
    task TEXT NOT NULL REFERENCES tasks (id),
    parent TEXT,
    worker TEXT NOT NULL,
    state TEXT NOT NULL,
    reason TEXT,
    created_at TEXT NOT NULL,
    finished_at TEXT,
    result TEXT,
    cost_usd REAL
);
CREATE INDEX runs_task ON runs (task);
CREATE TABLE activity (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    factory TEXT NOT NULL,
    task TEXT NOT NULL,
    body TEXT NOT NULL
);
CREATE INDEX activity_task ON activity (task, seq);
"#,
    r#"
ALTER TABLE runs ADD COLUMN stage TEXT;
ALTER TABLE tasks ADD COLUMN stage TEXT;
ALTER TABLE tasks ADD COLUMN stage_display TEXT;
CREATE TABLE questions (
    id TEXT PRIMARY KEY,
    task TEXT NOT NULL REFERENCES tasks (id),
    body TEXT NOT NULL,
    opened_at TEXT NOT NULL
);
CREATE INDEX questions_task ON questions (task, opened_at);
"#,
    r#"
ALTER TABLE tasks ADD COLUMN trigger TEXT;
CREATE TABLE deliveries (
    id TEXT PRIMARY KEY,
    factory TEXT NOT NULL,
    source TEXT NOT NULL,
    key TEXT NOT NULL,
    outcome TEXT NOT NULL,
    received_at TEXT NOT NULL,
    body TEXT NOT NULL
);
CREATE INDEX deliveries_source ON deliveries (factory, source, received_at);
CREATE INDEX deliveries_key ON deliveries (factory, source, key);
"#,
    r#"
ALTER TABLE tasks ADD COLUMN recovery TEXT;
CREATE TABLE steps (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    task TEXT NOT NULL REFERENCES tasks (id),
    run TEXT NOT NULL,
    body TEXT NOT NULL
);
CREATE INDEX steps_task ON steps (task, seq);
"#,
    r#"
ALTER TABLE runs ADD COLUMN scorer TEXT;
CREATE TABLE scores (
    task TEXT NOT NULL REFERENCES tasks (id),
    scorer TEXT NOT NULL,
    unit TEXT NOT NULL,
    factory TEXT NOT NULL,
    status TEXT NOT NULL,
    passed INTEGER,
    created_at TEXT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (task, scorer, unit)
);
CREATE INDEX scores_factory ON scores (factory, created_at);
"#,
    r#"
ALTER TABLE tasks ADD COLUMN trial TEXT;
CREATE TABLE benchmarks (
    id TEXT PRIMARY KEY,
    hex TEXT NOT NULL,
    factory TEXT NOT NULL,
    finished INTEGER NOT NULL,
    body TEXT NOT NULL
);
CREATE INDEX benchmarks_factory ON benchmarks (factory);
"#,
    r#"
CREATE TABLE messages (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    task TEXT NOT NULL REFERENCES tasks (id),
    body TEXT NOT NULL
);
CREATE INDEX messages_task ON messages (task, seq);
"#,
    r#"
ALTER TABLE tasks ADD COLUMN labels TEXT NOT NULL DEFAULT '{}';
ALTER TABLE tasks ADD COLUMN repos TEXT NOT NULL DEFAULT '[]';
ALTER TABLE tasks ADD COLUMN factory_commit TEXT;
UPDATE tasks SET repos = COALESCE(json_extract(recovery, '$.launchRepos'), '[]') WHERE recovery IS NOT NULL;
CREATE TABLE submissions (
    factory TEXT NOT NULL,
    key TEXT NOT NULL,
    task TEXT NOT NULL,
    request TEXT NOT NULL,
    PRIMARY KEY (factory, key)
);
"#,
    r#"
CREATE TABLE followed_pull_requests (
    task TEXT NOT NULL REFERENCES tasks (id),
    url TEXT NOT NULL,
    PRIMARY KEY (task, url)
);
"#,
    r#"
ALTER TABLE tasks ADD COLUMN limit_usd REAL;
CREATE TABLE factory_settings (
    factory TEXT PRIMARY KEY,
    body TEXT NOT NULL
);
"#,
    r#"
CREATE TABLE deliverables (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    task TEXT NOT NULL REFERENCES tasks (id),
    body TEXT NOT NULL
);
CREATE INDEX deliverables_task ON deliverables (task, seq);
"#,
    r#"
CREATE TABLE schedules (
    factory TEXT NOT NULL,
    automation TEXT NOT NULL,
    name TEXT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (factory, automation, name)
);
CREATE TABLE paused_automations (
    factory TEXT NOT NULL,
    automation TEXT NOT NULL,
    PRIMARY KEY (factory, automation)
);
"#,
    r#"
ALTER TABLE tasks ADD COLUMN sealed INTEGER NOT NULL DEFAULT 0;
"#,
    r#"
CREATE TABLE rounds (
    task TEXT PRIMARY KEY,
    factory TEXT NOT NULL,
    comparing INTEGER NOT NULL,
    body TEXT NOT NULL
);
CREATE INDEX rounds_by_factory ON rounds (factory);
"#,
    r#"
ALTER TABLE tasks ADD COLUMN try INTEGER NOT NULL DEFAULT 0;
"#,
    r#"
CREATE TABLE lists (
    project TEXT PRIMARY KEY,
    body TEXT NOT NULL
);
"#,
];

/// Deliveries kept per factory and source; older ones are dropped (ofr's choice).
pub const DELIVERIES_KEPT: usize = 50;

/// The SQLite store.
pub struct SqliteStore {
    conn: Mutex<Connection>,
    blobs: PathBuf,
}

impl SqliteStore {
    /// Open or create the database at `path`, with blobs in `blobs`.
    pub fn open(path: &Path, blobs: &Path) -> anyhow::Result<Self> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        }
        let conn = Connection::open(path).with_context(|| format!("opening {}", path.display()))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
        for (i, m) in MIGRATIONS.iter().enumerate().skip(version as usize) {
            conn.execute_batch(&format!("BEGIN; {m}; PRAGMA user_version = {}; COMMIT;", i + 1))
                .with_context(|| format!("migrating the store to version {}", i + 1))?;
        }
        std::fs::create_dir_all(blobs).with_context(|| format!("creating {}", blobs.display()))?;
        Ok(Self {
            conn: Mutex::new(conn),
            blobs: blobs.to_path_buf(),
        })
    }

    /// An in-memory store, for tests.
    pub fn in_memory(blobs: &Path) -> anyhow::Result<Self> {
        Self::open(Path::new(":memory:"), blobs)
    }
}

fn ts(t: &Timestamp) -> String {
    t.to_string()
}

fn parse_ts(s: Option<String>) -> rusqlite::Result<Option<Timestamp>> {
    s.map(|s| s.parse().map_err(|e| conv_err(format!("bad time `{s}`: {e}"))))
        .transpose()
}

fn conv_err(msg: String) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, msg.into())
}

fn run_from_row(r: &Row<'_>) -> rusqlite::Result<RunView> {
    let id: String = r.get("id")?;
    let task: String = r.get("task")?;
    let parent: Option<String> = r.get("parent")?;
    let state: String = r.get("state")?;
    Ok(RunView {
        id: id.parse().map_err(|e| conv_err(format!("{e}")))?,
        task: task.parse().map_err(|e| conv_err(format!("{e}")))?,
        parent: parent
            .map(|p| p.parse::<RunId>())
            .transpose()
            .map_err(|e| conv_err(format!("{e}")))?,
        worker: r.get("worker")?,
        state: state.parse().map_err(conv_err)?,
        reason: r.get("reason")?,
        created_at: parse_ts(Some(r.get("created_at")?))?.unwrap(),
        finished_at: parse_ts(r.get("finished_at")?)?,
        result: r.get("result")?,
        cost_usd: r.get("cost_usd")?,
        stage: r.get("stage")?,
        scorer: r.get("scorer")?,
    })
}

fn json_column<T: serde::de::DeserializeOwned>(r: &Row<'_>, name: &str) -> rusqlite::Result<T> {
    let text: String = r.get(name)?;
    serde_json::from_str(&text).map_err(|e| conv_err(format!("bad {name} `{text}`: {e}")))
}

/// A task's row. `fill` adds what other tables hold.
fn task_from_row(r: &Row<'_>) -> rusqlite::Result<TaskView> {
    let id: String = r.get("id")?;
    let target: String = r.get("target")?;
    let state: String = r.get("state")?;
    Ok(TaskView {
        id: id.parse().map_err(|e| conv_err(format!("{e}")))?,
        factory: r.get("factory")?,
        target: serde_json::from_str::<Target>(&target).map_err(|e| conv_err(e.to_string()))?,
        prompt: r.get("prompt")?,
        state: state.parse().map_err(conv_err)?,
        created_at: parse_ts(Some(r.get("created_at")?))?.unwrap(),
        finished_at: parse_ts(r.get("finished_at")?)?,
        runs: vec![],
        stage: r.get("stage")?,
        stage_display: r.get("stage_display")?,
        questions: vec![],
        trigger: r
            .get::<_, Option<String>>("trigger")?
            .map(|t| serde_json::from_str(&t).map_err(|e| conv_err(e.to_string())))
            .transpose()?,
        trial: r
            .get::<_, Option<String>>("trial")?
            .map(|t| serde_json::from_str(&t).map_err(|e| conv_err(e.to_string())))
            .transpose()?,
        sealed: r.get("sealed")?,
        is_try: r.get("try")?,
        labels: json_column(r, "labels")?,
        repos: json_column(r, "repos")?,
        factory_commit: r.get("factory_commit")?,
        cost_usd: None,
        limit_usd: r.get("limit_usd")?,
        deliverables: vec![],
    })
}

impl SqliteStore {
    /// Add a task's runs, its questions and what its runs cost together.
    fn fill(conn: &Connection, task: &mut TaskView) -> anyhow::Result<()> {
        task.runs = Self::runs_of(conn, task.id)?;
        task.questions = Self::questions_of(conn, task.id)?;
        task.deliverables = Self::deliverables_of(conn, task.id)?;
        task.cost_usd = task.runs.iter().filter_map(|r| r.cost_usd).reduce(|a, b| a + b);
        Ok(())
    }

    fn deliverables_of(conn: &Connection, task: TaskId) -> anyhow::Result<Vec<DeliverableView>> {
        let mut stmt = conn.prepare_cached("SELECT body FROM deliverables WHERE task = ?1 ORDER BY seq")?;
        let rows = stmt.query_map([task.to_string()], |r| r.get::<_, String>(0))?;
        rows.map(|b| Ok(serde_json::from_str(&b?)?)).collect()
    }

    fn runs_of(conn: &Connection, task: TaskId) -> rusqlite::Result<Vec<RunView>> {
        let mut stmt =
            conn.prepare_cached("SELECT * FROM runs WHERE task = ?1 ORDER BY parent IS NOT NULL, created_at, id")?;
        let rows = stmt.query_map([task.to_string()], run_from_row)?;
        rows.collect()
    }

    fn questions_of(conn: &Connection, task: TaskId) -> anyhow::Result<Vec<QuestionView>> {
        let mut stmt = conn.prepare_cached("SELECT body FROM questions WHERE task = ?1 ORDER BY opened_at, id")?;
        let rows = stmt
            .query_map([task.to_string()], |r| r.get::<_, String>(0))?
            .map(|b| {
                let mut q: QuestionView = serde_json::from_str(&b?)?;
                // Rows from before questions had a kind: a question without a gate was a decision.
                if q.kind == ofr_types::QuestionKind::Gate && q.gate.is_none() {
                    q.kind = ofr_types::QuestionKind::Decision;
                }
                Ok(q)
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(rows)
    }
}

impl SqliteStore {
    fn write_question(conn: &Connection, q: &QuestionView) -> anyhow::Result<()> {
        conn.execute(
            "INSERT INTO questions (id, task, body, opened_at) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (id) DO UPDATE SET body = excluded.body",
            params![
                q.id.to_string(),
                q.task.to_string(),
                serde_json::to_string(q)?,
                ts(&q.opened_at)
            ],
        )?;
        Ok(())
    }

    fn write_message(conn: &Connection, task: TaskId, message: &SendMessage) -> anyhow::Result<()> {
        conn.execute(
            "INSERT INTO messages (task, body) VALUES (?1, ?2)",
            params![task.to_string(), serde_json::to_string(message)?],
        )?;
        Ok(())
    }
}

impl Store for SqliteStore {
    fn put_factory(&self, factory: &FactoryView) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT INTO factories (name, path, view) VALUES (?1, ?2, ?3)
             ON CONFLICT (name) DO UPDATE SET path = excluded.path, view = excluded.view",
            params![factory.name, factory.path, serde_json::to_string(factory)?],
        )?;
        Ok(())
    }

    fn factories(&self) -> anyhow::Result<Vec<FactoryView>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT view FROM factories ORDER BY name")?;
        let views = stmt
            .query_map([], |r| r.get::<_, String>(0))?
            .map(|v| Ok(serde_json::from_str(&v?)?))
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(views)
    }

    fn delete_factory(&self, name: &str) -> anyhow::Result<()> {
        self.conn
            .lock()
            .unwrap()
            .execute("DELETE FROM factories WHERE name = ?1", params![name])?;
        Ok(())
    }

    fn put_task(&self, t: &TaskView) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT INTO tasks (id, hex, factory, target, prompt, state, created_at, finished_at, stage, stage_display, trigger, trial, labels, repos, factory_commit, limit_usd, sealed, try)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
             ON CONFLICT (id) DO UPDATE SET state = excluded.state, finished_at = excluded.finished_at,
                stage = excluded.stage, stage_display = excluded.stage_display",
            params![
                t.id.to_string(),
                t.id.0.simple().to_string(),
                t.factory,
                serde_json::to_string(&t.target)?,
                t.prompt,
                t.state.as_str(),
                ts(&t.created_at),
                t.finished_at.as_ref().map(ts),
                t.stage,
                t.stage_display,
                t.trigger.as_ref().map(serde_json::to_string).transpose()?,
                t.trial.as_ref().map(serde_json::to_string).transpose()?,
                serde_json::to_string(&t.labels)?,
                serde_json::to_string(&t.repos)?,
                t.factory_commit,
                t.limit_usd,
                t.sealed,
                t.is_try,
            ],
        )?;
        Ok(())
    }

    fn put_deliverable(&self, task: TaskId, deliverable: &DeliverableView) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT INTO deliverables (task, body) VALUES (?1, ?2)",
            params![task.to_string(), serde_json::to_string(deliverable)?],
        )?;
        Ok(())
    }

    fn set_task_limit(&self, id: TaskId, limit_usd: Option<f64>) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "UPDATE tasks SET limit_usd = ?2 WHERE id = ?1",
            params![id.to_string(), limit_usd],
        )?;
        Ok(())
    }

    fn spent(&self, factory: &str, since: Timestamp) -> anyhow::Result<f64> {
        // As text, `…00.1Z` sorts before `…00Z`, but after `…00`.
        let since = ts(&since);
        let since = since.trim_end_matches('Z');
        let spent = self.conn.lock().unwrap().query_row(
            "SELECT TOTAL(r.cost_usd) FROM tasks t JOIN runs r ON r.task = t.id
             WHERE t.factory = ?1 AND (r.finished_at IS NULL OR r.finished_at >= ?2)
                AND json_extract(t.trial, '$.round') IS NULL AND t.try = 0",
            params![factory, since],
            |r| r.get(0),
        )?;
        Ok(spent)
    }

    fn spent_on_round(&self, round: TaskId) -> anyhow::Result<f64> {
        let spent = self.conn.lock().unwrap().query_row(
            "SELECT TOTAL(r.cost_usd) FROM tasks t JOIN runs r ON r.task = t.id
             WHERE json_extract(t.trial, '$.round') = ?1",
            params![round.to_string()],
            |r| r.get(0),
        )?;
        Ok(spent)
    }

    fn put_round(&self, task: TaskId, factory: &str, comparing: bool, body: &Value) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT INTO rounds (task, factory, comparing, body) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (task) DO UPDATE SET comparing = excluded.comparing, body = excluded.body",
            params![task.to_string(), factory, comparing, serde_json::to_string(body)?],
        )?;
        Ok(())
    }

    fn round(&self, task: TaskId) -> anyhow::Result<Option<Value>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT body FROM rounds WHERE task = ?1")?;
        let body: Option<String> = stmt.query_row([task.to_string()], |r| r.get(0)).optional()?;
        Ok(body.map(|b| serde_json::from_str(&b)).transpose()?)
    }

    fn rounds(&self, factory: Option<&str>, comparing: bool) -> anyhow::Result<Vec<Value>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT body FROM rounds WHERE (?1 IS NULL OR factory = ?1) AND (?2 = 0 OR comparing = 1)
             ORDER BY rowid DESC",
        )?;
        stmt.query_map(params![factory, comparing], |r| r.get::<_, String>(0))?
            .map(|b| Ok(serde_json::from_str(&b?)?))
            .collect()
    }

    fn put_list(&self, project: &str, body: &Value) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT INTO lists (project, body) VALUES (?1, ?2) ON CONFLICT (project) DO UPDATE SET body = excluded.body",
            params![project, serde_json::to_string(body)?],
        )?;
        Ok(())
    }

    fn list(&self, project: &str) -> anyhow::Result<Option<Value>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare_cached("SELECT body FROM lists WHERE project = ?1")?;
        let body: Option<String> = stmt.query_row([project], |r| r.get(0)).optional()?;
        Ok(body.map(|b| serde_json::from_str(&b)).transpose()?)
    }

    fn lists(&self) -> anyhow::Result<Vec<(String, Value)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare_cached("SELECT project, body FROM lists ORDER BY project")?;
        stmt.query_map([], |r| Ok((r.get(0)?, r.get::<_, String>(1)?)))?
            .map(|row| {
                let (project, body) = row?;
                Ok((project, serde_json::from_str(&body)?))
            })
            .collect()
    }

    fn put_schedule(&self, (factory, automation, name): &ScheduleKey, state: &ScheduleState) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT INTO schedules (factory, automation, name, body) VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (factory, automation, name) DO UPDATE SET body = excluded.body",
            params![factory, automation, name, serde_json::to_string(state)?],
        )?;
        Ok(())
    }

    fn schedules(&self) -> anyhow::Result<Vec<(ScheduleKey, ScheduleState)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT factory, automation, name, body FROM schedules")?;
        stmt.query_map([], |r| Ok(((r.get(0)?, r.get(1)?, r.get(2)?), r.get::<_, String>(3)?)))?
            .map(|row| {
                let (key, body) = row?;
                Ok((key, serde_json::from_str(&body)?))
            })
            .collect()
    }

    fn delete_schedule(&self, (factory, automation, name): &ScheduleKey) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "DELETE FROM schedules WHERE factory = ?1 AND automation = ?2 AND name = ?3",
            params![factory, automation, name],
        )?;
        Ok(())
    }

    fn set_paused(&self, factory: &str, automation: &str, paused: bool) -> anyhow::Result<()> {
        let sql = match paused {
            true => "INSERT OR IGNORE INTO paused_automations (factory, automation) VALUES (?1, ?2)",
            false => "DELETE FROM paused_automations WHERE factory = ?1 AND automation = ?2",
        };
        self.conn.lock().unwrap().execute(sql, params![factory, automation])?;
        Ok(())
    }

    fn paused(&self) -> anyhow::Result<Vec<(String, String)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT factory, automation FROM paused_automations")?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    fn put_factory_settings(&self, factory: &str, settings: &FactorySettings) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT INTO factory_settings (factory, body) VALUES (?1, ?2)
             ON CONFLICT (factory) DO UPDATE SET body = excluded.body",
            params![factory, serde_json::to_string(settings)?],
        )?;
        Ok(())
    }

    fn factory_settings(&self, factory: &str) -> anyhow::Result<FactorySettings> {
        let conn = self.conn.lock().unwrap();
        let body: Option<String> = conn
            .query_row("SELECT body FROM factory_settings WHERE factory = ?1", [factory], |r| {
                r.get(0)
            })
            .optional()?;
        Ok(match body {
            Some(b) => serde_json::from_str(&b)?,
            None => FactorySettings::default(),
        })
    }

    fn put_run(&self, r: &RunView) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT INTO runs (id, task, parent, worker, state, reason, created_at, finished_at, result, cost_usd, stage, scorer)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
             ON CONFLICT (id) DO UPDATE SET state = excluded.state, reason = excluded.reason,
                finished_at = excluded.finished_at, result = excluded.result, cost_usd = excluded.cost_usd,
                stage = excluded.stage",
            params![
                r.id.to_string(),
                r.task.to_string(),
                r.parent.map(|p| p.to_string()),
                r.worker,
                r.state.as_str(),
                r.reason,
                ts(&r.created_at),
                r.finished_at.as_ref().map(ts),
                r.result,
                r.cost_usd,
                r.stage,
                r.scorer,
            ],
        )?;
        Ok(())
    }

    fn task(&self, id: TaskId) -> anyhow::Result<Option<TaskView>> {
        let conn = self.conn.lock().unwrap();
        let task = conn
            .query_row("SELECT * FROM tasks WHERE id = ?1", [id.to_string()], task_from_row)
            .optional()?;
        let Some(mut task) = task else { return Ok(None) };
        Self::fill(&conn, &mut task)?;
        Ok(Some(task))
    }

    fn put_question(&self, q: &QuestionView) -> anyhow::Result<()> {
        Self::write_question(&self.conn.lock().unwrap(), q)
    }

    fn task_ids_with_prefix(&self, prefix: &str) -> anyhow::Result<Vec<TaskId>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT id FROM tasks WHERE hex LIKE ?1 || '%' LIMIT 10")?;
        let ids = stmt
            .query_map([prefix.to_ascii_lowercase()], |r| r.get::<_, String>(0))?
            .map(|s| Ok(s?.parse::<TaskId>()?))
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(ids)
    }

    /// Newest first by insertion order: tasks are inserted when submitted and
    /// never deleted, and their times have a varying number of digits.
    fn tasks(&self, filter: &TaskFilter) -> anyhow::Result<Vec<TaskView>> {
        let conn = self.conn.lock().unwrap();
        let states = (!filter.states.is_empty())
            .then(|| serde_json::to_string(&filter.states))
            .transpose()?;
        let mut stmt = conn.prepare(
            "SELECT * FROM tasks
             WHERE (?1 IS NULL OR factory = ?1)
               AND (?2 IS NULL OR state IN (SELECT value FROM json_each(?2)))
               AND (?3 IS NULL OR rowid < (SELECT rowid FROM tasks WHERE id = ?3))
               AND NOT EXISTS (
                   SELECT 1 FROM json_each(?5) AS want WHERE NOT EXISTS (
                       SELECT 1 FROM json_each(tasks.labels) AS has
                       WHERE has.key = want.value ->> 0
                         AND (want.value ->> 1 IS NULL OR has.value = want.value ->> 1)))
               AND (?6 IS NULL OR EXISTS (
                   SELECT 1 FROM json_each(tasks.repos) AS r
                   WHERE lower(r.value ->> 'owner') = lower(?6) AND lower(r.value ->> 'name') = lower(?7)
                     AND (?8 IS NULL OR lower(r.value ->> 'codeForge') = lower(?8))))
               AND try = ?9
             ORDER BY rowid DESC LIMIT ?4",
        )?;
        let mut tasks = stmt
            .query_map(
                params![
                    filter.factory,
                    states,
                    filter.before.map(|t| t.to_string()),
                    filter.limit as i64,
                    serde_json::to_string(&filter.labels)?,
                    filter.repo.as_ref().map(|r| &r.owner),
                    filter.repo.as_ref().map(|r| &r.name),
                    filter.repo.as_ref().and_then(|r| r.code_forge.as_ref()),
                    filter.tries,
                ],
                task_from_row,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for t in &mut tasks {
            Self::fill(&conn, t)?;
        }
        Ok(tasks)
    }

    fn put_submission(&self, factory: &str, key: &str, task: TaskId, request: &str) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT OR REPLACE INTO submissions (factory, key, task, request) VALUES (?1, ?2, ?3, ?4)",
            params![factory, key, task.to_string(), request],
        )?;
        Ok(())
    }

    fn submission(&self, factory: &str, key: &str) -> anyhow::Result<Option<(TaskId, String)>> {
        let conn = self.conn.lock().unwrap();
        let row: Option<(String, String)> = conn
            .query_row(
                "SELECT s.task, s.request FROM submissions s JOIN tasks t ON t.id = s.task
                 WHERE s.factory = ?1 AND s.key = ?2",
                params![factory, key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        row.map(|(task, request)| Ok((task.parse()?, request))).transpose()
    }

    fn append_activity(&self, a: &mut Activity) -> anyhow::Result<()> {
        let conn = self.conn.lock().unwrap();
        // The body is written with its sequence number, so insert first and fill it in.
        conn.execute(
            "INSERT INTO activity (factory, task, body) VALUES (?1, ?2, '')",
            params![a.factory, a.task.to_string()],
        )?;
        a.seq = conn.last_insert_rowid() as u64;
        conn.execute(
            "UPDATE activity SET body = ?1 WHERE seq = ?2",
            params![serde_json::to_string(a)?, a.seq as i64],
        )?;
        Ok(())
    }

    fn activity(&self, filter: &ActivityFilter, after: u64, limit: usize) -> anyhow::Result<Vec<Activity>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare_cached(
            "SELECT body FROM activity
             WHERE seq > ?1 AND (?2 IS NULL OR factory = ?2) AND (?3 IS NULL OR task = ?3)
               AND (?5 IS NULL OR json_extract(body, '$.kind') IN (SELECT value FROM json_each(?5)))
             ORDER BY seq LIMIT ?4",
        )?;
        let kinds = match filter.kinds.is_empty() {
            true => None,
            false => Some(serde_json::to_string(&filter.kinds)?),
        };
        let items = stmt
            .query_map(
                params![
                    after as i64,
                    filter.factory,
                    filter.task.map(|t| t.to_string()),
                    limit as i64,
                    kinds
                ],
                |r| r.get::<_, String>(0),
            )?
            .map(|b| Ok(serde_json::from_str(&b?)?))
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(items)
    }

    fn queue_message(&self, task: TaskId, message: &SendMessage) -> anyhow::Result<()> {
        Self::write_message(&self.conn.lock().unwrap(), task, message)
    }

    fn queued_messages(&self, task: TaskId) -> anyhow::Result<Vec<SendMessage>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT body FROM messages WHERE task = ?1 ORDER BY seq")?;
        let items = stmt
            .query_map([task.to_string()], |r| r.get::<_, String>(0))?
            .map(|b| Ok(serde_json::from_str(&b?)?))
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(items)
    }

    fn clear_messages(&self, task: TaskId) -> anyhow::Result<()> {
        self.conn
            .lock()
            .unwrap()
            .execute("DELETE FROM messages WHERE task = ?1", [task.to_string()])?;
        Ok(())
    }

    fn answer_with_messages(&self, q: &QuestionView) -> anyhow::Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        Self::write_question(&tx, q)?;
        tx.execute("DELETE FROM messages WHERE task = ?1", [q.task.to_string()])?;
        Ok(tx.commit()?)
    }

    fn follow_pull_request(&self, task: TaskId, url: &str) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT OR IGNORE INTO followed_pull_requests (task, url) VALUES (?1, ?2)",
            params![task.to_string(), url],
        )?;
        Ok(())
    }

    fn followed_pull_requests(&self) -> anyhow::Result<Vec<(TaskId, String)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT task, url FROM followed_pull_requests ORDER BY rowid")?;
        let items = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .map(|r| {
                let (task, url) = r?;
                Ok((task.parse()?, url))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(items)
    }

    fn deliver_pull_request(&self, task: TaskId, url: &str, message: &SendMessage) -> anyhow::Result<bool> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        let followed = tx.execute(
            "DELETE FROM followed_pull_requests WHERE task = ?1 AND url = ?2",
            params![task.to_string(), url],
        )?;
        if followed == 0 {
            return Ok(false);
        }
        Self::write_message(&tx, task, message)?;
        tx.commit()?;
        Ok(true)
    }

    fn unfollow_pull_requests(&self, task: TaskId) -> anyhow::Result<()> {
        self.conn
            .lock()
            .unwrap()
            .execute("DELETE FROM followed_pull_requests WHERE task = ?1", [task.to_string()])?;
        Ok(())
    }

    fn put_delivery(&self, d: &DeliveryView) -> anyhow::Result<()> {
        let conn = self.conn.lock().unwrap();
        let outcome = serde_json::to_value(d.outcome)?;
        conn.execute(
            "INSERT INTO deliveries (id, factory, source, key, outcome, received_at, body)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT (id) DO UPDATE SET outcome = excluded.outcome, body = excluded.body",
            params![
                d.id,
                d.factory,
                d.source,
                d.key,
                outcome.as_str().unwrap_or_default(),
                ts(&d.received_at),
                serde_json::to_string(d)?,
            ],
        )?;
        conn.execute(
            "DELETE FROM deliveries WHERE factory = ?1 AND source = ?2 AND id NOT IN (
                SELECT id FROM deliveries WHERE factory = ?1 AND source = ?2
                ORDER BY received_at DESC, rowid DESC LIMIT ?3)",
            params![d.factory, d.source, DELIVERIES_KEPT as i64],
        )?;
        Ok(())
    }

    fn accepted_delivery(&self, factory: &str, source: &str, key: &str) -> anyhow::Result<Option<String>> {
        let conn = self.conn.lock().unwrap();
        Ok(conn
            .query_row(
                "SELECT id FROM deliveries WHERE factory = ?1 AND source = ?2 AND key = ?3 AND outcome = 'accepted'
                 ORDER BY received_at LIMIT 1",
                params![factory, source, key],
                |r| r.get(0),
            )
            .optional()?)
    }

    fn deliveries(&self, factory: &str, limit: usize) -> anyhow::Result<Vec<DeliveryView>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT body FROM deliveries WHERE factory = ?1 ORDER BY received_at DESC, rowid DESC LIMIT ?2")?;
        let items = stmt
            .query_map(params![factory, limit as i64], |r| r.get::<_, String>(0))?
            .map(|b| Ok(serde_json::from_str(&b?)?))
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(items)
    }

    fn unfinished_tasks(&self) -> anyhow::Result<Vec<TaskId>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT id FROM tasks WHERE state IN (?1, ?2, ?3) ORDER BY created_at")?;
        let ids = stmt
            .query_map(
                params![
                    RunState::Queued.as_str(),
                    RunState::Inprogress.as_str(),
                    RunState::Blocked.as_str()
                ],
                |r| r.get::<_, String>(0),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        ids.into_iter()
            .map(|id| id.parse().map_err(|e| anyhow::anyhow!("bad task id `{id}`: {e}")))
            .collect()
    }

    fn put_recovery(&self, task: TaskId, recovery: &Value) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "UPDATE tasks SET recovery = ?2 WHERE id = ?1",
            params![task.to_string(), serde_json::to_string(recovery)?],
        )?;
        Ok(())
    }

    fn recovery(&self, task: TaskId) -> anyhow::Result<Option<Value>> {
        let conn = self.conn.lock().unwrap();
        let body: Option<Option<String>> = conn
            .query_row("SELECT recovery FROM tasks WHERE id = ?1", [task.to_string()], |r| {
                r.get(0)
            })
            .optional()?;
        Ok(body.flatten().map(|b| serde_json::from_str(&b)).transpose()?)
    }

    fn put_step(&self, task: TaskId, run: RunId, step: &Value) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT INTO steps (task, run, body) VALUES (?1, ?2, ?3)",
            params![task.to_string(), run.to_string(), serde_json::to_string(step)?],
        )?;
        Ok(())
    }

    fn steps(&self, task: TaskId) -> anyhow::Result<Vec<(RunId, Value)>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT run, body FROM steps WHERE task = ?1 ORDER BY seq")?;
        let rows = stmt
            .query_map([task.to_string()], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        rows.into_iter()
            .map(|(run, body)| {
                Ok((
                    run.parse().map_err(|e| anyhow::anyhow!("bad run id `{run}`: {e}"))?,
                    serde_json::from_str(&body)?,
                ))
            })
            .collect()
    }

    fn blob_dir(&self) -> PathBuf {
        self.blobs.clone()
    }

    fn put_score(&self, s: &ScoreView) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT INTO scores (task, scorer, unit, factory, status, passed, created_at, body)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT (task, scorer, unit) DO UPDATE SET status = excluded.status, passed = excluded.passed,
                created_at = excluded.created_at, body = excluded.body",
            params![
                s.task.to_string(),
                s.scorer,
                s.unit.key(),
                s.factory,
                serde_json::to_value(s.status)?.as_str().unwrap_or_default(),
                s.passed,
                ts(&s.created_at),
                serde_json::to_string(s)?,
            ],
        )?;
        Ok(())
    }

    fn scores(&self, f: &ScoreFilter) -> anyhow::Result<Vec<ScoreView>> {
        let conn = self.conn.lock().unwrap();
        let status = f
            .status
            .map(|s| serde_json::to_value(s).map(|v| v.as_str().unwrap_or_default().to_string()))
            .transpose()?;
        let mut stmt = conn.prepare(
            "SELECT body FROM scores
             WHERE (?1 IS NULL OR factory = ?1 AND task NOT IN (SELECT id FROM tasks WHERE try = 1))
               AND (?2 IS NULL OR task = ?2) AND (?3 IS NULL OR scorer = ?3)
               AND (?4 IS NULL OR status = ?4) AND (?5 = 0 OR passed = 0)
             ORDER BY created_at DESC, rowid DESC LIMIT ?6",
        )?;
        let rows = stmt
            .query_map(
                params![
                    f.factory,
                    f.task.map(|t| t.to_string()),
                    f.scorer,
                    status,
                    f.failing,
                    f.limit as i64
                ],
                |r| r.get::<_, String>(0),
            )?
            .map(|b| Ok(serde_json::from_str(&b?)?))
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(rows)
    }

    fn put_benchmark(&self, id: BenchmarkRunId, factory: &str, finished: bool, body: &Value) -> anyhow::Result<()> {
        self.conn.lock().unwrap().execute(
            "INSERT INTO benchmarks (id, hex, factory, finished, body) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (id) DO UPDATE SET finished = excluded.finished, body = excluded.body",
            params![
                id.to_string(),
                id.0.simple().to_string(),
                factory,
                finished,
                serde_json::to_string(body)?
            ],
        )?;
        Ok(())
    }

    fn benchmark(&self, id: BenchmarkRunId) -> anyhow::Result<Option<Value>> {
        let body: Option<String> = self
            .conn
            .lock()
            .unwrap()
            .query_row("SELECT body FROM benchmarks WHERE id = ?1", [id.to_string()], |r| {
                r.get(0)
            })
            .optional()?;
        Ok(body.map(|b| serde_json::from_str(&b)).transpose()?)
    }

    fn benchmarks(&self, factory: Option<&str>, unfinished: bool, limit: usize) -> anyhow::Result<Vec<Value>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT body FROM benchmarks WHERE (?1 IS NULL OR factory = ?1) AND (?2 = 0 OR finished = 0)
             ORDER BY rowid DESC LIMIT ?3",
        )?;
        let rows = stmt
            .query_map(params![factory, unfinished, limit as i64], |r| r.get::<_, String>(0))?
            .map(|b| Ok(serde_json::from_str(&b?)?))
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(rows)
    }

    fn benchmark_ids_with_prefix(&self, prefix: &str) -> anyhow::Result<Vec<BenchmarkRunId>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT id FROM benchmarks WHERE hex LIKE ?1 || '%' LIMIT 10")?;
        let ids = stmt
            .query_map([prefix.to_ascii_lowercase()], |r| r.get::<_, String>(0))?
            .map(|s| Ok(s?.parse::<BenchmarkRunId>()?))
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(ids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ofr_types::{ACTIVITY_SCHEMA, ActivityKind};

    fn task(factory: &str) -> TaskView {
        TaskView {
            id: TaskId::new(),
            factory: factory.into(),
            target: Target {
                worker: Some("w".into()),
                stage: None,
            },
            prompt: "p".into(),
            state: RunState::Queued,
            created_at: Timestamp::now(),
            finished_at: None,
            runs: vec![],
            stage: None,
            stage_display: None,
            questions: vec![],
            trigger: Some(ofr_types::TriggerView {
                automation: "nightly".into(),
                provider: Some("schedule".into()),
                event: Some("cron_fired".into()),
                ..Default::default()
            }),
            trial: None,
            sealed: false,
            is_try: false,
            labels: Default::default(),
            repos: vec![],
            factory_commit: None,
            cost_usd: None,
            limit_usd: None,
            deliverables: vec![],
        }
    }

    fn run(task: TaskId, parent: Option<RunId>) -> RunView {
        RunView {
            id: RunId::new(),
            task,
            parent,
            worker: "w".into(),
            state: RunState::Queued,
            reason: None,
            created_at: Timestamp::now(),
            finished_at: None,
            result: None,
            cost_usd: None,
            stage: None,
            scorer: None,
        }
    }

    #[test]
    fn tasks_runs_and_activity() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("ofr.db"), &dir.path().join("blobs")).unwrap();
        let mut t = task("f");
        store.put_task(&t).unwrap();
        let root = run(t.id, None);
        store.put_run(&root).unwrap();
        let mut child = run(t.id, Some(root.id));
        store.put_run(&child).unwrap();
        child.state = RunState::Succeeded;
        child.result = Some("done".into());
        store.put_run(&child).unwrap();
        t.state = RunState::Inprogress;
        t.stage = Some("review".into());
        store.put_task(&t).unwrap();
        let mut q = QuestionView {
            id: ofr_types::QuestionId::new(),
            task: t.id,
            run: root.id,
            kind: ofr_types::QuestionKind::Gate,
            stage: "review".into(),
            gate: Some("approval".into()),
            prompt: "Approve?".into(),
            outputs: Some("'approved'".into()),
            note: None,
            limit: None,
            proposal: None,
            opened_at: Timestamp::now(),
            answers: vec![],
            answer: None,
            choice: None,
            answered_by: None,
            answered_at: None,
        };
        store.put_question(&q).unwrap();
        q.answer = Some("approved".into());
        store.put_question(&q).unwrap();

        let got = store.task(t.id).unwrap().unwrap();
        assert_eq!(got.state, RunState::Inprogress);
        assert_eq!(got.runs.len(), 2);
        assert_eq!(got.runs[0].id, root.id);
        assert_eq!(got.runs[1].result.as_deref(), Some("done"));
        assert_eq!(got.stage.as_deref(), Some("review"));
        assert_eq!(got.questions, vec![q]);
        assert_eq!(got.trigger.as_ref().unwrap().automation, "nightly");

        let hex = t.id.0.simple().to_string();
        assert_eq!(store.task_ids_with_prefix(&hex[..12]).unwrap(), vec![t.id]);
        assert_eq!(store.unfinished_tasks().unwrap(), vec![t.id]);
        assert_eq!(store.recovery(t.id).unwrap(), None);
        store.put_recovery(t.id, &serde_json::json!({"factory": "/x"})).unwrap();
        assert_eq!(store.recovery(t.id).unwrap().unwrap()["factory"], "/x");
        store
            .put_step(t.id, root.id, &serde_json::json!({"step": "opening"}))
            .unwrap();
        store
            .put_step(t.id, root.id, &serde_json::json!({"step": "turn_started"}))
            .unwrap();
        let steps = store.steps(t.id).unwrap();
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[1], (root.id, serde_json::json!({"step": "turn_started"})));

        let mut a = Activity {
            schema: ACTIVITY_SCHEMA,
            seq: 0,
            time: Timestamp::now(),
            factory: "f".into(),
            task: t.id,
            run: Some(root.id),
            kind: ActivityKind::Message {
                text: "hi".into(),
                agent: None,
            },
        };
        store.append_activity(&mut a).unwrap();
        store.append_activity(&mut a.clone()).unwrap();
        assert_eq!(a.seq, 1);
        let all = store.activity(&ActivityFilter::default(), 0, 10).unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0], a);
        let after = store
            .activity(
                &ActivityFilter {
                    task: Some(t.id),
                    ..Default::default()
                },
                1,
                10,
            )
            .unwrap();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].seq, 2);
        assert!(
            store
                .activity(
                    &ActivityFilter {
                        factory: Some("g".into()),
                        ..Default::default()
                    },
                    0,
                    10
                )
                .unwrap()
                .is_empty()
        );

        // Reopening keeps everything and does not migrate twice.
        drop(store);
        let store = SqliteStore::open(&dir.path().join("ofr.db"), &dir.path().join("blobs")).unwrap();
        let in_f = TaskFilter {
            factory: Some("f".into()),
            ..Default::default()
        };
        assert_eq!(store.tasks(&in_f).unwrap().len(), 1);
    }

    #[test]
    fn tasks_filter_by_factory_and_state_and_page_newest_first() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("ofr.db"), &dir.path().join("blobs")).unwrap();
        let mut made = vec![];
        for (factory, state) in [
            ("f", RunState::Succeeded),
            ("g", RunState::Blocked),
            ("f", RunState::Blocked),
            ("f", RunState::Queued),
        ] {
            let mut t = task(factory);
            store.put_task(&t).unwrap();
            // An update keeps the task's place in the list.
            t.state = state;
            store.put_task(&t).unwrap();
            made.push(t.id);
        }
        let ids = |filter: TaskFilter| -> Vec<TaskId> { store.tasks(&filter).unwrap().iter().map(|t| t.id).collect() };

        assert_eq!(ids(TaskFilter::default()), vec![made[3], made[2], made[1], made[0]]);
        assert_eq!(
            ids(TaskFilter {
                factory: Some("f".into()),
                ..Default::default()
            }),
            vec![made[3], made[2], made[0]]
        );
        assert_eq!(
            ids(TaskFilter {
                states: vec![RunState::Blocked, RunState::Queued],
                ..Default::default()
            }),
            vec![made[3], made[2], made[1]]
        );
        assert_eq!(
            ids(TaskFilter {
                factory: Some("f".into()),
                states: vec![RunState::Blocked],
                ..Default::default()
            }),
            vec![made[2]]
        );
        // Paging: two at a time, then the rest before the last one seen.
        assert_eq!(
            ids(TaskFilter {
                limit: 2,
                ..Default::default()
            }),
            vec![made[3], made[2]]
        );
        assert_eq!(
            ids(TaskFilter {
                before: Some(made[2]),
                ..Default::default()
            }),
            vec![made[1], made[0]]
        );
    }

    #[test]
    fn tasks_filter_by_label_and_repository() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("ofr.db"), &dir.path().join("blobs")).unwrap();
        let put = |labels: &[(&str, &str)], repos: &[&str]| {
            let mut t = task("f");
            t.labels = labels.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            t.repos = repos.iter().map(|r| r.parse().unwrap()).collect();
            t.factory_commit = Some("abc123".into());
            store.put_task(&t).unwrap();
            let got = store.task(t.id).unwrap().unwrap();
            assert_eq!(got, t);
            t.id
        };
        let plain = put(&[], &[]);
        let web = put(
            &[("project", "web"), ("by", "7")],
            &["github:acme/web", "github:acme/docs"],
        );
        let app = put(&[("project", "app")], &["gitlab:acme/App"]);
        let ids = |filter: TaskFilter| -> Vec<TaskId> { store.tasks(&filter).unwrap().iter().map(|t| t.id).collect() };
        let labelled = |wanted: &[(&str, Option<&str>)]| {
            ids(TaskFilter {
                labels: wanted
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.map(String::from)))
                    .collect(),
                ..Default::default()
            })
        };
        assert_eq!(labelled(&[]), [app, web, plain]);
        assert_eq!(labelled(&[("project", None)]), [app, web]);
        assert_eq!(labelled(&[("project", Some("web"))]), [web]);
        assert_eq!(labelled(&[("project", None), ("by", Some("7"))]), [web]);
        assert_eq!(labelled(&[("project", Some("app")), ("by", Some("7"))]), []);
        let on = |repo: &str| {
            ids(TaskFilter {
                repo: Some(repo.parse().unwrap()),
                ..Default::default()
            })
        };
        assert_eq!(on("acme/docs"), [web]);
        assert_eq!(on("Acme/app"), [app], "names match in any letter case");
        assert_eq!(on("gitlab:acme/app"), [app]);
        assert_eq!(on("github:acme/app"), []);
    }

    #[test]
    fn a_month_costs_what_ran_in_it() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::in_memory(dir.path()).unwrap();
        let june: Timestamp = "2026-06-01T00:00:00Z".parse().unwrap();
        for (factory, cost, finished) in [
            ("f", 1.0, Some("2026-05-31T23:59:59.9Z")),
            ("f", 2.0, Some("2026-06-01T00:00:00.1Z")),
            ("f", 4.0, None),
            ("g", 8.0, None),
        ] {
            let t = task(factory);
            store.put_task(&t).unwrap();
            let mut r = run(t.id, None);
            r.cost_usd = Some(cost);
            r.finished_at = finished.map(|f| f.parse().unwrap());
            store.put_run(&r).unwrap();
        }
        assert_eq!(store.spent("f", june).unwrap(), 6.0);
        assert_eq!(store.spent("nobody", june).unwrap(), 0.0);
    }

    #[test]
    fn a_try_is_apart_from_the_factory_of_the_same_name() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::in_memory(dir.path()).unwrap();
        let mut made = vec![];
        for (is_try, cost) in [(false, 1.0), (true, 2.0)] {
            let t = TaskView { is_try, ..task("f") };
            store.put_task(&t).unwrap();
            assert_eq!(store.task(t.id).unwrap().unwrap().is_try, is_try);
            let mut r = run(t.id, None);
            r.cost_usd = Some(cost);
            store.put_run(&r).unwrap();
            made.push(t.id);
        }
        let ids = |tries| -> Vec<TaskId> {
            let filter = TaskFilter {
                factory: Some("f".into()),
                tries,
                ..Default::default()
            };
            store.tasks(&filter).unwrap().iter().map(|t| t.id).collect()
        };
        assert_eq!(ids(false), [made[0]]);
        assert_eq!(ids(true), [made[1]]);
        assert_eq!(store.spent("f", Timestamp::UNIX_EPOCH).unwrap(), 1.0);
    }

    #[test]
    fn a_raised_limit_outlives_later_saves_of_the_task() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::in_memory(dir.path()).unwrap();
        let mut t = task("f");
        t.limit_usd = Some(10.0);
        store.put_task(&t).unwrap();
        store.set_task_limit(t.id, Some(20.0)).unwrap();
        store.put_task(&t).unwrap();
        assert_eq!(store.task(t.id).unwrap().unwrap().limit_usd, Some(20.0));

        assert_eq!(store.factory_settings("f").unwrap(), FactorySettings::default());
        let none = FactorySettings {
            month_limit_usd: None,
            ..Default::default()
        };
        store.put_factory_settings("f", &none).unwrap();
        assert_eq!(store.factory_settings("f").unwrap(), none);
    }

    #[test]
    fn a_task_costs_what_its_runs_cost() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("ofr.db"), &dir.path().join("blobs")).unwrap();
        let t = task("f");
        store.put_task(&t).unwrap();
        let mut root = run(t.id, None);
        store.put_run(&root).unwrap();
        assert_eq!(
            store.task(t.id).unwrap().unwrap().cost_usd,
            None,
            "nothing reported yet"
        );
        root.cost_usd = Some(0.5);
        store.put_run(&root).unwrap();
        let mut child = run(t.id, Some(root.id));
        child.cost_usd = Some(0.25);
        store.put_run(&child).unwrap();
        assert_eq!(store.task(t.id).unwrap().unwrap().cost_usd, Some(0.75));
        assert_eq!(store.tasks(&TaskFilter::default()).unwrap()[0].cost_usd, Some(0.75));
    }

    /// Tasks from before tasks showed their repositories get the ones they
    /// were launched with, which ofr kept for recovery.
    #[test]
    fn older_tasks_get_their_launch_repositories() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ofr.db");
        let (with, without) = (TaskId::new(), TaskId::new());
        {
            let conn = Connection::open(&path).unwrap();
            for m in &MIGRATIONS[..7] {
                conn.execute_batch(m).unwrap();
            }
            conn.pragma_update(None, "user_version", 7).unwrap();
            for (id, recovery) in [
                (
                    with,
                    Some(r#"{"factory":"/f","launchRepos":[{"owner":"acme","name":"app","codeForge":"github"}]}"#),
                ),
                (without, None),
            ] {
                conn.execute(
                    "INSERT INTO tasks (id, hex, factory, target, prompt, state, created_at, recovery)
                     VALUES (?1, ?2, 'f', '{}', 'p', 'SUCCEEDED', '2026-12-01T00:00:00Z', ?3)",
                    params![id.to_string(), id.0.simple().to_string(), recovery],
                )
                .unwrap();
            }
        }
        let store = SqliteStore::open(&path, &dir.path().join("blobs")).unwrap();
        assert_eq!(
            store.task(with).unwrap().unwrap().repos,
            ["github:acme/app".parse().unwrap()]
        );
        let bare = store.task(without).unwrap().unwrap();
        assert!(bare.repos.is_empty() && bare.labels.is_empty());
    }

    #[test]
    fn a_submission_is_found_by_its_key_while_its_task_exists() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("ofr.db"), &dir.path().join("blobs")).unwrap();
        let t = task("f");
        // Kept before the task's row, so a crash in between leaves no task twice.
        store.put_submission("f", "k", t.id, "one").unwrap();
        assert_eq!(store.submission("f", "k").unwrap(), None);
        store.put_task(&t).unwrap();
        assert_eq!(store.submission("f", "k").unwrap(), Some((t.id, "one".into())));
        assert_eq!(store.submission("g", "k").unwrap(), None);
        // A key whose task never came to be is taken over.
        let u = task("f");
        store.put_submission("f", "lost", TaskId::new(), "x").unwrap();
        store.put_submission("f", "lost", u.id, "y").unwrap();
        store.put_task(&u).unwrap();
        assert_eq!(store.submission("f", "lost").unwrap(), Some((u.id, "y".into())));
    }

    fn delivery(key: &str, outcome: ofr_types::DeliveryOutcome) -> DeliveryView {
        DeliveryView {
            id: uuid_like(),
            factory: "f".into(),
            source: "webhooks/ci".into(),
            received_at: Timestamp::now(),
            key: key.into(),
            outcome,
            status: 202,
            provider: None,
            event: None,
            note: None,
            started: vec![],
        }
    }

    fn uuid_like() -> String {
        TaskId::new().short()
    }

    #[test]
    fn deliveries_keep_the_latest_and_find_duplicates() {
        use ofr_types::DeliveryOutcome::*;
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStore::open(&dir.path().join("ofr.db"), &dir.path().join("blobs")).unwrap();
        let first = delivery("k1", Accepted);
        store.put_delivery(&first).unwrap();
        store.put_delivery(&delivery("k2", Rejected)).unwrap();
        assert_eq!(
            store.accepted_delivery("f", "webhooks/ci", "k1").unwrap(),
            Some(first.id.clone())
        );
        assert_eq!(
            store.accepted_delivery("f", "webhooks/ci", "k2").unwrap(),
            None,
            "a refused delivery is no duplicate"
        );
        assert_eq!(store.accepted_delivery("f", "webhooks/other", "k1").unwrap(), None);
        for i in 0..DELIVERIES_KEPT {
            store.put_delivery(&delivery(&format!("n{i}"), Accepted)).unwrap();
        }
        let kept = store.deliveries("f", 500).unwrap();
        assert_eq!(kept.len(), DELIVERIES_KEPT);
        assert_eq!(kept[0].key, format!("n{}", DELIVERIES_KEPT - 1), "newest first");
        assert_eq!(
            store.accepted_delivery("f", "webhooks/ci", "k1").unwrap(),
            None,
            "the oldest are dropped"
        );
    }
}
