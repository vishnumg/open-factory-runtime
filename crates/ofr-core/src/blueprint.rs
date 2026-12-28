//! The blueprint (§5.3) as core walks it: scopes, stages and edges, and the
//! messages core sends the sessions that drive and do the stages.
//!
//! The wording of every message is ofr's choice; the spec says only what the
//! worker decides (edges, gates) and what flows between stages (inputs, outputs).

use std::fmt::Write as _;

use ofr_ofs::Factory;
use ofr_ofs::model::{Blueprint, Edges, Gate, Stage, StagePrompt, Stages, Start};
use ofr_types::QuestionView;

pub(crate) const START: &str = "start";
pub(crate) const END: &str = "end";

/// One scope: the root scope, or a nested scope's `start` and `stages`.
#[derive(Clone, Copy)]
pub(crate) struct Scope<'a> {
    /// The nested scope's stage; `None` for the root scope.
    pub stage: Option<&'a str>,
    /// The worker that drives the scope.
    pub worker: &'a str,
    pub start: &'a Start,
    pub stages: &'a Stages,
}

/// How a stage runs, relative to its scope (§5.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// Same worker as the scope: in the scope worker's session.
    Inline,
    /// A different worker: a child run.
    Child,
    /// A nested scope, driven by its worker in a child run. Never inline, since
    /// a worker cannot contain a scope it staffs (§5.3).
    Nested,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Kind::Inline => "inline",
            Kind::Child => "child-run",
            Kind::Nested => "scope",
        }
    }
}

impl<'a> Scope<'a> {
    pub fn root(bp: &'a Blueprint) -> Self {
        Self {
            stage: None,
            worker: &bp.worker,
            start: &bp.start,
            stages: &bp.stages,
        }
    }

    /// The scope a nested-scope stage holds.
    pub fn nested(name: &'a str, stage: &'a Stage) -> Option<Self> {
        Some(Self {
            stage: Some(name),
            worker: &stage.worker,
            start: stage.start.as_ref()?,
            stages: stage.stages.as_ref()?,
        })
    }

    pub fn get(&self, name: &str) -> Option<&'a Stage> {
        self.stages.get(name)
    }

    pub fn kind(&self, stage: &Stage) -> Kind {
        if stage.start.is_some() && stage.stages.is_some() {
            Kind::Nested
        } else if stage.worker == self.worker {
            Kind::Inline
        } else {
            Kind::Child
        }
    }

    /// The scope that directly holds stage `name`, searching nested scopes.
    pub fn containing(self, name: &str) -> Option<Scope<'a>> {
        if self.stages.contains_key(name) {
            return Some(self);
        }
        self.stages
            .iter()
            .filter_map(|(n, s)| Scope::nested(n, s))
            .find_map(|nested| nested.containing(name))
    }

    /// The edges out of `start` or out of a stage of this scope.
    pub fn edges(&self, from: &str) -> Option<&'a Edges> {
        if from == START {
            Some(&self.start.to)
        } else {
            self.get(from).map(|s| &s.to)
        }
    }

    /// Edge targets that run as child runs or nested scopes, which need `inputs`.
    pub fn child_targets(&self, from: &str) -> Vec<String> {
        self.edges(from)
            .map(|e| e.targets())
            .unwrap_or_default()
            .into_iter()
            .filter(|t| self.get(t).is_some_and(|s| self.kind(s) != Kind::Inline))
            .map(String::from)
            .collect()
    }

    /// Every stage that runs as a child run or nested scope.
    pub fn all_child_targets(&self) -> Vec<String> {
        self.stages
            .iter()
            .filter(|(_, s)| self.kind(s) != Kind::Inline)
            .map(|(n, _)| n.clone())
            .collect()
    }

    fn label(&self) -> String {
        match self.stage {
            None => "the root scope".into(),
            Some(s) => format!("the nested scope of stage `{s}`"),
        }
    }
}

/// A leaf stage's procedure: its inline prompt, or its file's contents.
pub(crate) fn prompt_of(factory: &Factory, stage: &Stage) -> String {
    match &stage.prompt {
        Some(StagePrompt::Inline(text)) => text.clone(),
        Some(StagePrompt::File { file }) => factory.stage_files.get(file).cloned().unwrap_or_default(),
        None => String::new(),
    }
}

/// `name`, with its displayName when it has one.
pub(crate) fn title(name: &str, stage: &Stage) -> String {
    match &stage.display_name {
        Some(d) => format!("`{name}` ({d})"),
        None => format!("`{name}`"),
    }
}

fn target_text(scope: &Scope, target: &str) -> String {
    if target == END {
        return format!("`{END}`: completes {}", scope.label());
    }
    match scope.get(target) {
        Some(s) => match scope.kind(s) {
            Kind::Inline => format!("`{target}`: you do it, in this session"),
            Kind::Child => format!("`{target}`: a child run of worker `{}`", s.worker),
            Kind::Nested => format!(
                "`{target}`: a nested scope driven by worker `{}`, as a child run",
                s.worker
            ),
        },
        None => format!("`{target}`"),
    }
}

fn edges_text(scope: &Scope, from: &str) -> String {
    let mut out = String::new();
    match scope.edges(from) {
        Some(Edges::One(t)) => {
            let _ = writeln!(out, "- {} (the only edge)", target_text(scope, t));
        }
        Some(Edges::When(list)) => {
            for (i, e) in list.iter().enumerate() {
                let _ = writeln!(out, "{}. {}, when: {}", i + 1, target_text(scope, &e.stage), e.when);
            }
        }
        None => {}
    }
    out
}

fn finish_instructions(scope: &Scope, from: &str) -> String {
    let mut s = format!(
        "Call `finish_stage` with `to`: the first edge out of `{from}` whose condition holds, in the order \
         below. Give `inputs` when that stage runs as a child run: what its worker needs, since it sees \
         nothing else. On an edge to `{END}`, give `outputs`: the result of {}. If no edge's condition \
         holds, do not guess: end your turn with your question for a person, and their answer comes \
         back to you.\n\nEdges out of `{from}`:\n",
        scope.label()
    );
    s.push_str(&edges_text(scope, from));
    s
}

fn stage_overview(scope: &Scope) -> String {
    let mut out = String::new();
    for (name, stage) in scope.stages {
        let _ = write!(
            out,
            "- {} by worker `{}`, {}",
            title(name, stage),
            stage.worker,
            match scope.kind(stage) {
                Kind::Inline => "inline in your session",
                Kind::Child => "a child run",
                Kind::Nested => "a nested scope in a child run",
            }
        );
        if let Some(d) = &stage.description {
            let _ = write!(out, ". {}", d.trim());
        }
        out.push('\n');
    }
    out
}

/// What the scope's worker is told once, when it starts driving the scope.
pub(crate) fn scope_intro(scope: &Scope) -> String {
    format!(
        "You are driving {} of this factory's blueprint (Open Factory Spec §5.3). ofr runs each stage: \
         stages staffed by you run here, in this session; other stages run as child runs of their \
         workers. You decide where the work goes next by calling `finish_stage` on the `ofr` MCP server.\n\n\
         The stages of this scope:\n{}",
        scope.label(),
        stage_overview(scope)
    )
}

/// The first message of a scope entered at `start`.
pub(crate) fn start_message(scope: &Scope, request: &str) -> String {
    format!(
        "{}\nThe request:\n{}\n\nNow choose where the work starts. {}",
        scope_intro(scope),
        request.trim(),
        finish_instructions(scope, START)
    )
}

fn gates_text(stage: &Stage) -> String {
    if stage.gates.is_empty() {
        return String::new();
    }
    let mut s = String::from(
        "Gates of this stage, checked during the work and again before it finishes. For a gate with a \
         condition, call `open_gate` when the condition holds, then end your turn: the person's answer \
         comes back as your next message. A gate without a condition opens on its own once the work is \
         done.\n",
    );
    for (name, g) in &stage.gates {
        let _ = writeln!(
            s,
            "- `{name}`: opens {}. It asks the person: {} Expected answers: {}",
            match &g.when {
                Some(w) => format!("when: {}", w.trim()),
                None => "unconditionally".into(),
            },
            g.prompt.trim(),
            g.outputs.trim()
        );
    }
    s
}

fn inputs_text(stage: &Stage, inputs: Option<&str>) -> String {
    let given = inputs
        .map(str::trim)
        .filter(|i| !i.is_empty())
        .unwrap_or("(none given)");
    match &stage.inputs {
        Some(expected) => format!("Inputs (expected: {}):\n{given}\n", expected.trim()),
        None => format!("Inputs:\n{given}\n"),
    }
}

/// An inline stage, sent to the scope's worker.
pub(crate) fn inline_message(
    scope: &Scope,
    factory: &Factory,
    name: &str,
    stage: &Stage,
    inputs: Option<&str>,
) -> String {
    let mut s = format!(
        "Stage {}: you do this stage yourself, in this session.\n",
        title(name, stage)
    );
    if let Some(d) = &stage.description {
        let _ = writeln!(s, "{}", d.trim());
    }
    s.push_str(&inputs_text(stage, inputs));
    let _ = writeln!(s, "\nProcedure:\n{}\n", prompt_of(factory, stage).trim());
    if let Some(o) = &stage.outputs {
        let _ = writeln!(s, "Outputs to give: {}\n", o.trim());
    }
    s.push_str(&gates_text(stage));
    s.push_str("\nWhen the stage's work is done, give its `outputs` in `finish_stage`. ");
    s.push_str(&finish_instructions(scope, name));
    s
}

/// A child-run stage, sent to the stage's worker.
pub(crate) fn child_message(
    factory: &Factory,
    name: &str,
    stage: &Stage,
    driver: &str,
    inputs: Option<&str>,
) -> String {
    let mut s = format!(
        "Stage {} of this factory's blueprint, handed to you by `{driver}`.\n",
        title(name, stage)
    );
    if let Some(d) = &stage.description {
        let _ = writeln!(s, "{}", d.trim());
    }
    s.push_str(&inputs_text(stage, inputs));
    let _ = writeln!(s, "\nProcedure:\n{}\n", prompt_of(factory, stage).trim());
    s.push_str(&gates_text(stage));
    let _ = write!(
        s,
        "\nWhen you are done, end your turn with a final message giving this stage's outputs{}. \
         That message goes back to `{driver}`.",
        match &stage.outputs {
            Some(o) => format!(": {}", o.trim()),
            None => String::new(),
        }
    );
    s
}

/// After a child-run stage or a nested scope returns, sent to the scope's worker.
/// A nested scope's stage lists its gates, which the scope's worker checks (Warp).
pub(crate) fn after_message(
    scope: &Scope,
    name: &str,
    stage: &Stage,
    outputs: &str,
    answers: &[QuestionView],
) -> String {
    let mut s = format!(
        "Stage {} (worker `{}`) is done. Its outputs:\n{}\n",
        title(name, stage),
        stage.worker,
        outputs.trim()
    );
    if !answers.is_empty() {
        s.push_str("\nGate answers:\n");
        for q in answers {
            let _ = writeln!(
                s,
                "- `{}`: {}{}",
                q.gate.as_deref().unwrap_or("?"),
                q.answer.as_deref().unwrap_or("").trim(),
                proposal_text(q)
            );
        }
    }
    if scope.kind(stage) == Kind::Nested && !stage.gates.is_empty() {
        s.push('\n');
        s.push_str(&gates_text(stage));
    }
    s.push('\n');
    s.push_str(&finish_instructions(scope, name));
    s
}

/// What an answer did with the tasks its gate asked about.
fn proposal_text(q: &QuestionView) -> String {
    match &q.proposal {
        Some(p) if q.choice.as_deref() == Some(p.approve.as_str()) => format!(
            "\nThe {} proposed tasks are on the project's task list now, and ofr starts them. Do none of them here.\n",
            p.tasks
        ),
        Some(p) => format!(
            "\nThat puts none of the proposed tasks on the list. Only the answer `{}` does.\n",
            p.approve
        ),
        None => String::new(),
    }
}

/// Answers to the gates a run opened.
/// `driver` is set for a child-run stage: the run that handed it over, and
/// that names the next edge once the stage's outputs come back.
pub(crate) fn answers_message(answers: &[QuestionView], gates: &[(String, Gate)], driver: Option<&str>) -> String {
    let mut s = String::new();
    for q in answers {
        let gate = q.gate.as_deref().unwrap_or("?");
        let _ = writeln!(
            s,
            "A person answered gate `{gate}` of stage `{}`{}:\n{}\n{}",
            q.stage,
            q.answered_by.as_ref().map(|b| format!(" ({b})")).unwrap_or_default(),
            q.answer.as_deref().unwrap_or("").trim(),
            proposal_text(q)
        );
        if let Some((_, g)) = gates.iter().find(|(n, _)| n == gate) {
            let _ = writeln!(
                s,
                "(Expected answers: {} If the answer does not give one, call `open_gate` again with a \
                 note on what is missing.)\n",
                g.outputs.trim()
            );
        }
    }
    match driver {
        Some(d) => {
            let _ = write!(
                s,
                "Carry on with the stage. When it is done, end your turn with a final message giving the \
                 stage's outputs in full: only that message goes back to `{d}`, not your earlier ones. \
                 Do not call `finish_stage`: `{d}` names the next edge."
            );
        }
        None => s.push_str("Carry on with the stage. When it is done, call `finish_stage`."),
    }
    s
}

/// Your first message after the blueprint reached `end`, sent to the foreman
/// with how to send the work on.
pub(crate) fn follow_up_message(scope: &Scope, text: &str) -> String {
    let mut s = format!(
        "{}\n\n---\nThe blueprint has reached `{END}`, and the task stays open. Answer a question yourself. When \
         this needs work, do not do it in this session or with helpers of your own: call `finish_stage` with \
         `to`, the stage it concerns, and `inputs`, what that stage needs to know. The work then follows the \
         blueprint's edges and gates from there, and stages keep the workers and conversations they had. The \
         stages:\n",
        text.trim()
    );
    for name in scope.stages.keys() {
        let _ = writeln!(s, "- {}", target_text(scope, name));
    }
    s
}

/// Messages a person sent while a stage was running, put before what the
/// scope's worker is told next.
pub(crate) fn with_messages(messages: &str, next: &str) -> String {
    format!(
        "While that was running, you were sent this message. Take it into account in what you do next, \
         and in the next stage's `inputs`:\n{messages}\n\n---\n{next}"
    )
}

/// The answer to a run's question when no edge held.
pub(crate) fn decision_message(answer: &QuestionView) -> String {
    format!(
        "A person answered your question{}:\n{}\n\nCarry on: call `finish_stage` with an edge, or end your \
         turn with another question.",
        answer
            .answered_by
            .as_ref()
            .map(|b| format!(" ({b})"))
            .unwrap_or_default(),
        answer.answer.as_deref().unwrap_or("").trim()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bp() -> Blueprint {
        serde_yaml_like(
            r#"{"worker": "foreman", "start": {"to": "triage"}, "stages": {
              "triage": {"worker": "triage", "prompt": "look", "to": [
                {"stage": "build", "when": "code"}, {"stage": "handoff", "when": "question"}]},
              "build": {"worker": "lead", "start": {"to": "implement"}, "to": "handoff",
                "gates": {"ok": {"prompt": "fine?", "outputs": "'yes'"}},
                "stages": {
                  "implement": {"worker": "dev", "prompt": "code", "to": "check"},
                  "check": {"worker": "lead", "prompt": "check", "to": "end"}}},
              "handoff": {"worker": "foreman", "prompt": "report", "to": "end"}}}"#,
        )
    }

    fn serde_yaml_like(json: &str) -> Blueprint {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn after_a_gate_a_child_stage_gives_outputs_and_a_driver_names_the_edge() {
        let child = answers_message(&[], &[], Some("foreman"));
        assert!(child.contains("goes back to `foreman`"), "{child}");
        assert!(child.contains("Do not call `finish_stage`"), "{child}");
        let driver = answers_message(&[], &[], None);
        assert!(
            driver.contains("call `finish_stage`") && !driver.contains("Do not"),
            "{driver}"
        );
    }

    #[test]
    fn kinds_scopes_and_edges() {
        let bp = bp();
        let root = Scope::root(&bp);
        assert_eq!(root.kind(root.get("triage").unwrap()), Kind::Child);
        assert_eq!(root.kind(root.get("handoff").unwrap()), Kind::Inline);
        assert_eq!(root.kind(root.get("build").unwrap()), Kind::Nested);
        assert_eq!(root.edges(START).unwrap().targets(), vec!["triage"]);
        assert_eq!(root.child_targets("triage"), vec!["build"]);

        let inner = root.containing("check").unwrap();
        assert_eq!(inner.stage, Some("build"));
        assert_eq!(inner.worker, "lead");
        assert_eq!(inner.kind(inner.get("check").unwrap()), Kind::Inline);
        assert_eq!(inner.edges("check").unwrap().targets(), vec!["end"]);
        assert!(root.containing("nope").is_none());
    }

    #[test]
    fn messages_name_edges_in_order() {
        let bp = bp();
        let root = Scope::root(&bp);
        let m = start_message(&root, "fix it");
        assert!(m.contains("The request:\nfix it"));
        assert!(m.contains("- `triage`: a child run of worker `triage` (the only edge)"));
        let stage = root.get("build").unwrap();
        let after = after_message(&root, "build", stage, "done", &[]);
        assert!(after.contains("Gates of this stage"), "{after}");
        assert!(after.contains("- `handoff`: you do it, in this session (the only edge)"));
        let triage = root.get("triage").unwrap();
        let after = after_message(&root, "triage", triage, "x", &[]);
        assert!(after.contains("1. `build`: a nested scope driven by worker `lead`, as a child run, when: code"));
        assert!(after.contains("2. `handoff`: you do it, in this session, when: question"));
    }
}
