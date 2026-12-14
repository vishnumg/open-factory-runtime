//! Triggers (§5.4): the event catalogs ofr's sources publish, the filters that
//! match events to automations, and schedules.
//!
//! The spec leaves provider and event names and filter keys to the runtime
//! (§5.4 "Specific provider/event names and filter keys are runtime-defined").
//! ofr's sources in this part are `schedule`, `webhook` and `github`. Names,
//! keys and matchers follow Warp's catalog, where the spec is silent.

use std::collections::BTreeMap;

use jiff::{SignedDuration, Timestamp};
use ofr_ofs::{Diagnostic, Factory};
use serde_json::{Map, Value};

use crate::ingress::SIGNATURE_SCHEMES;

/// The secret that verifies GitHub's webhook deliveries (ofr's choice). A
/// factory with `github` triggers declares it in factory.yaml `secrets`.
pub const GITHUB_WEBHOOK_SECRET: &str = "GITHUB_WEBHOOK_SECRET";

/// How a filter key's value is written.
#[derive(Clone, Copy, PartialEq, Eq)]
enum KeyKind {
    /// A plain list (`in`), or `{in, not_in}`.
    List,
    /// A list or `{in, not_in}` of words found anywhere in the event's text, ignoring case.
    Keywords,
    /// One value: `all` (default), `self` or `none`.
    SkipBots,
    /// Exactly one webhook, by file name.
    WebhookIds,
    /// A JSON pattern matched against the payload.
    Payload,
}

/// A filter key, and whether it compares ignoring case.
struct Key {
    name: &'static str,
    kind: KeyKind,
    ignore_case: bool,
}

const fn list(name: &'static str, ignore_case: bool) -> Key {
    Key {
        name,
        kind: KeyKind::List,
        ignore_case,
    }
}

const REPOS: Key = list("repos", true);
const LABELS: Key = list("labels", true);
const AUTHORS: Key = list("authors", true);
const BASE_BRANCHES: Key = list("base_branches", false);
const BRANCHES: Key = list("branches", false);
const CONCLUSIONS: Key = list("conclusions", true);
const WORKFLOWS: Key = list("workflows", false);
const REVIEW_STATES: Key = list("review_states", true);
const KEYWORDS: Key = Key {
    name: "keywords",
    kind: KeyKind::Keywords,
    ignore_case: true,
};
const SKIP_BOTS: Key = Key {
    name: "skip_bots",
    kind: KeyKind::SkipBots,
    ignore_case: false,
};
const WEBHOOK_IDS: Key = Key {
    name: "webhook_ids",
    kind: KeyKind::WebhookIds,
    ignore_case: false,
};
const PAYLOAD: Key = Key {
    name: "payload",
    kind: KeyKind::Payload,
    ignore_case: false,
};

struct EventDef {
    name: &'static str,
    keys: &'static [&'static Key],
}

struct Provider {
    name: &'static str,
    events: &'static [EventDef],
}

/// ofr's event catalog: every provider, its events and each event's filter keys.
const CATALOG: &[Provider] = &[
    Provider {
        name: "github",
        events: &[
            EventDef {
                name: "issue_created",
                keys: &[&REPOS, &LABELS, &AUTHORS, &KEYWORDS, &SKIP_BOTS],
            },
            EventDef {
                name: "issue_labeled",
                keys: &[&REPOS, &LABELS, &AUTHORS, &SKIP_BOTS],
            },
            EventDef {
                name: "issue_commented",
                keys: &[&REPOS, &LABELS, &AUTHORS, &KEYWORDS, &SKIP_BOTS],
            },
            EventDef {
                name: "pull_request_commented",
                keys: &[&REPOS, &LABELS, &AUTHORS, &KEYWORDS, &SKIP_BOTS],
            },
            EventDef {
                name: "pull_request_opened",
                keys: &[&REPOS, &LABELS, &AUTHORS, &KEYWORDS, &BASE_BRANCHES, &SKIP_BOTS],
            },
            EventDef {
                name: "pull_request_review_submitted",
                keys: &[&REPOS, &LABELS, &AUTHORS, &KEYWORDS, &REVIEW_STATES, &SKIP_BOTS],
            },
            EventDef {
                name: "push",
                keys: &[&REPOS, &BRANCHES, &SKIP_BOTS],
            },
            EventDef {
                name: "check_suite_completed",
                keys: &[&REPOS, &BRANCHES, &CONCLUSIONS, &SKIP_BOTS],
            },
            EventDef {
                name: "workflow_run_completed",
                keys: &[&REPOS, &BRANCHES, &CONCLUSIONS, &WORKFLOWS, &AUTHORS, &SKIP_BOTS],
            },
        ],
    },
    Provider {
        name: "schedule",
        events: &[EventDef {
            name: "cron_fired",
            keys: &[],
        }],
    },
    Provider {
        name: "webhook",
        events: &[EventDef {
            name: "received",
            keys: &[&WEBHOOK_IDS, &PAYLOAD],
        }],
    },
];

fn provider(name: &str) -> Option<&'static Provider> {
    CATALOG.iter().find(|p| p.name == name)
}

fn event_def(provider_name: &str, event: &str) -> Option<&'static EventDef> {
    provider(provider_name)?.events.iter().find(|e| e.name == event)
}

fn names<T>(items: &[T], name: impl Fn(&T) -> &str) -> String {
    items
        .iter()
        .map(|i| format!("`{}`", name(i)))
        .collect::<Vec<_>>()
        .join(", ")
}

const RULE: &str = "§5.4";

/// The operators of a list key.
const LIST_OPS: &[&str] = &["in", "not_in"];
/// The operators inside a payload pattern.
const PAYLOAD_OPS: &[&str] = &["in", "not_in", "exists", "contains"];

/// Checks every automation's triggers and every webhook against ofr's catalog,
/// on top of the spec's own rules. ofrd refuses a factory with errors here.
pub fn check(f: &Factory) -> Vec<Diagnostic> {
    let mut out = vec![];
    let declared = &f.manifest().secrets;
    for (name, a) in &f.automations {
        let file = format!("automations/{name}/automation.md");
        for (i, t) in a.file.triggers.iter().enumerate() {
            let at = |field: &str| format!("/triggers/{i}{field}");
            let Some(p) = provider(&t.provider) else {
                out.push(
                    f.error_at(
                        &file,
                        &at("/provider"),
                        RULE,
                        format!("ofr has no event source `{}`", t.provider),
                    )
                    .help(format!("ofr's sources are {}", names(CATALOG, |p| p.name))),
                );
                continue;
            };
            let Some(ev) = p.events.iter().find(|e| e.name == t.event) else {
                out.push(
                    f.error_at(
                        &file,
                        &at("/event"),
                        RULE,
                        format!("`{}` has no event `{}` in ofr", t.provider, t.event),
                    )
                    .help(format!("its events are {}", names(p.events, |e| e.name))),
                );
                continue;
            };
            let empty = Map::new();
            let filter = t.filter.as_ref().unwrap_or(&empty);
            for (k, v) in filter {
                let ptr = at(&format!("/filter/{}", escape(k)));
                let Some(key) = ev.keys.iter().find(|x| x.name == k) else {
                    let help = if ev.keys.is_empty() {
                        format!("`{}` `{}` takes no filter", t.provider, t.event)
                    } else {
                        format!("its filter keys are {}", names(ev.keys, |k| k.name))
                    };
                    out.push(
                        f.error_at(
                            &file,
                            &ptr,
                            RULE,
                            format!("`{}` `{}` has no filter key `{k}`", t.provider, t.event),
                        )
                        .help(help),
                    );
                    continue;
                };
                if let Err(m) = check_value(key, v) {
                    out.push(f.error_at(&file, &ptr, RULE, format!("filter `{k}`: {m}")));
                }
                if key.kind == KeyKind::WebhookIds
                    && let Some(id) = webhook_id(v)
                    && !f.webhooks.contains_key(id)
                {
                    let help = if f.webhooks.is_empty() {
                        "the factory has no webhooks/<name>.yaml".to_string()
                    } else {
                        format!(
                            "its webhooks are {}",
                            names(&f.webhooks.keys().collect::<Vec<_>>(), |k| k)
                        )
                    };
                    out.push(
                        f.error_at(
                            &file,
                            &ptr,
                            RULE,
                            format!("there is no webhook `{id}` (webhooks/{id}.yaml)"),
                        )
                        .help(help),
                    );
                }
            }
            if t.provider == "webhook" && !filter.contains_key("webhook_ids") {
                out.push(
                    f.error_at(&file, &at(""), RULE, "a webhook trigger names its webhook")
                        .help("add `filter: {webhook_ids: [<name>]}`, where webhooks/<name>.yaml defines it"),
                );
            }
            if t.provider == "github" && !declared.iter().any(|s| s == GITHUB_WEBHOOK_SECRET) {
                out.push(
                    f.error_at(
                        &file,
                        &at("/provider"),
                        RULE,
                        format!("ofr verifies GitHub's deliveries with the secret `{GITHUB_WEBHOOK_SECRET}`, which factory.yaml does not declare"),
                    )
                    .help(format!("add `{GITHUB_WEBHOOK_SECRET}` to `secrets` in factory.yaml, and set the same value on the GitHub webhook")),
                );
            }
            if let Some(s) = &t.schedule
                && let Err(m) = Cron::parse(&s.cron)
            {
                out.push(f.error_at(&file, &at("/schedule/cron"), RULE, m));
            }
        }
    }
    for (name, w) in &f.webhooks {
        if let Some(scheme) = &w.signature_scheme
            && !SIGNATURE_SCHEMES.contains(&scheme.as_str())
        {
            out.push(
                f.error_at(
                    &format!("webhooks/{name}.yaml"),
                    "/signatureScheme",
                    "§5.6",
                    format!("ofr cannot verify the signature scheme `{scheme}` yet"),
                )
                .help(format!("ofr verifies {}", names(SIGNATURE_SCHEMES, |s| s))),
            );
        }
    }
    out
}

fn escape(k: &str) -> String {
    k.replace('~', "~0").replace('/', "~1")
}

/// The one webhook a `webhook_ids` value names.
fn webhook_id(v: &Value) -> Option<&str> {
    match v {
        Value::Array(a) if a.len() == 1 => a[0].as_str(),
        Value::Object(o) => match o.get("in") {
            Some(Value::Array(a)) if a.len() == 1 && o.len() == 1 => a[0].as_str(),
            _ => None,
        },
        _ => None,
    }
}

fn check_value(key: &Key, v: &Value) -> Result<(), String> {
    match key.kind {
        KeyKind::List | KeyKind::Keywords => check_list(v),
        KeyKind::SkipBots => match v.as_str() {
            Some("all" | "self" | "none") => Ok(()),
            _ => Err("takes one value: `all` (the default), `self` or `none`".into()),
        },
        KeyKind::WebhookIds => match webhook_id(v) {
            Some(_) => Ok(()),
            None => {
                Err("names exactly one webhook, such as `webhook_ids: [ci-alerts]`; use one trigger per webhook".into())
            }
        },
        KeyKind::Payload => match v {
            Value::Object(_) => check_pattern(v, "payload"),
            _ => Err("is a JSON pattern that mirrors the payload, such as `payload: {status: [failed]}`".into()),
        },
    }
}

fn scalar(v: &Value) -> bool {
    matches!(v, Value::String(_) | Value::Number(_) | Value::Bool(_))
}

/// A plain list (`in`), or an object with `in` and `not_in` lists that share no value.
fn check_list(v: &Value) -> Result<(), String> {
    match v {
        Value::Null => Ok(()),
        Value::Array(a) if a.iter().all(scalar) => Ok(()),
        Value::Object(o) => {
            for (k, x) in o {
                if !LIST_OPS.contains(&k.as_str()) {
                    return Err(format!("`{k}` is not a matcher; use `in` or `not_in`"));
                }
                if !matches!(x, Value::Null) && !matches!(x, Value::Array(a) if a.iter().all(scalar)) {
                    return Err(format!("`{k}` takes a list"));
                }
            }
            disjoint(o)
        }
        _ => Err("takes a list, or `{in: [...], not_in: [...]}`".into()),
    }
}

fn disjoint(o: &Map<String, Value>) -> Result<(), String> {
    if let (Some(Value::Array(i)), Some(Value::Array(n))) = (o.get("in"), o.get("not_in"))
        && let Some(both) = i.iter().find(|x| n.contains(x))
    {
        return Err(format!("{both} is in both `in` and `not_in`"));
    }
    Ok(())
}

/// A payload pattern: nested objects mirror the payload; a list means `in`;
/// an object of operators (`in`, `not_in`, `exists`, `contains`) matches one field.
fn check_pattern(v: &Value, at: &str) -> Result<(), String> {
    match v {
        Value::Object(o) if is_matcher(o) => {
            for (k, x) in o {
                let ok = match k.as_str() {
                    "in" | "not_in" => x.is_null() || x.is_array(),
                    "exists" => x.is_boolean(),
                    "contains" => x.is_string(),
                    _ => unreachable!(),
                };
                if !ok {
                    let want = match k.as_str() {
                        "exists" => "true or false",
                        "contains" => "a string",
                        _ => "a list",
                    };
                    return Err(format!("`{at}.{k}` takes {want}"));
                }
            }
            disjoint(o)
        }
        Value::Object(o) => o.iter().try_for_each(|(k, x)| check_pattern(x, &format!("{at}.{k}"))),
        _ => Ok(()),
    }
}

/// An object whose keys are all operators, so it matches one field.
fn is_matcher(o: &Map<String, Value>) -> bool {
    !o.is_empty() && o.keys().all(|k| PAYLOAD_OPS.contains(&k.as_str()))
}

/// An event from a source, ready to match against triggers.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub provider: String,
    pub event: String,
    /// The webhook it came through, for `webhook` events.
    pub webhook: Option<String>,
    /// Values for the event's filter keys: a string, or a list of strings.
    pub attrs: BTreeMap<String, Value>,
    /// Whether a bot sent it (`skip_bots`).
    pub bot: bool,
    pub payload: Value,
}

/// Whether a trigger matches an event: the same provider and event, and every
/// filter key holds (§5.4: keys combine with AND, absent keys match anything).
/// A filter that cannot be evaluated never matches.
pub fn matches(trigger: &ofr_ofs::model::Trigger, ev: &Event) -> bool {
    if trigger.provider != ev.provider || trigger.event != ev.event {
        return false;
    }
    let Some(def) = event_def(&ev.provider, &ev.event) else {
        return false;
    };
    let empty = Map::new();
    let filter = trigger.filter.as_ref().unwrap_or(&empty);
    // Bot events are skipped unless `skip_bots: none` (Warp's default is `all`).
    // ofr runs no bot of its own, so `self` skips nothing.
    if def.keys.iter().any(|k| k.kind == KeyKind::SkipBots)
        && ev.bot
        && filter.get("skip_bots").and_then(Value::as_str).unwrap_or("all") == "all"
    {
        return false;
    }
    filter.iter().all(|(k, v)| {
        let Some(key) = def.keys.iter().find(|x| x.name == k) else {
            return false;
        };
        match key.kind {
            KeyKind::SkipBots => true,
            KeyKind::WebhookIds => webhook_id(v).is_some_and(|id| ev.webhook.as_deref() == Some(id)),
            KeyKind::Payload => pattern(v, Some(&ev.payload)),
            KeyKind::List | KeyKind::Keywords => list_matches(key, v, ev.attrs.get(k)),
        }
    })
}

fn norm(v: &Value, ignore_case: bool) -> Option<String> {
    let s = match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        _ => return None,
    };
    Some(if ignore_case { s.to_lowercase() } else { s })
}

fn list_matches(key: &Key, matcher: &Value, attr: Option<&Value>) -> bool {
    let (inc, exc) = match matcher {
        Value::Null => return true,
        Value::Array(a) => (Some(a), None),
        Value::Object(o) => (
            o.get("in").and_then(Value::as_array),
            o.get("not_in").and_then(Value::as_array),
        ),
        _ => return false,
    };
    let inc = inc.filter(|a| !a.is_empty());
    let exc = exc.filter(|a| !a.is_empty());
    if inc.is_none() && exc.is_none() {
        return true;
    }
    let Some(attr) = attr else { return false };
    let values: Vec<String> = match attr {
        Value::Array(a) => a.iter().filter_map(|x| norm(x, key.ignore_case)).collect(),
        x => norm(x, key.ignore_case).into_iter().collect(),
    };
    let wanted = |list: &Vec<Value>| -> Vec<String> { list.iter().filter_map(|x| norm(x, key.ignore_case)).collect() };
    let hit = |list: &Vec<Value>| -> bool {
        let w = wanted(list);
        if key.kind == KeyKind::Keywords {
            values.iter().any(|text| w.iter().any(|k| text.contains(k)))
        } else {
            values.iter().any(|v| w.contains(v))
        }
    };
    inc.is_none_or(hit) && !exc.is_some_and(hit)
}

/// Matches a payload pattern against a value (absent when the field is missing).
fn pattern(p: &Value, v: Option<&Value>) -> bool {
    match p {
        Value::Null => true,
        Value::Array(list) => v.is_some_and(|v| in_list(list, v)),
        Value::Object(o) if o.is_empty() => true,
        Value::Object(o) if is_matcher(o) => o.iter().all(|(k, x)| match k.as_str() {
            "in" => x
                .as_array()
                .is_none_or(|l| l.is_empty() || v.is_some_and(|v| in_list(l, v))),
            "not_in" => x.as_array().is_none_or(|l| !v.is_some_and(|v| in_list(l, v))),
            "exists" => x.as_bool() == Some(v.is_some_and(|v| !v.is_null())),
            "contains" => match (x.as_str(), v) {
                (Some(needle), Some(Value::String(s))) => s.contains(needle),
                (Some(needle), Some(Value::Array(a))) => {
                    a.iter().any(|e| e.as_str().is_some_and(|s| s.contains(needle)))
                }
                _ => false,
            },
            _ => false,
        }),
        Value::Object(o) => match v {
            Some(Value::Object(obj)) => o.iter().all(|(k, sub)| pattern(sub, obj.get(k))),
            _ => false,
        },
        scalar => v == Some(scalar),
    }
}

/// Whether a value, or any element of an array value, is in the list.
fn in_list(list: &[Value], v: &Value) -> bool {
    match v {
        Value::Array(a) => a.iter().any(|e| list.contains(e)),
        v => list.contains(v),
    }
}

/// A schedule's `cron` (§5.4): five fields in UTC, a descriptor such as
/// `@daily`, or `@every <duration>`.
#[derive(Debug, Clone)]
pub enum Cron {
    Pattern(Box<croner::Cron>),
    Every(SignedDuration),
}

impl Cron {
    pub fn parse(text: &str) -> Result<Self, String> {
        let t = text.trim();
        if let Some(rest) = t.strip_prefix("@every") {
            let d: SignedDuration = rest
                .trim()
                .parse()
                .map_err(|_| format!("`{t}`: `@every` takes a duration, such as `@every 1h` or `@every 30m`"))?;
            if d < SignedDuration::from_secs(60) {
                return Err(format!("`{t}`: `@every` takes at least one minute"));
            }
            return Ok(Self::Every(d));
        }
        let pattern = if t.eq_ignore_ascii_case("@midnight") {
            "@daily"
        } else {
            t
        };
        let parser = croner::parser::CronParser::builder()
            .seconds(croner::parser::Seconds::Disallowed)
            .build();
        parser
            .parse(pattern)
            .map(|c| Self::Pattern(Box::new(c)))
            .map_err(|e| format!("`{t}` is not a five-field cron expression in UTC or a descriptor: {e}"))
    }

    /// The first time after `after` it fires. `@every` counts from `after`.
    pub fn next_after(&self, after: Timestamp) -> Option<Timestamp> {
        match self {
            Self::Every(d) => after.checked_add(*d).ok(),
            Self::Pattern(c) => {
                let utc = after.to_zoned_datetime(jiff::tz::TimeZone::UTC);
                c.find_next_occurrence(&utc, false).ok().map(|z| z.timestamp())
            }
        }
    }
}

/// An event from a GitHub webhook delivery, by its `X-GitHub-Event` header and
/// payload, mapped onto Warp's event names. `None` for events ofr's catalog lacks.
pub fn github_event(kind: &str, payload: &Value) -> Option<Event> {
    let action = payload["action"].as_str().unwrap_or_default();
    let s = |v: &Value| v.as_str().map(|x| Value::String(x.to_string()));
    let labels = |v: &Value| {
        Value::Array(
            v.as_array()
                .into_iter()
                .flatten()
                .filter_map(|l| s(&l["name"]))
                .collect(),
        )
    };
    let text = |parts: &[&Value]| Value::String(parts.iter().filter_map(|p| p.as_str()).collect::<Vec<_>>().join("\n"));
    let mut a = BTreeMap::new();
    let mut put = |k: &str, v: Option<Value>| {
        if let Some(v) = v {
            a.insert(k.to_string(), v);
        }
    };
    put("repos", s(&payload["repository"]["full_name"]));
    let event = match (kind, action) {
        ("issues", "opened") => {
            let i = &payload["issue"];
            put("labels", Some(labels(&i["labels"])));
            put("authors", s(&i["user"]["login"]));
            put("keywords", Some(text(&[&i["title"], &i["body"]])));
            "issue_created"
        }
        ("issues", "labeled") => {
            // The label just added, so a filter names the label that starts work.
            let i = &payload["issue"];
            put("labels", s(&payload["label"]["name"]).map(|l| Value::Array(vec![l])));
            put("authors", s(&i["user"]["login"]));
            "issue_labeled"
        }
        ("issue_comment", "created") => {
            let i = &payload["issue"];
            let c = &payload["comment"];
            put("labels", Some(labels(&i["labels"])));
            put("authors", s(&c["user"]["login"]));
            put("keywords", Some(text(&[&c["body"]])));
            if i.get("pull_request").is_some_and(|p| !p.is_null()) {
                "pull_request_commented"
            } else {
                "issue_commented"
            }
        }
        ("pull_request", "opened") => {
            let p = &payload["pull_request"];
            put("labels", Some(labels(&p["labels"])));
            put("authors", s(&p["user"]["login"]));
            put("keywords", Some(text(&[&p["title"], &p["body"]])));
            put("base_branches", s(&p["base"]["ref"]));
            "pull_request_opened"
        }
        ("pull_request_review", "submitted") => {
            let r = &payload["review"];
            put("labels", Some(labels(&payload["pull_request"]["labels"])));
            put("authors", s(&r["user"]["login"]));
            put("keywords", Some(text(&[&r["body"]])));
            put("review_states", s(&r["state"]));
            "pull_request_review_submitted"
        }
        ("push", _) => {
            put(
                "branches",
                payload["ref"]
                    .as_str()
                    .and_then(|r| r.strip_prefix("refs/heads/"))
                    .map(|b| Value::String(b.into())),
            );
            "push"
        }
        ("check_suite", "completed") => {
            let c = &payload["check_suite"];
            put("branches", s(&c["head_branch"]));
            put("conclusions", s(&c["conclusion"]));
            "check_suite_completed"
        }
        ("workflow_run", "completed") => {
            let w = &payload["workflow_run"];
            put("branches", s(&w["head_branch"]));
            put("conclusions", s(&w["conclusion"]));
            put("workflows", s(&w["name"]));
            put("authors", s(&w["actor"]["login"]));
            "workflow_run_completed"
        }
        _ => return None,
    };
    Some(Event {
        provider: "github".into(),
        event: event.into(),
        webhook: None,
        attrs: a,
        bot: payload["sender"]["type"].as_str() == Some("Bot"),
        payload: payload.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ofr_ofs::model::Trigger;
    use serde_json::json;

    fn trigger(provider: &str, event: &str, filter: Value) -> Trigger {
        Trigger {
            provider: provider.into(),
            event: event.into(),
            filter: filter.as_object().cloned(),
            schedule: None,
        }
    }

    fn labeled(label: &str, bot: bool) -> Event {
        github_event(
            "issues",
            &json!({
                "action": "labeled",
                "label": {"name": label},
                "issue": {"user": {"login": "dana"}, "labels": [{"name": "bug"}, {"name": label}]},
                "repository": {"full_name": "Acme/App"},
                "sender": {"type": if bot { "Bot" } else { "User" }},
            }),
        )
        .unwrap()
    }

    #[test]
    fn filters_and_together_and_absent_keys_match_anything() {
        let ev = labeled("Ready", false);
        assert!(matches(&trigger("github", "issue_labeled", json!({})), &ev));
        assert!(matches(
            &trigger(
                "github",
                "issue_labeled",
                json!({"repos": ["acme/app"], "labels": ["ready"]})
            ),
            &ev
        ));
        assert!(!matches(
            &trigger(
                "github",
                "issue_labeled",
                json!({"repos": ["acme/app"], "labels": ["bug"]})
            ),
            &ev
        ));
        assert!(!matches(&trigger("github", "issue_created", json!({})), &ev));
    }

    #[test]
    fn in_and_not_in() {
        let ev = labeled("ready", false);
        let t = |f| trigger("github", "issue_labeled", f);
        assert!(matches(
            &t(json!({"labels": {"in": ["ready"], "not_in": ["wip"]}})),
            &ev
        ));
        assert!(!matches(&t(json!({"labels": {"not_in": ["ready"]}})), &ev));
        assert!(matches(&t(json!({"labels": {"in": []}})), &ev));
        assert!(matches(&t(json!({"labels": null})), &ev));
    }

    #[test]
    fn bots_are_skipped_by_default() {
        let ev = labeled("ready", true);
        assert!(!matches(&trigger("github", "issue_labeled", json!({})), &ev));
        assert!(!matches(
            &trigger("github", "issue_labeled", json!({"skip_bots": "all"})),
            &ev
        ));
        assert!(matches(
            &trigger("github", "issue_labeled", json!({"skip_bots": "none"})),
            &ev
        ));
        assert!(matches(
            &trigger("github", "issue_labeled", json!({"skip_bots": "self"})),
            &ev
        ));
    }

    #[test]
    fn keywords_match_text_ignoring_case() {
        let ev = github_event(
            "issues",
            &json!({"action": "opened", "issue": {"title": "Crash on Start", "body": null, "user": {"login": "x"}}}),
        )
        .unwrap();
        let t = |f| trigger("github", "issue_created", f);
        assert!(matches(&t(json!({"keywords": ["crash"]})), &ev));
        assert!(!matches(&t(json!({"keywords": ["flaky"]})), &ev));
        assert!(
            !matches(&t(json!({"repos": ["a/b"]})), &ev),
            "a key the event cannot evaluate never matches"
        );
    }

    #[test]
    fn payload_patterns() {
        let ev = Event {
            provider: "webhook".into(),
            event: "received".into(),
            webhook: Some("ci".into()),
            attrs: BTreeMap::new(),
            bot: false,
            payload: json!({"status": "failed", "data": {"issue": {"level": "fatal"}}, "tags": ["db", "eu"]}),
        };
        let t = |f| trigger("webhook", "received", f);
        assert!(matches(&t(json!({"webhook_ids": ["ci"]})), &ev));
        assert!(!matches(&t(json!({"webhook_ids": ["other"]})), &ev));
        assert!(matches(
            &t(json!({"webhook_ids": ["ci"], "payload": {"status": ["failed"]}})),
            &ev
        ));
        assert!(!matches(
            &t(json!({"webhook_ids": ["ci"], "payload": {"status": ["passed"]}})),
            &ev
        ));
        assert!(matches(
            &t(json!({"payload": {"data": {"issue": {"level": {"in": ["fatal"]}}}}})),
            &ev
        ));
        assert!(matches(
            &t(json!({"payload": {"status": {"not_in": ["passed"]}, "missing": {"exists": false}}})),
            &ev
        ));
        assert!(matches(&t(json!({"payload": {"status": {"contains": "fail"}}})), &ev));
        assert!(
            !matches(&t(json!({"payload": {"status": {"contains": "FAIL"}}})), &ev),
            "contains is case-sensitive"
        );
        assert!(matches(&t(json!({"payload": {"tags": ["eu"]}})), &ev));
        assert!(
            !matches(&t(json!({"payload": {"nope": ["x"]}})), &ev),
            "a missing field cannot be in a list"
        );
    }

    #[test]
    fn checks_values() {
        assert!(check_list(&json!({"in": ["a"], "not_in": ["a"]})).is_err());
        assert!(check_list(&json!("a")).is_err());
        assert!(check_list(&json!({"any": ["a"]})).is_err());
        assert!(check_value(&WEBHOOK_IDS, &json!(["a", "b"])).is_err());
        assert!(check_value(&WEBHOOK_IDS, &json!(["a"])).is_ok());
        assert!(check_value(&SKIP_BOTS, &json!(["all"])).is_err());
        assert!(check_pattern(&json!({"a": {"exists": "yes"}}), "payload").is_err());
        assert!(check_pattern(&json!({"a": {"b": {"contains": "x"}}}), "payload").is_ok());
    }

    #[test]
    fn crons() {
        let t: Timestamp = "2026-12-14T10:30:00Z".parse().unwrap();
        let next = |c: &str| Cron::parse(c).unwrap().next_after(t).unwrap().to_string();
        assert_eq!(next("0 3 * * *"), "2026-12-15T03:00:00Z");
        assert_eq!(next("@hourly"), "2026-12-14T11:00:00Z");
        assert_eq!(next("@midnight"), "2026-12-15T00:00:00Z");
        assert_eq!(next("@every 1h30m"), "2026-12-14T12:00:00Z");
        assert_eq!(next("0 9 * * 1-5"), "2026-12-15T09:00:00Z");
        assert!(Cron::parse("0 0 3 * * *").is_err(), "six fields");
        assert!(Cron::parse("@every 10s").is_err());
        assert!(Cron::parse("@every soon").is_err());
    }
}
