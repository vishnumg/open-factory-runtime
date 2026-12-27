//! Triggers (§5.4): the event catalogs ofr's sources publish, the filters that
//! match events to automations, and schedules.
//!
//! The spec leaves provider and event names and filter keys to the runtime
//! (§5.4 "Specific provider/event names and filter keys are runtime-defined").
//! ofr's sources are `schedule`, `webhook`, `github`, and the `slack` and
//! `linear` integrations. Names, keys and matchers follow Warp's catalog, where the spec
//! is silent.

use std::collections::BTreeMap;

use jiff::{SignedDuration, Timestamp};
use ofr_ofs::{Diagnostic, Factory};
use serde_json::{Map, Value};

use crate::adapters::Lookup;
use crate::ingress::SIGNATURE_SCHEMES;
use ofr_types::ThreadRef;

/// The secret that verifies GitHub's webhook deliveries (ofr's choice). A
/// factory with `github` triggers declares it in factory.yaml `secrets`.
pub const GITHUB_WEBHOOK_SECRET: &str = "GITHUB_WEBHOOK_SECRET";

/// The secret that verifies Slack's event deliveries (its app's signing
/// secret), and the bot token ofr posts and looks names up with (ofr's
/// choice). One Slack app serves every factory on an ofrd, so both are
/// ofrd's own secrets ([`crate::OFRD_SECRETS`]), never a factory's.
pub const SLACK_SIGNING_SECRET: &str = "SLACK_SIGNING_SECRET";
pub const SLACK_BOT_TOKEN: &str = "SLACK_BOT_TOKEN";

/// The signing secret of Linear's webhook, and the client credentials of the
/// Linear app ofr writes as (ofr's choice). ofrd's own secrets, as Slack's are.
pub const LINEAR_WEBHOOK_SECRET: &str = "LINEAR_WEBHOOK_SECRET";
pub const LINEAR_CLIENT_ID: &str = "LINEAR_CLIENT_ID";
pub const LINEAR_CLIENT_SECRET: &str = "LINEAR_CLIENT_SECRET";

/// The secrets an integration's credential for posting and lookups comes from.
pub fn token_secrets(integration: &str) -> &'static [&'static str] {
    match integration {
        "slack" => &[SLACK_BOT_TOKEN],
        "linear" => &[LINEAR_CLIENT_ID, LINEAR_CLIENT_SECRET],
        _ => &[],
    }
}

/// Providers that are integrations (`integrations[].type`), which a factory
/// attaches before its triggers can name them (Warp's rule).
const INTEGRATIONS: &[&str] = &["linear", "slack"];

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
    /// A list of emoji names, compared without colons or skin tones.
    Emojis,
    /// A plain list of names that stand for the ids of another key, looked
    /// up when the factory is added.
    Alias { of: &'static str, lookup: Lookup },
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
const CHANNEL_IDS: Key = list("channel_ids", false);
const USER_IDS: Key = list("user_ids", false);
const ITEM_USER_IDS: Key = list("item_user_ids", false);
const EMOJIS: Key = Key {
    name: "emojis",
    kind: KeyKind::Emojis,
    ignore_case: true,
};
const fn alias(name: &'static str, of: &'static str, lookup: Lookup) -> Key {
    Key {
        name,
        kind: KeyKind::Alias { of, lookup },
        ignore_case: false,
    }
}
const CHANNELS: Key = alias("channels", "channel_ids", Lookup::Channel);
const USERS: Key = alias("users", "user_ids", Lookup::User);
const ITEM_USERS: Key = alias("itemUsers", "item_user_ids", Lookup::User);
// Linear's payloads carry names next to ids, so names need no looking up, and
// a factory loads where Linear is not set up.
const TEAM_IDS: Key = list("team_ids", false);
const TEAMS: Key = list("teams", true);
const PROJECT_IDS: Key = list("project_ids", false);
const PROJECTS: Key = list("projects", true);
const SLACK_MESSAGE: &[&Key] = &[&CHANNEL_IDS, &USER_IDS, &KEYWORDS, &CHANNELS, &USERS];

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
        name: "linear",
        events: &[EventDef {
            name: "issue_labeled",
            keys: &[&LABELS, &TEAM_IDS, &TEAMS, &PROJECT_IDS, &PROJECTS],
        }],
    },
    Provider {
        name: "schedule",
        events: &[EventDef {
            name: "cron_fired",
            keys: &[],
        }],
    },
    Provider {
        name: "slack",
        events: &[
            EventDef {
                name: "app_mention",
                keys: SLACK_MESSAGE,
            },
            EventDef {
                name: "message_dm",
                keys: SLACK_MESSAGE,
            },
            // Warp's legacy names: one-to-one and group DMs.
            EventDef {
                name: "message_im",
                keys: SLACK_MESSAGE,
            },
            EventDef {
                name: "message_mpim",
                keys: SLACK_MESSAGE,
            },
            EventDef {
                name: "message_posted",
                keys: SLACK_MESSAGE,
            },
            EventDef {
                name: "reaction_added",
                keys: &[
                    &CHANNEL_IDS,
                    &USER_IDS,
                    &KEYWORDS,
                    &EMOJIS,
                    &ITEM_USER_IDS,
                    &CHANNELS,
                    &USERS,
                    &ITEM_USERS,
                ],
            },
            EventDef {
                name: "member_joined_channel",
                keys: &[&CHANNEL_IDS, &USER_IDS, &CHANNELS, &USERS],
            },
        ],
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
                if let KeyKind::Alias { of, .. } = key.kind
                    && filter.contains_key(of)
                {
                    out.push(
                        f.error_at(&file, &ptr, RULE, format!("filter `{k}` and `{of}` cannot both be set"))
                            .help(format!("`{k}` names what `{of}` holds by id; use one of them")),
                    );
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
            if INTEGRATIONS.contains(&t.provider.as_str()) {
                let p = &t.provider;
                if !f.manifest().integrations.iter().any(|i| i.kind == *p) {
                    out.push(
                        f.error_at(
                            &file,
                            &at("/provider"),
                            RULE,
                            format!("a `{p}` trigger needs the factory's `{p}` integration"),
                        )
                        .help(format!("add `integrations: [{{type: {p}}}]` to factory.yaml")),
                    );
                }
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
        KeyKind::List | KeyKind::Keywords | KeyKind::Emojis => check_list(v),
        KeyKind::Alias { of, .. } => match v {
            Value::Array(a) if !a.is_empty() && a.iter().all(|x| x.as_str().is_some_and(|s| !s.trim().is_empty())) => {
                Ok(())
            }
            _ => Err(format!(
                "takes a plain list of exact names, such as `[eng]`; use `{of}` for `in`/`not_in`"
            )),
        },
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
    /// The conversation it happened in, for an integration's events.
    pub thread: Option<ThreadRef>,
}

/// Whether a trigger matches an event: the same provider and event, and every
/// filter key holds (§5.4: keys combine with AND, absent keys match anything).
/// A filter that cannot be evaluated never matches.
pub fn matches(trigger: &ofr_ofs::model::Trigger, ev: &Event) -> bool {
    if trigger.provider != ev.provider || !same_event(&trigger.event, ev) {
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
            KeyKind::List | KeyKind::Keywords | KeyKind::Emojis => list_matches(key, v, ev.attrs.get(k)),
            // Names that were not looked up never match (see `with_ids`).
            KeyKind::Alias { .. } => false,
        }
    })
}

/// Whether a trigger's event names the event. Slack's legacy `message_im` and
/// `message_mpim` are the one-to-one and group cases of `message_dm`.
fn same_event(name: &str, ev: &Event) -> bool {
    if name == ev.event {
        return true;
    }
    let kind = ev.payload["event"]["channel_type"].as_str();
    ev.provider == "slack"
        && ev.event == "message_dm"
        && matches!(
            (name, kind),
            ("message_im", Some("im")) | ("message_mpim", Some("mpim"))
        )
}

/// The channels a Slack trigger listens in, for telling whether two
/// factories claim the same events (one app serves every factory).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Channels {
    /// Every channel the app is in, or every one but some: either way it
    /// may meet any other trigger.
    Every,
    /// Only these channel ids.
    Only(std::collections::BTreeSet<String>),
}

/// What a Slack trigger (with its alias keys already looked up) claims: its
/// kind of event and its channels. A mention is a channel message too (Slack
/// sends both), so `app_mention` and `message_posted` are one kind, as are
/// the direct-message events. `None`
/// when it is not a Slack trigger, or names a channel that could not be
/// looked up, so it never matches.
pub fn slack_claim(t: &ofr_ofs::model::Trigger) -> Option<(&'static str, Channels)> {
    if t.provider != "slack" {
        return None;
    }
    let def = event_def(&t.provider, &t.event)?;
    let event = match def.name {
        "app_mention" | "message_posted" => "channel messages",
        "message_dm" | "message_im" | "message_mpim" => "direct messages",
        "reaction_added" => "reactions",
        "member_joined_channel" => "members joining",
        _ => return None,
    };
    let filter = t.filter.as_ref();
    if filter.is_some_and(|f| f.contains_key("channels")) {
        return None;
    }
    let ids = |v: Option<&Value>| -> Vec<String> {
        v.and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|x| norm(x, false))
            .collect()
    };
    let channels = match filter.and_then(|f| f.get("channel_ids")) {
        None | Some(Value::Null) => Channels::Every,
        Some(Value::Array(a)) if a.is_empty() => Channels::Every,
        Some(v @ Value::Array(_)) => Channels::Only(ids(Some(v)).into_iter().collect()),
        Some(Value::Object(o)) => match ids(o.get("in")) {
            inc if inc.is_empty() => Channels::Every,
            inc => Channels::Only(inc.into_iter().collect()),
        },
        Some(_) => return None,
    };
    Some((event, channels))
}

/// Whether two claims can both match one event.
pub fn claims_overlap(a: &(&'static str, Channels), b: &(&'static str, Channels)) -> bool {
    a.0 == b.0
        && match (&a.1, &b.1) {
            (Channels::Only(x), Channels::Only(y)) => !x.is_disjoint(y),
            (Channels::Only(x), Channels::Every) | (Channels::Every, Channels::Only(x)) => !x.is_empty(),
            (Channels::Every, Channels::Every) => true,
        }
}

/// An emoji's name without colons or a skin tone: `:+1::skin-tone-2:` is `+1`.
fn emoji_name(s: &str) -> String {
    let s = s.trim().trim_matches(':');
    s.split("::").next().unwrap_or(s).to_string()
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
    let n = |x: &Value| norm(x, key.ignore_case).map(|s| if key.kind == KeyKind::Emojis { emoji_name(&s) } else { s });
    let values: Vec<String> = match attr {
        Value::Array(a) => a.iter().filter_map(n).collect(),
        x => n(x).into_iter().collect(),
    };
    let wanted = |list: &Vec<Value>| -> Vec<String> { list.iter().filter_map(n).collect() };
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

impl Cron {
    /// The last time it was due, up to and including `now`. `None` for
    /// `@every`, which has no times of its own.
    pub fn last_before(&self, now: Timestamp) -> Option<Timestamp> {
        match self {
            Self::Every(_) => None,
            Self::Pattern(c) => {
                let utc = now.to_zoned_datetime(jiff::tz::TimeZone::UTC);
                c.find_previous_occurrence(&utc, true).ok().map(|z| z.timestamp())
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
        thread: None,
    })
}

/// The names a trigger's alias keys hold (`channels`, `users`, `itemUsers`),
/// with what each one names: `(key, lookup, name)`.
pub fn alias_names(t: &ofr_ofs::model::Trigger) -> Vec<(String, Lookup, String)> {
    let Some(def) = event_def(&t.provider, &t.event) else {
        return vec![];
    };
    let mut out = vec![];
    for (k, v) in t.filter.iter().flatten() {
        if let Some(KeyKind::Alias { lookup, .. }) = def.keys.iter().find(|x| x.name == k).map(|x| x.kind) {
            for name in v.as_array().into_iter().flatten().filter_map(Value::as_str) {
                let name = match lookup {
                    Lookup::Channel => name.trim().trim_start_matches('#'),
                    Lookup::User => name.trim(),
                };
                out.push((k.clone(), lookup, name.to_string()));
            }
        }
    }
    out
}

/// The trigger with each alias key replaced by its native key, holding the
/// ids `id` finds for its names. An alias with a name `id` cannot find stays,
/// and never matches, so a lookup that failed never widens a filter.
pub fn with_ids(t: &ofr_ofs::model::Trigger, id: impl Fn(Lookup, &str) -> Option<String>) -> ofr_ofs::model::Trigger {
    let mut t = t.clone();
    let names = alias_names(&t);
    let Some(filter) = t.filter.as_mut() else {
        return t;
    };
    let Some(def) = event_def(&t.provider, &t.event) else {
        return t;
    };
    for key in def.keys {
        let KeyKind::Alias { of, .. } = key.kind else { continue };
        let mine: Vec<_> = names.iter().filter(|(k, ..)| k == key.name).collect();
        if mine.is_empty() {
            continue;
        }
        let ids: Option<Vec<Value>> = mine.iter().map(|(_, l, n)| id(*l, n).map(Value::String)).collect();
        if let Some(ids) = ids {
            filter.remove(key.name);
            filter.insert(of.to_string(), Value::Array(ids));
        }
    }
    t
}

/// What a Linear webhook delivery carries.
#[derive(Debug, Clone, PartialEq)]
pub enum LinearEvent {
    /// An issue got a label, also when it was created with one.
    Labeled(Box<Event>),
    /// A new comment on an issue by a user, who may be an app.
    Comment(ThreadRef, Reply),
}

/// Marks a comment's id where a message can be an issue or a comment.
pub const LINEAR_COMMENT: &str = "comment:";

/// Maps a Linear webhook delivery onto ofr's events. `None` for everything else.
pub fn linear_event(payload: &Value) -> Option<LinearEvent> {
    let data = &payload["data"];
    let s = |v: &Value| v.as_str().map(String::from);
    let thread = |issue: String, message: String| ThreadRef {
        integration: "linear".into(),
        channel: s(&payload["organizationId"]).unwrap_or_default(),
        thread: issue,
        message,
    };
    match (payload["type"].as_str()?, payload["action"].as_str()?) {
        ("Comment", "create") => {
            // Comments synced from elsewhere, and those of integrations, have
            // no user: nobody in the workspace vouches for them.
            let user = s(&data["userId"])?;
            let message = format!("{LINEAR_COMMENT}{}", data["id"].as_str()?);
            let reply = Reply {
                user,
                text: s(&data["body"]).unwrap_or_default(),
                message: message.clone(),
            };
            Some(LinearEvent::Comment(thread(s(&data["issueId"])?, message), reply))
        }
        ("Issue", action @ ("create" | "update")) => {
            let before = payload["updatedFrom"]["labelIds"].as_array();
            if action == "update" && before.is_none() {
                return None;
            }
            let new: Vec<Value> = data["labels"]
                .as_array()?
                .iter()
                .filter(|l| !before.is_some_and(|b| b.contains(&l["id"])))
                .map(|l| l["name"].clone())
                .collect();
            if new.is_empty() {
                return None;
            }
            let id = s(&data["id"])?;
            let mut attrs = BTreeMap::from([("labels".to_string(), Value::Array(new))]);
            for (key, v) in [
                ("team_ids", &data["teamId"]),
                ("teams", &data["team"]["name"]),
                ("project_ids", &data["projectId"]),
                ("projects", &data["project"]["name"]),
            ] {
                if v.is_string() {
                    attrs.insert(key.into(), v.clone());
                }
            }
            Some(LinearEvent::Labeled(Box::new(Event {
                provider: "linear".into(),
                event: "issue_labeled".into(),
                webhook: None,
                attrs,
                bot: false,
                payload: payload.clone(),
                thread: Some(thread(id.clone(), id)),
            })))
        }
        _ => None,
    }
}

/// The GitHub repository an issue is about, as `owner/name`: the one its
/// project links to, or with several, the one of them that its text names;
/// without any, the first one its text links to.
pub fn issue_repo(project_links: &[String], text: &str) -> Option<String> {
    let linked: Vec<String> = project_links.iter().flat_map(|l| github_repos(l)).collect();
    let named = github_repos(text);
    let is_named = |r: &&String| named.iter().any(|n| n.eq_ignore_ascii_case(r));
    let chosen = linked.iter().find(is_named).or(linked.first());
    chosen.or(named.first()).cloned()
}

/// The repositories in a text's github.com links.
fn github_repos(text: &str) -> Vec<String> {
    const NOT_OWNERS: &[&str] = &["orgs", "users", "settings", "apps", "marketplace", "topics", "search"];
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
    let links = text.split("https://github.com/").skip(1);
    links
        .filter_map(|rest| {
            let (owner, rest) = rest.split_once('/')?;
            let name = &rest[..rest.find(|c| !plain(c)).unwrap_or(rest.len())];
            let name = name.trim_end_matches('.');
            let name = name.strip_suffix(".git").unwrap_or(name);
            let is_repo = !owner.is_empty() && owner.chars().all(plain) && !name.is_empty();
            (is_repo && !NOT_OWNERS.contains(&owner)).then(|| format!("{owner}/{name}"))
        })
        .collect()
}

/// A Slack message's visible text: its `text`, and the text in its blocks
/// and attachments (Warp's rule for `keywords`).
pub fn slack_text(m: &Value) -> String {
    fn walk(v: &Value, out: &mut Vec<String>) {
        match v {
            Value::Object(o) => {
                for (k, x) in o {
                    match (k.as_str(), x) {
                        ("text" | "fallback" | "pretext" | "title", Value::String(s)) => out.push(s.clone()),
                        _ => walk(x, out),
                    }
                }
            }
            Value::Array(a) => a.iter().for_each(|x| walk(x, out)),
            _ => {}
        }
    }
    let mut out = vec![];
    if let Some(t) = m["text"].as_str() {
        out.push(t.to_string());
    }
    walk(&m["blocks"], &mut out);
    walk(&m["attachments"], &mut out);
    out.join("\n")
}

/// A reply in a thread, which may answer a question a task asked there.
#[derive(Debug, Clone, PartialEq)]
pub struct Reply {
    pub user: String,
    pub text: String,
    /// The reply's own message id, which ofr reacts to.
    pub message: String,
}

/// What a Slack Events API delivery (`event_callback`) carries.
#[derive(Debug, Clone, PartialEq)]
pub struct SlackEvent {
    /// The event, mapped onto Warp's names; `None` when ofr's catalog lacks it.
    pub event: Option<Event>,
    /// Why there is no event.
    pub note: Option<String>,
    /// Posted or reacted by the receiving app itself, which never matches.
    pub own: bool,
    /// A message in a thread: a possible answer to a task's question.
    pub reply: Option<Reply>,
}

/// Message subtypes that are new messages (Warp: "Message events cover new
/// messages, not edits or deletions").
const NEW_MESSAGES: &[&str] = &["bot_message", "thread_broadcast", "file_share", "me_message"];

/// Maps a Slack `event_callback` onto Warp's Slack events. A reaction's
/// `keywords` and its thread need the reacted message, which the caller adds.
pub fn slack_event(envelope: &Value) -> SlackEvent {
    let e = &envelope["event"];
    let s = |v: &Value| v.as_str().map(String::from);
    let ids = |v: &Value| s(v).map(|x| Value::Array(vec![Value::String(x)]));
    let app = envelope["api_app_id"].as_str();
    let bot_users: Vec<&str> = envelope["authorizations"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|a| a["is_bot"].as_bool() == Some(true))
        .filter_map(|a| a["user_id"].as_str())
        .collect();
    let own = (app.is_some() && (e["app_id"].as_str() == app || e["bot_profile"]["app_id"].as_str() == app))
        || e["user"].as_str().is_some_and(|u| bot_users.contains(&u));
    let kind = e["type"].as_str().unwrap_or_default();
    let mut attrs = BTreeMap::new();
    let mut thread = None;
    let mut reply = None;
    let mut message = |attrs: &mut BTreeMap<String, Value>| {
        let channel = s(&e["channel"]).unwrap_or_default();
        let ts = s(&e["ts"]).unwrap_or_default();
        let root = s(&e["thread_ts"]);
        if let Some(c) = ids(&e["channel"]) {
            attrs.insert("channel_ids".into(), c);
        }
        if let Some(u) = ids(&e["user"]).or_else(|| ids(&e["bot_id"])) {
            attrs.insert("user_ids".into(), u);
        }
        attrs.insert("keywords".into(), Value::String(slack_text(e)));
        if let Some(r) = root.as_ref().filter(|r| **r != ts) {
            let _ = r;
            reply = Some(Reply {
                user: s(&e["user"]).unwrap_or_default(),
                text: s(&e["text"]).unwrap_or_default(),
                message: ts.clone(),
            });
        }
        thread = Some(ThreadRef {
            integration: "slack".into(),
            channel,
            thread: root.unwrap_or_else(|| ts.clone()),
            message: ts,
        });
    };
    let name = match kind {
        "app_mention" => {
            message(&mut attrs);
            Some("app_mention")
        }
        "message" => match e["subtype"].as_str() {
            Some(sub) if !NEW_MESSAGES.contains(&sub) => None,
            _ => {
                message(&mut attrs);
                match e["channel_type"].as_str() {
                    Some("im" | "mpim") => Some("message_dm"),
                    _ => Some("message_posted"),
                }
            }
        },
        "reaction_added" if e["item"]["type"].as_str() == Some("message") => {
            let item = &e["item"];
            if let Some(c) = ids(&item["channel"]) {
                attrs.insert("channel_ids".into(), c);
            }
            if let Some(u) = ids(&e["user"]) {
                attrs.insert("user_ids".into(), u);
            }
            if let Some(r) = s(&e["reaction"]) {
                attrs.insert("emojis".into(), Value::Array(vec![Value::String(emoji_name(&r))]));
            }
            if let Some(u) = ids(&e["item_user"]) {
                attrs.insert("item_user_ids".into(), u);
            }
            let ts = s(&item["ts"]).unwrap_or_default();
            thread = Some(ThreadRef {
                integration: "slack".into(),
                channel: s(&item["channel"]).unwrap_or_default(),
                thread: ts.clone(),
                message: ts,
            });
            Some("reaction_added")
        }
        "member_joined_channel" => {
            if let Some(c) = ids(&e["channel"]) {
                attrs.insert("channel_ids".into(), c);
            }
            if let Some(u) = ids(&e["user"]) {
                attrs.insert("user_ids".into(), u);
            }
            Some("member_joined_channel")
        }
        _ => None,
    };
    let note = match (name, e["subtype"].as_str()) {
        (Some(_), _) => None,
        (None, Some(sub)) if kind == "message" => {
            Some(format!("a Slack `message` of subtype `{sub}` is not a new message"))
        }
        (None, _) => Some(format!("Slack event `{kind}` is not in ofr's catalog")),
    };
    SlackEvent {
        event: name.map(|n| Event {
            provider: "slack".into(),
            event: n.into(),
            webhook: None,
            attrs,
            bot: false,
            payload: envelope.clone(),
            thread,
        }),
        note,
        own,
        reply,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ofr_ofs::model::Trigger;
    use serde_json::json;

    #[test]
    fn slack_claims_overlap_by_kind_and_channel() {
        let claim = |e, f| slack_claim(&trigger("slack", e, f)).unwrap();
        let ofr = claim("app_mention", json!({"channel_ids": ["C1"]}));
        assert!(claims_overlap(
            &ofr,
            &claim("message_posted", json!({"channel_ids": {"in": ["C1", "C2"]}}))
        ));
        assert!(claims_overlap(&ofr, &claim("app_mention", json!({}))), "every channel");
        assert!(
            claims_overlap(&ofr, &claim("app_mention", json!({"channel_ids": {"not_in": ["C1"]}}))),
            "not_in is every channel but some"
        );
        assert!(!claims_overlap(
            &ofr,
            &claim("app_mention", json!({"channel_ids": ["C2"]}))
        ));
        assert!(!claims_overlap(
            &ofr,
            &claim("reaction_added", json!({"channel_ids": ["C1"]}))
        ));
        assert!(claims_overlap(
            &claim("message_im", json!({})),
            &claim("message_dm", json!({}))
        ));
        assert_eq!(
            slack_claim(&trigger("slack", "app_mention", json!({"channels": ["nope"]}))),
            None,
            "a name not looked up never matches"
        );
        assert_eq!(slack_claim(&trigger("github", "push", json!({}))), None);
    }

    #[test]
    fn linear_labels_and_comments() {
        let issue = |action: &str, from: Value| {
            json!({"type": "Issue", "action": action, "organizationId": "w", "updatedFrom": from,
                "data": {"id": "i", "teamId": "t", "team": {"name": "Apps"}, "labels": [
                    {"id": "1", "name": "Bug"}, {"id": "2", "name": "Factory"}]}})
        };
        let starts = |payload: Value, filter: Value| match linear_event(&payload) {
            Some(LinearEvent::Labeled(ev)) => matches(&trigger("linear", "issue_labeled", filter), &ev),
            other => panic!("{other:?}"),
        };
        let added = json!({"labelIds": ["1"]});
        assert!(starts(issue("update", added.clone()), json!({"labels": ["factory"]})));
        assert!(
            !starts(issue("update", added.clone()), json!({"labels": ["bug"]})),
            "it was there before"
        );
        assert!(starts(
            issue("create", Value::Null),
            json!({"labels": ["bug"], "teams": ["apps"]})
        ));
        assert!(
            !starts(issue("update", added), json!({"projects": ["Shop"]})),
            "it is in no project"
        );
        let nothing = [
            issue("update", json!({"title": "old"})),
            issue("update", json!({"labelIds": ["1", "2", "3"]})),
            issue("remove", Value::Null),
        ];
        for payload in nothing {
            assert_eq!(linear_event(&payload), None, "{payload}");
        }

        let comment = |user: Value| {
            json!({"type": "Comment", "action": "create", "organizationId": "w",
                "data": {"id": "c", "issueId": "i", "userId": user, "body": "yes"}})
        };
        let Some(LinearEvent::Comment(thread, reply)) = linear_event(&comment(json!("u"))) else {
            panic!("a comment")
        };
        assert_eq!((thread.channel.as_str(), thread.thread.as_str()), ("w", "i"));
        assert_eq!((reply.user.as_str(), reply.message.as_str()), ("u", "comment:c"));
        assert_eq!(linear_event(&comment(Value::Null)), None, "an integration's");
    }

    #[test]
    fn an_issue_is_about_one_repository() {
        let links = |l: &[&str]| l.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let (app, web) = ("https://github.com/acme/app", "https://github.com/acme/web.git");
        for (project, text, repo) in [
            (vec![], "", None),
            (vec![], "See https://github.com/acme/app/issues/3.", Some("acme/app")),
            (
                vec![],
                "[it](https://github.com/acme/app), https://github.com/x/y",
                Some("acme/app"),
            ),
            (vec![], "https://github.com/acme and https://github.com/orgs/acme", None),
            (vec![app], "like https://github.com/other/thing", Some("acme/app")),
            (vec!["https://figma.com/x", app, web], "", Some("acme/app")),
            (vec![app, web], "in https://github.com/Acme/Web", Some("acme/web")),
        ] {
            assert_eq!(
                issue_repo(&links(&project), text).as_deref(),
                repo,
                "{project:?} {text}"
            );
        }
    }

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
            thread: None,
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
    fn slack_events_map_onto_warps_names() {
        let env =
            |e: Value| json!({"api_app_id": "A1", "authorizations": [{"user_id": "UB", "is_bot": true}], "event": e});
        let m = slack_event(&env(
            json!({"type": "app_mention", "user": "U1", "channel": "C1", "ts": "1.1",
            "text": "hey", "blocks": [{"elements": [{"text": "Flaky test"}]}]}),
        ));
        let ev = m.event.unwrap();
        assert_eq!(ev.event, "app_mention");
        assert!(!m.own && m.reply.is_none());
        assert_eq!(ev.thread.as_ref().unwrap().thread, "1.1");
        let t = |f| trigger("slack", "app_mention", f);
        assert!(matches(
            &t(json!({"keywords": ["flaky"], "channel_ids": ["C1"], "user_ids": ["U1"]})),
            &ev
        ));
        assert!(!matches(&t(json!({"channel_ids": ["C2"]})), &ev));
        assert!(
            !matches(&t(json!({"channels": ["eng"]})), &ev),
            "a name not looked up never matches"
        );
        let resolved = with_ids(&t(json!({"channels": ["#eng"]})), |_, n| {
            (n == "eng").then(|| "C1".into())
        });
        assert_eq!(resolved.filter.unwrap()["channel_ids"], json!(["C1"]));

        let reply = slack_event(&env(json!({"type": "message", "channel_type": "channel", "user": "U1",
            "channel": "C1", "ts": "1.2", "thread_ts": "1.1", "text": "yes"})));
        assert_eq!(reply.event.as_ref().unwrap().event, "message_posted");
        assert_eq!(reply.reply.unwrap().message, "1.2");
        assert!(
            slack_event(&env(
                json!({"type": "message", "user": "UB", "channel": "C1", "ts": "1"})
            ))
            .own
        );
        assert!(
            slack_event(&env(
                json!({"type": "message", "bot_profile": {"app_id": "A1"}, "ts": "1"})
            ))
            .own
        );
        let edit = slack_event(&env(json!({"type": "message", "subtype": "message_changed"})));
        assert!(edit.event.is_none() && edit.note.unwrap().contains("not a new message"));

        let r = slack_event(&env(
            json!({"type": "reaction_added", "user": "U1", "reaction": "+1::skin-tone-3",
            "item_user": "U2", "item": {"type": "message", "channel": "C1", "ts": "5.5"}}),
        ))
        .event
        .unwrap();
        let t = |f| trigger("slack", "reaction_added", f);
        assert!(matches(&t(json!({"emojis": [":+1:"], "item_user_ids": ["U2"]})), &r));
        assert!(!matches(&t(json!({"emojis": ["eyes"]})), &r));

        let dm = slack_event(&env(
            json!({"type": "message", "channel_type": "im", "user": "U1", "channel": "D1", "ts": "2"}),
        ))
        .event
        .unwrap();
        assert!(matches(&trigger("slack", "message_dm", json!({})), &dm));
        assert!(matches(&trigger("slack", "message_im", json!({})), &dm));
        assert!(!matches(&trigger("slack", "message_mpim", json!({})), &dm));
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
