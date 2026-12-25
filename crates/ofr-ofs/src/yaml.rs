//! YAML documents with source positions (§3).
//!
//! The spec's YAML files are single mappings and duplicate keys MUST be rejected,
//! which most YAML-to-serde loaders do not do. This module builds a JSON value
//! from the parser's events, rejects duplicate keys, and records where every node
//! starts so diagnostics can point at a line. Scalars resolve with the YAML 1.2
//! core schema, so `yes` stays a string and `0.1` (unquoted) is a number.

use std::collections::HashMap;

use saphyr_parser::{Event, Parser, ScalarStyle, Span, SpannedEventReceiver};
use serde_json::{Map, Number, Value};

/// A 1-based line and column in a source file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct Pos {
    pub line: usize,
    pub col: usize,
}

/// A parsed YAML document and the position of every node, keyed by JSON pointer.
/// For a mapping entry the position is the position of its key.
#[derive(Debug, Clone, Default)]
pub struct Doc {
    pub value: Value,
    pub spans: HashMap<String, Pos>,
}

impl Doc {
    /// Give a top-level key another name. Returns whether it is there.
    pub fn rename(&mut self, from: &str, to: &str) -> bool {
        let Some(value) = self.value.as_object_mut().and_then(|o| o.remove(from)) else {
            return false;
        };
        self.value[to] = value;
        let (old, new) = (format!("/{from}"), format!("/{to}"));
        let below = |p: &str| {
            p.strip_prefix(&old)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        };
        let spans = std::mem::take(&mut self.spans).into_iter();
        self.spans = spans
            .map(|(p, pos)| match below(&p) {
                true => (p.replacen(&old, &new, 1), pos),
                false => (p, pos),
            })
            .collect();
        true
    }

    /// Position of the node at `pointer`, or of its closest ancestor that has one.
    pub fn pos(&self, pointer: &str) -> Pos {
        let mut p = pointer;
        loop {
            if let Some(pos) = self.spans.get(p) {
                return *pos;
            }
            match p.rfind('/') {
                Some(i) => p = &p[..i],
                None => return Pos { line: 1, col: 1 },
            }
        }
    }
}

/// A YAML error with its position.
#[derive(Debug, Clone)]
pub struct YamlError {
    pub pos: Pos,
    pub message: String,
}

/// Escapes one JSON pointer segment (RFC 6901).
pub fn escape(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

/// Parses `text` as a single YAML document. An empty document is `null`.
pub fn parse(text: &str) -> Result<Doc, YamlError> {
    let mut b = Builder::default();
    let mut parser = Parser::new_from_str(text);
    if let Err(e) = parser.load(&mut b, true) {
        return Err(YamlError {
            pos: Pos {
                line: e.marker().line(),
                col: e.marker().col() + 1,
            },
            message: e.info().to_string(),
        });
    }
    if let Some(err) = b.error {
        return Err(err);
    }
    if b.documents > 1 {
        return Err(YamlError {
            pos: b.second_doc.unwrap_or_default(),
            message: "expected a single YAML document, found several".into(),
        });
    }
    Ok(Doc {
        value: b.root.unwrap_or(Value::Null),
        spans: b.spans,
    })
}

enum Frame {
    Seq {
        pointer: String,
        items: Vec<Value>,
    },
    Map {
        pointer: String,
        map: Map<String, Value>,
        key: Option<(String, Pos)>,
        anchor: usize,
    },
}

#[derive(Default)]
struct Builder {
    stack: Vec<Frame>,
    seq_anchors: Vec<usize>,
    root: Option<Value>,
    spans: HashMap<String, Pos>,
    anchors: HashMap<usize, Value>,
    documents: usize,
    second_doc: Option<Pos>,
    error: Option<YamlError>,
}

fn pos_of(span: &Span) -> Pos {
    Pos {
        line: span.start.line(),
        col: span.start.col() + 1,
    }
}

impl Builder {
    fn fail(&mut self, pos: Pos, message: impl Into<String>) {
        if self.error.is_none() {
            self.error = Some(YamlError {
                pos,
                message: message.into(),
            });
        }
    }

    /// Pointer for the next value inside the current container.
    fn child_pointer(&self) -> String {
        match self.stack.last() {
            None => String::new(),
            Some(Frame::Seq { pointer, items }) => format!("{pointer}/{}", items.len()),
            Some(Frame::Map {
                pointer,
                key: Some((k, _)),
                ..
            }) => format!("{pointer}/{}", escape(k)),
            Some(Frame::Map { pointer, .. }) => pointer.clone(),
        }
    }

    /// Hands a finished value to the enclosing container (or makes it the root).
    fn push_value(&mut self, value: Value, pos: Pos, is_scalar_text: Option<&str>) {
        let mut dup: Option<(String, Pos)> = None;
        match self.stack.last_mut() {
            None => self.root = Some(value),
            Some(Frame::Seq { items, .. }) => items.push(value),
            Some(Frame::Map { pointer, map, key, .. }) => match key.take() {
                None => {
                    // This value is a key.
                    let Some(text) = is_scalar_text else {
                        let p = pos;
                        self.fail(p, "mapping keys must be scalars");
                        return;
                    };
                    if map.contains_key(text) {
                        dup = Some((text.to_string(), pos));
                    } else {
                        let ptr = format!("{pointer}/{}", escape(text));
                        self.spans.insert(ptr, pos);
                        *key = Some((text.to_string(), pos));
                    }
                }
                Some((k, _)) => {
                    map.insert(k, value);
                }
            },
        }
        if let Some((k, p)) = dup {
            self.fail(
                p,
                format!("duplicate key `{k}` (§3: duplicate mapping keys must be rejected)"),
            );
        }
    }
}

impl<'input> SpannedEventReceiver<'input> for Builder {
    fn on_event(&mut self, ev: Event<'input>, span: Span) {
        if self.error.is_some() {
            return;
        }
        let pos = pos_of(&span);
        match ev {
            Event::DocumentStart(_) => {
                self.documents += 1;
                if self.documents == 2 {
                    self.second_doc = Some(pos);
                }
            }
            Event::Scalar(text, style, anchor, tag) => {
                let forced_str = tag
                    .as_ref()
                    .is_some_and(|t| t.suffix == "str" || t.suffix.ends_with(":str"));
                let is_key = matches!(self.stack.last(), Some(Frame::Map { key: None, .. }));
                let value = if style == ScalarStyle::Plain && !forced_str {
                    resolve_plain(&text)
                } else {
                    Value::String(text.to_string())
                };
                if !is_key {
                    let ptr = self.child_pointer();
                    self.spans.entry(ptr).or_insert(pos);
                }
                if anchor > 0 {
                    self.anchors.insert(anchor, value.clone());
                }
                let key_text = text.to_string();
                self.push_value(value, pos, Some(&key_text));
            }
            Event::Alias(id) => match self.anchors.get(&id).cloned() {
                Some(v) => {
                    let key = match &v {
                        Value::String(s) => Some(s.clone()),
                        _ => None,
                    };
                    self.push_value(v, pos, key.as_deref());
                }
                None => self.fail(pos, "unknown alias"),
            },
            Event::SequenceStart(anchor, _) => {
                if matches!(self.stack.last(), Some(Frame::Map { key: None, .. })) {
                    self.fail(pos, "mapping keys must be scalars");
                    return;
                }
                let pointer = self.child_pointer();
                self.spans.entry(pointer.clone()).or_insert(pos);
                self.seq_anchors.push(anchor);
                self.stack.push(Frame::Seq {
                    pointer,
                    items: Vec::new(),
                });
            }
            Event::SequenceEnd => {
                if let Some(Frame::Seq { items, .. }) = self.stack.pop() {
                    let anchor = self.seq_anchors.pop().unwrap_or(0);
                    let v = Value::Array(items);
                    if anchor > 0 {
                        self.anchors.insert(anchor, v.clone());
                    }
                    self.push_value(v, pos, None);
                }
            }
            Event::MappingStart(anchor, _) => {
                if matches!(self.stack.last(), Some(Frame::Map { key: None, .. })) {
                    self.fail(pos, "mapping keys must be scalars");
                    return;
                }
                let pointer = self.child_pointer();
                self.spans.entry(pointer.clone()).or_insert(pos);
                self.stack.push(Frame::Map {
                    pointer,
                    map: Map::new(),
                    key: None,
                    anchor,
                });
            }
            Event::MappingEnd => {
                if let Some(Frame::Map { map, anchor, .. }) = self.stack.pop() {
                    let v = Value::Object(map);
                    if anchor > 0 {
                        self.anchors.insert(anchor, v.clone());
                    }
                    self.push_value(v, pos, None);
                }
            }
            _ => {}
        }
    }
}

/// Resolves a plain scalar with the YAML 1.2 core schema.
fn resolve_plain(s: &str) -> Value {
    match s {
        "" | "~" | "null" | "Null" | "NULL" => return Value::Null,
        "true" | "True" | "TRUE" => return Value::Bool(true),
        "false" | "False" | "FALSE" => return Value::Bool(false),
        _ => {}
    }
    if let Some(n) = parse_int(s) {
        return Value::Number(n);
    }
    if is_float(s)
        && let Some(n) = s.parse::<f64>().ok().and_then(Number::from_f64)
    {
        return Value::Number(n);
    }
    Value::String(s.to_string())
}

fn parse_int(s: &str) -> Option<Number> {
    if let Some(h) = s.strip_prefix("0x") {
        return i64::from_str_radix(h, 16).ok().map(Number::from);
    }
    if let Some(o) = s.strip_prefix("0o") {
        return i64::from_str_radix(o, 8).ok().map(Number::from);
    }
    let digits = s.strip_prefix(['-', '+']).unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let t = s.strip_prefix('+').unwrap_or(s);
    t.parse::<i64>()
        .ok()
        .map(Number::from)
        .or_else(|| t.parse::<u64>().ok().map(Number::from))
}

/// `[-+]? ( \. [0-9]+ | [0-9]+ ( \. [0-9]* )? ) ( [eE] [-+]? [0-9]+ )?`
fn is_float(s: &str) -> bool {
    let b = s.strip_prefix(['-', '+']).unwrap_or(s).as_bytes();
    let mut i = 0;
    let int_start = i;
    while i < b.len() && b[i].is_ascii_digit() {
        i += 1;
    }
    let int_digits = i - int_start;
    let mut frac_digits = 0;
    if i < b.len() && b[i] == b'.' {
        i += 1;
        let f = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        frac_digits = i - f;
    }
    if int_digits == 0 && frac_digits == 0 {
        return false;
    }
    if i < b.len() && (b[i] == b'e' || b[i] == b'E') {
        i += 1;
        if i < b.len() && (b[i] == b'+' || b[i] == b'-') {
            i += 1;
        }
        let e = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == e {
            return false;
        }
    }
    i == b.len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn core_schema_scalars() {
        let d = parse("a: yes\nb: 0.1\nc: \"0.1\"\nd: ~\ne: 12\nf: true\ng: 1e3\nh: .5\n").unwrap();
        assert_eq!(
            d.value,
            json!({"a": "yes", "b": 0.1, "c": "0.1", "d": null, "e": 12, "f": true, "g": 1000.0, "h": 0.5})
        );
    }

    #[test]
    fn rejects_duplicate_keys() {
        let e = parse("a: 1\nb:\n  c: 1\n  c: 2\n").unwrap_err();
        assert_eq!(e.pos, Pos { line: 4, col: 3 });
        assert!(e.message.contains("duplicate key `c`"));
    }

    #[test]
    fn records_positions() {
        let d = parse("a:\n  - x\n  - y: 1\n").unwrap();
        assert_eq!(d.pos("/a"), Pos { line: 1, col: 1 });
        assert_eq!(d.pos("/a/1/y"), Pos { line: 3, col: 5 });
        assert_eq!(d.pos("/a/1/y/zz"), Pos { line: 3, col: 5 });
    }

    #[test]
    fn rejects_multiple_documents() {
        assert!(parse("a: 1\n---\nb: 2\n").is_err());
    }

    #[test]
    fn empty_is_null() {
        assert_eq!(parse("").unwrap().value, Value::Null);
        assert_eq!(parse("# only a comment\n").unwrap().value, Value::Null);
    }

    #[test]
    fn aliases() {
        let d = parse("a: &x [1, 2]\nb: *x\n").unwrap();
        assert_eq!(d.value, json!({"a": [1, 2], "b": [1, 2]}));
    }
}
