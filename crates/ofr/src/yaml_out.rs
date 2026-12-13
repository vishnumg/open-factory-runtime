//! A small YAML writer for `ofr config`: block style, with each value's origin
//! as a trailing `# file:line` comment, like `git config --show-origin`.

use serde_json::{Map, Value};

/// One output line and its optional origin comment.
type Line = (String, Option<String>);

/// Writes `value` (an object) as YAML. `origins` maps dotted paths below
/// `path` to origins.
pub fn render(value: &Value, origins: &Map<String, Value>, path: &str, indent: usize, out: &mut Vec<Line>) {
    let Some(obj) = value.as_object() else { return };
    let pad = " ".repeat(indent);
    for (k, child) in obj {
        let p = if path.is_empty() {
            k.clone()
        } else {
            format!("{path}.{k}")
        };
        let origin = origins.get(&p).and_then(Value::as_str).map(str::to_string);
        let key = key(k);
        match child {
            Value::String(s) if s.contains('\n') => block(&pad, &key, s, origin, out),
            Value::Object(o) if o.is_empty() => out.push((format!("{pad}{key}: {{}}"), origin)),
            Value::Array(a) if a.is_empty() => out.push((format!("{pad}{key}: []"), origin)),
            Value::Array(a) if a.iter().all(is_inline) => {
                let items: Vec<String> = a.iter().map(scalar).collect();
                out.push((format!("{pad}{key}: [{}]", items.join(", ")), origin));
            }
            Value::Object(_) => {
                out.push((format!("{pad}{key}:"), origin));
                render(child, origins, &p, indent + 2, out);
            }
            Value::Array(a) => {
                out.push((format!("{pad}{key}:"), origin));
                for (i, item) in a.iter().enumerate() {
                    let ip = format!("{p}.{i}");
                    let io = origins.get(&ip).and_then(Value::as_str).map(str::to_string);
                    if item.is_object() && !item.as_object().is_some_and(Map::is_empty) {
                        let start = out.len();
                        render(item, origins, &ip, indent + 4, out);
                        if let Some(first) = out.get_mut(start) {
                            first.0 = format!("{pad}  - {}", first.0.trim_start());
                            if first.1.is_none() {
                                first.1 = io;
                            }
                        }
                    } else {
                        out.push((format!("{pad}  - {}", scalar(item)), io));
                    }
                }
            }
            _ => out.push((format!("{pad}{key}: {}", scalar(child)), origin)),
        }
    }
}

/// Joins lines, aligning origin comments in one column.
pub fn finish(lines: &[Line]) -> String {
    let width = lines
        .iter()
        .filter(|(_, o)| o.is_some())
        .map(|(l, _)| l.chars().count())
        .filter(|&n| n <= 48)
        .max()
        .unwrap_or(0);
    let mut s = String::new();
    for (l, o) in lines {
        s.push_str(l);
        if let Some(o) = o {
            let n = l.chars().count();
            let gap = if n < width { width - n + 2 } else { 2 };
            s.push_str(&" ".repeat(gap));
            s.push_str("# ");
            s.push_str(o);
        }
        s.push('\n');
    }
    s
}

fn block(pad: &str, key: &str, s: &str, origin: Option<String>, out: &mut Vec<Line>) {
    if s.starts_with(' ') || s.starts_with('\n') {
        out.push((format!("{pad}{key}: {}", Value::String(s.into())), origin));
        return;
    }
    let chomp = if s.ends_with("\n\n") {
        "+"
    } else if s.ends_with('\n') {
        ""
    } else {
        "-"
    };
    out.push((format!("{pad}{key}: |{chomp}"), origin));
    let body = s.strip_suffix('\n').unwrap_or(s);
    for line in body.split('\n') {
        if line.is_empty() {
            out.push((String::new(), None));
        } else {
            out.push((format!("{pad}  {line}"), None));
        }
    }
}

fn is_inline(v: &Value) -> bool {
    match v {
        Value::String(s) => !s.contains('\n') && s.len() <= 60,
        Value::Object(_) | Value::Array(_) => false,
        _ => true,
    }
}

fn key(k: &str) -> String {
    if plain_ok(k) {
        k.to_string()
    } else {
        Value::String(k.into()).to_string()
    }
}

/// A scalar in YAML: plain when that reads back as the same string, otherwise
/// double-quoted (JSON strings are valid YAML).
pub fn scalar(v: &Value) -> String {
    match v {
        Value::String(s) if plain_ok(s) => s.clone(),
        Value::Object(o) if o.is_empty() => "{}".into(),
        Value::Array(a) if a.is_empty() => "[]".into(),
        other => other.to_string(),
    }
}

fn plain_ok(s: &str) -> bool {
    let Some(first) = s.chars().next() else { return false };
    if !(first.is_ascii_alphanumeric() || "_./(".contains(first)) || s.ends_with(' ') || s.ends_with(':') {
        return false;
    }
    if s.contains(": ") || s.contains(" #") {
        return false;
    }
    let ok_chars = s.chars().all(|c| c.is_alphanumeric() || " _./@()+-:'".contains(c));
    let typed = matches!(
        s,
        "true"
            | "false"
            | "True"
            | "False"
            | "TRUE"
            | "FALSE"
            | "null"
            | "Null"
            | "NULL"
            | "~"
            | "yes"
            | "no"
            | "on"
            | "off"
    ) || s.parse::<f64>().is_ok()
        || s.starts_with("0x")
        || s.starts_with("0o");
    ok_chars && !typed
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn writes_yaml_with_origins() {
        let v = json!({
            "a": "x",
            "b": {"c": 1, "d": [ "p", "q" ]},
            "e": [{"f": "g", "h": "i"}],
            "t": "two\nlines\n",
            "s": "true",
            "z": {}
        });
        let o = json!({"a": "f.yaml:1", "b.c": "f.yaml:3", "e.0": "w.md:2"});
        let mut lines = Vec::new();
        render(&v, o.as_object().unwrap(), "", 0, &mut lines);
        let text = finish(&lines);
        assert_eq!(
            text,
            "a: x      # f.yaml:1\nb:\n  c: 1    # f.yaml:3\n  d: [p, q]\ne:\n  - f: g  # w.md:2\n    h: i\nt: |\n  two\n  lines\ns: \"true\"\nz: {}\n"
        );
    }
}
