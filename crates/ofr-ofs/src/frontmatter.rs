//! Markdown files with YAML frontmatter (§3).

/// A Markdown file split into its frontmatter and its raw body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Split<'a> {
    pub frontmatter: &'a str,
    /// Line number in the file where the frontmatter starts (the line after `---`).
    pub frontmatter_line: usize,
    /// The raw body after the closing fence.
    pub body: &'a str,
}

/// Normalizes line endings (`CRLF` and `CR` to `LF`) and drops a UTF-8 byte-order mark.
pub fn normalize(text: &str) -> String {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    text.replace("\r\n", "\n").replace('\r', "\n")
}

/// Splits normalized text into frontmatter and body. The file must begin with a
/// `---` line and contain a matching closing `---` line.
pub fn split(text: &str) -> Result<Split<'_>, &'static str> {
    let rest = text
        .strip_prefix("---\n")
        .or_else(|| (text.trim_end() == "---").then_some(""))
        .ok_or("the file must begin with a `---` frontmatter fence")?;
    let mut offset = 0;
    for line in rest.split_inclusive('\n') {
        if line.trim_end() == "---" {
            return Ok(Split {
                frontmatter: &rest[..offset],
                frontmatter_line: 2,
                body: &rest[offset + line.len()..],
            });
        }
        offset += line.len();
    }
    Err("the frontmatter has no closing `---` fence")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits() {
        let s = split("---\na: 1\n---\nbody\n---\nmore\n").unwrap();
        assert_eq!(s.frontmatter, "a: 1\n");
        assert_eq!(s.body, "body\n---\nmore\n");
    }

    #[test]
    fn empty_frontmatter() {
        let s = split("---\n---\nbody").unwrap();
        assert_eq!(s.frontmatter, "");
        assert_eq!(s.body, "body");
    }

    #[test]
    fn needs_fences() {
        assert!(split("a: 1\n---\n").is_err());
        assert!(split("---\na: 1\n").is_err());
    }

    #[test]
    fn normalizes() {
        assert_eq!(normalize("\u{feff}a\r\nb\rc"), "a\nb\nc");
    }
}
