//! Where ofrd exports traces: Langfuse when `[langfuse]` is set, otherwise
//! any OTLP/HTTP endpoint the standard `OTEL_EXPORTER_OTLP_*` variables name.

use std::path::Path;

use anyhow::anyhow;
use base64::Engine;
use ofr_core::TelemetryConfig;
use ofr_types::TelemetryView;

use crate::Config;

/// Langfuse's traces path under its OTLP endpoint.
const LANGFUSE_TRACES: &str = "/api/public/otel/v1/traces";
const LANGFUSE_SCORES: &str = "/api/public/scores";

/// The trace exporter's settings, from the config and ofrd's environment
/// (`env` reads a variable). `None` when traces are off.
pub fn config(
    config: &Config,
    data_dir: &Path,
    env: impl Fn(&str) -> Option<String>,
) -> anyhow::Result<Option<TelemetryConfig>> {
    let env = |name: &str| env(name).filter(|v| !v.trim().is_empty());
    let cursor = data_dir.join("telemetry-cursor");
    if let Some(l) = &config.langfuse {
        let secret = env("LANGFUSE_SECRET_KEY")
            .ok_or_else(|| anyhow!("[langfuse] needs LANGFUSE_SECRET_KEY in ofrd's environment"))?;
        let url = l.url.trim_end_matches('/').to_string();
        let mut headers = match &l.project_id {
            Some(project) => vec![
                ("Authorization".to_string(), format!("Bearer {secret}")),
                ("langfuse-project-id".to_string(), project.clone()),
            ],
            None => {
                let public = env("LANGFUSE_PUBLIC_KEY").ok_or_else(|| {
                    anyhow!(
                        "[langfuse] without project_id needs LANGFUSE_PUBLIC_KEY in ofrd's environment \
                         (or set project_id for Langfuse v4)"
                    )
                })?;
                let basic = base64::engine::general_purpose::STANDARD.encode(format!("{public}:{secret}"));
                vec![("Authorization".to_string(), format!("Basic {basic}"))]
            }
        };
        // Without it, Langfuse v4 can take up to 10 minutes to show OTLP data.
        headers.push(("x-langfuse-ingestion-version".to_string(), "4".to_string()));
        return Ok(Some(TelemetryConfig {
            endpoint: format!("{url}{LANGFUSE_TRACES}"),
            scores: Some(format!("{url}{LANGFUSE_SCORES}")),
            headers,
            cursor,
            view: TelemetryView::Langfuse { url },
        }));
    }
    let endpoint = match env("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") {
        Some(e) => e,
        None => match env("OTEL_EXPORTER_OTLP_ENDPOINT") {
            Some(base) => format!("{}/v1/traces", base.trim_end_matches('/')),
            None => return Ok(None),
        },
    };
    if !(endpoint.starts_with("https://") || endpoint.starts_with("http://")) {
        return Err(anyhow!(
            "the OTLP endpoint `{endpoint}` must start with https:// or http://"
        ));
    }
    let headers = match env("OTEL_EXPORTER_OTLP_TRACES_HEADERS").or_else(|| env("OTEL_EXPORTER_OTLP_HEADERS")) {
        Some(h) => parse_headers(&h)?,
        None => vec![],
    };
    Ok(Some(TelemetryConfig {
        view: TelemetryView::Otlp {
            endpoint: endpoint.clone(),
        },
        endpoint,
        scores: None,
        headers,
        cursor,
    }))
}

/// `key=value,key2=value2`, values percent-encoded, as OpenTelemetry's
/// `OTEL_EXPORTER_OTLP_HEADERS` is written.
fn parse_headers(text: &str) -> anyhow::Result<Vec<(String, String)>> {
    text.split(',')
        .filter(|p| !p.trim().is_empty())
        .map(|pair| {
            let (k, v) = pair
                .split_once('=')
                .ok_or_else(|| anyhow!("OTEL_EXPORTER_OTLP_HEADERS: `{}` is not key=value", pair.trim()))?;
            Ok((decode(k.trim()), decode(v.trim())))
        })
        .collect()
}

fn decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && let Some(byte) = s.get(i + 1..i + 3).and_then(|h| u8::from_str_radix(h, 16).ok())
        {
            out.push(byte);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn run(toml: &str, vars: &[(&str, &str)]) -> anyhow::Result<Option<TelemetryConfig>> {
        let env: HashMap<String, String> = vars.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        config(&Config::parse(toml).unwrap(), Path::new("/data"), |n| {
            env.get(n).cloned()
        })
    }

    fn header<'a>(t: &'a TelemetryConfig, name: &str) -> Option<&'a str> {
        t.headers.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str())
    }

    #[test]
    fn off_without_langfuse_or_otel_variables() {
        assert_eq!(run("", &[]).unwrap(), None);
    }

    #[test]
    fn langfuse_v4_uses_a_bearer_token_and_the_project() {
        let t = run(
            "[langfuse]\nurl = \"http://localhost:3000/\"\nproject_id = \"p1\"\n",
            &[("LANGFUSE_SECRET_KEY", "sk-lf-1")],
        )
        .unwrap()
        .unwrap();
        assert_eq!(t.endpoint, "http://localhost:3000/api/public/otel/v1/traces");
        assert_eq!(header(&t, "Authorization"), Some("Bearer sk-lf-1"));
        assert_eq!(header(&t, "langfuse-project-id"), Some("p1"));
        assert_eq!(header(&t, "x-langfuse-ingestion-version"), Some("4"));
        assert_eq!(t.cursor, Path::new("/data/telemetry-cursor"));
        assert_eq!(
            t.view,
            TelemetryView::Langfuse {
                url: "http://localhost:3000".into()
            }
        );
    }

    #[test]
    fn earlier_langfuse_uses_basic_credentials() {
        let t = run(
            "[langfuse]\nurl = \"https://cloud.langfuse.com\"\n",
            &[("LANGFUSE_SECRET_KEY", "sk"), ("LANGFUSE_PUBLIC_KEY", "pk")],
        )
        .unwrap()
        .unwrap();
        assert_eq!(header(&t, "Authorization"), Some("Basic cGs6c2s="));
    }

    #[test]
    fn langfuse_without_keys_is_an_error() {
        let err = run("[langfuse]\nurl = \"http://x\"\nproject_id = \"p\"\n", &[]).unwrap_err();
        assert!(err.to_string().contains("LANGFUSE_SECRET_KEY"), "{err}");
        let err = run("[langfuse]\nurl = \"http://x\"\n", &[("LANGFUSE_SECRET_KEY", "sk")]).unwrap_err();
        assert!(err.to_string().contains("LANGFUSE_PUBLIC_KEY"), "{err}");
        assert!(Config::parse("[langfuse]\nurl = \"localhost:3000\"\n").is_err());
    }

    #[test]
    fn the_standard_otel_variables_reach_any_backend() {
        let t = run(
            "",
            &[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector:4318/"),
                ("OTEL_EXPORTER_OTLP_HEADERS", "api-key=a%20b, x-team=ofr"),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(t.endpoint, "http://collector:4318/v1/traces");
        assert_eq!(header(&t, "api-key"), Some("a b"));
        assert_eq!(header(&t, "x-team"), Some("ofr"));
        let t = run(
            "",
            &[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://ignored"),
                ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://collector:4318/custom"),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(t.endpoint, "http://collector:4318/custom");
        assert!(run("", &[("OTEL_EXPORTER_OTLP_HEADERS", "bad")]).unwrap().is_none());
        assert!(
            run(
                "",
                &[
                    ("OTEL_EXPORTER_OTLP_ENDPOINT", "x"),
                    ("OTEL_EXPORTER_OTLP_HEADERS", "bad")
                ]
            )
            .is_err()
        );
    }
}
