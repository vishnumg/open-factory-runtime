//! Authenticating deliveries to ofrd's ingress (§5.6): the three auth modes,
//! the signature schemes ofr verifies, and each delivery's identity.
//!
//! The HTTP listener lives in ofrd. This module only decides, so custom
//! webhooks and GitHub's deliveries share one table of schemes.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use hmac::{Hmac, KeyInit, Mac};
use ofr_ofs::model::{AuthMode, WebhookFile};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

/// Signature schemes ofr verifies. Standard Webhooks covers Svix's headers too.
pub const SIGNATURE_SCHEMES: &[&str] = &["github", "standard-webhooks", "slack", "linear"];

/// The largest body ofr accepts (Warp's limit).
pub const MAX_BODY: usize = 256 * 1024;

/// How far a Standard Webhooks, Slack or Linear timestamp may be from now.
const TOLERANCE_SECS: i64 = 5 * 60;

/// A delivery's headers, names in lowercase.
pub struct Headers<'a>(pub &'a [(String, String)]);

impl Headers<'_> {
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

fn eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && bool::from(a.ct_eq(b))
}

/// Checks a delivery to a custom webhook against its auth mode (§5.6).
/// `path_token` is the token from the URL, for `url-token`.
pub fn authenticate(
    webhook: &WebhookFile,
    secret: &str,
    headers: &Headers,
    path_token: Option<&str>,
    body: &[u8],
) -> Result<(), String> {
    match webhook.auth_mode {
        AuthMode::Token => {
            let given = headers
                .get("authorization")
                .and_then(|v| v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")))
                .ok_or("no `Authorization: Bearer` token")?;
            eq(given.trim().as_bytes(), secret.as_bytes())
                .then_some(())
                .ok_or_else(|| "the bearer token is wrong".into())
        }
        AuthMode::UrlToken => {
            let given = path_token.ok_or("the URL has no token")?;
            eq(given.as_bytes(), secret.as_bytes())
                .then_some(())
                .ok_or_else(|| "the URL token is wrong".into())
        }
        AuthMode::Signature => verify(
            webhook.signature_scheme.as_deref().unwrap_or_default(),
            secret,
            headers,
            body,
        ),
    }
}

fn hmac_sha256(key: &[u8], parts: &[&[u8]]) -> Vec<u8> {
    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(key).expect("HMAC takes a key of any length");
    for p in parts {
        mac.update(p);
    }
    mac.finalize().into_bytes().to_vec()
}

/// Verifies a signed delivery with one of [`SIGNATURE_SCHEMES`].
pub fn verify(scheme: &str, secret: &str, headers: &Headers, body: &[u8]) -> Result<(), String> {
    match scheme {
        // https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries
        "github" => {
            let sig = headers
                .get("x-hub-signature-256")
                .and_then(|v| v.strip_prefix("sha256="))
                .ok_or("no `X-Hub-Signature-256` header")?;
            let want = hex(&hmac_sha256(secret.as_bytes(), &[body]));
            eq(sig.trim().to_ascii_lowercase().as_bytes(), want.as_bytes())
                .then_some(())
                .ok_or_else(|| "the signature does not match".into())
        }
        // https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md
        "standard-webhooks" => {
            let h = |n: &str| {
                headers
                    .get(&format!("webhook-{n}"))
                    .or_else(|| headers.get(&format!("svix-{n}")))
            };
            let id = h("id").ok_or("no `webhook-id` header")?;
            let ts = h("timestamp").ok_or("no `webhook-timestamp` header")?;
            let sigs = h("signature").ok_or("no `webhook-signature` header")?;
            let when: i64 = ts.trim().parse().map_err(|_| "the timestamp is not a number")?;
            if (jiff::Timestamp::now().as_second() - when).abs() > TOLERANCE_SECS {
                return Err("the timestamp is more than five minutes from now".into());
            }
            let key = secret.strip_prefix("whsec_").unwrap_or(secret);
            let key = STANDARD.decode(key).unwrap_or_else(|_| key.as_bytes().to_vec());
            let want = STANDARD.encode(hmac_sha256(
                &key,
                &[id.as_bytes(), b".", ts.trim().as_bytes(), b".", body],
            ));
            sigs.split_whitespace()
                .filter_map(|s| s.strip_prefix("v1,"))
                .any(|s| eq(s.as_bytes(), want.as_bytes()))
                .then_some(())
                .ok_or_else(|| "no signature matches".into())
        }
        // https://api.slack.com/authentication/verifying-requests-from-slack
        "slack" => {
            let ts = headers
                .get("x-slack-request-timestamp")
                .ok_or("no `X-Slack-Request-Timestamp` header")?;
            let sig = headers
                .get("x-slack-signature")
                .and_then(|v| v.strip_prefix("v0="))
                .ok_or("no `X-Slack-Signature` header")?;
            let when: i64 = ts.trim().parse().map_err(|_| "the timestamp is not a number")?;
            if (jiff::Timestamp::now().as_second() - when).abs() > TOLERANCE_SECS {
                return Err("the timestamp is more than five minutes from now".into());
            }
            let want = hex(&hmac_sha256(
                secret.as_bytes(),
                &[b"v0:", ts.trim().as_bytes(), b":", body],
            ));
            eq(sig.trim().to_ascii_lowercase().as_bytes(), want.as_bytes())
                .then_some(())
                .ok_or_else(|| "the signature does not match".into())
        }
        // https://linear.app/developers/webhooks
        "linear" => {
            let sig = headers.get("linear-signature").ok_or("no `Linear-Signature` header")?;
            let want = hex(&hmac_sha256(secret.as_bytes(), &[body]));
            if !eq(sig.trim().to_ascii_lowercase().as_bytes(), want.as_bytes()) {
                return Err("the signature does not match".into());
            }
            // The time is in the body, which the signature covers.
            let when = serde_json::from_slice::<serde_json::Value>(body)
                .ok()
                .and_then(|v| v["webhookTimestamp"].as_f64())
                .ok_or("the body has no `webhookTimestamp`")?;
            let now = jiff::Timestamp::now().as_millisecond() as f64;
            if (now - when).abs() > (TOLERANCE_SECS * 1000) as f64 {
                return Err("the timestamp is more than five minutes from now".into());
            }
            Ok(())
        }
        other => Err(format!("ofr cannot verify the signature scheme `{other}`")),
    }
}

/// The sender's id for a delivery: `deliveryIdHeader` when the webhook names
/// one, else the scheme's own id (a header, or Slack's `event_id` in the
/// body, which its retries share), else a hash of the body, so identical
/// bodies count as one delivery (§5.6; Warp's order).
pub fn delivery_key(id_header: Option<&str>, scheme: Option<&str>, headers: &Headers, body: &[u8]) -> String {
    let own = match scheme {
        Some("github") => headers.get("x-github-delivery").map(String::from),
        Some("standard-webhooks") => headers
            .get("webhook-id")
            .or_else(|| headers.get("svix-id"))
            .map(String::from),
        Some("slack") => serde_json::from_slice::<serde_json::Value>(body)
            .ok()
            .and_then(|v| v["event_id"].as_str().map(String::from)),
        Some("linear") => headers.get("linear-delivery").map(String::from),
        _ => None,
    };
    match id_header.and_then(|h| headers.get(h)).map(String::from).or(own) {
        Some(id) if !id.trim().is_empty() => id.trim().to_string(),
        _ => format!("sha256:{}", hex(&Sha256::digest(body))),
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hook(mode: AuthMode, scheme: Option<&str>) -> WebhookFile {
        WebhookFile {
            auth_mode: mode,
            signature_scheme: scheme.map(Into::into),
            secret_name: "S".into(),
            delivery_id_header: None,
            enabled: true,
        }
    }

    fn h(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn token_modes() {
        let ok = h(&[("authorization", "Bearer s3cret")]);
        assert!(authenticate(&hook(AuthMode::Token, None), "s3cret", &Headers(&ok), None, b"{}").is_ok());
        let bad = h(&[("authorization", "Bearer nope")]);
        assert!(authenticate(&hook(AuthMode::Token, None), "s3cret", &Headers(&bad), None, b"{}").is_err());
        assert!(authenticate(&hook(AuthMode::Token, None), "s3cret", &Headers(&[]), None, b"{}").is_err());
        let u = hook(AuthMode::UrlToken, None);
        assert!(authenticate(&u, "s3cret", &Headers(&[]), Some("s3cret"), b"{}").is_ok());
        assert!(authenticate(&u, "s3cret", &Headers(&[]), Some("s3cre"), b"{}").is_err());
        assert!(
            authenticate(&u, "s3cret", &Headers(&ok), None, b"{}").is_err(),
            "url-token ignores headers"
        );
    }

    #[test]
    fn github_signature() {
        // GitHub's documented example.
        let body = b"Hello, World!";
        let sig = "sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17";
        let ok = h(&[("x-hub-signature-256", sig)]);
        assert!(verify("github", "It's a Secret to Everybody", &Headers(&ok), body).is_ok());
        assert!(verify("github", "wrong", &Headers(&ok), body).is_err());
        assert!(verify("github", "It's a Secret to Everybody", &Headers(&ok), b"tampered").is_err());
    }

    #[test]
    fn standard_webhooks_signature() {
        let secret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";
        let key = STANDARD.decode("MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw").unwrap();
        let ts = jiff::Timestamp::now().as_second().to_string();
        let body = br#"{"type":"x"}"#;
        let sig = STANDARD.encode(hmac_sha256(&key, &[b"msg_1", b".", ts.as_bytes(), b".", body]));
        let ok = h(&[
            ("webhook-id", "msg_1"),
            ("webhook-timestamp", &ts),
            ("webhook-signature", &format!("v1,bm9wZQ== v1,{sig}")),
        ]);
        assert!(verify("standard-webhooks", secret, &Headers(&ok), body).is_ok());
        let svix = h(&[
            ("svix-id", "msg_1"),
            ("svix-timestamp", &ts),
            ("svix-signature", &format!("v1,{sig}")),
        ]);
        assert!(verify("standard-webhooks", secret, &Headers(&svix), body).is_ok());
        let old = h(&[
            ("webhook-id", "msg_1"),
            ("webhook-timestamp", "1000"),
            ("webhook-signature", &format!("v1,{sig}")),
        ]);
        assert!(verify("standard-webhooks", secret, &Headers(&old), body).is_err());
    }

    #[test]
    fn linear_signature() {
        let body = |ms: i64| format!(r#"{{"type":"Issue","webhookTimestamp":{ms}}}"#).into_bytes();
        let signed = |b: &[u8]| {
            let sig = hex(&hmac_sha256(b"shh", &[b]));
            h(&[("linear-signature", &sig), ("linear-delivery", "d1")])
        };
        let now = body(jiff::Timestamp::now().as_millisecond());
        let ok = signed(&now);
        assert!(verify("linear", "shh", &Headers(&ok), &now).is_ok());
        assert!(verify("linear", "nope", &Headers(&ok), &now).is_err());
        assert!(verify("linear", "shh", &Headers(&[]), &now).is_err());
        let old = body(1000);
        let why = verify("linear", "shh", &Headers(&signed(&old)), &old).unwrap_err();
        assert!(why.contains("five minutes"), "{why}");
        assert_eq!(delivery_key(None, Some("linear"), &Headers(&ok), &now), "d1");
    }

    #[test]
    fn slack_signature() {
        let ts = jiff::Timestamp::now().as_second().to_string();
        let body = br#"{"type":"event_callback","event_id":"Ev1"}"#;
        let sig = format!("v0={}", hex(&hmac_sha256(b"shh", &[b"v0:", ts.as_bytes(), b":", body])));
        let ok = h(&[("x-slack-request-timestamp", &ts), ("x-slack-signature", &sig)]);
        assert!(verify("slack", "shh", &Headers(&ok), body).is_ok());
        assert!(verify("slack", "nope", &Headers(&ok), body).is_err());
        let old = h(&[("x-slack-request-timestamp", "1000"), ("x-slack-signature", &sig)]);
        assert!(verify("slack", "shh", &Headers(&old), body).is_err());
        assert_eq!(delivery_key(None, Some("slack"), &Headers(&ok), body), "Ev1");
    }

    #[test]
    fn delivery_keys() {
        let hs = h(&[("x-github-delivery", "abc"), ("x-request-id", "r1")]);
        assert_eq!(delivery_key(None, Some("github"), &Headers(&hs), b"{}"), "abc");
        assert_eq!(
            delivery_key(Some("X-Request-Id"), Some("github"), &Headers(&hs), b"{}"),
            "r1"
        );
        let a = delivery_key(None, None, &Headers(&[]), b"{\"a\":1}");
        assert!(a.starts_with("sha256:"));
        assert_eq!(a, delivery_key(None, None, &Headers(&[]), b"{\"a\":1}"));
    }
}
