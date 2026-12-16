//! Registry credentials for a runner's private image (§5.5
//! `registryCredentialSecretName`).
//!
//! The secret's value is a Docker config JSON, the format of
//! `~/.docker/config.json` and of Kubernetes image pull secrets (ofr's choice;
//! the spec is silent): `{"auths": {"ghcr.io": {"username": "...", "password":
//! "..."}}}`, or `"auth": base64("user:password")` in place of the pair. As on
//! Warp, the image's registry must be one of its `auths`.

use base64::Engine;
use bollard::auth::DockerCredentials;
use serde_json::Value;

/// Docker Hub, as `auths` keys and image references name it.
const DOCKER_HUB: &[&str] = &["docker.io", "index.docker.io", "registry-1.docker.io"];

/// The registry an image reference pulls from, such as `ghcr.io`, or
/// `docker.io` for Docker Hub.
pub(crate) fn registry_of(image: &str) -> String {
    match image.split_once('/') {
        Some((first, _)) if first.contains('.') || first.contains(':') || first == "localhost" => {
            first.to_ascii_lowercase()
        }
        _ => "docker.io".into(),
    }
}

/// An `auths` key as a registry host: without scheme or path.
fn host_of(key: &str) -> String {
    let k = key.split_once("://").map_or(key, |(_, rest)| rest);
    k.split('/').next().unwrap_or_default().to_ascii_lowercase()
}

fn same_registry(a: &str, b: &str) -> bool {
    a == b || (DOCKER_HUB.contains(&a) && DOCKER_HUB.contains(&b))
}

/// The credentials in `config` for `image`'s registry.
pub(crate) fn credentials(config: &str, image: &str) -> Result<DockerCredentials, String> {
    let config: Value = serde_json::from_str(config)
        .map_err(|_| "its value is not a Docker config JSON ({\"auths\": {...}})".to_string())?;
    let auths = config
        .get("auths")
        .and_then(Value::as_object)
        .ok_or("its value has no `auths` object")?;
    let registry = registry_of(image);
    let (key, entry) = auths
        .iter()
        .find(|(k, _)| same_registry(&host_of(k), &registry))
        .ok_or_else(|| format!("it has no entry for {registry}, the registry of {image}"))?;
    let field = |name: &str| entry.get(name).and_then(Value::as_str).map(String::from);
    let (mut username, mut password) = (field("username"), field("password"));
    if username.is_none()
        && let Some(auth) = field("auth")
    {
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(auth.trim())
            .ok()
            .and_then(|b| String::from_utf8(b).ok())
            .ok_or_else(|| format!("its `auth` for {key} is not base64 of user:password"))?;
        let (u, p) = decoded
            .split_once(':')
            .ok_or_else(|| format!("its `auth` for {key} is not base64 of user:password"))?;
        username = Some(u.to_string());
        password = Some(p.to_string());
    }
    if username.is_none() || password.is_none() {
        return Err(format!("its entry for {key} has no username and password"));
    }
    Ok(DockerCredentials {
        username,
        password,
        serveraddress: Some(key.clone()),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registries_of_image_references() {
        assert_eq!(registry_of("ghcr.io/acme/app:1"), "ghcr.io");
        assert_eq!(registry_of("localhost:5000/app"), "localhost:5000");
        assert_eq!(registry_of("ubuntu:24.04"), "docker.io");
        assert_eq!(registry_of("acme/app"), "docker.io");
    }

    #[test]
    fn picks_the_images_registry() {
        let config = r#"{"auths": {"https://ghcr.io": {"username": "u", "password": "p"},
                                  "https://index.docker.io/v1/": {"auth": "aHViOnNlY3JldA=="}}}"#;
        let c = credentials(config, "ghcr.io/acme/app:1").unwrap();
        assert_eq!((c.username.as_deref(), c.password.as_deref()), (Some("u"), Some("p")));
        let c = credentials(config, "acme/private").unwrap();
        assert_eq!(
            (c.username.as_deref(), c.password.as_deref()),
            (Some("hub"), Some("secret"))
        );
    }

    #[test]
    fn says_what_is_wrong() {
        assert!(
            credentials("user:pass", "ghcr.io/a/b")
                .unwrap_err()
                .contains("not a Docker config JSON")
        );
        let e = credentials(
            r#"{"auths": {"quay.io": {"username": "u", "password": "p"}}}"#,
            "ghcr.io/a/b",
        );
        assert_eq!(
            e.unwrap_err(),
            "it has no entry for ghcr.io, the registry of ghcr.io/a/b"
        );
        let e = credentials(r#"{"auths": {"ghcr.io": {}}}"#, "ghcr.io/a/b");
        assert!(e.unwrap_err().contains("no username and password"));
    }
}
