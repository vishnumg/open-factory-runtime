//! Cloud identity (`cloudProviders`): ofrd as an OpenID Connect issuer.
//!
//! AWS and GCP trust a run because they trust ofrd's signed tokens, the way
//! they trust a Kubernetes cluster's service-account tokens or GitHub Actions'
//! OIDC tokens. Each run with `cloudProviders` gets a short-lived token file
//! that ofrd rewrites before it expires, and the variables the AWS and Google
//! SDKs read to exchange it for temporary credentials (Warp's variables). No
//! cloud key is stored anywhere.

use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, anyhow};
use aws_lc_rs::encoding::AsDer;
use aws_lc_rs::rand::SystemRandom;
use aws_lc_rs::rsa::{KeyPair, KeySize, PublicKeyComponents};
use aws_lc_rs::signature::{KeyPair as _, RSA_PKCS1_SHA256};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use ofr_ofs::model::CloudProviders;
use serde_json::{Value, json};
use sha2::Digest;

/// How long a token is valid. ofrd rewrites it at half that.
pub const TOKEN_LIFETIME: Duration = Duration::from_secs(3600);

/// Where a run finds its identity files.
pub const IDENTITY_DIR: &str = "/run/ofr/identity";

/// AWS STS's audience for web identity tokens.
pub const AWS_AUDIENCE: &str = "sts.amazonaws.com";

/// ofrd's issuer: its signing key and public URL.
pub struct Issuer {
    /// `<ingress_url>/oidc`, when ofrd has an ingress URL.
    url: Option<String>,
    key: KeyPair,
    kid: String,
    jwk: Value,
}

impl Issuer {
    /// Load the signing key at `path`, creating it (RSA 2048, PKCS#8 DER,
    /// owner-only) the first time. `url` is the issuer URL tokens carry.
    pub fn load_or_create(path: &Path, url: Option<String>) -> anyhow::Result<Self> {
        let der = match std::fs::read(path) {
            Ok(der) => der,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let key =
                    KeyPair::generate(KeySize::Rsa2048).map_err(|_| anyhow!("could not generate a signing key"))?;
                let der = key
                    .as_der()
                    .map_err(|_| anyhow!("could not encode the signing key"))?
                    .as_ref()
                    .to_vec();
                if let Some(dir) = path.parent() {
                    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
                }
                write_private(path, &der)?;
                der
            }
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        let key = KeyPair::from_pkcs8(&der).map_err(|e| anyhow!("{} is not a signing key: {e}", path.display()))?;
        let parts = PublicKeyComponents::<Vec<u8>>::from(key.public_key());
        let kid = B64.encode(&sha2::Sha256::digest(key.public_key().as_ref())[..12]);
        let jwk = json!({
            "kty": "RSA",
            "alg": "RS256",
            "use": "sig",
            "kid": kid,
            "n": B64.encode(trim(&parts.n)),
            "e": B64.encode(trim(&parts.e)),
        });
        Ok(Self {
            url: url.map(|u| format!("{}/oidc", u.trim_end_matches('/'))),
            key,
            kid,
            jwk,
        })
    }

    /// The issuer URL, `<ingress_url>/oidc`.
    pub fn url(&self) -> Option<&str> {
        self.url.as_deref()
    }

    /// `/.well-known/openid-configuration`.
    pub fn discovery(&self) -> Option<Value> {
        let url = self.url.as_ref()?;
        Some(json!({
            "issuer": url,
            "jwks_uri": format!("{url}/jwks.json"),
            "response_types_supported": ["id_token"],
            "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["RS256"],
            "claims_supported": ["iss", "sub", "aud", "exp", "iat", "nbf", "jti",
                                 "factory", "worker", "task_id", "run_id"],
        }))
    }

    /// The public keys, as a JWK set.
    pub fn jwks(&self) -> Value {
        json!({"keys": [self.jwk]})
    }

    /// A signed token for one run and audience.
    pub fn token(&self, run: &RunClaims, audience: &str) -> anyhow::Result<String> {
        let iss = self
            .url
            .as_deref()
            .ok_or_else(|| anyhow!("ofrd has no ingress_url, so it has no issuer URL"))?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let header = json!({"alg": "RS256", "typ": "JWT", "kid": self.kid});
        let claims = json!({
            "iss": iss,
            "sub": run.subject(),
            "aud": audience,
            "iat": now,
            "nbf": now,
            "exp": now + TOKEN_LIFETIME.as_secs(),
            "jti": uuid::Uuid::new_v4().to_string(),
            "factory": run.factory,
            "worker": run.worker,
            "task_id": run.task,
            "run_id": run.run,
        });
        let signing_input = format!(
            "{}.{}",
            B64.encode(serde_json::to_vec(&header)?),
            B64.encode(serde_json::to_vec(&claims)?)
        );
        let mut sig = vec![0; self.key.public_modulus_len()];
        self.key
            .sign(
                &RSA_PKCS1_SHA256,
                &SystemRandom::new(),
                signing_input.as_bytes(),
                &mut sig,
            )
            .map_err(|_| anyhow!("could not sign a token"))?;
        Ok(format!("{signing_input}.{}", B64.encode(sig)))
    }
}

fn trim(b: &[u8]) -> &[u8] {
    let i = b.iter().position(|&x| x != 0).unwrap_or(b.len().saturating_sub(1));
    &b[i..]
}

fn write_private(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("creating {}", path.display()))?;
    f.write_all(bytes)?;
    Ok(())
}

/// Who a token speaks for.
#[derive(Debug, Clone)]
pub struct RunClaims {
    pub factory: String,
    pub worker: String,
    pub task: String,
    pub run: String,
}

impl RunClaims {
    /// `factory:<factory>:worker:<worker>`, what trust policies match on.
    pub fn subject(&self) -> String {
        subject(&self.factory, &self.worker)
    }
}

/// The token subject for a factory's worker.
pub fn subject(factory: &str, worker: &str) -> String {
    format!("factory:{factory}:worker:{worker}")
}

/// GCP's audience for a workload identity provider.
pub fn gcp_audience(p: &ofr_ofs::model::GcpIdentity) -> String {
    format!(
        "//iam.googleapis.com/projects/{}/locations/global/workloadIdentityPools/{}/providers/{}",
        p.project_number, p.workload_identity_federation_pool_id, p.workload_identity_federation_provider_id
    )
}

/// One file ofrd keeps up to date in a run's sandbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenFile {
    pub path: String,
    pub audience: String,
}

/// What a run with `cloudProviders` gets: environment, fixed files, and token
/// files to refresh.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunIdentity {
    pub env: Vec<(String, String)>,
    pub files: Vec<(String, String)>,
    pub tokens: Vec<TokenFile>,
    /// Token exchange hosts, which count as platform egress under a network policy.
    pub hosts: Vec<String>,
}

/// The identity a run gets for `providers`.
pub fn run_identity(providers: &CloudProviders, run: &str) -> RunIdentity {
    let mut id = RunIdentity::default();
    if let Some(aws) = &providers.aws {
        let token = format!("{IDENTITY_DIR}/aws-token");
        id.env.extend([
            ("AWS_ROLE_ARN".to_string(), aws.role_arn.clone()),
            ("AWS_WEB_IDENTITY_TOKEN_FILE".to_string(), token.clone()),
            ("AWS_ROLE_SESSION_NAME".to_string(), format!("ofr-{run}")),
        ]);
        id.tokens.push(TokenFile {
            path: token,
            audience: AWS_AUDIENCE.into(),
        });
        id.hosts.push("sts.amazonaws.com".into());
    }
    if let Some(gcp) = &providers.gcp {
        let token = format!("{IDENTITY_DIR}/gcp-token");
        let creds = format!("{IDENTITY_DIR}/gcp-credentials.json");
        let audience = gcp_audience(gcp);
        let mut config = json!({
            "type": "external_account",
            "audience": audience,
            "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
            "token_url": "https://sts.googleapis.com/v1/token",
            "credential_source": {"file": token},
        });
        if let Some(email) = &gcp.service_account_email {
            config["service_account_impersonation_url"] = json!(format!(
                "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{email}:generateAccessToken"
            ));
        }
        id.files
            .push((creds.clone(), serde_json::to_string_pretty(&config).unwrap_or_default()));
        id.env.extend([
            ("GOOGLE_APPLICATION_CREDENTIALS".to_string(), creds.clone()),
            ("CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE".to_string(), creds),
        ]);
        id.tokens.push(TokenFile { path: token, audience });
        id.hosts.extend([
            "sts.googleapis.com".to_string(),
            "iamcredentials.googleapis.com".to_string(),
        ]);
    }
    id
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_lc_rs::signature::{RSA_PKCS1_2048_8192_SHA256, UnparsedPublicKey};
    use ofr_ofs::model::{AwsIdentity, GcpIdentity};

    fn claims() -> RunClaims {
        RunClaims {
            factory: "f".into(),
            worker: "w".into(),
            task: "t".into(),
            run: "r".into(),
        }
    }

    #[test]
    fn tokens_verify_against_the_published_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("oidc-key.der");
        let issuer = Issuer::load_or_create(&path, Some("https://ofr.example.com/".into())).unwrap();
        assert_eq!(issuer.url(), Some("https://ofr.example.com/oidc"));
        let token = issuer.token(&claims(), AWS_AUDIENCE).unwrap();
        let parts: Vec<&str> = token.split('.').collect();
        assert_eq!(parts.len(), 3);
        let body: Value = serde_json::from_slice(&B64.decode(parts[1]).unwrap()).unwrap();
        assert_eq!(body["iss"], "https://ofr.example.com/oidc");
        assert_eq!(body["sub"], "factory:f:worker:w");
        assert_eq!(body["aud"], AWS_AUDIENCE);
        assert_eq!(body["exp"].as_u64().unwrap() - body["iat"].as_u64().unwrap(), 3600);
        // Verify with the JWK's n and e, as AWS and GCP do.
        let jwk = &issuer.jwks()["keys"][0];
        let n = B64.decode(jwk["n"].as_str().unwrap()).unwrap();
        let e = B64.decode(jwk["e"].as_str().unwrap()).unwrap();
        let public = PublicKeyComponents {
            n: n.as_slice(),
            e: e.as_slice(),
        };
        let sig = B64.decode(parts[2]).unwrap();
        let input = format!("{}.{}", parts[0], parts[1]);
        let spki = public.as_der().unwrap();
        UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, spki.as_ref())
            .verify(input.as_bytes(), &sig)
            .expect("the signature verifies");
        // The key is kept, owner-only, and reused.
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        let again = Issuer::load_or_create(&path, None).unwrap();
        assert_eq!(again.jwks(), issuer.jwks());
        assert!(again.token(&claims(), "x").is_err(), "no issuer URL, no token");
    }

    #[test]
    fn aws_and_gcp_get_warps_variables() {
        let id = run_identity(
            &CloudProviders {
                aws: Some(AwsIdentity {
                    role_arn: "arn:aws:iam::1:role/r".into(),
                }),
                gcp: Some(GcpIdentity {
                    project_number: "123".into(),
                    service_account_email: Some("sa@p.iam.gserviceaccount.com".into()),
                    workload_identity_federation_pool_id: "pool".into(),
                    workload_identity_federation_provider_id: "prov".into(),
                }),
            },
            "abc",
        );
        let env: std::collections::HashMap<_, _> = id.env.iter().cloned().collect();
        assert_eq!(env["AWS_ROLE_ARN"], "arn:aws:iam::1:role/r");
        assert_eq!(env["AWS_WEB_IDENTITY_TOKEN_FILE"], "/run/ofr/identity/aws-token");
        assert_eq!(env["AWS_ROLE_SESSION_NAME"], "ofr-abc");
        assert_eq!(
            env["GOOGLE_APPLICATION_CREDENTIALS"],
            "/run/ofr/identity/gcp-credentials.json"
        );
        assert_eq!(
            env["CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE"],
            "/run/ofr/identity/gcp-credentials.json"
        );
        let gcp: Value = serde_json::from_str(&id.files[0].1).unwrap();
        assert_eq!(
            gcp["audience"],
            "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/prov"
        );
        assert_eq!(gcp["credential_source"]["file"], "/run/ofr/identity/gcp-token");
        assert!(
            gcp["service_account_impersonation_url"]
                .as_str()
                .unwrap()
                .contains("sa@p.iam")
        );
        assert_eq!(id.tokens.len(), 2);
        assert!(id.hosts.contains(&"sts.amazonaws.com".to_string()));
    }
}
