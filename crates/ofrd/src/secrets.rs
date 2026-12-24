//! Where ofrd reads secrets: its own environment first, then the store
//! ofrd.toml names, if any. A value in the environment wins, so a variable
//! set for one ofrd overrides what the store holds. Values set through the API
//! come before both; ofr-core keeps those.

use std::sync::Arc;

use anyhow::anyhow;
use async_trait::async_trait;
use ofr_core::Secrets;
use ofr_secrets_env::EnvSecrets;
use ofr_secrets_infisical::{CLIENT_ID_VAR, CLIENT_SECRET_VAR, Infisical};
use ofr_types::{SecretSource, SecretStoreView};

use crate::Config;

/// The secrets adapter a config asks for.
pub fn stores(config: &Config) -> anyhow::Result<Arc<dyn Secrets>> {
    let env = EnvSecrets::new();
    let Some(SecretStoreView::Infisical {
        url,
        project_id,
        environment,
        path,
    }) = view(config)
    else {
        return Ok(Arc::new(env));
    };
    let var = |name: &str| {
        env.value(name).ok_or_else(|| {
            anyhow!("secrets.infisical needs the machine identity's Universal Auth credentials in ${CLIENT_ID_VAR} and ${CLIENT_SECRET_VAR}; ${name} is not set")
        })
    };
    let infisical = Infisical::new(ofr_secrets_infisical::Config {
        url,
        project_id,
        environment,
        path,
        client_id: var(CLIENT_ID_VAR)?,
        client_secret: var(CLIENT_SECRET_VAR)?,
    })?;
    tracing::info!(store = ?infisical, "reading secrets from the environment, then Infisical");
    Ok(Arc::new(Layered {
        first: env,
        then: Box::new(infisical),
    }))
}

/// The store ofrd reads after its environment, with its defaults filled in.
pub fn view(config: &Config) -> Option<SecretStoreView> {
    let i = config.secrets.as_ref()?.infisical.as_ref()?;
    Some(SecretStoreView::Infisical {
        url: i
            .url
            .clone()
            .unwrap_or_else(|| ofr_secrets_infisical::DEFAULT_URL.into()),
        project_id: i.project_id.clone(),
        environment: i.environment.clone(),
        path: i.path.clone().unwrap_or_else(|| "/".into()),
    })
}

/// The environment, then another store.
struct Layered {
    first: EnvSecrets,
    then: Box<dyn Secrets>,
}

#[async_trait]
impl Secrets for Layered {
    async fn get(&self, factory: &str, name: &str) -> anyhow::Result<Option<String>> {
        match self.first.value(name) {
            Some(v) => Ok(Some(v)),
            None => self.then.get(factory, name).await,
        }
    }

    async fn source(&self, factory: &str, name: &str) -> anyhow::Result<Option<SecretSource>> {
        match self.first.value(name) {
            Some(_) => Ok(Some(SecretSource::Environment)),
            None => self.then.source(factory, name).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    struct Store;

    #[async_trait]
    impl Secrets for Store {
        async fn get(&self, factory: &str, name: &str) -> anyhow::Result<Option<String>> {
            match name {
                "BROKEN" => Err(anyhow!("unreachable")),
                "A" | "B" => Ok(Some(format!("{factory}-store"))),
                _ => Ok(None),
            }
        }

        async fn source(&self, factory: &str, name: &str) -> anyhow::Result<Option<SecretSource>> {
            Ok(self.get(factory, name).await?.map(|_| SecretSource::Infisical))
        }
    }

    #[tokio::test]
    async fn the_environment_wins_then_the_store_answers() {
        let s = Layered {
            first: EnvSecrets::from_map(HashMap::from([("A".into(), "env".into())])),
            then: Box::new(Store),
        };
        assert_eq!(s.get("f", "A").await.unwrap().as_deref(), Some("env"));
        assert_eq!(s.source("f", "A").await.unwrap(), Some(SecretSource::Environment));
        assert_eq!(s.get("f", "B").await.unwrap().as_deref(), Some("f-store"));
        assert_eq!(s.source("f", "B").await.unwrap(), Some(SecretSource::Infisical));
        assert_eq!(s.get("f", "C").await.unwrap(), None);
        assert!(s.get("f", "BROKEN").await.is_err());
    }
}
