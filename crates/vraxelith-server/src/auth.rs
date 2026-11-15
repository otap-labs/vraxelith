//! Authentication and authorization.
//!
//! With `auth.mode = "api_key"`, every request carries
//! `authorization: Bearer <key>`. Keys are looked up by SHA-256 hash, so the
//! server never needs plaintext secrets in its configuration. The tenant is
//! bound to the key: a client cannot choose its tenant, which is what makes
//! tenant isolation a server-side guarantee.

use std::collections::{HashMap, HashSet};

use sha2::{Digest, Sha256};

use crate::config::{AuthMode, AuthSection, Role};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    pub key_id: String,
    pub tenant: String,
    pub roles: HashSet<Role>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AuthError {
    #[error("missing credentials")]
    Missing,
    #[error("invalid credentials")]
    Invalid,
    #[error("permission denied")]
    Forbidden,
}

pub const TENANT_HEADER: &str = "x-tenant-id";
pub const DEFAULT_TENANT: &str = "default";

pub struct Authenticator {
    mode: AuthMode,
    keys: HashMap<[u8; 32], Principal>,
}

fn sha256(b: &[u8]) -> [u8; 32] {
    Sha256::digest(b).into()
}

impl Authenticator {
    pub fn from_config(cfg: &AuthSection) -> anyhow::Result<Self> {
        let mut keys = HashMap::new();
        for k in &cfg.keys {
            let hash = match (&k.sha256, &k.from_env) {
                (Some(h), _) => {
                    let v = hex::decode(h).map_err(|e| anyhow::anyhow!("key {}: {e}", k.id))?;
                    v.try_into()
                        .map_err(|_| anyhow::anyhow!("key {}: sha256 must be 32 bytes", k.id))?
                }
                (None, Some(var)) => {
                    let secret = std::env::var(var).map_err(|_| {
                        anyhow::anyhow!("key {}: environment variable {var} is not set", k.id)
                    })?;
                    anyhow::ensure!(
                        secret.len() >= 16,
                        "key {}: secret must be at least 16 characters",
                        k.id
                    );
                    sha256(secret.as_bytes())
                }
                (None, None) => anyhow::bail!("key {}: no secret configured", k.id),
            };
            let p = Principal {
                key_id: k.id.clone(),
                tenant: k.tenant.clone(),
                roles: k.roles.iter().copied().collect(),
            };
            anyhow::ensure!(
                keys.insert(hash, p).is_none(),
                "key {}: duplicate secret",
                k.id
            );
        }
        if cfg.mode == AuthMode::None {
            tracing::warn!(
                "authentication is DISABLED (auth.mode = \"none\"); do not expose this server"
            );
        }
        Ok(Self {
            mode: cfg.mode,
            keys,
        })
    }

    /// Authenticate a request and check that it may perform `required`.
    pub fn authorize(
        &self,
        authorization: Option<&str>,
        tenant_header: Option<&str>,
        required: Role,
    ) -> Result<Principal, AuthError> {
        let p = match self.mode {
            AuthMode::None => Principal {
                key_id: "anonymous".into(),
                tenant: tenant_header.unwrap_or(DEFAULT_TENANT).to_string(),
                roles: [Role::Ingest, Role::Query, Role::Admin]
                    .into_iter()
                    .collect(),
            },
            AuthMode::ApiKey => {
                let h = authorization.ok_or(AuthError::Missing)?;
                let token = h
                    .strip_prefix("Bearer ")
                    .or_else(|| h.strip_prefix("bearer "))
                    .ok_or(AuthError::Invalid)?
                    .trim();
                let p = self
                    .keys
                    .get(&sha256(token.as_bytes()))
                    .ok_or(AuthError::Invalid)?
                    .clone();
                // A tenant header that disagrees with the key is an error, not an override.
                if tenant_header.is_some_and(|t| t != p.tenant) {
                    return Err(AuthError::Forbidden);
                }
                p
            }
        };
        if !p.roles.contains(&required) {
            return Err(AuthError::Forbidden);
        }
        Ok(p)
    }
}

/// Emit a structured audit event on the `audit` tracing target.
#[macro_export]
macro_rules! audit {
    ($action:expr, $principal:expr, $outcome:expr $(, $($rest:tt)*)?) => {{
        let p: Option<&$crate::auth::Principal> = $principal;
        tracing::info!(
            target: "audit",
            action = $action,
            key_id = p.map(|p| p.key_id.as_str()).unwrap_or("-"),
            tenant = p.map(|p| p.tenant.as_str()).unwrap_or("-"),
            outcome = $outcome,
            $($($rest)*)?
        )
    }};
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ApiKey;

    fn auth() -> Authenticator {
        let secret_hash = hex::encode(sha256(b"s3cret-ingest-key"));
        Authenticator::from_config(&AuthSection {
            mode: AuthMode::ApiKey,
            keys: vec![ApiKey {
                id: "ing".into(),
                sha256: Some(secret_hash),
                from_env: None,
                tenant: "acme".into(),
                roles: vec![Role::Ingest],
            }],
        })
        .unwrap()
    }

    #[test]
    fn api_keys_bind_tenant_and_roles() {
        let a = auth();
        let p = a
            .authorize(Some("Bearer s3cret-ingest-key"), None, Role::Ingest)
            .unwrap();
        assert_eq!(p.tenant, "acme");
        assert_eq!(
            a.authorize(None, None, Role::Ingest),
            Err(AuthError::Missing)
        );
        assert_eq!(
            a.authorize(Some("Bearer nope"), None, Role::Ingest),
            Err(AuthError::Invalid)
        );
        assert_eq!(
            a.authorize(Some("s3cret-ingest-key"), None, Role::Ingest),
            Err(AuthError::Invalid)
        );
        assert_eq!(
            a.authorize(Some("Bearer s3cret-ingest-key"), None, Role::Query),
            Err(AuthError::Forbidden)
        );
        assert_eq!(
            a.authorize(
                Some("Bearer s3cret-ingest-key"),
                Some("other"),
                Role::Ingest
            ),
            Err(AuthError::Forbidden)
        );
        assert!(
            a.authorize(Some("Bearer s3cret-ingest-key"), Some("acme"), Role::Ingest)
                .is_ok()
        );
    }
}
