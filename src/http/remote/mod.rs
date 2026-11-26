mod client;
mod crypto;
mod oauth;
mod state;
mod transport;

use std::{
    collections::HashMap,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};

use crate::{
    config::{remote_mcp::normalize_base, RemoteMcpConfig},
    error::{ConfigError, ConfigResult},
};

pub use client::CimdFetcher;
use client::{BlockingCimdFetcher, Client};
use oauth::{Authorization, Expiring};
use state::State;
pub(super) use transport::BODY_LIMIT;

const SCOPES: [&str; 3] = ["mcp", "mcp:read", "mcp:write"];
// Fixed JWT header with alg=HS256 and typ=JWT.
const JWT_HEADER: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9";

#[derive(Serialize, Deserialize)]
struct Claims {
    iss: String,
    aud: String,
    exp: u64,
    scope: String,
    sub: String,
    fid: String,
}

/// OAuth issuer and protected resource state shared by the synchronous HTTP workers.
pub struct RemoteMcpRuntime {
    config: RemoteMcpConfig,
    resource: String,
    origin: String,
    public_path: String,
    passphrase: [u8; 32],
    signing_key: Vec<u8>,
    state: Mutex<State>,
    pending: Mutex<oauth::PendingConsents>,
    codes: Mutex<HashMap<String, Expiring<Authorization>>>,
    cimd: Mutex<HashMap<String, Expiring<Client>>>,
    fetcher: Box<dyn CimdFetcher>,
}

impl RemoteMcpRuntime {
    pub fn new(config: RemoteMcpConfig) -> ConfigResult<Self> {
        Self::with_cimd_fetcher(config, Box::new(BlockingCimdFetcher))
    }

    pub fn with_cimd_fetcher(
        mut config: RemoteMcpConfig,
        fetcher: Box<dyn CimdFetcher>,
    ) -> ConfigResult<Self> {
        config.validate()?;
        config.public_base_url = normalize_base(&config.public_base_url)?;
        if config.owner_passphrase.trim().is_empty() {
            return Err(ConfigError::MissingSecret {
                key: "OA_REMOTE_MCP_OWNER_PASSPHRASE",
            });
        }
        let passphrase = crypto::digest(std::mem::take(&mut config.owner_passphrase));
        let base = url::Url::parse(&config.public_base_url).expect("validated public base URL");
        let origin = base.origin().ascii_serialization();
        let public_path = base.path().trim_end_matches('/').to_owned();
        let mut state = State::load(&config.state_path)?;
        let signing_key = match config.decoded_signing_key()? {
            Some(key) => key,
            None => {
                if state.signing_key_b64.is_none() {
                    let mut next = state.clone();
                    next.signing_key_b64 = Some(crypto::random());
                    state.commit(next, &config.state_path)?;
                }
                state
                    .signing_key_b64
                    .as_deref()
                    .and_then(crypto::decode)
                    .filter(|key| key.len() == 32)
                    .ok_or(ConfigError::InvalidRemoteMcpState)?
            }
        };
        config.signing_key = None;
        Ok(Self {
            resource: format!("{}/mcp", config.public_base_url),
            origin,
            public_path,
            config,
            passphrase,
            signing_key,
            state: Mutex::new(state),
            pending: Mutex::default(),
            codes: Mutex::default(),
            cimd: Mutex::default(),
            fetcher,
        })
    }

    pub fn resource_url(&self) -> &str {
        &self.resource
    }

    fn sign(&self, client_id: &str, scope: &str, family: &str, expires: u64) -> String {
        let claims = Claims {
            iss: self.config.public_base_url.clone(),
            aud: self.resource.clone(),
            sub: client_id.to_owned(),
            exp: expires,
            fid: family.to_owned(),
            scope: scope.to_owned(),
        };
        let payload = crypto::encode(&serde_json::to_vec(&claims).expect("serializable claims"));
        let message = format!("{JWT_HEADER}.{payload}");
        let signature = crypto::encode(&crypto::hmac(&self.signing_key, message.as_bytes()));
        format!("{message}.{signature}")
    }

    fn verify(&self, token: &str) -> Option<Claims> {
        let claims = self.verify_signature(token)?;
        self.state
            .lock()
            .unwrap()
            .revoked_families
            .get(&claims.fid)
            .is_none_or(|expiry| *expiry <= now())
            .then_some(claims)
    }

    fn verify_signature(&self, token: &str) -> Option<Claims> {
        if token.len() > 8192 {
            return None;
        }
        let (message, signature) = token.rsplit_once('.')?;
        let payload = message.strip_prefix(JWT_HEADER)?.strip_prefix('.')?;
        let signature: [u8; 32] = crypto::decode(signature)?.try_into().ok()?;
        if !crypto::equal(
            &signature,
            &crypto::hmac(&self.signing_key, message.as_bytes()),
        ) {
            return None;
        }
        let claims: Claims = serde_json::from_slice(&crypto::decode(payload)?).ok()?;
        (claims.iss == self.config.public_base_url
            && claims.aud == self.resource
            && claims.exp > now()
            && valid_scope(&claims.scope))
        .then_some(claims)
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn valid_scope(scope: &str) -> bool {
    (1..=22).contains(&scope.len()) && scope.split(' ').all(|scope| SCOPES.contains(&scope))
}

fn permits(scope: &str, required: &str) -> bool {
    scope
        .split(' ')
        .any(|scope| scope == "mcp" || scope == required)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_claims_enforce_signature_issuer_audience_and_expiry() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("state.json");
        let runtime = RemoteMcpRuntime::new(RemoteMcpConfig {
            public_base_url: "https://archive.example".into(),
            owner_passphrase: "secret passphrase".into(),
            signing_key: Some("ab".repeat(32)),
            state_path: path.clone(),
            allowed_origins: Vec::new(),
            access_token_ttl_secs: 30,
            refresh_token_ttl_secs: 30,
            auth_code_ttl_secs: 30,
            allow_cimd: false,
            allow_dcr: true,
        })
        .unwrap();

        assert!(runtime
            .verify(&runtime.sign("client", "mcp:read", "family", now() + 30))
            .is_some());
        assert!(runtime
            .verify(&runtime.sign("client", "other", "family", now() + 30))
            .is_none());
        for (issuer, audience, expiry) in [
            ("https://wrong.example", runtime.resource_url(), now() + 30),
            (
                &runtime.config.public_base_url,
                "https://archive.example/other",
                now() + 30,
            ),
            (
                &runtime.config.public_base_url,
                runtime.resource_url(),
                now(),
            ),
        ] {
            let claims = Claims {
                iss: issuer.to_owned(),
                aud: audience.to_owned(),
                exp: expiry,
                scope: "mcp".to_owned(),
                sub: "client".to_owned(),
                fid: "family".to_owned(),
            };
            let body = crypto::encode(&serde_json::to_vec(&claims).unwrap());
            let message = format!("{JWT_HEADER}.{body}");
            let signature = crypto::encode(&crypto::hmac(&runtime.signing_key, message.as_bytes()));
            assert!(runtime.verify(&format!("{message}.{signature}")).is_none());
        }
        assert_eq!(
            runtime
                .register(br#"{"redirect_uris":["https://client.example/callback"]}"#)
                .status_code()
                .0,
            201
        );
        let state = State::load(&path).unwrap();
        assert!(state.signing_key_b64.is_none());
        assert!(!std::fs::read_to_string(path)
            .unwrap()
            .contains(&"ab".repeat(32)));
    }
}
