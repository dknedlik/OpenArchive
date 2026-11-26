use std::{fmt, path::PathBuf};

use serde::{Deserialize, Serialize};
use url::Url;

use crate::{
    error::{ConfigError, ConfigResult},
    secrets::SecretStore,
};

use super::{default_local_archive_root, expand_home_path};

#[derive(Clone, PartialEq, Eq)]
pub struct RemoteMcpConfig {
    pub public_base_url: String,
    pub owner_passphrase: String,
    pub signing_key: Option<String>,
    pub state_path: PathBuf,
    pub allowed_origins: Vec<String>,
    pub access_token_ttl_secs: u32,
    pub refresh_token_ttl_secs: u32,
    pub auth_code_ttl_secs: u32,
    pub allow_cimd: bool,
    pub allow_dcr: bool,
}

impl fmt::Debug for RemoteMcpConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RemoteMcpConfig")
            .field("settings", &self.to_section())
            .field("owner_passphrase", &"[redacted]")
            .field("signing_key", &"[redacted]")
            .finish()
    }
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RemoteMcpSection {
    enabled: Option<bool>,
    public_base_url: Option<String>,
    state_path: Option<String>,
    allowed_origins: Option<Vec<String>>,
    access_token_ttl_secs: Option<u32>,
    refresh_token_ttl_secs: Option<u32>,
    auth_code_ttl_secs: Option<u32>,
    allow_cimd: Option<bool>,
    allow_dcr: Option<bool>,
}

fn setting<T: std::str::FromStr>(
    key: &'static str,
    file: Option<T>,
    default: T,
) -> ConfigResult<T> {
    match std::env::var_os(key) {
        None => Ok(file.unwrap_or(default)),
        Some(value) => value
            .to_str()
            .and_then(|value| value.parse().ok())
            .ok_or(ConfigError::InvalidRemoteMcp { key }),
    }
}

pub(crate) fn loopback_http(raw: &str, url: &Url) -> bool {
    let Some(authority) = raw
        .strip_prefix("http://")
        .and_then(|tail| tail.split(['/', '?', '#']).next())
    else {
        return false;
    };
    url.host_str().is_some_and(|host| {
        matches!(host, "localhost" | "127.0.0.1" | "[::1]")
            && authority
                .strip_prefix(host)
                .is_some_and(|suffix| suffix.is_empty() || suffix.starts_with(':'))
    })
}

pub(crate) fn has_userinfo(raw: &str) -> bool {
    raw.split_once("://").is_some_and(|(_, rest)| {
        rest.split(['/', '?', '#'])
            .next()
            .is_some_and(|authority| authority.contains('@'))
    })
}

pub(crate) fn normalize_base(raw: &str) -> ConfigResult<String> {
    Url::parse(raw)
        .ok()
        .filter(|url| {
            url.host().is_some()
                && ((url.scheme() == "https"
                    && raw
                        .strip_prefix("https://")
                        .is_some_and(|authority| !authority.starts_with('/')))
                    || loopback_http(raw, url))
                && url.query().is_none()
                && url.fragment().is_none()
                && url.username().is_empty()
                && url.password().is_none()
                && !has_userinfo(raw)
                && !raw
                    .bytes()
                    .any(|byte| byte <= b' ' || byte == b'\\' || byte == 127)
        })
        .map(|url| url.as_str().trim_end_matches('/').to_owned())
        .ok_or(ConfigError::InvalidRemoteMcp {
            key: "OA_REMOTE_MCP_PUBLIC_BASE_URL",
        })
}

impl RemoteMcpConfig {
    pub(super) fn from_env() -> ConfigResult<Option<Self>> {
        if !setting("OA_REMOTE_MCP_ENABLED", None, false)? {
            return Ok(None);
        }
        Self::load(None)
    }

    pub(super) fn load(file: Option<RemoteMcpSection>) -> ConfigResult<Option<Self>> {
        let file = file.unwrap_or_default();
        if !setting("OA_REMOTE_MCP_ENABLED", file.enabled, false)? {
            return Ok(None);
        }
        let base = setting(
            "OA_REMOTE_MCP_PUBLIC_BASE_URL",
            file.public_base_url,
            String::new(),
        )?;
        let state = setting("OA_REMOTE_MCP_STATE_PATH", file.state_path, String::new())?;
        let allowed_origins = setting(
            "OA_REMOTE_MCP_ALLOWED_ORIGINS",
            file.allowed_origins.map(|v| v.join(",")),
            String::new(),
        )?
        .split(',')
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_owned)
        .collect();
        let config = Self {
            public_base_url: normalize_base(&base)?,
            owner_passphrase: String::new(),
            signing_key: None,
            state_path: if state.is_empty() {
                default_local_archive_root()?.join("remote_mcp_state.json")
            } else {
                expand_home_path(&state)?
            },
            allowed_origins,
            access_token_ttl_secs: setting(
                "OA_REMOTE_MCP_ACCESS_TOKEN_TTL_SECS",
                file.access_token_ttl_secs,
                3600,
            )?,
            refresh_token_ttl_secs: setting(
                "OA_REMOTE_MCP_REFRESH_TOKEN_TTL_SECS",
                file.refresh_token_ttl_secs,
                2592000,
            )?,
            auth_code_ttl_secs: setting(
                "OA_REMOTE_MCP_AUTH_CODE_TTL_SECS",
                file.auth_code_ttl_secs,
                300,
            )?,
            allow_cimd: setting("OA_REMOTE_MCP_ALLOW_CIMD", file.allow_cimd, true)?,
            allow_dcr: setting("OA_REMOTE_MCP_ALLOW_DCR", file.allow_dcr, true)?,
        };
        config.validate()?;
        Ok(Some(config))
    }

    pub fn resolve_for_serve(mut self) -> ConfigResult<Self> {
        self.resolve_secrets(&SecretStore::new())?;
        Ok(self)
    }

    pub(super) fn resolve_secrets(&mut self, secrets: &SecretStore) -> ConfigResult<()> {
        self.owner_passphrase = secrets
            .get("OA_REMOTE_MCP_OWNER_PASSPHRASE")
            .filter(|secret| !secret.trim().is_empty())
            .ok_or(ConfigError::MissingSecret {
                key: "OA_REMOTE_MCP_OWNER_PASSPHRASE",
            })?;
        self.signing_key = match std::env::var("OA_REMOTE_MCP_SIGNING_KEY") {
            Ok(key) => Some(key),
            Err(std::env::VarError::NotPresent) => secrets.get("OA_REMOTE_MCP_SIGNING_KEY"),
            Err(_) => return Err(ConfigError::InvalidRemoteMcpSigningKey),
        };
        self.decoded_signing_key()?;
        Ok(())
    }

    pub(crate) fn decoded_signing_key(&self) -> ConfigResult<Option<Vec<u8>>> {
        self.signing_key
            .as_deref()
            .map(|key| {
                if key.len() < 64
                    || key.len() % 2 != 0
                    || !key.bytes().all(|byte| byte.is_ascii_hexdigit())
                {
                    return Err(ConfigError::InvalidRemoteMcpSigningKey);
                }
                (0..key.len())
                    .step_by(2)
                    .map(|i| {
                        u8::from_str_radix(&key[i..i + 2], 16)
                            .map_err(|_| ConfigError::InvalidRemoteMcpSigningKey)
                    })
                    .collect()
            })
            .transpose()
    }

    pub(crate) fn validate(&self) -> ConfigResult<()> {
        for (key, ttl) in [
            (
                "OA_REMOTE_MCP_ACCESS_TOKEN_TTL_SECS",
                self.access_token_ttl_secs,
            ),
            (
                "OA_REMOTE_MCP_REFRESH_TOKEN_TTL_SECS",
                self.refresh_token_ttl_secs,
            ),
            ("OA_REMOTE_MCP_AUTH_CODE_TTL_SECS", self.auth_code_ttl_secs),
        ] {
            if ttl == 0 {
                return Err(ConfigError::InvalidRemoteMcp { key });
            }
        }
        if self.allowed_origins.iter().any(|value| {
            !Url::parse(value).is_ok_and(|url| {
                matches!(url.scheme(), "http" | "https")
                    && url.origin().ascii_serialization() == *value
            })
        }) {
            return Err(ConfigError::InvalidRemoteMcp {
                key: "OA_REMOTE_MCP_ALLOWED_ORIGINS",
            });
        }
        Ok(())
    }

    pub(super) fn to_section(&self) -> RemoteMcpSection {
        RemoteMcpSection {
            enabled: Some(true),
            public_base_url: Some(self.public_base_url.clone()),
            state_path: Some(self.state_path.display().to_string()),
            allowed_origins: Some(self.allowed_origins.clone()),
            access_token_ttl_secs: Some(self.access_token_ttl_secs),
            refresh_token_ttl_secs: Some(self.refresh_token_ttl_secs),
            auth_code_ttl_secs: Some(self.auth_code_ttl_secs),
            allow_cimd: Some(self.allow_cimd),
            allow_dcr: Some(self.allow_dcr),
        }
    }
}
