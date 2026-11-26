use std::{
    collections::HashMap,
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, Write},
    path::Path,
};

use serde::{Deserialize, Serialize};

use crate::error::{ConfigError, ConfigResult};

use super::{client::Client, crypto};

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Refresh {
    pub client_id: String,
    pub scope: String,
    pub family_id: String,
    #[serde(default)]
    pub issuer: String,
    #[serde(default)]
    pub resource: String,
    pub expires: u64,
    pub rotated: bool,
    pub revoked: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct State {
    version: u32,
    pub signing_key_b64: Option<String>,
    pub clients: HashMap<String, Client>,
    pub refresh: HashMap<String, Refresh>,
    #[serde(default)]
    pub access_expiry: HashMap<String, u64>,
    #[serde(default)]
    pub revoked_families: HashMap<String, u64>,
}

impl State {
    pub fn load(path: &Path) -> ConfigResult<Self> {
        match File::open(path) {
            Ok(file) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    if file.metadata()?.permissions().mode() & 0o077 != 0 {
                        return Err(ConfigError::InvalidRemoteMcpStatePermissions);
                    }
                }
                let mut state: Self = serde_json::from_reader(std::io::BufReader::new(file))?;
                if state.version != 1 {
                    return Err(ConfigError::InvalidRemoteMcpState);
                }
                for token in state.refresh.values() {
                    if let Some(client) = state.clients.get_mut(&token.client_id) {
                        client.approved = true;
                    }
                }
                Ok(state)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Self {
                version: 1,
                signing_key_b64: None,
                clients: HashMap::new(),
                refresh: HashMap::new(),
                access_expiry: HashMap::new(),
                revoked_families: HashMap::new(),
            }),
            Err(error) => Err(error.into()),
        }
    }

    pub fn reclaim_unapproved_client(&mut self) -> bool {
        let oldest = self
            .clients
            .iter()
            .filter(|(_, client)| !client.approved)
            .min_by_key(|(id, client)| (client.registered_at, client.registration_order, *id))
            .map(|(id, _)| id.clone());
        oldest.is_some_and(|id| self.clients.remove(&id).is_some())
    }

    pub fn prune(&mut self, now: u64) {
        self.refresh.retain(|_, token| {
            token.expires > now
                || self
                    .access_expiry
                    .get(&token.family_id)
                    .is_some_and(|expiry| *expiry > now)
        });
        self.access_expiry.retain(|_, expiry| *expiry > now);
        self.revoked_families.retain(|_, expiry| *expiry > now);
        self.clients
            .retain(|_, client| client.registration_active(now));
    }

    pub fn revoke_family(&mut self, family: &str, access_expiry: u64) {
        let expiry = access_expiry.max(self.access_expiry.get(family).copied().unwrap_or_default());
        if expiry > super::now() {
            let revoked_until = self.revoked_families.entry(family.to_owned()).or_default();
            *revoked_until = (*revoked_until).max(expiry);
        }
        for token in self
            .refresh
            .values_mut()
            .filter(|token| token.family_id == family)
        {
            token.revoked = true;
        }
    }

    pub fn commit(&mut self, mut next: Self, path: &Path) -> ConfigResult<()> {
        next.prune(super::now());

        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut dirs = DirBuilder::new();
        dirs.recursive(true);
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
            dirs.mode(0o700);
            options.mode(0o600);
        }
        dirs.create(parent)?;
        #[cfg(unix)]
        let directory = File::open(parent)?;
        let temporary = parent.join(format!(".remote-mcp-{}.tmp", crypto::random()));
        let mut file = options.open(&temporary)?;
        let result = (|| {
            serde_json::to_writer(&mut file, &next)?;
            file.flush()?;
            file.sync_all()?;
            fs::rename(&temporary, path)?;
            // Keep memory consistent with the visible file even if directory sync fails.
            *self = next;
            #[cfg(unix)]
            directory.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_registrations_and_revocations_prune_and_oldest_unapproved_is_reclaimed() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = State::load(&dir.path().join("state")).unwrap();
        let client = |registered_at, approved| Client {
            registered_at,
            registration_order: 0,
            approved,
            redirect_uris: Vec::new(),
            token_endpoint_auth_method: super::super::client::AuthMethod::None,
            secret_hash: None,
        };
        state.clients.extend([
            ("approved".into(), client(1, true)),
            ("expired".into(), client(2, false)),
            ("oldest".into(), client(10, false)),
            ("new".into(), client(11, false)),
        ]);
        state
            .revoked_families
            .extend([("expired".into(), 3609), ("active".into(), 3610)]);
        state.prune(3609);
        assert!(!state.clients.contains_key("expired"));
        assert!(!state.revoked_families.contains_key("expired"));
        assert!(state.revoked_families.contains_key("active"));
        assert!(state.reclaim_unapproved_client());
        assert!(!state.clients.contains_key("oldest"));
        assert!(state.reclaim_unapproved_client());
        assert!(!state.reclaim_unapproved_client());
        assert!(state.clients.contains_key("approved"));
    }

    #[cfg(unix)]
    #[test]
    fn insecure_state_permissions_are_rejected_before_json_is_read() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state");
        fs::write(&path, b"invalid JSON").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(matches!(
            State::load(&path),
            Err(ConfigError::InvalidRemoteMcpStatePermissions)
        ));
    }
}
