//! MCP client auto-registration for supported local desktop clients.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context};
use serde_json::{Map, Value};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpRegistrationStatus {
    Registered,
    NotRegistered,
    NotInstalled,
    Error(String),
}

/// Register the open_archive MCP server with a client configuration file.
///
/// Returns `true` if the client was registered (config existed and was modified),
/// `false` if the client is not installed (config file doesn't exist).
pub fn register_mcp_client(config_path: &Path, binary_path: &str) -> anyhow::Result<bool> {
    if !config_path.exists() {
        return Ok(false);
    }

    let config_content = std::fs::read_to_string(config_path)
        .with_context(|| format!("failed to read config at {}", config_path.display()))?;

    let mut config: Value = if config_content.trim().is_empty() {
        Value::Object(Map::new())
    } else {
        serde_json::from_str(&config_content)
            .with_context(|| format!("failed to parse config JSON at {}", config_path.display()))?
    };

    let root = config.as_object_mut().ok_or_else(|| {
        anyhow::anyhow!("config at {} must be a JSON object", config_path.display())
    })?;

    let mcp_servers_value = root
        .entry("mcpServers".to_string())
        .or_insert_with(|| Value::Object(Map::new()));

    let Some(mcp_servers) = mcp_servers_value.as_object_mut() else {
        bail!(
            "mcpServers in {} must be a JSON object",
            config_path.display()
        );
    };

    mcp_servers.insert(
        "open_archive".to_string(),
        serde_json::json!({
            "command": binary_path,
            "args": ["mcp"]
        }),
    );

    let output =
        serde_json::to_string_pretty(&config).context("failed to serialize config JSON")?;

    std::fs::write(config_path, output)
        .with_context(|| format!("failed to write config at {}", config_path.display()))?;

    Ok(true)
}

/// Check registration status for a single client configuration file.
pub fn inspect_mcp_client_registration(config_path: &Path) -> McpRegistrationStatus {
    if !config_path.exists() {
        return McpRegistrationStatus::NotInstalled;
    }

    let config_content = match std::fs::read_to_string(config_path) {
        Ok(content) => content,
        Err(err) => return McpRegistrationStatus::Error(err.to_string()),
    };

    if config_content.trim().is_empty() {
        return McpRegistrationStatus::NotRegistered;
    }

    let config: Value = match serde_json::from_str(&config_content) {
        Ok(value) => value,
        Err(err) => return McpRegistrationStatus::Error(format!("invalid JSON: {err}")),
    };

    let Some(root) = config.as_object() else {
        return McpRegistrationStatus::Error("root JSON value is not an object".to_string());
    };

    let Some(mcp_servers_value) = root.get("mcpServers") else {
        return McpRegistrationStatus::NotRegistered;
    };

    let Some(mcp_servers) = mcp_servers_value.as_object() else {
        return McpRegistrationStatus::Error("mcpServers is not a JSON object".to_string());
    };

    if mcp_servers.contains_key("open_archive") {
        McpRegistrationStatus::Registered
    } else {
        McpRegistrationStatus::NotRegistered
    }
}

/// Get the Claude Desktop configuration file path for the current platform.
///
/// Platform paths:
/// - macOS: `~/Library/Application Support/Claude/claude_desktop_config.json`
/// - Windows: `%APPDATA%\Claude\claude_desktop_config.json`
/// - Linux: `~/.config/Claude/claude_desktop_config.json`
pub fn claude_desktop_config_path() -> Option<PathBuf> {
    let config_dir = dirs::config_dir()?;
    Some(config_dir.join("Claude").join("claude_desktop_config.json"))
}

/// Register with all available MCP clients.
///
/// Prints status messages for each client and never fails overall setup.
pub fn register_all_mcp_clients(binary_path: &str) {
    match claude_desktop_config_path() {
        Some(path) => match register_mcp_client(&path, binary_path) {
            Ok(true) => println!("[ok] claude_desktop: registered"),
            Ok(false) => println!("[skip] claude_desktop: not installed"),
            Err(err) => println!("[warn] claude_desktop: {err}"),
        },
        None => {
            println!("[skip] claude_desktop: could not determine config path");
        }
    }
}

/// Check registration status for all supported MCP clients.
pub fn check_mcp_registration_status() -> Vec<(String, McpRegistrationStatus)> {
    let status = match claude_desktop_config_path() {
        Some(path) => inspect_mcp_client_registration(&path),
        None => McpRegistrationStatus::Error("could not determine config path".to_string()),
    };
    vec![("claude_desktop".to_string(), status)]
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn test_register_mcp_client_creates_entry() {
        let mut temp_file = NamedTempFile::new().unwrap();
        writeln!(temp_file, r#"{{"mcpServers": {{}}}}"#).unwrap();
        let path = temp_file.path();

        let result = register_mcp_client(path, "/path/to/open_archive").unwrap();
        assert!(result);

        let content = std::fs::read_to_string(path).unwrap();
        let config: Value = serde_json::from_str(&content).unwrap();
        assert!(config["mcpServers"]["open_archive"].is_object());
        assert_eq!(
            config["mcpServers"]["open_archive"]["command"],
            "/path/to/open_archive"
        );
        assert_eq!(
            config["mcpServers"]["open_archive"]["args"],
            serde_json::json!(["mcp"])
        );
    }

    #[test]
    fn test_register_mcp_client_updates_existing() {
        let mut temp_file = NamedTempFile::new().unwrap();
        writeln!(
            temp_file,
            r#"{{"mcpServers": {{"other": {{"command": "other", "args": []}}}}}}"#
        )
        .unwrap();
        let path = temp_file.path();

        let result = register_mcp_client(path, "/new/path").unwrap();
        assert!(result);

        let content = std::fs::read_to_string(path).unwrap();
        let config: Value = serde_json::from_str(&content).unwrap();
        assert!(config["mcpServers"]["other"].is_object());
        assert!(config["mcpServers"]["open_archive"].is_object());
    }

    #[test]
    fn test_register_mcp_client_skips_missing() {
        let nonexistent_path = Path::new("/nonexistent/path/config.json");
        let result = register_mcp_client(nonexistent_path, "/path/to/binary").unwrap();
        assert!(!result);
    }

    #[test]
    fn test_register_mcp_client_rejects_non_object_mcp_servers() {
        let mut temp_file = NamedTempFile::new().unwrap();
        writeln!(temp_file, r#"{{"mcpServers": []}}"#).unwrap();
        let result = register_mcp_client(temp_file.path(), "/path/to/binary");
        assert!(result.is_err());
    }

    #[test]
    fn test_inspect_registration_detects_entry() {
        let mut temp_file = NamedTempFile::new().unwrap();
        writeln!(
            temp_file,
            r#"{{"mcpServers": {{"open_archive": {{"command": "test"}}}}}}"#
        )
        .unwrap();

        assert_eq!(
            inspect_mcp_client_registration(temp_file.path()),
            McpRegistrationStatus::Registered
        );
    }

    #[test]
    fn test_inspect_registration_missing_entry() {
        let mut temp_file = NamedTempFile::new().unwrap();
        writeln!(temp_file, r#"{{"mcpServers": {{"other": {{}}}}}}"#).unwrap();

        assert_eq!(
            inspect_mcp_client_registration(temp_file.path()),
            McpRegistrationStatus::NotRegistered
        );
    }

    #[test]
    fn test_inspect_registration_missing_mcp_servers_key() {
        let mut temp_file = NamedTempFile::new().unwrap();
        writeln!(temp_file, r#"{{}}"#).unwrap();

        assert_eq!(
            inspect_mcp_client_registration(temp_file.path()),
            McpRegistrationStatus::NotRegistered
        );
    }

    #[test]
    fn test_inspect_registration_invalid_json_is_error() {
        let mut temp_file = NamedTempFile::new().unwrap();
        writeln!(temp_file, "{{not valid json").unwrap();

        assert!(matches!(
            inspect_mcp_client_registration(temp_file.path()),
            McpRegistrationStatus::Error(_)
        ));
    }

    #[test]
    fn test_inspect_registration_missing_file() {
        let nonexistent_path = Path::new("/nonexistent/path/config.json");
        assert_eq!(
            inspect_mcp_client_registration(nonexistent_path),
            McpRegistrationStatus::NotInstalled
        );
    }
}
