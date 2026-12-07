use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CredentialsFile {
    #[serde(default)]
    pub default: Option<ProfileConfig>,
    #[serde(default)]
    pub profiles: std::collections::HashMap<String, ProfileConfig>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ProfileConfig {
    pub bucket: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    #[serde(default)]
    pub allow_http: bool,
}

impl std::fmt::Debug for ProfileConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProfileConfig")
            .field("bucket", &self.bucket)
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field(
                "access_key_id",
                &self.access_key_id.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field("allow_http", &self.allow_http)
            .finish()
    }
}

#[derive(Clone)]
pub struct StorageConfig {
    pub bucket: String,
    pub endpoint: Option<String>,
    pub region: String,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub allow_http: bool,
    pub prefix: Option<String>,
    pub max_concurrent_requests: usize,
    pub local_store: Option<PathBuf>,
}

impl std::fmt::Debug for StorageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageConfig")
            .field("bucket", &self.bucket)
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field(
                "access_key_id",
                &self.access_key_id.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "secret_access_key",
                &self.secret_access_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field("allow_http", &self.allow_http)
            .field("prefix", &self.prefix)
            .field("max_concurrent_requests", &self.max_concurrent_requests)
            .field("local_store", &self.local_store)
            .finish()
    }
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            bucket: String::new(),
            endpoint: None,
            region: "auto".to_string(),
            access_key_id: None,
            secret_access_key: None,
            allow_http: false,
            prefix: None,
            max_concurrent_requests: 16,
            local_store: None,
        }
    }
}

pub fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
}

pub fn reel_dir() -> Option<PathBuf> {
    home_dir().map(|h| h.join(".reel"))
}

pub fn credentials_path() -> Option<PathBuf> {
    reel_dir().map(|d| d.join("credentials.toml"))
}

pub fn load_profile(profile_name: Option<&str>) -> Result<Option<ProfileConfig>> {
    let Some(path) = credentials_path() else {
        return Ok(None);
    };
    if !path.exists() {
        return Ok(None);
    }
    let content = std::fs::read_to_string(&path)
        .with_context(|| format!("failed to read credentials file {}", path.display()))?;
    let creds: CredentialsFile = toml::from_str(&content)
        .with_context(|| format!("failed to parse credentials file {}", path.display()))?;

    if let Some(name) = profile_name {
        if let Some(p) = creds.profiles.get(name) {
            return Ok(Some(p.clone()));
        }
        anyhow::bail!("profile '{}' not found in {}", name, path.display());
    }

    Ok(creds.default)
}

pub fn save_profile(profile_name: Option<&str>, profile: ProfileConfig) -> Result<PathBuf> {
    let dir = reel_dir().context("HOME / USERPROFILE environment variable is not set")?;
    std::fs::create_dir_all(&dir)?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    }

    let path = dir.join("credentials.toml");
    let mut creds: CredentialsFile = if path.exists() {
        let content = std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read existing {}", path.display()))?;
        toml::from_str(&content).with_context(|| {
            format!(
                "failed to parse existing {} (refusing to overwrite)",
                path.display()
            )
        })?
    } else {
        CredentialsFile::default()
    };

    match profile_name {
        Some(name) => {
            creds.profiles.insert(name.to_string(), profile);
        }
        None => {
            creds.default = Some(profile);
        }
    }

    let serialized = toml::to_string_pretty(&creds)?;
    let tmp_path = dir.join(format!(".credentials.{}.tmp", std::process::id()));

    {
        use std::io::Write;
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut file = opts.open(&tmp_path)?;
        file.write_all(serialized.as_bytes())?;
        file.sync_all()?;
    }

    std::fs::rename(&tmp_path, &path)?;
    Ok(path)
}
