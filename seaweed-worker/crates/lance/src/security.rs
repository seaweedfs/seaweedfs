//! The cluster's `security.toml`, found and read the way weed processes do:
//! the file in `.`, `~/.seaweedfs`, `/usr/local/etc/seaweedfs`
//! or `/etc/seaweedfs`, with `WEED_*` environment variables over it.

use std::path::{Path, PathBuf};

use crate::sse::SseConfig;
use anyhow::{Context, Result, bail};
use seaweed_common::fips::FipsMode;
use seaweed_common::jwt_keys;
use sw_client::HttpsTls;

const FILE_NAME: &str = "security.toml";

/// What a weed gRPC server is dialed with, as `security.LoadClientTLS` reads
/// it: the files, re-read at every dial, and the server identities allowed.
/// The server's certificate must chain to `grpc.ca`; like weed clients, this
/// one does not check it against the host dialed, only against the allowlist
/// when one is set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrpcTls {
    /// `grpc.ca`
    pub ca_path: String,
    /// The component's `client_cert` and `client_key`, else its `cert` and
    /// `key`.
    pub cert_path: String,
    pub key_path: String,
    /// `allowed_server_commonNames`: when set, the server certificate's common
    /// name or a DNS SAN must be one of these or lie under the wildcard
    /// domain; a URI SAN must be one of these exactly.
    pub allowed_server_names: Vec<String>,
    /// `allowed_server_wildcard_domain`
    pub allowed_server_wildcard_domain: String,
}

impl GrpcTls {
    /// The CA, certificate and key as the files hold them now, so a dial
    /// after the files rotate presents the new pair.
    pub async fn pems(&self) -> Result<(Vec<u8>, Vec<u8>, Vec<u8>)> {
        async fn read(path: &str) -> Result<Vec<u8>> {
            tokio::fs::read(path)
                .await
                .with_context(|| format!("reading {path}"))
        }
        Ok((
            read(&self.ca_path).await?,
            read(&self.cert_path).await?,
            read(&self.key_path).await?,
        ))
    }
}

/// What a gRPC listener serves with, as `security.LoadServerTLS` reads it:
/// the files, re-read when they change, and the client identities allowed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrpcServerTls {
    pub cert_path: String,
    pub key_path: String,
    /// `grpc.ca`, which every client certificate must chain to.
    pub ca_path: String,
    /// `<component>.allowed_commonNames`: when set, the client certificate's
    /// common name must be one of these, or lie under the wildcard domain.
    pub allowed_common_names: Vec<String>,
    /// `grpc.allowed_wildcard_domain`
    pub allowed_wildcard_domain: String,
}

pub struct Security {
    path: Option<PathBuf>,
    table: toml::Table,
    env: Box<dyn Fn(&str) -> Option<String> + Send + Sync>,
}

impl std::fmt::Debug for Security {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Security")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

fn candidates(current_dir: Option<&Path>, home: Option<&Path>) -> Vec<PathBuf> {
    let mut found = Vec::new();
    if let Some(dir) = current_dir {
        found.push(dir.join(FILE_NAME));
    }
    if let Some(home) = home {
        found.push(home.join(".seaweedfs").join(FILE_NAME));
    }
    found.push(PathBuf::from("/usr/local/etc/seaweedfs").join(FILE_NAME));
    found.push(PathBuf::from("/etc/seaweedfs").join(FILE_NAME));
    found
}

// viper keys are case-insensitive; of two spellings, a set value wins over an
// empty one
fn entry<'a>(table: &'a toml::Table, key: &str) -> Option<&'a toml::Value> {
    let set = |v: &&toml::Value| v.as_str() != Some("");
    table.get(key).filter(set).or_else(|| {
        table
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| v)
            .find(set)
    })
}

impl Security {
    /// Reads `path`, or the first `security.toml` where weed looks: `.`,
    /// `~/.seaweedfs`, `/usr/local/etc/seaweedfs` and `/etc/seaweedfs`.
    /// Without one, only the environment applies.
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let path = match path {
            Some(path) => Some(path.to_path_buf()),
            None => {
                let home = std::env::var_os("HOME").map(PathBuf::from);
                candidates(std::env::current_dir().ok().as_deref(), home.as_deref())
                    .into_iter()
                    .find(|p| p.is_file())
            }
        };
        Self::from_file(path, Box::new(|name| std::env::var(name).ok()))
    }

    fn from_file(
        path: Option<PathBuf>,
        env: Box<dyn Fn(&str) -> Option<String> + Send + Sync>,
    ) -> Result<Self> {
        let table = match &path {
            Some(path) => std::fs::read_to_string(path)
                .with_context(|| format!("reading {}", path.display()))?
                .parse::<toml::Table>()
                .with_context(|| format!("parsing {}", path.display()))?,
            None => toml::Table::new(),
        };
        let security = Self { path, table, env };
        for setting in jwt_keys::JWT_KEY_SETTINGS {
            security.text(setting)?;
        }
        Ok(security)
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Checks the JWT HMAC signing keys from this security.toml and their
    /// WEED_ variables for a length of at least 14 characters, as FIPS 140
    /// requires. Under `fips.mode = strict`, if any of them is shorter, it
    /// returns an error naming each such setting and its length. In any other
    /// mode each such key except a `previous_key` gets a warning that strict
    /// mode would refuse it.
    pub fn check_jwt_keys(&self, mode: FipsMode) -> Result<()> {
        let file = self
            .path()
            .map_or_else(|| FILE_NAME.to_string(), |p| p.display().to_string());
        let keys: Vec<(&str, Vec<u8>)> = jwt_keys::JWT_KEY_SETTINGS
            .iter()
            .map(|&setting| (setting, self.get(setting).unwrap_or_default().into_bytes()))
            .collect();
        for (setting, key) in &keys {
            if let Some(warning) = jwt_keys::short_key_warning(mode, &file, setting, key) {
                tracing::warn!("{warning}");
            }
        }
        let keys: Vec<(&str, &[u8])> = keys.iter().map(|(s, k)| (*s, k.as_slice())).collect();
        if let Some(short) = jwt_keys::short_keys(mode, &keys) {
            bail!("{}", jwt_keys::startup_refusal(&file, &short));
        }
        Ok(())
    }

    // viper treats an empty variable as unset
    fn env_value(&self, key: &str) -> Option<String> {
        (self.env)(&format!("WEED_{}", key.to_uppercase().replace('.', "_")))
            .filter(|v| !v.is_empty())
    }

    fn file_value(&self, key: &str) -> Option<&toml::Value> {
        let mut parts = key.split('.');
        let mut value = entry(&self.table, parts.next()?)?;
        for part in parts {
            value = entry(value.as_table()?, part)?;
        }
        Some(value)
    }

    fn raw(&self, key: &str) -> Option<String> {
        if let Some(value) = self.env_value(key) {
            return Some(value);
        }
        match self.file_value(key)? {
            toml::Value::String(s) => Some(s.clone()),
            toml::Value::Boolean(b) => Some(b.to_string()),
            toml::Value::Integer(i) => Some(i.to_string()),
            _ => None,
        }
    }

    /// `get` for a setting that turns a check on: a value that `get` would read
    /// as unset, such as an array, is an error.
    fn text(&self, key: &str) -> Result<Option<String>> {
        if self.env_value(key).is_none() {
            let parents = key.match_indices('.').map(|(i, _)| &key[..i]);
            for parent in parents {
                if self.file_value(parent).is_some_and(|v| !v.is_table()) {
                    bail!("{parent} in {FILE_NAME} has to be a table");
                }
            }
            if self.file_value(key).is_some() && self.raw(key).is_none() {
                bail!("{key} in {FILE_NAME} has to be text");
            }
        }
        Ok(self.get(key))
    }

    /// The entries of a list such as `allowed_commonNames`, comma separated text
    /// or an array of it, trimmed, without empties.
    fn list(&self, key: &str) -> Result<Vec<String>> {
        let array = self.file_value(key).and_then(|v| v.as_array());
        let text = match array.filter(|_| self.env_value(key).is_none()) {
            Some(array) => array
                .iter()
                .map(|v| v.as_str())
                .collect::<Option<Vec<_>>>()
                .with_context(|| format!("{key} in {FILE_NAME} has an entry that is not text"))?
                .join(","),
            None => self.text(key)?.unwrap_or_default(),
        };
        Ok(text
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_string)
            .collect())
    }

    /// A dotted key such as `fips.mode` as the file alone sets it, without
    /// the environment: a string as written, any other value as its TOML
    /// text, so a caller can refuse it; empty counts as unset.
    pub fn file_setting(&self, key: &str) -> Option<String> {
        match self.file_value(key)? {
            toml::Value::String(s) => Some(s.clone()).filter(|s| !s.is_empty()),
            other => Some(other.to_string()),
        }
    }

    /// A dotted key such as `grpc.ca`, from `WEED_GRPC_CA` when set, else
    /// the file; empty counts as unset.
    pub fn get(&self, key: &str) -> Option<String> {
        self.raw(key).filter(|v| !v.is_empty())
    }

    /// A boolean as weed reads one: viper accepts what Go's strconv.ParseBool
    /// does, `1`, `t`, `T`, `TRUE`, `true` and `True`.
    pub fn get_bool(&self, key: &str) -> bool {
        self.raw(key)
            .is_some_and(|v| matches!(v.trim(), "1" | "t" | "T" | "TRUE" | "true" | "True"))
    }

    /// The file a key names, read whole.
    pub fn read(&self, key: &str, path: &str) -> Result<Vec<u8>> {
        std::fs::read(path).with_context(|| format!("{key} = {path:?}"))
    }

    fn pair(&self, cert: &str, key: &str) -> Result<Option<(String, String)>> {
        match (self.get(cert), self.get(key)) {
            (Some(cert), Some(key)) => Ok(Some((cert, key))),
            (None, None) => Ok(None),
            _ => bail!("{cert} and {key} must both be set"),
        }
    }

    /// The credentials `component` (such as `grpc.client`) dials `target`
    /// (such as `grpc.master`) with, following `security.LoadClientTLS`: a
    /// dedicated client certificate is preferred over the component's own,
    /// and once either pair is set `grpc.ca` is required. The server
    /// allowlist comes from `<component>.<target>_allowed_server_commonNames`,
    /// else `<component>.allowed_server_commonNames`, else
    /// `grpc.allowed_server_commonNames`, and the wildcard domain likewise.
    /// `None` keeps plaintext.
    pub fn grpc_client_tls(&self, component: &str, target: &str) -> Result<Option<GrpcTls>> {
        let client = (
            format!("{component}.client_cert"),
            format!("{component}.client_key"),
        );
        let own = (format!("{component}.cert"), format!("{component}.key"));
        let (cert, key) = match self.pair(&client.0, &client.1)? {
            Some(pair) => pair,
            None => match self.pair(&own.0, &own.1)? {
                Some(pair) => pair,
                None => return Ok(None),
            },
        };
        let ca = self
            .get("grpc.ca")
            .with_context(|| format!("{component} cert and key are set but grpc.ca is not"))?;
        self.read("grpc.ca", &ca)?;
        self.read(&format!("{component} cert"), &cert)?;
        self.read(&format!("{component} key"), &key)?;
        let prefix = if target == component {
            String::new()
        } else {
            format!("{}_", target.trim_start_matches("grpc."))
        };
        let keys = |suffix: &str| {
            [
                format!("{component}.{prefix}{suffix}"),
                format!("{component}.{suffix}"),
                format!("grpc.{suffix}"),
            ]
        };
        let mut allowed_server_names = Vec::new();
        for key in keys("allowed_server_commonNames") {
            if allowed_server_names.is_empty() {
                allowed_server_names = self.list(&key)?;
            }
        }
        let mut allowed_server_wildcard_domain = None;
        for key in keys("allowed_server_wildcard_domain") {
            if allowed_server_wildcard_domain.is_none() {
                allowed_server_wildcard_domain = self.text(&key)?;
            }
        }
        Ok(Some(GrpcTls {
            ca_path: ca,
            cert_path: cert,
            key_path: key,
            allowed_server_names,
            allowed_server_wildcard_domain: allowed_server_wildcard_domain.unwrap_or_default(),
        }))
    }

    /// The identity `component` (such as `grpc.vector`) serves with, following
    /// `security.LoadServerTLS`: its `cert` and `key`, with `grpc.ca` as the
    /// root every client certificate must chain to, and the component's
    /// `allowed_commonNames`. `None` keeps plaintext. The files are read by
    /// [`crate::tls::ServerTls`], which keeps re-reading them.
    pub fn grpc_server_tls(&self, component: &str) -> Result<Option<GrpcServerTls>> {
        let allowed = format!("{component}.allowed_commonNames");
        let allowed_common_names = self.list(&allowed)?;
        let Some((cert_path, key_path)) =
            self.pair(&format!("{component}.cert"), &format!("{component}.key"))?
        else {
            if !allowed_common_names.is_empty() {
                bail!("{allowed} is set but {component}.cert and {component}.key are not");
            }
            return Ok(None);
        };
        let ca_path = self
            .get("grpc.ca")
            .with_context(|| format!("{component} cert and key are set but grpc.ca is not"))?;
        Ok(Some(GrpcServerTls {
            cert_path,
            key_path,
            ca_path,
            allowed_common_names,
            allowed_wildcard_domain: self
                .text("grpc.allowed_wildcard_domain")?
                .unwrap_or_default(),
        }))
    }
}

impl Security {
    /// `https.client` for volume servers; `None` unless enabled.
    pub fn https_client_tls(&self) -> Result<Option<HttpsTls>> {
        if !self.get_bool("https.client.enabled") {
            return Ok(None);
        }
        let (cert, key) = match (self.get("https.client.cert"), self.get("https.client.key")) {
            (Some(cert), Some(key)) => (
                Some(self.read("https.client.cert", &cert)?),
                Some(self.read("https.client.key", &key)?),
            ),
            (None, None) => (None, None),
            _ => bail!("https.client.cert and https.client.key must both be set"),
        };
        Ok(Some(HttpsTls {
            ca_pem: match self.get("https.client.ca") {
                Some(ca) => Some(self.read("https.client.ca", &ca)?),
                None => None,
            },
            cert_pem: cert,
            key_pem: key,
            insecure_skip_verify: self.get_bool("https.client.insecure_skip_verify"),
        }))
    }

    /// `jwt.signing.read.key`, which volume reads must be signed with.
    pub fn jwt_read_key(&self) -> Option<String> {
        self.get("jwt.signing.read.key")
    }

    /// The S3 gateway's SSE-S3 settings.
    pub fn sse(&self) -> SseConfig {
        SseConfig {
            kek_hex: self.get("s3.sse.kek"),
            key: self.get("s3.sse.key"),
            passphrase: self.get("s3.sse.kek.passphrase"),
            require_commitment: self.get_bool("s3.require_key_commitment"),
        }
    }
}

/// Checks a signing key given on the command line as `flag`, as
/// [`Security::check_jwt_keys`] checks the file's: under `fips.mode = strict`
/// a key shorter than 14 characters is an error naming the flag and the
/// key's length; in any other mode it gets a warning that strict mode would
/// refuse it.
pub fn check_signing_key_flag(mode: FipsMode, flag: &str, key: Option<&str>) -> Result<()> {
    let key = key.unwrap_or_default().as_bytes();
    if let Some(warning) = jwt_keys::short_key_warning(mode, "command line", flag, key) {
        tracing::warn!("{warning}");
    }
    if let Some(short) = jwt_keys::short_keys(mode, &[(flag, key)]) {
        bail!("this process runs with fips.mode strict, and stops because {short}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn strict_mode_refuses_a_short_jwt_key_from_the_file_or_the_environment() {
        let file = "[jwt.signing.read]\nkey = \"0123456789\"\n[jwt.filer_signing]\nkey = \"long-enough-filer-key\"\n";
        let err = security(file, &[])
            .check_jwt_keys(FipsMode::Strict)
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("jwt.signing.read.key (10 characters) is shorter than the 14 characters"),
            "{err}"
        );
        assert!(security(file, &[]).check_jwt_keys(FipsMode::On).is_ok());

        let env = [("WEED_JWT_FILER_SIGNING_KEY", "short")];
        let err = security("", &env)
            .check_jwt_keys(FipsMode::Strict)
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("jwt.filer_signing.key (5 characters)"),
            "{err}"
        );

        let long = "[jwt.signing]\nkey = \"a-key-long-enough\"\n";
        assert!(security(long, &[]).check_jwt_keys(FipsMode::Strict).is_ok());
        assert!(security("", &[]).check_jwt_keys(FipsMode::Strict).is_ok());
    }

    #[test]
    fn strict_mode_refuses_a_short_signing_key_flag() {
        let err = check_signing_key_flag(FipsMode::Strict, "--filer-signing-key", Some("short"))
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("--filer-signing-key (5 characters)"),
            "{err}"
        );
        assert!(
            check_signing_key_flag(FipsMode::Off, "--filer-signing-key", Some("short")).is_ok()
        );
        assert!(check_signing_key_flag(FipsMode::Strict, "--filer-signing-key", None).is_ok());
    }

    #[test]
    fn a_signing_key_that_is_not_text_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let load = |content: &str, env: Option<&'static str>| {
            let path = dir.path().join(FILE_NAME);
            std::fs::write(&path, content).unwrap();
            Security::from_file(
                Some(path),
                Box::new(move |name| env.filter(|e| *e == name).map(|_| "secret".to_string())),
            )
        };
        for (content, names) in [
            (
                "[jwt.filer_signing]\nkey = [\"secret\"]\n",
                "jwt.filer_signing.key",
            ),
            (
                "[jwt.signing.read]\nkey = {a = \"secret\"}\n",
                "jwt.signing.read.key",
            ),
            ("[jwt]\nfiler_signing = \"secret\"\n", "jwt.filer_signing"),
        ] {
            let err = load(content, None).unwrap_err().to_string();
            assert!(err.starts_with(names) && !err.contains("secret"), "{err}");
        }
        let array = "[jwt.filer_signing]\nkey = [\"other\"]\n";
        let security = load(array, Some("WEED_JWT_FILER_SIGNING_KEY")).unwrap();
        assert_eq!(
            security.get("jwt.filer_signing.key").as_deref(),
            Some("secret")
        );
    }

    #[test]
    fn allowed_names_can_be_an_array() {
        let (_dir, ca, cert, key, _) = files();
        let tls = |allow: &str| {
            let security = security(
                &format!(
                    "[grpc]\nca = {ca:?}\n[grpc.vector]\ncert = {cert:?}\nkey = {key:?}\n{allow}\n"
                ),
                &[],
            );
            security.grpc_server_tls("grpc.vector").and_then(|server| {
                let client = security.grpc_client_tls("grpc.vector", "grpc.filer")?;
                Ok((server.unwrap(), client.unwrap()))
            })
        };
        let (server, _) = tls(r#"allowed_commonNames = ["admin", " filer, s3"]"#).unwrap();
        assert_eq!(server.allowed_common_names, ["admin", "filer", "s3"]);
        for name in [
            "filer_allowed_server_commonNames",
            "allowed_server_commonNames",
        ] {
            let (_, client) = tls(&format!("{name} = [\"filer\"]")).unwrap();
            assert_eq!(client.allowed_server_names, ["filer"]);
        }
        for allow in [
            r#"allowed_commonNames = {name = "admin"}"#,
            r#"allowed_commonNames = [["admin"]]"#,
            r#"allowed_server_commonNames = [{name = "filer"}]"#,
            r#"allowed_server_wildcard_domain = [".example.com"]"#,
        ] {
            let err = tls(allow).unwrap_err().to_string();
            assert!(err.starts_with("grpc.vector.allowed_"), "{err}");
        }
    }

    fn security(toml: &str, env: &[(&str, &str)]) -> Security {
        let env: HashMap<String, String> = env
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Security {
            path: None,
            table: toml.parse().unwrap(),
            env: Box::new(move |name| env.get(name).cloned()),
        }
    }

    /// Placeholder credential files: the loader reads them, it does not
    /// parse them.
    fn files() -> (tempfile::TempDir, String, String, String, String) {
        let dir = tempfile::tempdir().unwrap();
        let mut paths = Vec::new();
        for (name, body) in [
            ("ca.pem", "CA"),
            ("cert.pem", "CERT"),
            ("key.pem", "KEY"),
            ("client.pem", "CLIENT"),
        ] {
            let path = dir.path().join(name);
            std::fs::write(&path, body).unwrap();
            paths.push(path.display().to_string());
        }
        let [ca, cert, key, client]: [String; 4] = paths.try_into().unwrap();
        (dir, ca, cert, key, client)
    }

    #[test]
    fn fips_mode_is_read_from_the_file_alone_and_kept_when_not_a_string() {
        let env = [("WEED_FIPS_MODE", "on")];
        let s = security("[FIPS]\nMode = \"strict\"\n", &env);
        assert_eq!(s.file_setting("fips.mode").as_deref(), Some("strict"));
        let s = security("[fips]\nmode = [\"strict\"]\n", &[]);
        assert_eq!(s.file_setting("fips.mode").as_deref(), Some("[\"strict\"]"));
        let s = security("[fips]\nmode = \"\"\n", &[]);
        assert_eq!(s.file_setting("fips.mode"), None);
        assert_eq!(security("", &[]).file_setting("fips.mode"), None);
    }

    #[test]
    fn the_environment_wins_over_the_file() {
        let s = security(
            "[jwt.signing.read]\nkey = \"from-file\"\n[https.client]\nenabled = true\n",
            &[("WEED_JWT_SIGNING_READ_KEY", "from-env")],
        );
        assert_eq!(s.get("jwt.signing.read.key").as_deref(), Some("from-env"));
        assert!(s.get_bool("https.client.enabled"));
        let s = security("[jwt.signing.read]\nkey = \"from-file\"\n", &[]);
        assert_eq!(s.get("jwt.signing.read.key").as_deref(), Some("from-file"));
        let s = security(
            "[jwt.signing.read]\nkey = \"from-file\"\n",
            &[("WEED_JWT_SIGNING_READ_KEY", "")],
        );
        assert_eq!(s.get("jwt.signing.read.key").as_deref(), Some("from-file"));
        let s = security("[grpc.vector]\nallowed_commonnames = \"s3\"\n", &[]);
        assert_eq!(
            s.get("grpc.vector.allowed_commonNames").as_deref(),
            Some("s3")
        );
        let s = security(
            "[grpc.client]\nallowed_server_commonNames = \"\"\nallowed_server_commonnames = \"master\"\n",
            &[],
        );
        assert_eq!(
            s.get("grpc.client.allowed_server_commonNames").as_deref(),
            Some("master")
        );
        assert!(security("", &[]).get("jwt.signing.read.key").is_none());
        assert!(
            security("[grpc]\nca = \"\"\n", &[])
                .get("grpc.ca")
                .is_none()
        );
    }

    #[tokio::test]
    async fn client_credentials_follow_the_gateways_rules() {
        let (_dir, ca, cert, key, client) = files();
        assert!(
            security("", &[])
                .grpc_client_tls("grpc.client", "grpc.master")
                .unwrap()
                .is_none()
        );

        let tls = security(
            &format!("[grpc]\nca = {ca:?}\n[grpc.client]\ncert = {cert:?}\nkey = {key:?}\n"),
            &[],
        )
        .grpc_client_tls("grpc.client", "grpc.master")
        .unwrap()
        .unwrap();
        assert_eq!(
            tls,
            GrpcTls {
                ca_path: ca.clone(),
                cert_path: cert.clone(),
                key_path: key.clone(),
                allowed_server_names: Vec::new(),
                allowed_server_wildcard_domain: String::new(),
            }
        );
        assert_eq!(
            tls.pems().await.unwrap(),
            (b"CA".to_vec(), b"CERT".to_vec(), b"KEY".to_vec())
        );
        // Each dial reads the files, so a rotated pair is picked up.
        std::fs::write(&cert, "ROTATED").unwrap();
        assert_eq!(tls.pems().await.unwrap().1, b"ROTATED");

        // A dedicated client certificate is preferred, and the environment
        // can supply it.
        let tls = security(
            &format!("[grpc]\nca = {ca:?}\n[grpc.client]\ncert = {cert:?}\nkey = {key:?}\n"),
            &[
                ("WEED_GRPC_CLIENT_CLIENT_CERT", &client),
                ("WEED_GRPC_CLIENT_CLIENT_KEY", &key),
            ],
        )
        .grpc_client_tls("grpc.client", "grpc.master")
        .unwrap()
        .unwrap();
        assert_eq!(tls.pems().await.unwrap().1, b"CLIENT");

        for broken in [
            format!("[grpc.client]\ncert = {cert:?}\nkey = {key:?}\n"),
            format!("[grpc]\nca = {ca:?}\n[grpc.client]\ncert = {cert:?}\n"),
            format!("[grpc]\nca = {ca:?}\n[grpc.client]\nclient_key = {key:?}\n"),
        ] {
            assert!(
                security(&broken, &[])
                    .grpc_client_tls("grpc.client", "grpc.master")
                    .is_err(),
                "{broken}"
            );
        }
    }

    #[test]
    fn server_allowlists_fall_back_from_target_to_component_to_grpc() {
        let (_dir, ca, cert, key, _client) = files();
        let base = format!("[grpc.client]\ncert = {cert:?}\nkey = {key:?}\n");
        let load = |grpc: &str, client_extra: &str| {
            security(
                &format!("[grpc]\nca = {ca:?}\n{grpc}{base}{client_extra}"),
                &[],
            )
            .grpc_client_tls("grpc.client", "grpc.master")
            .unwrap()
            .unwrap()
        };
        let tls = load(
            "allowed_server_commonNames = \"any\"\nallowed_server_wildcard_domain = \".any\"\n",
            "",
        );
        assert_eq!(tls.allowed_server_names, ["any"]);
        assert_eq!(tls.allowed_server_wildcard_domain, ".any");
        let tls = load(
            "allowed_server_commonNames = \"any\"\n",
            "allowed_server_commonNames = \"client, wide\"\n",
        );
        assert_eq!(tls.allowed_server_names, ["client", "wide"]);
        let tls = load(
            "allowed_server_commonNames = \"any\"\n",
            "allowed_server_commonNames = \"client\"\nmaster_allowed_server_commonNames = \"master\"\n",
        );
        assert_eq!(tls.allowed_server_names, ["master"]);
        assert!(tls.allowed_server_wildcard_domain.is_empty());
        // An empty spelling falls through, as firstConfigString skips "".
        let tls = load(
            "allowed_server_commonNames = \"any\"\n",
            "master_allowed_server_commonNames = \"\"\n",
        );
        assert_eq!(tls.allowed_server_names, ["any"]);
    }

    #[test]
    fn server_identity_needs_both_halves_and_the_ca() {
        let (_dir, ca, cert, key, _client) = files();
        assert!(
            security("", &[])
                .grpc_server_tls("grpc.vector")
                .unwrap()
                .is_none()
        );
        let tls = security(
            &format!("[grpc]\nca = {ca:?}\n[grpc.vector]\ncert = {cert:?}\nkey = {key:?}\n"),
            &[],
        )
        .grpc_server_tls("grpc.vector")
        .unwrap()
        .unwrap();
        assert_eq!(
            tls,
            GrpcServerTls {
                cert_path: cert.clone(),
                key_path: key.clone(),
                ca_path: ca.clone(),
                allowed_common_names: Vec::new(),
                allowed_wildcard_domain: String::new(),
            }
        );
        let tls = security(
            &format!(
                "[grpc]\nca = {ca:?}\nallowed_wildcard_domain = \".internal\"\n[grpc.vector]\ncert = {cert:?}\nkey = {key:?}\nallowed_commonNames = \"gateway, s3 ,\"\n"
            ),
            &[],
        )
        .grpc_server_tls("grpc.vector")
        .unwrap()
        .unwrap();
        assert_eq!(tls.allowed_common_names, ["gateway", "s3"]);
        assert_eq!(tls.allowed_wildcard_domain, ".internal");
        for broken in [
            format!("[grpc.vector]\ncert = {cert:?}\nkey = {key:?}\n"),
            format!("[grpc]\nca = {ca:?}\n[grpc.vector]\nkey = {key:?}\n"),
            format!("[grpc]\nca = {ca:?}\n[grpc.vector]\nallowed_commonNames = \"s3\"\n"),
        ] {
            assert!(
                security(&broken, &[])
                    .grpc_server_tls("grpc.vector")
                    .is_err(),
                "{broken}"
            );
        }
    }

    #[test]
    fn the_file_is_searched_where_weed_looks() {
        let found = candidates(Some(Path::new("/cwd")), Some(Path::new("/home/u")));
        assert_eq!(
            found,
            [
                "/cwd/security.toml",
                "/home/u/.seaweedfs/security.toml",
                "/usr/local/etc/seaweedfs/security.toml",
                "/etc/seaweedfs/security.toml"
            ]
            .map(PathBuf::from)
        );
    }

    #[test]
    fn an_explicit_file_wins() {
        let dir = tempfile::tempdir().unwrap();
        let explicit = dir.path().join("other.toml");
        std::fs::write(&explicit, "").unwrap();
        let loaded = Security::load(Some(&explicit)).unwrap();
        assert_eq!(loaded.path(), Some(explicit.as_path()));
    }
}
