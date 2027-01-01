//! What weed clients take from `security.toml`: the credentials for the filer's
//! gRPC and the volume servers' HTTPS, and the keys that sign volume reads and
//! metadata subscriptions.

use std::collections::HashMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;

use crate::tls::{GrpcTls, HttpsTls};
use crate::transport::HttpTransport;

const FILE_NAME: &str = "security.toml";

/// An HS256 key and how long its tokens are good for.
#[derive(Clone)]
pub struct SigningKey {
    key: ring::hmac::Key,
    /// 0 makes tokens that do not expire.
    expires_after_seconds: u64,
}

impl SigningKey {
    pub fn new(key: &[u8], expires_after_seconds: u64) -> Self {
        Self {
            key: ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key),
            expires_after_seconds,
        }
    }

    /// The token a volume server asks of a read of `file_id`. It is for the id
    /// without the `_<delta>` that one of several assigned together has.
    pub fn sign_file_id(&self, file_id: &str) -> String {
        let file_id = file_id.split_once('_').map_or(file_id, |(base, _)| base);
        self.sign(&format!(r#""fid":"{file_id}""#))
    }

    fn sign(&self, claims: &str) -> String {
        let mut claims = claims.to_string();
        if self.expires_after_seconds > 0 {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            if !claims.is_empty() {
                claims.push(',');
            }
            claims.push_str(&format!(r#""exp":{}"#, now + self.expires_after_seconds));
        }
        let signed = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(r#"{"alg":"HS256","typ":"JWT"}"#),
            URL_SAFE_NO_PAD.encode(format!("{{{claims}}}"))
        );
        let signature = ring::hmac::sign(&self.key, signed.as_bytes());
        format!("{signed}.{}", URL_SAFE_NO_PAD.encode(signature))
    }
}

/// The default is a cluster without a `security.toml`.
#[derive(Clone, Default)]
pub struct Security {
    /// `grpc.client`; `None` is plaintext.
    pub grpc_tls: Option<GrpcTls>,
    /// `https.client`; `None` is plaintext.
    pub https_tls: Option<HttpsTls>,
    /// `jwt.signing.read`
    pub read_key: Option<SigningKey>,
    /// `jwt.filer_signing`, set only if the filers ask for it on a subscription,
    /// which `jwt.filer_signing.subscribe` tells.
    pub subscribe_key: Option<SigningKey>,
}

impl std::fmt::Debug for Security {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Security")
            .field("grpc_tls", &self.grpc_tls)
            .field("https_tls", &self.https_tls)
            .field("read_key", &self.read_key.is_some())
            .field("subscribe_key", &self.subscribe_key.is_some())
            .finish()
    }
}

impl Security {
    /// Read `security.toml` where weed looks for it, with `WEED_*` variables over
    /// it. No file is fine. One that cannot be read is an error: going on without
    /// it would be in plaintext.
    pub fn load() -> Result<Self> {
        let env = std::env::vars_os()
            .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
            .collect();
        let current_dir = std::env::current_dir().ok();
        let home = std::env::var_os("HOME").map(PathBuf::from);
        let path = find(&candidates(current_dir.as_deref(), home.as_deref()))?;
        let security = Self::read(path.as_deref(), env)?;
        if let Some(path) = path {
            log::info!("security settings from {}", path.display());
        }
        Ok(security)
    }

    fn read(path: Option<&Path>, env: HashMap<String, String>) -> Result<Self> {
        let table = match path {
            // The parser's own message can quote a key.
            Some(path) => std::fs::read_to_string(path)
                .with_context(|| format!("reading {}", path.display()))?
                .parse::<toml::Table>()
                .map_err(|_| anyhow::anyhow!("{} is not valid TOML", path.display()))?,
            None => toml::Table::new(),
        };
        let settings = Settings { table, env };
        if settings.get("fips.mode").is_some_and(|mode| mode != "off") {
            log::warn!("fips.mode is set, but the TLS of this mount is not a FIPS module");
        }
        Ok(Self {
            grpc_tls: settings.grpc_tls()?,
            https_tls: settings.https_tls()?,
            read_key: settings.signing_key("jwt.signing.read")?,
            subscribe_key: match settings.text("jwt.filer_signing.subscribe.key")? {
                Some(_) => settings.signing_key("jwt.filer_signing")?,
                None => None,
            },
        })
    }

    /// The HTTP transport to the volume servers.
    pub fn transport(&self) -> Result<HttpTransport> {
        match &self.https_tls {
            Some(tls) => HttpTransport::with_tls(tls),
            None => Ok(HttpTransport::new()),
        }
    }

    /// The token that gives a metadata subscription its full view.
    pub(crate) fn subscribe_token(&self) -> Option<String> {
        self.subscribe_key.as_ref().map(|key| key.sign(""))
    }
}

fn candidates(current_dir: Option<&Path>, home: Option<&Path>) -> Vec<PathBuf> {
    current_dir
        .map(Path::to_path_buf)
        .into_iter()
        .chain(home.map(|home| home.join(".seaweedfs")))
        .chain(["/usr/local/etc/seaweedfs", "/etc/seaweedfs"].map(PathBuf::from))
        .map(|dir| dir.join(FILE_NAME))
        .collect()
}

/// The first candidate there is. One that cannot be looked at is an error rather
/// than passed over.
fn find(candidates: &[PathBuf]) -> Result<Option<PathBuf>> {
    for path in candidates {
        match std::fs::metadata(path) {
            Ok(meta) if meta.is_file() => return Ok(Some(path.clone())),
            Ok(_) => bail!("{} is not a file", path.display()),
            Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {}
            Err(e) => return Err(e).with_context(|| path.display().to_string()),
        }
    }
    Ok(None)
}

struct Settings {
    table: toml::Table,
    env: HashMap<String, String>,
}

impl Settings {
    /// A dotted key, from its `WEED_` variable or else the file. Empty is unset,
    /// and case does not matter, as for viper.
    fn get(&self, key: &str) -> Option<String> {
        self.in_env(key)
            .cloned()
            .or_else(|| match self.in_file(key)? {
                toml::Value::String(s) => Some(s.clone()).filter(|s| !s.is_empty()),
                toml::Value::Table(_) => None,
                other => Some(other.to_string()),
            })
    }

    fn in_env(&self, key: &str) -> Option<&String> {
        let name = format!("WEED_{}", key.to_uppercase().replace('.', "_"));
        self.env.get(&name).filter(|v| !v.is_empty())
    }

    fn in_file(&self, key: &str) -> Option<&toml::Value> {
        fn entry<'t>(table: &'t toml::Table, key: &str) -> Option<&'t toml::Value> {
            table
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(key))
                .map(|(_, value)| value)
        }
        let mut parts = key.split('.');
        let mut value = entry(&self.table, parts.next()?)?;
        for part in parts {
            value = entry(value.as_table()?, part)?;
        }
        Some(value)
    }

    /// `get` for a setting whose value has to be one text. An array or a table
    /// is an error, not another text or nothing.
    fn text(&self, key: &str) -> Result<Option<String>> {
        if self.in_env(key).is_none() {
            for parent in key.match_indices('.').map(|(i, _)| &key[..i]) {
                if self.in_file(parent).is_some_and(|v| !v.is_table()) {
                    bail!("{parent} in {FILE_NAME} has to be a table");
                }
            }
            if self
                .in_file(key)
                .is_some_and(|v| v.is_array() || v.is_table())
            {
                bail!("{key} in {FILE_NAME} has to be text");
            }
        }
        Ok(self.get(key))
    }

    /// The entries of comma separated text or an array of it, trimmed, without
    /// empty ones.
    fn list(&self, key: &str) -> Result<Vec<String>> {
        let array = self.in_file(key).and_then(|v| v.as_array());
        let text = match array.filter(|_| self.in_env(key).is_none()) {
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
            .map(|name| name.trim().to_string())
            .filter(|name| !name.is_empty())
            .collect())
    }

    fn get_bool(&self, key: &str) -> bool {
        self.get(key)
            .is_some_and(|v| matches!(v.as_str(), "1" | "t" | "T" | "TRUE" | "true" | "True"))
    }

    fn pair(&self, cert: &str, key: &str) -> Result<Option<(PathBuf, PathBuf)>> {
        match (self.get(cert), self.get(key)) {
            (Some(cert), Some(key)) => Ok(Some((cert.into(), key.into()))),
            (None, None) => Ok(None),
            _ => bail!("{cert} and {key} must both be set"),
        }
    }

    fn signing_key(&self, section: &str) -> Result<Option<SigningKey>> {
        let Some(key) = self.text(&format!("{section}.key"))? else {
            return Ok(None);
        };
        let expires = self
            .get(&format!("{section}.expires_after_seconds"))
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        Ok(Some(SigningKey::new(key.as_bytes(), expires)))
    }

    fn grpc_tls(&self) -> Result<Option<GrpcTls>> {
        let pair = match self.pair("grpc.client.client_cert", "grpc.client.client_key")? {
            Some(pair) => Some(pair),
            None => self.pair("grpc.client.cert", "grpc.client.key")?,
        };
        let Some((cert, key)) = pair else {
            return Ok(None);
        };
        let ca = self
            .get("grpc.ca")
            .context("grpc.client cert and key are set but grpc.ca is not")?;
        let mut allowed_names = self.list("grpc.client.allowed_server_commonNames")?;
        if allowed_names.is_empty() {
            allowed_names = self.list("grpc.allowed_server_commonNames")?;
        }
        let allowed_wildcard_domain =
            match self.text("grpc.client.allowed_server_wildcard_domain")? {
                Some(domain) => domain,
                None => self
                    .text("grpc.allowed_server_wildcard_domain")?
                    .unwrap_or_default(),
            };
        if allowed_names.is_empty() && allowed_wildcard_domain.is_empty() {
            if let Some(key) = self.per_target_allowlist() {
                bail!("{key} is set, but a mount has one allowlist for every server: set grpc.client.allowed_server_commonNames");
            }
        }
        let tls = GrpcTls {
            ca: ca.into(),
            cert,
            key,
            verify_host: self.get_bool("grpc.client.verify_server_host")
                || self.get_bool("grpc.verify_server_host"),
            allowed_names,
            allowed_wildcard_domain,
        };
        tls.client_config()?;
        Ok(Some(tls))
    }

    /// A `grpc.client.<target>_allowed_server_*` that is set. Nothing applies it
    /// here, and passing it over would let any server in, so weed refuses it too.
    fn per_target_allowlist(&self) -> Option<String> {
        let section = |table: &toml::Table, key: &str| {
            let found = table
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(key));
            found.and_then(|(_, value)| value.as_table().cloned())
        };
        let client = section(&self.table, "grpc").and_then(|grpc| section(&grpc, "client"));
        let in_file = client.iter().flat_map(|client| client.keys().cloned());
        let in_env = self
            .env
            .keys()
            .filter_map(|name| name.strip_prefix("WEED_GRPC_CLIENT_").map(str::to_string));
        in_file
            .chain(in_env)
            .map(|name| format!("grpc.client.{}", name.to_lowercase()))
            .filter(|key| {
                key.ends_with("_allowed_server_commonnames")
                    || key.ends_with("_allowed_server_wildcard_domain")
            })
            .find(|key| self.get(key).is_some())
    }

    fn https_tls(&self) -> Result<Option<HttpsTls>> {
        if !self.get_bool("https.client.enabled") {
            return Ok(None);
        }
        let tls = HttpsTls {
            ca: self.get("https.client.ca").map(PathBuf::from),
            identity: self.pair("https.client.cert", "https.client.key")?,
            insecure_skip_verify: self.get_bool("https.client.insecure_skip_verify"),
        };
        tls.client_config().context("https.client")?;
        Ok(Some(tls))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CERTS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/tls");

    fn read(content: &str, env: &[(&str, &str)]) -> Result<Security> {
        let table = content.replace("$CERTS", CERTS).parse().unwrap();
        let env = env.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        let settings = Settings {
            table,
            env: env.collect(),
        };
        Ok(Security {
            grpc_tls: settings.grpc_tls()?,
            https_tls: settings.https_tls()?,
            read_key: settings.signing_key("jwt.signing.read")?,
            subscribe_key: None,
        })
    }

    #[test]
    fn nothing_set_is_plaintext() {
        // As weed scaffold writes it: every key there and empty.
        let s = read(
            "[grpc]\nca = \"\"\n[grpc.client]\ncert = \"\"\nkey = \"\"\n\
             [https.client]\nenabled = false\nca = \"\"\n[jwt.signing.read]\nkey = \"\"\n",
            &[],
        )
        .unwrap();
        assert!(s.grpc_tls.is_none() && s.https_tls.is_none() && s.read_key.is_none());
    }

    #[test]
    fn reads_the_client_sections() {
        let s = read(
            "[grpc]\nCA = \"$CERTS/ca.pem\"\nallowed_server_commonNames = \"a\"\n\
             [grpc.client]\ncert = \"$CERTS/cert.pem\"\nkey = \"$CERTS/key.pem\"\n\
             allowed_server_commonNames = \"b, c\"\nverify_server_host = true\n\
             [https.client]\nenabled = true\nca = \"$CERTS/ca.pem\"\n",
            &[("WEED_JWT_SIGNING_READ_KEY", "from the environment")],
        )
        .unwrap();
        let grpc = s.grpc_tls.unwrap();
        assert_eq!(grpc.allowed_names, ["b", "c"]);
        assert!(grpc.verify_host);
        let https = s.https_tls.unwrap();
        assert!(https.ca.is_some() && https.identity.is_none());
        assert!(s.read_key.is_some());
    }

    #[test]
    fn an_allowlist_that_nothing_applies_is_an_error() {
        let client = "[grpc]\nca = \"$CERTS/ca.pem\"\n[grpc.client]\n\
                      cert = \"$CERTS/cert.pem\"\nkey = \"$CERTS/key.pem\"\n";
        let in_file = format!("{client}filer_allowed_server_commonNames = \"a\"\n");
        let in_env = [("WEED_GRPC_CLIENT_FILER_ALLOWED_SERVER_COMMONNAMES", "a")];
        assert!(read(client, &[]).is_ok());
        assert!(read(&in_file, &[]).is_err());
        assert!(read(client, &in_env).is_err());
        assert!(read(
            &format!("{in_file}allowed_server_commonNames = \"b\"\n"),
            &[]
        )
        .is_ok());
        assert!(read(
            &format!("{in_file}allowed_server_commonNames = \", \"\n"),
            &[]
        )
        .is_err());
    }

    #[test]
    fn allowed_names_can_be_an_array_and_other_settings_cannot() {
        let client = "[grpc]\nca = \"$CERTS/ca.pem\"\n[grpc.client]\n\
                      cert = \"$CERTS/cert.pem\"\nkey = \"$CERTS/key.pem\"\n";
        let array = format!("{client}allowed_server_commonNames = [\"a\", \" b, c\"]\n");
        let grpc = read(&array, &[]).unwrap().grpc_tls.unwrap();
        assert_eq!(grpc.allowed_names, ["a", "b", "c"]);

        for (content, name) in [
            (
                format!("{client}allowed_server_commonNames = [[\"secret\"]]\n"),
                "grpc.client.allowed_server_commonNames",
            ),
            (
                format!("{client}allowed_server_wildcard_domain = [\"secret\"]\n"),
                "grpc.client.allowed_server_wildcard_domain",
            ),
            (
                "[jwt.signing.read]\nkey = [\"secret\"]\n".to_string(),
                "jwt.signing.read.key",
            ),
            (
                "[jwt.signing]\nread = \"secret\"\n".to_string(),
                "jwt.signing.read",
            ),
        ] {
            let error = read(&content, &[]).err().unwrap().to_string();
            assert!(
                error.starts_with(name) && !error.contains("secret"),
                "{error}"
            );
        }
        let env = [("WEED_JWT_SIGNING_READ_KEY", "other")];
        assert!(read("[jwt.signing.read]\nkey = [\"secret\"]\n", &env).is_ok());
    }

    #[test]
    fn half_a_configuration_is_an_error() {
        for content in [
            "[grpc.client]\ncert = \"$CERTS/cert.pem\"\n",
            "[grpc.client]\ncert = \"$CERTS/cert.pem\"\nkey = \"$CERTS/key.pem\"\n",
            "[grpc]\nca = \"$CERTS/none.pem\"\n[grpc.client]\ncert = \"$CERTS/cert.pem\"\nkey = \"$CERTS/key.pem\"\n",
            "[https.client]\nenabled = true\nca = \"$CERTS/none.pem\"\n",
        ] {
            assert!(read(content, &[]).is_err(), "{content}");
        }
    }

    #[test]
    fn a_file_that_cannot_be_read_is_not_passed_over() {
        let dir = std::env::temp_dir().join(format!("sw-security-{}", std::process::id()));
        let path = dir.join(FILE_NAME);
        std::fs::create_dir_all(&path).unwrap();
        let found = find(&[dir.join("none").join(FILE_NAME), path.clone()]);
        std::fs::remove_dir(&path).unwrap();
        std::fs::write(&path, "[jwt.signing.read]\nkey = secret\n").unwrap();
        let error = Security::read(Some(&path), HashMap::new()).unwrap_err();
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(found.is_err());
        assert!(!format!("{error:#}").contains("secret"), "{error:#}");
    }

    #[test]
    fn tokens_are_hs256() {
        // From golang-jwt with the same key and claims.
        assert_eq!(
            SigningKey::new(b"key", 0).sign_file_id("3,01637037d6"),
            "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJmaWQiOiIzLDAxNjM3MDM3ZDYifQ.VpefCooKHji0WmiqpKBm3MSLOop0Bp1YnXF-9y_iCNw"
        );
        assert_eq!(
            SigningKey::new(b"key", 0).sign_file_id("3,01637037d6_1"),
            SigningKey::new(b"key", 0).sign_file_id("3,01637037d6"),
        );
        let token = SigningKey::new(b"key", 10).sign("");
        let claims = URL_SAFE_NO_PAD
            .decode(token.split('.').nth(1).unwrap())
            .unwrap();
        assert!(claims.starts_with(br#"{"exp":"#), "{claims:?}");
    }
}
