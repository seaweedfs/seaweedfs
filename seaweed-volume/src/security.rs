//! Security: JWT validation and IP whitelist checking.
//!
//! Matches Go's security/guard.go and security/jwt.go.
//! - Guard: combines whitelist IP checking with JWT token validation
//! - JWT: HS256 HMAC signing with file-id claims

pub mod health_check_access;
pub mod tls;

use std::collections::HashSet;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::time::{SystemTime, UNIX_EPOCH};

use jsonwebtoken::errors::ErrorKind;
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation, decode, encode};
use seaweed_common::fips::FipsMode;
use seaweed_common::jwt_keys;
use serde::{Deserialize, Serialize};

// ============================================================================
// JWT Claims
// ============================================================================

/// Claims for volume server file access tokens.
/// Matches Go's `SeaweedFileIdClaims`.
#[derive(Debug, Serialize, Deserialize)]
pub struct FileIdClaims {
    /// First file ID this token grants access to (e.g., "3,01637037d6").
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fid: Option<String>,

    /// How many file ids the token holds for: `fid`, and `fid_1` up to
    /// `fid_<cnt-1>`. Signers of older versions leave it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cnt: Option<u64>,

    /// Allows storing `fid` as a chunk manifest. The volume server reads and
    /// deletes the file ids a manifest lists on its own authority.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cm: bool,

    /// Expiration time (Unix timestamp), possibly fractional.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exp: Option<serde_json::Number>,

    /// Not before (Unix timestamp), possibly fractional.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nbf: Option<serde_json::Number>,
}

/// Mirrors Go's `SeaweedFileIdClaims.Covers`: without a `cnt` a token holds for
/// as many file ids as a master hands out at once.
fn covers(fid: &str, cnt: Option<u64>, file_id: &str) -> bool {
    let limit = match cnt {
        None | Some(0) => MAX_ASSIGN_COUNT,
        Some(cnt) => cnt,
    };
    split_delta(file_id).is_some_and(|(base, delta)| base == fid && delta < limit)
}

const MAX_ASSIGN_COUNT: u64 = u32::MAX as u64;

/// Cuts the `_<delta>` off a file id, as `parse_needle_id_cookie` does.
fn split_delta(file_id: &str) -> Option<(&str, u64)> {
    match file_id.rfind('_') {
        Some(sep) if sep > 0 => match &file_id[sep + 1..] {
            "" => Some((&file_id[..sep], 0)),
            delta => Some((&file_id[..sep], delta.parse().ok()?)),
        },
        _ => Some((file_id, 0)),
    }
}

/// Signing key wrapper (empty = security disabled).
#[derive(Clone)]
pub struct SigningKey(pub Vec<u8>);

impl SigningKey {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn from_string(s: &str) -> Self {
        SigningKey(s.as_bytes().to_vec())
    }
}

/// Generate a JWT token for file access. For a file id with a `_<delta>` it also
/// holds for the file ids of the assignment before that one.
pub fn gen_jwt(
    signing_key: &SigningKey,
    expires_after_sec: i64,
    file_id: &str,
) -> Result<String, JwtError> {
    sign_file_id_claims(signing_key, expires_after_sec, file_id, false)
}

/// Generate a JWT for storing `file_id` as a chunk manifest. Mirrors Go's
/// `security.GenJwtForChunkManifest`.
pub fn gen_chunk_manifest_jwt(
    signing_key: &SigningKey,
    expires_after_sec: i64,
    file_id: &str,
) -> Result<String, JwtError> {
    sign_file_id_claims(signing_key, expires_after_sec, file_id, true)
}

fn sign_file_id_claims(
    signing_key: &SigningKey,
    expires_after_sec: i64,
    file_id: &str,
    cm: bool,
) -> Result<String, JwtError> {
    if signing_key.is_empty() {
        return Err(JwtError::NoSigningKey);
    }

    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let (fid, cnt) = match split_delta(file_id) {
        Some((base, delta)) if delta < MAX_ASSIGN_COUNT => (base, delta + 1),
        _ => (file_id, 1),
    };
    let claims = FileIdClaims {
        fid: Some(fid.to_string()),
        cnt: Some(cnt),
        cm,
        exp: if expires_after_sec > 0 {
            Some((now + expires_after_sec as u64).into())
        } else {
            None
        },
        nbf: None,
    };

    let token = encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(&signing_key.0),
    )?;

    Ok(token)
}

/// Any HMAC algorithm and any audience, as the Go server accepts. The times are
/// left to `check_times`: the library compares them another way than Go.
fn hmac_validation() -> Validation {
    let mut validation = Validation::new(Algorithm::HS256);
    validation.algorithms = vec![Algorithm::HS256, Algorithm::HS384, Algorithm::HS512];
    validation.validate_aud = false;
    validation.validate_exp = false;
    // Go does not require exp either
    validation.required_spec_claims.clear();
    validation
}

/// Checks exp and nbf when they are present, with no leeway. Like Go, it cuts
/// them to whole seconds and compares them with the exact time.
fn check_times(exp: Option<f64>, nbf: Option<f64>, now: f64) -> Result<(), JwtError> {
    if exp.is_some_and(|exp| now >= exp.floor()) {
        return Err(JwtError::Jwt(ErrorKind::ExpiredSignature.into()));
    }
    if nbf.is_some_and(|nbf| now < nbf.floor()) {
        return Err(JwtError::Jwt(ErrorKind::ImmatureSignature.into()));
    }
    Ok(())
}

fn unix_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

/// Decode and validate a JWT token.
/// A token whose signature does not match `signing_key` is checked against
/// each non-empty `previous_keys` entry, like Go's `security.DecodeJwt`.
pub fn decode_jwt(
    signing_key: &SigningKey,
    token: &str,
    previous_keys: &[&SigningKey],
) -> Result<FileIdClaims, JwtError> {
    if signing_key.is_empty() {
        return Err(JwtError::NoSigningKey);
    }

    let validation = hmac_validation();
    let mut result = decode::<FileIdClaims>(
        token,
        &DecodingKey::from_secret(&signing_key.0),
        &validation,
    );
    for previous in previous_keys {
        let bad_signature = matches!(&result, Err(e)
            if matches!(e.kind(), ErrorKind::InvalidSignature));
        if !bad_signature {
            break;
        }
        if previous.is_empty() || previous.0 == signing_key.0 {
            continue;
        }
        result = decode::<FileIdClaims>(token, &DecodingKey::from_secret(&previous.0), &validation);
    }

    let claims = result?.claims;
    let seconds = |time: &Option<serde_json::Number>| time.as_ref().and_then(|t| t.as_f64());
    check_times(seconds(&claims.exp), seconds(&claims.nbf), unix_now())?;
    Ok(claims)
}

/// Reports a signed, fid-bound write token whose only failure is expiry. It
/// never authorizes a request. Mirrors Go's `security.IsExpiredVolumeJwt`.
pub fn is_expired_volume_jwt(
    signing_key: &SigningKey,
    token: &str,
    expected_fid: &str,
    previous_keys: &[&SigningKey],
) -> bool {
    match decode_jwt(signing_key, token, previous_keys) {
        Err(JwtError::Jwt(e)) if matches!(e.kind(), ErrorKind::ExpiredSignature) => {}
        _ => return false,
    }

    #[derive(Deserialize)]
    struct ExpiredClaims {
        fid: Option<String>,
        cnt: Option<u64>,
        iat: Option<f64>,
        nbf: Option<f64>,
    }
    let validation = hmac_validation();
    let Some(data) = std::iter::once(signing_key)
        .chain(previous_keys.iter().copied())
        .filter(|key| !key.is_empty())
        .find_map(|key| {
            decode::<ExpiredClaims>(token, &DecodingKey::from_secret(&key.0), &validation).ok()
        })
    else {
        return false;
    };
    let now = unix_now();
    data.claims
        .fid
        .is_some_and(|fid| covers(&fid, data.claims.cnt, expected_fid))
        && check_times(None, data.claims.nbf, now).is_ok()
        && data.claims.iat.is_none_or(|iat| iat.floor() <= now)
}

// ============================================================================
// Guard
// ============================================================================

/// Security guard: IP whitelist + JWT token validation.
pub struct Guard {
    whitelist_ips: HashSet<String>,
    whitelist_cidrs: Vec<(IpAddr, u8)>, // (network, prefix_len)
    /// No whitelist was given, which admits every host.
    is_empty_whitelist: bool,
    pub signing_key: SigningKey,
    pub expires_after_sec: i64,
    pub read_signing_key: SigningKey,
    pub read_expires_after_sec: i64,
    /// Accepted when verifying, never used to sign.
    pub previous_signing_key: SigningKey,
    pub previous_read_signing_key: SigningKey,
    /// Combined flag: true when whitelist is non-empty OR signing key is present.
    /// Matches Go's `isWriteActive = !isEmptyWhiteList || len(SigningKey) != 0`.
    is_write_active: bool,
}

/// Go's `usablePreviousKey`: under strict mode, a previous key shorter than 14
/// characters is dropped with an error naming it (`name`), and the reload goes
/// ahead without it.
fn usable_previous_key(mode: FipsMode, name: &str, key: SigningKey) -> SigningKey {
    if jwt_keys::is_short(mode, &key.0) {
        tracing::error!(
            "JWT reload: ignoring the {}, which is shorter than the {} characters FIPS 140 needs for HMAC keys; the new keys are in effect",
            name,
            jwt_keys::MIN_HMAC_KEY_BYTES
        );
        return SigningKey(vec![]);
    }
    key
}

impl Guard {
    pub fn new(
        whitelist: &[String],
        signing_key: SigningKey,
        expires_after_sec: i64,
        read_signing_key: SigningKey,
        read_expires_after_sec: i64,
    ) -> Self {
        let mut guard = Guard {
            whitelist_ips: HashSet::new(),
            whitelist_cidrs: Vec::new(),
            is_empty_whitelist: true,
            signing_key,
            expires_after_sec,
            read_signing_key,
            read_expires_after_sec,
            previous_signing_key: SigningKey(vec![]),
            previous_read_signing_key: SigningKey(vec![]),
            is_write_active: false,
        };
        guard.update_whitelist(whitelist);
        guard
    }

    /// Replace the IP whitelist. Without entries it admits every host. Entries of
    /// which none is valid keep the one in effect, or admit no host when there is
    /// none. Mirrors Go's `Guard.UpdateWhiteList`.
    pub fn update_whitelist(&mut self, entries: &[String]) {
        let former_ips = std::mem::take(&mut self.whitelist_ips);
        let former_cidrs = std::mem::take(&mut self.whitelist_cidrs);

        for entry in entries {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            if entry.contains('/') {
                // CIDR range
                if let Some((ip, prefix)) = parse_cidr(entry)
                    && prefix <= if ip.is_ipv4() { 32 } else { 128 }
                {
                    self.whitelist_cidrs.push((ip, prefix));
                } else {
                    tracing::error!("Parse CIDR {} in whitelist failed", entry);
                }
            } else if let Some(ip) = canonical_ip(entry) {
                self.whitelist_ips.insert(ip);
            } else {
                tracing::error!("Parse IP address {} in whitelist failed", entry);
            }
        }

        if !entries.is_empty() && self.whitelist_ips.is_empty() && self.whitelist_cidrs.is_empty() {
            if !self.is_empty_whitelist {
                tracing::error!(
                    "no valid entry in the new whitelist {:?}, keeping the one in effect",
                    entries
                );
                self.whitelist_ips = former_ips;
                self.whitelist_cidrs = former_cidrs;
                return;
            }
            tracing::error!(
                "no valid entry in the whitelist {:?}, no host is admitted",
                entries
            );
        }
        self.is_empty_whitelist = entries.is_empty();

        // Match Go: isWriteActive = !isEmptyWhiteList || len(SigningKey) != 0
        self.is_write_active = !self.is_empty_whitelist || !self.signing_key.is_empty();
    }

    /// Refresh the JWT signing keys and their expirations in place so operators
    /// can rotate keys via SIGHUP without restarting the process. Mirrors Go's
    /// `Guard::UpdateSigningKeys`: it swaps the fields and recomputes
    /// `is_write_active`. Under `fips.mode = strict`, a new write or read key
    /// shorter than 14 characters keeps the keys as they were, logs an error and
    /// returns false; a short previous key is dropped with an error and the
    /// other keys take effect.
    pub fn update_signing_keys(
        &mut self,
        signing_key: SigningKey,
        expires_after_sec: i64,
        read_signing_key: SigningKey,
        read_expires_after_sec: i64,
        previous_signing_key: SigningKey,
        previous_read_signing_key: SigningKey,
    ) -> bool {
        self.update_signing_keys_in_mode(
            seaweed_common::fips::process_mode(),
            signing_key,
            expires_after_sec,
            read_signing_key,
            read_expires_after_sec,
            previous_signing_key,
            previous_read_signing_key,
        )
    }

    /// [`Guard::update_signing_keys`] for the FIPS mode `mode`.
    #[allow(clippy::too_many_arguments)]
    fn update_signing_keys_in_mode(
        &mut self,
        mode: FipsMode,
        signing_key: SigningKey,
        expires_after_sec: i64,
        read_signing_key: SigningKey,
        read_expires_after_sec: i64,
        previous_signing_key: SigningKey,
        previous_read_signing_key: SigningKey,
    ) -> bool {
        let current: [(&str, &[u8]); 2] = [
            ("signing key", &signing_key.0),
            ("read signing key", &read_signing_key.0),
        ];
        if let Some(short) = jwt_keys::short_keys(mode, &current) {
            tracing::error!("JWT reload: keeping the keys in effect, because {}", short);
            return false;
        }
        let previous_signing_key =
            usable_previous_key(mode, "previous signing key", previous_signing_key);
        let previous_read_signing_key =
            usable_previous_key(mode, "previous read signing key", previous_read_signing_key);
        self.signing_key = signing_key;
        self.expires_after_sec = expires_after_sec;
        self.read_signing_key = read_signing_key;
        self.read_expires_after_sec = read_expires_after_sec;
        self.previous_signing_key = previous_signing_key;
        self.previous_read_signing_key = previous_read_signing_key;

        self.is_write_active = !self.is_empty_whitelist || !self.signing_key.is_empty();
        true
    }

    pub fn has_whitelist(&self) -> bool {
        !self.is_empty_whitelist
    }

    /// An error when the whitelist has entries and none of them is valid. The
    /// server does not start with one. Mirrors Go's `Guard.CheckWhiteList`.
    pub fn check_whitelist_entries(&self) -> Result<(), String> {
        if self.is_empty_whitelist
            || !self.whitelist_ips.is_empty()
            || !self.whitelist_cidrs.is_empty()
        {
            return Ok(());
        }
        Err("--whiteList and guard.white_list in security.toml have no valid entry; fix them, or leave both empty to admit every host".to_string())
    }

    /// Whether any write-side control is configured: a non-empty whitelist or a
    /// signing key. Mirrors Go's non-nil `guard` -- when this is false, every
    /// caller is allowed and admin RPCs need not carry peer info.
    pub fn is_write_active(&self) -> bool {
        self.is_write_active
    }

    /// Check if a host, an address without a port as in `remote_host`, is in the
    /// whitelist. Returns true if write security is inactive (no whitelist and no signing key),
    /// if the whitelist is empty, or if the IP matches.
    pub fn check_whitelist(&self, host: &str) -> bool {
        if !self.is_write_active {
            return true;
        }
        if self.is_empty_whitelist {
            return true;
        }

        // Check exact match
        if self.whitelist_ips.contains(host) {
            return true;
        }

        // Check CIDR ranges
        if let Ok(ip) = host.parse::<IpAddr>() {
            for &(ref network, prefix_len) in &self.whitelist_cidrs {
                if ip_in_cidr(&ip, network, prefix_len) {
                    return true;
                }
            }
        }

        false
    }

    /// The write (or read) signing key and the previous key still accepted for
    /// it. Mirrors Go's `Guard.VerificationKeys`.
    pub fn verification_keys(&self, is_write: bool) -> (&SigningKey, &SigningKey) {
        if is_write {
            (&self.signing_key, &self.previous_signing_key)
        } else {
            (&self.read_signing_key, &self.previous_read_signing_key)
        }
    }

    /// Check if a read signing key is configured.
    pub fn has_read_signing_key(&self) -> bool {
        !self.read_signing_key.is_empty()
    }

    /// Validate a request's JWT token.
    /// `is_write` determines which signing key to use.
    /// Returns Ok(()) if valid, or if security is disabled.
    pub fn check_jwt(&self, token: Option<&str>, is_write: bool) -> Result<(), JwtError> {
        let (key, previous) = self.verification_keys(is_write);

        if key.is_empty() {
            return Ok(()); // Security disabled for this operation type
        }

        let token = token.ok_or(JwtError::MissingToken)?;
        decode_jwt(key, token, &[previous])?;
        Ok(())
    }

    /// Check JWT and validate the file ID claim matches. Returns whether the
    /// JWT also allows storing the file as a chunk manifest.
    pub fn check_jwt_for_file(
        &self,
        token: Option<&str>,
        expected_fid: &str,
        is_write: bool,
    ) -> Result<bool, JwtError> {
        let (key, previous) = self.verification_keys(is_write);

        if key.is_empty() {
            return Ok(true);
        }

        let token = token.ok_or(JwtError::MissingToken)?;
        let claims = decode_jwt(key, token, &[previous])?;

        match claims.fid {
            None => {
                return Err(JwtError::MissingFileIdClaim);
            }
            Some(ref fid) if !covers(fid, claims.cnt, expected_fid) => {
                return Err(JwtError::FileIdMismatch {
                    expected: expected_fid.to_string(),
                    got: fid.to_string(),
                });
            }
            _ => {}
        }

        Ok(claims.cm)
    }
}

// ============================================================================
// Helpers
// ============================================================================

/// The host of a peer, spelled like Go's `net.TCPAddr` does: an IPv4-mapped
/// address as IPv4, and a zone by the name of its interface.
pub fn remote_host(addr: &SocketAddr) -> String {
    let ip = addr.ip().to_canonical();
    match addr {
        SocketAddr::V6(v6) if v6.scope_id() != 0 && ip.is_ipv6() => {
            format!("{ip}%{}", zone_name(v6.scope_id()))
        }
        _ => ip.to_string(),
    }
}

fn zone_name(scope_id: u32) -> String {
    #[cfg(unix)]
    {
        let mut name = [0 as libc::c_char; libc::IF_NAMESIZE];
        // SAFETY: name has the IF_NAMESIZE bytes that the call may write, and it
        // is terminated when the call succeeds.
        unsafe {
            if !libc::if_indextoname(scope_id, name.as_mut_ptr()).is_null() {
                return std::ffi::CStr::from_ptr(name.as_ptr())
                    .to_string_lossy()
                    .into_owned();
            }
        }
    }
    scope_id.to_string()
}

/// An entry in the spelling of remote_host: peers never have an IPv4-mapped
/// address, and an IPv6 address can have a zone.
fn canonical_ip(entry: &str) -> Option<String> {
    let (ip, zone) = match entry.split_once('%') {
        Some((_, "")) => return None,
        Some((ip, zone)) => (ip.parse::<Ipv6Addr>().ok()?.to_canonical(), Some(zone)),
        None => (entry.parse::<IpAddr>().ok()?.to_canonical(), None),
    };
    Some(match zone {
        Some(zone) if ip.is_ipv6() => format!("{ip}%{zone}"),
        _ => ip.to_string(),
    })
}

/// Parse CIDR notation "192.168.1.0/24" into (IpAddr, prefix_len). A network
/// of IPv4-mapped addresses is the IPv4 network, as in Go.
fn parse_cidr(cidr: &str) -> Option<(IpAddr, u8)> {
    let parts: Vec<&str> = cidr.split('/').collect();
    if parts.len() != 2 {
        return None;
    }
    let ip: IpAddr = parts[0].parse().ok()?;
    let prefix: u8 = parts[1].parse().ok()?;
    match ip.to_canonical() {
        v4 @ IpAddr::V4(_) if ip.is_ipv6() && prefix >= 96 => Some((v4, prefix - 96)),
        _ => Some((ip, prefix)),
    }
}

/// Check if an IP is within a CIDR range.
fn ip_in_cidr(ip: &IpAddr, network: &IpAddr, prefix_len: u8) -> bool {
    match (ip, network) {
        (IpAddr::V4(ip), IpAddr::V4(net)) => {
            let ip_bits = u32::from(*ip);
            let net_bits = u32::from(*net);
            let mask = if prefix_len == 0 {
                0
            } else if prefix_len >= 32 {
                u32::MAX
            } else {
                u32::MAX << (32 - prefix_len)
            };
            (ip_bits & mask) == (net_bits & mask)
        }
        (IpAddr::V6(ip), IpAddr::V6(net)) => {
            let ip_bits = u128::from(*ip);
            let net_bits = u128::from(*net);
            let mask = if prefix_len == 0 {
                0
            } else if prefix_len >= 128 {
                u128::MAX
            } else {
                u128::MAX << (128 - prefix_len)
            };
            (ip_bits & mask) == (net_bits & mask)
        }
        _ => false, // V4/V6 mismatch
    }
}

// ============================================================================
// Errors
// ============================================================================

#[derive(Debug, thiserror::Error)]
pub enum JwtError {
    #[error("no signing key configured")]
    NoSigningKey,

    #[error("missing JWT token")]
    MissingToken,

    #[error("JWT error: {0}")]
    Jwt(#[from] jsonwebtoken::errors::Error),

    #[error("JWT token missing required fid claim")]
    MissingFileIdClaim,

    #[error("file ID mismatch: expected {expected}, got {got}")]
    FileIdMismatch { expected: String, got: String },
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_jwt_round_trip() {
        let key = SigningKey::from_string("test-secret-key");
        let token = gen_jwt(&key, 3600, "3,01637037d6").unwrap();
        let claims = decode_jwt(&key, &token, &[]).unwrap();
        assert_eq!(claims.fid, Some("3,01637037d6".to_string()));
    }

    #[test]
    fn test_jwt_no_signing_key() {
        let key = SigningKey(vec![]);
        assert!(gen_jwt(&key, 3600, "1,abc").is_err());
    }

    #[test]
    fn test_jwt_invalid_token() {
        let key = SigningKey::from_string("secret");
        let result = decode_jwt(&key, "invalid.token.here", &[]);
        assert!(result.is_err());
    }

    #[test]
    fn test_jwt_wrong_key() {
        let key1 = SigningKey::from_string("secret1");
        let key2 = SigningKey::from_string("secret2");
        let token = gen_jwt(&key1, 3600, "1,abc").unwrap();
        assert!(decode_jwt(&key2, &token, &[]).is_err());
    }

    #[test]
    fn test_jwt_accepts_what_go_accepts() {
        use base64::Engine;
        use serde_json::json;
        let key = SigningKey::from_string("secret");
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let (later, earlier) = (now + 600, now - 600);
        let fid = "3,01637037d6";
        let sign = |alg: Algorithm, key: &str, claims: serde_json::Value| {
            let key = EncodingKey::from_secret(key.as_bytes());
            encode(&Header::new(alg), &claims, &key).unwrap()
        };
        let guard = Guard::new(&[], key.clone(), 0, key.clone(), 0);

        for alg in [Algorithm::HS256, Algorithm::HS384, Algorithm::HS512] {
            for claims in [
                json!({"fid": fid}),
                json!({"fid": fid, "exp": later}),
                json!({"fid": fid, "exp": later as f64 + 0.5, "nbf": earlier as f64 + 0.5}),
                json!({"fid": fid, "aud": "app"}),
                json!({"fid": fid, "aud": ["app", "other"]}),
            ] {
                let token = sign(alg, "secret", claims.clone());
                for write in [false, true] {
                    let checked = guard.check_jwt_for_file(Some(&token), fid, write);
                    assert!(checked.is_ok(), "{alg:?} {claims} write={write}");
                }
            }
            for claims in [
                json!({"fid": fid, "exp": earlier}),
                json!({"fid": fid, "exp": earlier as f64 + 0.5, "aud": "app"}),
                json!({"fid": fid, "nbf": later as f64 + 0.5}),
                json!({"fid": fid, "exp": "soon"}),
                json!({"fid": "3,02637037d6", "exp": later}),
            ] {
                let token = sign(alg, "secret", claims.clone());
                for write in [false, true] {
                    let checked = guard.check_jwt_for_file(Some(&token), fid, write);
                    assert!(checked.is_err(), "{alg:?} {claims} write={write}");
                }
            }
            let token = sign(alg, "other", json!({"fid": fid}));
            assert!(guard.check_jwt_for_file(Some(&token), fid, true).is_err());
        }

        // No signature, or a public-key algorithm.
        let part = |value: serde_json::Value| {
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_string())
        };
        let signed = sign(Algorithm::HS256, "secret", json!({"fid": fid}));
        let signature = signed.rsplit('.').next().unwrap();
        for (alg, signature) in [("none", ""), ("RS256", signature)] {
            let token = format!(
                "{}.{}.{signature}",
                part(json!({"alg": alg, "typ": "JWT"})),
                part(json!({"fid": fid}))
            );
            assert!(decode_jwt(&key, &token, &[]).is_err(), "{alg}");
        }

        let token = sign(
            Algorithm::HS512,
            "secret",
            json!({"fid": fid, "exp": earlier as f64 + 0.5, "iat": earlier as f64 - 0.5, "aud": "app"}),
        );
        assert!(is_expired_volume_jwt(&key, &token, fid, &[]));
    }

    #[test]
    fn test_token_times_are_cut_to_seconds_and_compared_exactly() {
        for (exp, nbf, now, ok) in [
            (Some(100.0), None, 99.999, true),
            (Some(100.0), None, 100.0, false),
            (Some(100.75), None, 99.999, true),
            (Some(100.75), None, 100.125, false),
            (None, Some(100.0), 99.999, false),
            (None, Some(100.0), 100.0, true),
            (None, Some(100.75), 99.999, false),
            (None, Some(100.75), 100.125, true),
            (None, None, 100.0, true),
        ] {
            let checked = check_times(exp, nbf, now);
            assert_eq!(checked.is_ok(), ok, "exp {exp:?} nbf {nbf:?} at {now}");
        }
    }

    /// Mirrors Go's TestVolumeTokenHoldsForTheAssignedFileIds.
    #[test]
    fn test_token_holds_for_the_assigned_file_ids() {
        let key = SigningKey::from_string("write-key");
        let guard = Guard::new(&[], key.clone(), 60, SigningKey(vec![]), 0);
        let fid = "7,01637037d6";
        let signed = |claims: serde_json::Value| {
            encode(
                &Header::new(Algorithm::HS256),
                &claims,
                &EncodingKey::from_secret(&key.0),
            )
            .unwrap()
        };
        let past = unix_now() as u64 - 60;

        for (name, signed_for, cnt, held, not_held) in [
            (
                "one",
                Some(fid.to_string()),
                Some(1),
                vec!["", "_0"],
                vec!["_1", "_9223372036854775807", "_x"],
            ),
            (
                "three",
                Some(format!("{fid}_2")),
                Some(3),
                vec!["", "_1", "_2"],
                vec!["_3", "_18446744073709551616"],
            ),
            (
                "uncounted",
                None,
                None,
                vec!["", "_1", "_4294967294"],
                vec!["_4294967295", "_x"],
            ),
        ] {
            let mut claims = serde_json::json!({ "fid": fid });
            if let Some(cnt) = cnt {
                claims["cnt"] = cnt.into();
            }
            let token = signed(claims.clone());
            if let Some(signed_for) = signed_for {
                // what the signer makes of it, next to what a master sends
                let own = decode_jwt(&key, &gen_jwt(&key, 0, &signed_for).unwrap(), &[]).unwrap();
                assert_eq!((own.fid.as_deref(), own.cnt), (Some(fid), cnt), "{name}");
            }
            claims["exp"] = past.into();
            let expired = signed(claims);
            for (suffixes, want) in [(held, true), (not_held, false)] {
                for suffix in suffixes {
                    let file_id = format!("{fid}{suffix}");
                    let checked = guard.check_jwt_for_file(Some(&token), &file_id, true);
                    assert_eq!(checked.is_ok(), want, "{name} token for {file_id}");
                    assert_eq!(
                        is_expired_volume_jwt(&key, &expired, &file_id, &[]),
                        want,
                        "expired {name} token for {file_id}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_is_expired_volume_jwt_classifies_expiry_only() {
        let key = SigningKey::from_string("write-key");
        let fid = "3,01637037d6";
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let sign = |claims: serde_json::Value, key: &SigningKey| {
            encode(
                &Header::new(Algorithm::HS256),
                &claims,
                &EncodingKey::from_secret(&key.0),
            )
            .unwrap()
        };
        let expired = sign(serde_json::json!({"fid": fid, "exp": now - 10}), &key);
        assert!(is_expired_volume_jwt(&key, &expired, fid, &[]));
        assert!(!is_expired_volume_jwt(&key, &expired, "3,01637037d7", &[]));
        assert!(!is_expired_volume_jwt(
            &SigningKey::from_string("other-key"),
            &expired,
            fid,
            &[]
        ));
        assert!(!is_expired_volume_jwt(
            &SigningKey(vec![]),
            &expired,
            fid,
            &[]
        ));
        let immature = sign(
            serde_json::json!({"fid": fid, "exp": now - 10, "nbf": now + 60}),
            &key,
        );
        assert!(!is_expired_volume_jwt(&key, &immature, fid, &[]));
        let future_issued = sign(
            serde_json::json!({"fid": fid, "exp": now - 10, "iat": now + 60}),
            &key,
        );
        assert!(!is_expired_volume_jwt(&key, &future_issued, fid, &[]));
        let live = sign(serde_json::json!({"fid": fid, "exp": now + 60}), &key);
        assert!(!is_expired_volume_jwt(&key, &live, fid, &[]));
        let unsigned = format!(
            "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.{}.",
            base64::Engine::encode(
                &base64::engine::general_purpose::URL_SAFE_NO_PAD,
                serde_json::json!({"fid": fid, "exp": now - 10}).to_string()
            )
        );
        assert!(!is_expired_volume_jwt(&key, &unsigned, fid, &[]));
    }

    #[test]
    fn test_guard_whitelist_without_a_valid_entry() {
        let guard = |entries: &[&str]| {
            let entries: Vec<String> = entries.iter().map(|entry| entry.to_string()).collect();
            Guard::new(&entries, SigningKey(vec![]), 0, SigningKey(vec![]), 0)
        };
        for invalid in [
            &["10.0.0.0/x"][..],
            &["10.0.0.0/33", "::/129"],
            &[""],
            &["999.999.999.999", "localhost", "fe80::1%", "10.0.0.1%1"],
        ] {
            let guard = guard(invalid);
            assert!(!guard.check_whitelist("10.0.0.1"), "{invalid:?}");
            assert!(guard.check_whitelist_entries().is_err(), "{invalid:?}");
        }
        assert!(guard(&[]).check_whitelist_entries().is_ok());
        assert!(
            guard(&["10.0.0.0/x", "10.0.0.1"])
                .check_whitelist_entries()
                .is_ok()
        );
    }

    /// TestWhiteListAddressForms in weed/security holds the same entries.
    #[test]
    fn test_guard_whitelist_address_forms() {
        for (entry, remote) in [
            ("10.0.0.1", "10.0.0.1:1"),
            (" 10.0.0.1 ", "10.0.0.1:1"),
            ("::1", "[::1]:1"),
            ("2001:DB8:0::1", "[2001:db8::1]:1"),
            ("::ffff:10.0.0.1", "10.0.0.1:1"),
            ("10.0.0.1", "[::ffff:10.0.0.1]:1"),
            // No interface has this number, so it stands for itself.
            ("fe80::1%4294967295", "[fe80::1%4294967295]:1"),
        ] {
            let remote: std::net::SocketAddr = remote.parse().unwrap();
            let guard = Guard::new(
                &[entry.to_string()],
                SigningKey(vec![]),
                0,
                SigningKey(vec![]),
                0,
            );
            assert!(guard.check_whitelist(&remote_host(&remote)), "{entry:?}");
            assert!(!guard.check_whitelist("10.0.0.2"), "{entry:?}");
        }
    }

    #[test]
    fn test_guard_empty_whitelist() {
        let guard = Guard::new(&[], SigningKey(vec![]), 0, SigningKey(vec![]), 0);
        assert!(guard.check_whitelist("192.168.1.1"));
    }

    #[test]
    fn test_guard_whitelist_exact() {
        let guard = Guard::new(
            &["192.168.1.1".to_string(), "10.0.0.1".to_string()],
            SigningKey(vec![]),
            0,
            SigningKey(vec![]),
            0,
        );
        assert!(guard.check_whitelist("192.168.1.1"));
        assert!(guard.check_whitelist("10.0.0.1"));
        assert!(!guard.check_whitelist("172.16.0.1"));
    }

    #[test]
    fn test_guard_whitelist_cidr() {
        let guard = Guard::new(
            &["10.0.0.0/8".to_string()],
            SigningKey(vec![]),
            0,
            SigningKey(vec![]),
            0,
        );
        assert!(guard.check_whitelist("10.1.2.3"));
        assert!(guard.check_whitelist("10.255.255.255"));
        assert!(!guard.check_whitelist("11.0.0.1"));
    }

    #[test]
    fn test_guard_check_jwt_disabled() {
        let guard = Guard::new(&[], SigningKey(vec![]), 0, SigningKey(vec![]), 0);
        // No signing key = security disabled
        assert!(guard.check_jwt(None, true).is_ok());
        assert!(guard.check_jwt(None, false).is_ok());
    }

    #[test]
    fn test_guard_check_jwt_enabled() {
        let key = SigningKey::from_string("write-secret");
        let read_key = SigningKey::from_string("read-secret");
        let guard = Guard::new(&[], key.clone(), 3600, read_key.clone(), 3600);

        // Missing token
        assert!(guard.check_jwt(None, true).is_err());

        // Valid write token
        let token = gen_jwt(&key, 3600, "1,abc").unwrap();
        assert!(guard.check_jwt(Some(&token), true).is_ok());

        // Write token for read should fail (different key)
        assert!(guard.check_jwt(Some(&token), false).is_err());

        // Valid read token
        let read_token = gen_jwt(&read_key, 3600, "1,abc").unwrap();
        assert!(guard.check_jwt(Some(&read_token), false).is_ok());
    }

    #[test]
    fn test_guard_check_jwt_file_id() {
        let key = SigningKey::from_string("secret");
        let guard = Guard::new(&[], key.clone(), 3600, SigningKey(vec![]), 0);

        let token = gen_jwt(&key, 3600, "3,01637037d6").unwrap();

        // Correct file ID
        assert!(
            guard
                .check_jwt_for_file(Some(&token), "3,01637037d6", true)
                .is_ok()
        );

        // Wrong file ID
        let err = guard.check_jwt_for_file(Some(&token), "4,deadbeef", true);
        assert!(matches!(err, Err(JwtError::FileIdMismatch { .. })));
    }

    #[test]
    fn test_update_signing_keys_rotates() {
        let mut guard = Guard::new(
            &[],
            SigningKey::from_string("old-write"),
            10,
            SigningKey::from_string("old-read"),
            60,
        );

        guard.update_signing_keys(
            SigningKey::from_string("new-write"),
            11,
            SigningKey::from_string("new-read"),
            61,
            SigningKey(vec![]),
            SigningKey(vec![]),
        );

        let token = gen_jwt(&guard.signing_key, 60, "3,01637037d6").unwrap();
        // Validates with the rotated key, not the old one.
        assert!(decode_jwt(&guard.signing_key, &token, &[]).is_ok());
        assert!(decode_jwt(&SigningKey::from_string("old-write"), &token, &[]).is_err());
        assert_eq!(guard.expires_after_sec, 11);
        assert_eq!(guard.read_expires_after_sec, 61);
    }

    #[test]
    fn test_previous_signing_key_is_accepted() {
        let fid = "3,01637037d6";
        let accepts = |guard: &Guard, key: &str, is_write: bool| {
            let token = gen_jwt(&SigningKey::from_string(key), 60, fid).unwrap();
            guard
                .check_jwt_for_file(Some(&token), fid, is_write)
                .is_ok()
        };
        let mut guard = Guard::new(
            &[],
            SigningKey::from_string("write-new"),
            10,
            SigningKey::from_string("read-new"),
            60,
        );
        guard.previous_signing_key = SigningKey::from_string("write-old");
        guard.previous_read_signing_key = SigningKey::from_string("read-old");

        assert!(accepts(&guard, "write-new", true));
        assert!(accepts(&guard, "write-old", true));
        assert!(accepts(&guard, "read-old", false));
        assert!(!accepts(&guard, "other", true));
        assert!(!accepts(&guard, "read-old", true));

        let expired = encode(
            &Header::new(Algorithm::HS256),
            &serde_json::json!({"fid": fid, "exp": 1}),
            &EncodingKey::from_secret(b"write-old"),
        )
        .unwrap();
        let (key, previous) = guard.verification_keys(true);
        assert!(is_expired_volume_jwt(key, &expired, fid, &[previous]));
        assert!(!is_expired_volume_jwt(key, &expired, fid, &[]));

        guard.update_signing_keys(
            SigningKey::from_string("write-new"),
            10,
            SigningKey::from_string("read-new"),
            60,
            SigningKey(vec![]),
            SigningKey(vec![]),
        );
        assert!(!accepts(&guard, "write-old", true));
        assert!(!accepts(&guard, "read-old", false));
    }

    #[test]
    fn test_strict_reload_keeps_keys_when_a_current_key_is_short() {
        let mut guard = Guard::new(
            &[],
            SigningKey::from_string("write-key-long-enough"),
            10,
            SigningKey::from_string("read-key-long-enough"),
            60,
        );
        for (write, read) in [
            ("0123456789", "read-key-replaced-ok"),
            ("write-key-replaced-ok", "short"),
        ] {
            assert!(!guard.update_signing_keys_in_mode(
                FipsMode::Strict,
                SigningKey::from_string(write),
                11,
                SigningKey::from_string(read),
                61,
                SigningKey(vec![]),
                SigningKey(vec![]),
            ));
            assert_eq!(guard.signing_key.0, b"write-key-long-enough");
            assert_eq!(guard.read_signing_key.0, b"read-key-long-enough");
            assert_eq!(guard.expires_after_sec, 10);
        }
        assert!(guard.update_signing_keys_in_mode(
            FipsMode::On,
            SigningKey::from_string("0123456789"),
            11,
            SigningKey(vec![]),
            61,
            SigningKey(vec![]),
            SigningKey(vec![]),
        ));
        assert_eq!(guard.signing_key.0, b"0123456789");
    }

    #[test]
    fn test_strict_reload_drops_a_short_previous_key() {
        let mut guard = Guard::new(&[], SigningKey(vec![]), 0, SigningKey(vec![]), 0);
        assert!(guard.update_signing_keys_in_mode(
            FipsMode::Strict,
            SigningKey::from_string("write-key-long-enough"),
            10,
            SigningKey::from_string("read-key-long-enough"),
            60,
            SigningKey::from_string("old-short"),
            SigningKey::from_string("old-read-key-long-enough"),
        ));
        assert_eq!(guard.signing_key.0, b"write-key-long-enough");
        assert!(guard.previous_signing_key.is_empty());
        assert_eq!(
            guard.previous_read_signing_key.0,
            b"old-read-key-long-enough"
        );
    }

    #[test]
    fn test_update_signing_keys_toggles_write_active() {
        let mut guard = Guard::new(&[], SigningKey(vec![]), 0, SigningKey(vec![]), 0);
        assert!(guard.check_jwt(None, true).is_ok());

        guard.update_signing_keys(
            SigningKey::from_string("write"),
            10,
            SigningKey(vec![]),
            0,
            SigningKey(vec![]),
            SigningKey(vec![]),
        );
        assert!(guard.is_write_active);

        guard.update_signing_keys(
            SigningKey(vec![]),
            0,
            SigningKey(vec![]),
            0,
            SigningKey(vec![]),
            SigningKey(vec![]),
        );
        assert!(!guard.is_write_active);
    }

    #[test]
    fn test_ip_in_cidr() {
        let net: IpAddr = "10.0.0.0".parse().unwrap();
        let ip1: IpAddr = "10.1.2.3".parse().unwrap();
        let ip2: IpAddr = "11.0.0.1".parse().unwrap();
        assert!(ip_in_cidr(&ip1, &net, 8));
        assert!(!ip_in_cidr(&ip2, &net, 8));
    }
}
