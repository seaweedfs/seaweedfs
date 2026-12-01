//! JWT signing keys under [`FipsMode::Strict`].
//!
//! FIPS 140 needs HMAC keys of at least 112 bits, and Go's `crypto/hmac`
//! panics on a shorter one under `GODEBUG=fips140=only`, so every Go process
//! refuses to start when a JWT key in security.toml is shorter
//! (`weed/util/fips140_keys.go`). The Rust binaries take `fips.mode = strict`
//! to mean the same and apply the same rule with the same wording, so one
//! security.toml gets the same answer from a Go and a Rust server.

use crate::fips::FipsMode;

/// The shortest HMAC key FIPS 140 allows: 112 bits.
pub const MIN_HMAC_KEY_BYTES: usize = 14;

/// The wiki section on switching JWT signing keys without downtime.
pub const JWT_SIGNING_KEYS_WIKI: &str =
    "https://github.com/seaweedfs/seaweedfs/wiki/Cryptography-and-FIPS-Compliance#jwt-signing-keys";

/// Every security.toml setting that keys an HS256 JWT, in the order Go checks
/// them. Go refuses a short one at startup in any process that reads the file.
pub const JWT_KEY_SETTINGS: [&str; 11] = [
    "jwt.signing.key",
    "jwt.signing.previous_key",
    "jwt.signing.read.key",
    "jwt.signing.read.previous_key",
    "jwt.filer_signing.key",
    "jwt.filer_signing.previous_key",
    "jwt.filer_signing.read.key",
    "jwt.filer_signing.read.previous_key",
    "jwt.filer_signing.grpc_key",
    "jwt.filer_signing.grpc_previous_key",
    "jwt.filer_signing.subscribe.key",
];

/// Whether `key` is set but too short for FIPS 140 while `mode` is strict.
pub fn is_short(mode: FipsMode, key: &[u8]) -> bool {
    mode == FipsMode::Strict && !key.is_empty() && key.len() < MIN_HMAC_KEY_BYTES
}

/// Go's `CheckFips140HmacKeys`: under strict mode, names every key in `keys`
/// that is too short, so one startup shows them all ("jwt.signing.key (10
/// characters) is shorter than the 14 characters FIPS 140 needs for HMAC
/// keys"); `None` when all are long enough or the mode is not strict.
pub fn short_keys(mode: FipsMode, keys: &[(&str, &[u8])]) -> Option<String> {
    let short: Vec<String> = keys
        .iter()
        .filter(|(_, key)| is_short(mode, key))
        .map(|(setting, key)| format!("{} ({} characters)", setting, key.len()))
        .collect();
    match short.as_slice() {
        [] => None,
        [one] => Some(format!(
            "{} is shorter than the {} characters FIPS 140 needs for HMAC keys",
            one, MIN_HMAC_KEY_BYTES
        )),
        [rest @ .., last] => Some(format!(
            "{} and {} are shorter than the {} characters FIPS 140 needs for HMAC keys",
            rest.join(", "),
            last,
            MIN_HMAC_KEY_BYTES
        )),
    }
}

/// The error a process logs before it exits at startup because `short`
/// (from [`short_keys`]) names keys in `file` it cannot use.
pub fn startup_refusal(file: &str, short: &str) -> String {
    format!(
        "{}: this process runs with fips.mode strict, and stops because {}; replace them on every server that uses them, with or without downtime, see {}",
        file, short, JWT_SIGNING_KEYS_WIKI
    )
}

/// Go's `shortJwtKeyWarning`: outside strict mode, the warning for a key in
/// `file` that works now but would stop the process under strict mode, asking
/// for a switch while the short key still works. A `previous_key` gets none:
/// it holds the old key during exactly that switch.
pub fn short_key_warning(mode: FipsMode, file: &str, setting: &str, key: &[u8]) -> Option<String> {
    if mode == FipsMode::Strict
        || key.is_empty()
        || key.len() >= MIN_HMAC_KEY_BYTES
        || setting.ends_with("previous_key")
    {
        return None;
    }
    Some(format!(
        "{}: this process does not run with fips.mode strict, so {} works, but under fips.mode strict this server would not start: the key is shorter than the {} characters FIPS 140 needs for HMAC keys (it has {}); to replace it on every server that uses it without downtime, see {}",
        file,
        setting,
        MIN_HMAC_KEY_BYTES,
        key.len(),
        JWT_SIGNING_KEYS_WIKI
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_keys_only_under_strict() {
        let keys: [(&str, &[u8]); 1] = [("jwt.signing.key", b"0123456789")];
        assert_eq!(short_keys(FipsMode::On, &keys), None);
        assert_eq!(short_keys(FipsMode::Off, &keys), None);
        assert_eq!(
            short_keys(FipsMode::Strict, &keys).as_deref(),
            Some(
                "jwt.signing.key (10 characters) is shorter than the 14 characters FIPS 140 needs for HMAC keys"
            )
        );
    }

    #[test]
    fn short_keys_names_every_short_key_and_skips_unset_and_long_ones() {
        let keys: [(&str, &[u8]); 4] = [
            ("jwt.signing.key", b"0123456789"),
            ("jwt.signing.read.key", b""),
            ("jwt.filer_signing.key", b"01234567890123"),
            ("jwt.filer_signing.subscribe.key", b"01234567"),
        ];
        assert_eq!(
            short_keys(FipsMode::Strict, &keys).as_deref(),
            Some(
                "jwt.signing.key (10 characters) and jwt.filer_signing.subscribe.key (8 characters) are shorter than the 14 characters FIPS 140 needs for HMAC keys"
            )
        );
        let three: [(&str, &[u8]); 3] = [("a", b"1"), ("b", b"12"), ("c", b"123")];
        assert_eq!(
            short_keys(FipsMode::Strict, &three).as_deref(),
            Some(
                "a (1 characters), b (2 characters) and c (3 characters) are shorter than the 14 characters FIPS 140 needs for HMAC keys"
            )
        );
    }

    #[test]
    fn warning_outside_strict_except_for_previous_keys() {
        assert!(short_key_warning(FipsMode::Off, "s.toml", "jwt.signing.key", b"0123456789")
            .unwrap()
            .starts_with("s.toml: this process does not run with fips.mode strict, so jwt.signing.key works"));
        assert!(
            short_key_warning(FipsMode::On, "s.toml", "jwt.signing.key", b"0123456789").is_some()
        );
        assert_eq!(
            short_key_warning(FipsMode::Strict, "s.toml", "jwt.signing.key", b"0123456789"),
            None
        );
        assert_eq!(
            short_key_warning(
                FipsMode::Off,
                "s.toml",
                "jwt.signing.previous_key",
                b"0123456789"
            ),
            None
        );
        assert_eq!(
            short_key_warning(
                FipsMode::Off,
                "s.toml",
                "jwt.signing.key",
                b"01234567890123"
            ),
            None
        );
        assert_eq!(
            short_key_warning(FipsMode::Off, "s.toml", "jwt.signing.key", b""),
            None
        );
    }
}
