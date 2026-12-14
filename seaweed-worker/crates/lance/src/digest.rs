//! The digest a cluster writes ETags and chunk digests in.
//!
//! The filer decides it (`weed filer -digest`) and reports it in its
//! configuration; every writer follows it, so a cluster holds one kind of
//! digest (Go's `util.AdoptFilerDigest`). Under sha256 a digest keeps MD5's
//! 16 bytes but is SHA-256 cut to that size.

use std::fmt;

use anyhow::{Result, bail};
use aws_lc_rs::digest::{SHA256, digest};
use md5::{Digest as _, Md5};
use seaweed_common::fips::FipsMode;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ContentDigest {
    #[default]
    Md5,
    Sha256,
}

impl ContentDigest {
    /// The digest to write into `filer`, which reports `reported`: the filer's
    /// own, or, from a filer that reports none, sha256 under strict mode and
    /// md5 otherwise. Under strict mode a filer using md5 is refused, as the Go
    /// clients refuse it under `GODEBUG=fips140=only`.
    pub fn for_filer(filer: &str, reported: &str, mode: FipsMode) -> Result<Self> {
        let strict = mode == FipsMode::Strict;
        match reported {
            "sha256" => Ok(Self::Sha256),
            "md5" if strict => {
                bail!("filer {filer} uses digest md5, which needs MD5; fips.mode strict refuses it")
            }
            "md5" => Ok(Self::Md5),
            "" => {
                let own = if strict { Self::Sha256 } else { Self::Md5 };
                tracing::warn!(
                    "filer {filer} does not report its digest; writing {own} digests as this process's fips.mode implies"
                );
                Ok(own)
            }
            other => bail!("filer {filer} reports digest {other:?}; want md5 or sha256"),
        }
    }

    /// The digest of `data`: its MD5, or its SHA-256 cut to MD5's 16 bytes.
    pub fn sum(self, data: &[u8]) -> [u8; 16] {
        match self {
            Self::Md5 => Md5::digest(data).into(),
            Self::Sha256 => {
                let full = digest(&SHA256, data);
                let mut cut = [0u8; 16];
                cut.copy_from_slice(&full.as_ref()[..16]);
                cut
            }
        }
    }
}

impl fmt::Display for ContentDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Md5 => "md5",
            Self::Sha256 => "sha256",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follows_the_filer_and_refuses_md5_under_strict_mode() {
        let pick = |reported, mode| ContentDigest::for_filer("f:18888", reported, mode);
        assert_eq!(
            pick("sha256", FipsMode::Off).unwrap(),
            ContentDigest::Sha256
        );
        assert_eq!(pick("md5", FipsMode::On).unwrap(), ContentDigest::Md5);
        assert_eq!(pick("", FipsMode::Off).unwrap(), ContentDigest::Md5);
        assert_eq!(pick("", FipsMode::Strict).unwrap(), ContentDigest::Sha256);
        assert_eq!(
            pick("sha256", FipsMode::Strict).unwrap(),
            ContentDigest::Sha256
        );
        assert!(
            pick("md5", FipsMode::Strict)
                .unwrap_err()
                .to_string()
                .contains("fips.mode strict")
        );
        assert!(pick("sha512", FipsMode::Off).is_err());
    }

    #[test]
    fn sha256_digests_keep_md5s_length() {
        assert_eq!(
            hex::encode(ContentDigest::Md5.sum(b"bar")),
            "37b51d194a7513e45b56f6524f2d51f2"
        );
        assert_eq!(
            hex::encode(ContentDigest::Sha256.sum(b"bar")),
            "fcde2b2edba56bf408601fb721fe9b5c"
        );
    }
}
