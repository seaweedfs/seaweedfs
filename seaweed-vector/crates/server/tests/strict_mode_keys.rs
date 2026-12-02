//! weed-vector under `fips.mode = strict` exits at startup when a JWT key is
//! too short for FIPS 140, before it dials the masters.

use std::io::Read;
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

/// Runs weed-vector with `args` under `WEED_FIPS_MODE=strict` and a
/// security.toml holding `security`, without the caller's other WEED_
/// variables, and returns its exit status and stderr. Fails when it is still
/// running after 30 s, which means it accepted the keys.
fn run_strict(security: &str, args: &[&str]) -> (ExitStatus, String) {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("security.toml");
    std::fs::write(&file, security).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_weed-vector"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("WEED_") {
            command.env_remove(name);
        }
    }
    let mut child = command
        .arg("--security-toml")
        .arg(&file)
        .args(args)
        .env("WEED_FIPS_MODE", "strict")
        .current_dir(dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let mut stderr = String::new();
            child
                .stderr
                .take()
                .unwrap()
                .read_to_string(&mut stderr)
                .unwrap();
            return (status, stderr);
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("weed-vector still running after 30 s: it accepted the short key");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn a_short_key_in_security_toml_stops_the_engine() {
    let (status, stderr) = run_strict(
        "[jwt.signing.read]\nkey = \"0123456789\"\n",
        &["--masters", "127.0.0.1:9333.19333"],
    );
    assert!(!status.success(), "{stderr}");
    assert!(
        stderr.contains("fips.mode strict")
            && stderr
                .contains("jwt.signing.read.key (10 characters) is shorter than the 14 characters"),
        "{stderr}"
    );
}
