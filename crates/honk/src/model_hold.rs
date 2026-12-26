//! Best-effort `model-switch pin` for `honk chat --new --model <model>`.
//!
//! Matches pigeon's `packages/daemon/src/goose/model-hold.ts`: where the fleet
//! model switch runs (cloudbox as leader, macOS as follower), its controller
//! moves idle goose sessions between its pair (`opus` and `neon`) toward the
//! fleet default at a cold-cache boundary. Pinning an explicitly chosen
//! `--model` keeps that choice from being overwritten minutes later.
//!
//! Off-pair models and hosts without `model-switch` are silent no-ops.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

/// Environment override for the `model-switch` executable (used in tests or
/// custom setups). Setting it to an empty string disables pinning.
pub const BIN_ENV: &str = "HONK_MODEL_SWITCH_BIN";
/// Default executable name searched on `$PATH` and standard Nix/Homebrew dirs.
pub const DEFAULT_BIN: &str = "model-switch";
/// `model-switch pin` writes one small JSON file under a lock; 10s is generous.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

/// Configuration for running `model-switch pin`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelHoldSettings {
    pub bin: String,
    pub timeout: Duration,
}

/// Maps a goose model id to the fleet model-switch pair choice (`"opus"` or
/// `"neon"`), or `None` if it is outside the pair.
///
/// Mirrors `normalize` in `eng-agent-platform/stallwatch/modelswitch.py`.
pub fn fleet_pair_choice(model: &str) -> Option<&'static str> {
    let mut raw = model.trim();
    if let Some((_, tail)) = raw.rsplit_once('/') {
        raw = tail;
    }
    if let Some((head, _)) = raw.split_once('@') {
        raw = head;
    }
    match raw.to_ascii_lowercase().as_str() {
        "claude-opus-5-6" | "claude-opus-5-5" => Some("opus"),
        "gemini-4-neon" => Some("neon"),
        _ => None,
    }
}

fn is_executable_file(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path)
            .map(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
            .unwrap_or(false)
    }
    #[cfg(not(unix))]
    {
        std::fs::metadata(path)
            .map(|m| m.is_file())
            .unwrap_or(false)
    }
}

/// Resolves the `model-switch` binary using injected env and executable checks.
pub fn resolve_bin_from(
    env_get: impl Fn(&str) -> Option<String>,
    is_exec: impl Fn(&Path) -> bool,
) -> Option<String> {
    if let Some(configured) = env_get(BIN_ENV) {
        let trimmed = configured.trim();
        if trimmed.is_empty() {
            return None;
        }
        return is_exec(Path::new(trimmed)).then(|| trimmed.to_string());
    }

    let mut dirs: Vec<PathBuf> = Vec::new();
    if let Some(path_var) = env_get("PATH") {
        dirs.extend(std::env::split_paths(&path_var).filter(|d| !d.as_os_str().is_empty()));
    }
    if let Some(home) = env_get("HOME") {
        let home = home.trim();
        if !home.is_empty() {
            dirs.push(Path::new(home).join(".nix-profile/bin"));
        }
    }
    for d in [
        "/run/current-system/sw/bin",
        "/usr/local/bin",
        "/opt/homebrew/bin",
    ] {
        dirs.push(PathBuf::from(d));
    }

    for dir in dirs {
        let candidate = dir.join(DEFAULT_BIN);
        if is_exec(&candidate) {
            return Some(candidate.to_string_lossy().to_string());
        }
    }
    None
}

/// Returns true if `honk_url` points at a loopback host (`localhost`, `127.0.0.1`,
/// `::1`, or any loopback IP). Non-local URLs must not touch local `model-switch`
/// state because goose session IDs (`YYYYMMDD_N`) collide across machines.
pub fn is_loopback_url(honk_url: &str) -> bool {
    let Ok(parsed) = url::Url::parse(honk_url) else {
        return false;
    };
    match parsed.host() {
        Some(url::Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

/// Resolves `ModelHoldSettings` from the process environment, or `None` if
/// `model-switch` is not installed (or disabled via empty `HONK_MODEL_SWITCH_BIN`).
pub fn resolve_settings() -> Option<ModelHoldSettings> {
    let bin = resolve_bin_from(|k| std::env::var(k).ok(), is_executable_file)?;
    Some(ModelHoldSettings {
        bin,
        timeout: DEFAULT_TIMEOUT,
    })
}

/// Resolves `ModelHoldSettings` only when `honk_url` targets loopback.
pub fn resolve_settings_for_url(honk_url: &str) -> Option<ModelHoldSettings> {
    if !is_loopback_url(honk_url) {
        return None;
    }
    resolve_settings()
}

/// Runs `model-switch pin goose:<session_id> <choice> --note ... --by honk`.
///
/// Does not set `kill_on_drop` so a slow pin that outlives `EXIT_GRACE` can
/// finish its atomic write cleanly; only our own `settings.timeout` kills it.
///
/// Returns `Ok(true)` if pinned, `Ok(false)` if `model` is outside the fleet
/// pair (no-op), or `Err(reason)` if the pin command failed or timed out.
pub async fn pin_model(
    settings: &ModelHoldSettings,
    goose_session_id: &str,
    model: &str,
) -> Result<bool, String> {
    use tokio::io::AsyncReadExt;

    let Some(choice) = fleet_pair_choice(model) else {
        return Ok(false);
    };

    let target = format!("goose:{goose_session_id}");
    let note = format!("honk chat --model {model}");
    let mut child = tokio::process::Command::new(&settings.bin)
        .args(["pin", &target, choice, "--note", &note, "--by", "honk"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("failed to spawn {}: {e}", settings.bin))?;

    let mut stdout_pipe = child.stdout.take();
    let mut stderr_pipe = child.stderr.take();
    let run = async {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let read_out = async {
            match stdout_pipe.as_mut() {
                Some(s) => s.read_to_end(&mut out).await.map(|_| ()),
                None => Ok(()),
            }
        };
        let read_err = async {
            match stderr_pipe.as_mut() {
                Some(s) => s.read_to_end(&mut err).await.map(|_| ()),
                None => Ok(()),
            }
        };
        tokio::try_join!(read_out, read_err)?;
        let status = child.wait().await?;
        Ok::<_, std::io::Error>((status, out, err))
    };

    let (status, out, err) = match tokio::time::timeout(settings.timeout, run).await {
        Ok(Ok(r)) => r,
        Ok(Err(e)) => return Err(format!("wait failed: {e}")),
        Err(_) => {
            let _ = child.start_kill();
            return Err(format!("timed out after {}s", settings.timeout.as_secs()));
        }
    };

    if status.success() {
        return Ok(true);
    }

    let stderr = String::from_utf8_lossy(&err);
    let stdout = String::from_utf8_lossy(&out);
    let detail = stderr
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .or_else(|| stdout.lines().rev().find(|l| !l.trim().is_empty()))
        .map(|l| l.trim().to_string())
        .unwrap_or_else(|| match status.code() {
            Some(c) => format!("exit {c}"),
            None => "killed by signal".to_string(),
        });
    Err(detail)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn is_loopback_url_distinguishes_local_and_remote() {
        assert!(is_loopback_url("http://127.0.0.1:4280/acp"));
        assert!(is_loopback_url("ws://localhost:4280/acp"));
        assert!(is_loopback_url("http://[::1]:4280/acp"));
        assert!(!is_loopback_url("http://devbox:4280/acp"));
        assert!(!is_loopback_url("https://10.0.0.5:4280/acp"));
        assert!(!is_loopback_url("not-a-url"));
    }

    #[test]
    fn fleet_pair_choice_matches_modelswitch_normalize() {
        assert_eq!(fleet_pair_choice("claude-opus-5-6"), Some("opus"));
        assert_eq!(fleet_pair_choice("claude-opus-5-5"), Some("opus"));
        assert_eq!(fleet_pair_choice("CLAUDE-OPUS-5-6"), Some("opus"));
        assert_eq!(
            fleet_pair_choice("gcp_vertex_ai/claude-opus-5-6@20260101"),
            Some("opus")
        );
        assert_eq!(fleet_pair_choice("gemini-4-neon"), Some("neon"));
        assert_eq!(fleet_pair_choice("  gemini-4-neon  "), Some("neon"));
        assert_eq!(fleet_pair_choice("gemini-3.8-flash"), None);
        assert_eq!(fleet_pair_choice("gpt-6-astra"), None);
        assert_eq!(fleet_pair_choice(""), None);
    }

    #[test]
    fn resolve_bin_honors_env_override_and_empty_disable() {
        let execs: HashSet<&str> = ["/custom/ms", "/home/u/.nix-profile/bin/model-switch"]
            .into_iter()
            .collect();
        let is_exec = |p: &Path| p.to_str().is_some_and(|s| execs.contains(s));

        // Explicit valid override wins
        let res = resolve_bin_from(
            |k| match k {
                BIN_ENV => Some("/custom/ms".into()),
                "HOME" => Some("/home/u".into()),
                _ => None,
            },
            is_exec,
        );
        assert_eq!(res.as_deref(), Some("/custom/ms"));

        // Explicit non-executable override returns None without falling back
        let res = resolve_bin_from(
            |k| match k {
                BIN_ENV => Some("/missing/ms".into()),
                "HOME" => Some("/home/u".into()),
                _ => None,
            },
            is_exec,
        );
        assert_eq!(res, None);

        // Empty override disables pinning
        let res = resolve_bin_from(
            |k| match k {
                BIN_ENV => Some("   ".into()),
                "HOME" => Some("/home/u".into()),
                _ => None,
            },
            is_exec,
        );
        assert_eq!(res, None);

        // Fallback to $HOME/.nix-profile/bin
        let res = resolve_bin_from(
            |k| match k {
                "HOME" => Some("/home/u".into()),
                _ => None,
            },
            is_exec,
        );
        assert_eq!(
            res.as_deref(),
            Some("/home/u/.nix-profile/bin/model-switch")
        );
    }

    #[tokio::test]
    async fn pin_model_noop_for_off_pair() {
        let settings = ModelHoldSettings {
            bin: "/nonexistent/model-switch".into(),
            timeout: Duration::from_secs(2),
        };
        let res = pin_model(&settings, "20261226_1", "gemini-3.8-flash").await;
        assert_eq!(res, Ok(false));
    }

    #[cfg(unix)]
    fn write_exec_script(dir: &Path, name: &str, body: &str) -> String {
        use std::io::Write;
        let p = dir.join(name);
        let mut child = std::process::Command::new("/bin/sh")
            .args(["-c", "cat > \"$1\" && chmod 755 \"$1\"", "sh"])
            .arg(&p)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(format!("#!/bin/sh\n{body}\n").as_bytes())
            .unwrap();
        assert!(child.wait().unwrap().success());
        p.to_string_lossy().into_owned()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn pin_model_invokes_binary_with_expected_args_and_handles_failure() {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("args.log");
        let ok_bin = write_exec_script(
            dir.path(),
            "model-switch-ok",
            &format!("printf '%s\\n' \"$@\" > {}", log_path.display()),
        );

        let settings = ModelHoldSettings {
            bin: ok_bin,
            timeout: Duration::from_secs(5),
        };
        let res = pin_model(&settings, "20261226_42", "claude-opus-5-6").await;
        assert_eq!(res, Ok(true));

        let logged = std::fs::read_to_string(&log_path).unwrap();
        let args: Vec<&str> = logged.lines().collect();
        assert_eq!(
            args,
            vec![
                "pin",
                "goose:20261226_42",
                "opus",
                "--note",
                "honk chat --model claude-opus-5-6",
                "--by",
                "honk",
            ]
        );

        let fail_bin = write_exec_script(
            dir.path(),
            "model-switch-fail",
            "echo 'lock busy' >&2\nexit 1",
        );
        let fail_settings = ModelHoldSettings {
            bin: fail_bin,
            timeout: Duration::from_secs(5),
        };
        let err = pin_model(&fail_settings, "20261226_42", "gemini-4-neon")
            .await
            .unwrap_err();
        assert_eq!(err, "lock busy");
    }
}
