//! `honk steer`: inject steering text into a session's currently running turn
//! through honkd via ACP `_goose/unstable/session/steer`.

use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use serde_json::{Value, json};

use crate::chat::parse::{is_no_active_run, is_run_mismatch};
use crate::client::Client;
use crate::pigeon::{self, PigeonSettings};

#[derive(Clone, Debug)]
pub struct SteerTimeouts {
    pub connect: Duration,
    pub steer: Duration,
}

impl Default for SteerTimeouts {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(10),
            steer: Duration::from_secs(30),
        }
    }
}

#[derive(Clone)]
pub struct SteerOpts {
    /// Target session: native goose id (e.g. `20261215_1`) or pigeon `gse_…` id.
    pub session: String,
    /// Text to steer into the running turn.
    pub text: String,
    /// honkd WebSocket or HTTP endpoint.
    pub honk_url: String,
    pub secret: String,
    /// pigeon daemon settings; loaded only when resolving a `gse_…` session id
    /// or acknowledging a queued swarm message.
    pub pigeon: PigeonSettings,
    /// Optional queued swarm message ids (`msg_…`) to dismiss in pigeon after
    /// honkd accepts the steer, so pigeon does not re-deliver them at turn end.
    pub swarm_msgs: Vec<String>,
    pub timeouts: SteerTimeouts,
}

impl std::fmt::Debug for SteerOpts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SteerOpts")
            .field("session", &self.session)
            .field("text", &self.text)
            .field("honk_url", &self.honk_url)
            .field("secret", &"<redacted>")
            .field("pigeon", &self.pigeon)
            .field("swarm_msgs", &self.swarm_msgs)
            .field("timeouts", &self.timeouts)
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SteerOutcome {
    /// Resolved native goose session id.
    pub session_id: String,
    /// Active run id that accepted the steer.
    pub run_id: String,
    /// Message id returned by goose, if any.
    pub message_id: Option<String>,
    /// Command ids dismissed by pigeon's `/queue/ack`, when `--swarm-msg` was passed and succeeded.
    pub ack_dismissed: Option<Vec<String>>,
    /// Warning if `--swarm-msg` was passed and pigeon's `/queue/ack` failed (best-effort).
    pub ack_warning: Option<String>,
}

impl SteerOutcome {
    pub fn line(&self) -> String {
        format!(
            "session={} run={} message={}",
            self.session_id,
            self.run_id,
            self.message_id.as_deref().unwrap_or("-")
        )
    }
}

/// Resolves a session identifier (`gse_…` via pigeon, or native goose id as-is)
/// to a native goose session id.
pub async fn resolve_native_session_id(
    session: &str,
    pigeon_settings: &PigeonSettings,
) -> anyhow::Result<String> {
    let trimmed = session.trim();
    if trimmed.is_empty() {
        bail!("session id is empty");
    }
    if trimmed.starts_with("gse_") {
        let cfg = pigeon_settings.load().with_context(|| {
            format!("cannot resolve pigeon session '{trimmed}': loading pigeon config failed")
        })?;
        pigeon::resolve_goose_session_id(&cfg, trimmed).await
    } else {
        Ok(trimmed.to_string())
    }
}

/// Steers `opts.text` into the active turn of `opts.session` through honkd.
pub async fn run(opts: &SteerOpts) -> anyhow::Result<SteerOutcome> {
    if opts.text.trim().is_empty() {
        bail!("the steer text is empty");
    }

    let sid = resolve_native_session_id(&opts.session, &opts.pigeon).await?;

    let mut client = match tokio::time::timeout(
        opts.timeouts.connect,
        Client::connect(&opts.honk_url, &opts.secret),
    )
    .await
    {
        Ok(r) => r.with_context(|| format!("connecting to honkd at {}", opts.honk_url))?,
        Err(_) => bail!(
            "connecting to honkd at {} timed out after {:?}",
            opts.honk_url,
            opts.timeouts.connect
        ),
    };

    let run_id = probe_active_run(&mut client, &sid, opts.timeouts.steer).await?;
    let mut outcome =
        send_steer(&mut client, &sid, &run_id, &opts.text, opts.timeouts.steer).await?;

    if !opts.swarm_msgs.is_empty() {
        let ack_res = match opts.pigeon.load() {
            Ok(cfg) => {
                pigeon::ack_queued_swarm_messages(&cfg, &opts.session, &opts.swarm_msgs).await
            }
            Err(e) => Err(e.context("loading pigeon config")),
        };
        match ack_res {
            Ok(ack) => outcome.ack_dismissed = Some(ack.dismissed),
            Err(e) => outcome.ack_warning = Some(format!("pigeon queue ack failed: {e:#}")),
        }
    }

    Ok(outcome)
}

fn probe_run_id(sid: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("honk-steer-probe-{sid}-{nanos:x}")
}

fn error_detail(err: &Value) -> String {
    if let Some(d) = err.pointer("/data/message").and_then(Value::as_str) {
        return d.to_string();
    }
    if let Some(d) = err.get("data").and_then(Value::as_str) {
        return d.to_string();
    }
    if let Some(m) = err.get("message").and_then(Value::as_str) {
        return m.to_string();
    }
    err.to_string()
}

fn is_session_not_found(err: &Value) -> bool {
    let check = |s: &str| {
        let lower = s.to_ascii_lowercase();
        lower.contains("session not found") || lower.contains("unknown session")
    };
    err.get("message")
        .and_then(Value::as_str)
        .is_some_and(check)
        || err.get("data").and_then(Value::as_str).is_some_and(check)
        || err
            .pointer("/data/message")
            .and_then(Value::as_str)
            .is_some_and(check)
}

async fn call_steer_with_timeout(
    client: &mut Client,
    params: Value,
    timeout: Duration,
) -> anyhow::Result<Value> {
    match tokio::time::timeout(
        timeout,
        client.call("_goose/unstable/session/steer", params),
    )
    .await
    {
        Ok(r) => r,
        Err(_) => bail!("_goose/unstable/session/steer timed out after {timeout:?}"),
    }
}

/// Non-destructive probe: asks goose for the live `activeRunId` by supplying a
/// bogus `expectedRunId`. Goose never injects the probe text; it replies with
/// `error.data.actualRunId` when a turn is running, or `"no active run to steer"`
/// when idle.
async fn probe_active_run(
    client: &mut Client,
    sid: &str,
    timeout: Duration,
) -> anyhow::Result<String> {
    let params = json!({
        "sessionId": sid,
        "expectedRunId": probe_run_id(sid),
        "prompt": [{"type": "text", "text": "probe"}],
    });
    let frame = call_steer_with_timeout(client, params, timeout).await?;
    let Some(err) = frame.get("error") else {
        bail!("unexpected steer probe success for session '{sid}' (server ignored expectedRunId)");
    };
    if let Some(actual) = err
        .pointer("/data/actualRunId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return Ok(actual.to_string());
    }
    if is_no_active_run(err) {
        bail!("no active turn running in session '{sid}'");
    }
    if is_session_not_found(err) {
        bail!("unknown session '{sid}': {}", error_detail(err));
    }
    Err(anyhow!(
        "failed to check active turn for session '{sid}': {}",
        error_detail(err)
    ))
}

async fn send_steer(
    client: &mut Client,
    sid: &str,
    run_id: &str,
    text: &str,
    timeout: Duration,
) -> anyhow::Result<SteerOutcome> {
    let params = json!({
        "sessionId": sid,
        "expectedRunId": run_id,
        "prompt": [{"type": "text", "text": text}],
    });
    let frame = call_steer_with_timeout(client, params, timeout).await?;
    if let Some(err) = frame.get("error") {
        if is_no_active_run(err) {
            bail!("the running turn in session '{sid}' ended before the steer landed");
        }
        if is_run_mismatch(err) {
            bail!("the active turn in session '{sid}' changed before the steer landed; retry");
        }
        bail!("steer rejected for session '{sid}': {}", error_detail(err));
    }
    let result = frame.get("result").unwrap_or(&Value::Null);
    let confirmed_run = result
        .get("runId")
        .and_then(Value::as_str)
        .unwrap_or(run_id)
        .to_string();
    let message_id = result
        .get("messageId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Ok(SteerOutcome {
        session_id: sid.to_string(),
        run_id: confirmed_run,
        message_id,
        ack_dismissed: None,
        ack_warning: None,
    })
}
